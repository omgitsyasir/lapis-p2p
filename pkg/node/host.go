// Copyright (C) 2026 The lapis-p2p Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package node

import (
	"context"
	"encoding/json"
	"errors"
	"maps"
	"net"
	"net/netip"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/omgitsyasir/lapis-p2p/pkg/config"
	"github.com/omgitsyasir/lapis-p2p/pkg/events"
	"github.com/omgitsyasir/lapis-p2p/pkg/identity"
	"github.com/omgitsyasir/lapis-p2p/pkg/transport"
)

// Peer-hosted modules (discovery server, relay server, exit node) and
// introductions. Every message below travels on the authenticated control
// stream of a peer connection; nothing here listens on a new port.
const (
	// host.offer {discovery, relay, exit}: what this device offers the
	// receiving peer, sent on every connection and config change.
	hostOfferType = "host.offer"
	// rendezvous.announce {addresses}: a peer's dialable addresses, sent to
	// hosts that offer discovery.
	rendezvousAnnounceType = "rendezvous.announce"
	// rendezvous.lookup {deviceId} → rendezvous.result {deviceId, addresses}
	// (same message ID); the host also sends the target rendezvous.punch
	// {deviceId, addresses} with the requester's addresses so both dial.
	rendezvousLookupType = "rendezvous.lookup"
	rendezvousResultType = "rendezvous.result"
	rendezvousPunchType  = "rendezvous.punch"
	// introduce.request → introduce.peers {peers}: an introducer's peer list.
	introduceRequestType = "introduce.request"
	introducePeersType   = "introduce.peers"
)

const (
	rendezvousCacheTTL  = 5 * time.Minute
	rendezvousRetry     = 15 * time.Second // between lookups of one target
	maxRendezvousAddrs  = 16
	maxIntroducedPeers  = 256
	hostHeaderTimeout   = 10 * time.Second
	maxIntroducedPerMsg = maxIntroducedPeers
)

// HostOffer is what a peer offers this device (from its host.offer).
type HostOffer struct {
	Discovery bool `json:"discovery"`
	Relay     bool `json:"relay"`
	Exit      bool `json:"exit"`
}

type addrsMsg struct {
	DeviceID  identity.DeviceID `json:"deviceId,omitzero"`
	Addresses []string          `json:"addresses"`
}

type introducedPeer struct {
	DeviceID  identity.DeviceID `json:"deviceId"`
	Name      string            `json:"name,omitempty"`
	Addresses []string          `json:"addresses,omitempty"`
}

type introduceMsg struct {
	Peers []introducedPeer `json:"peers"`
	// Complete marks the introducer's whole peer list (not truncated), so a
	// receiver may remove peers this introducer added that are no longer in
	// it. Older introducers never set it, and nothing is removed then.
	Complete bool `json:"complete,omitempty"`
	// Seq orders the lists one introducer process sends (on every connection):
	// sends and their handling run concurrently, so an older list can arrive
	// or be processed after a newer one and must then be ignored. 0 (older
	// introducers) is always applied.
	Seq uint64 `json:"seq,omitempty"`
}

// introSeen is the last list applied from one introducer.
type introSeen struct {
	conn *transport.Conn
	seq  uint64
}

type found struct {
	addrs   []string
	expires time.Time
}

// host holds the state of the peer-hosted modules, both as host and as client.
type host struct {
	n  *Node
	nw *network

	mu         sync.Mutex
	introMu    sync.Mutex                                       // serializes applying introductions (check Seq, edit config)
	announced  map[identity.DeviceID][]string                   // as discovery host: what peers announced
	offers     map[identity.DeviceID]HostOffer                  // as client: what each peer offers us
	hostConns  map[identity.DeviceID]*transport.Conn            // as client: connection each offer came on
	found      map[identity.DeviceID]found                      // as client: rendezvous results
	asked      map[identity.DeviceID]time.Time                  // as client: last lookup per target
	seq        uint64                                           // lookup message IDs
	pending    map[uint64]identity.DeviceID                     // lookup ID → target
	introSent  map[*transport.Conn]bool                         // introduce.request sent on this connection
	introAsked map[*transport.Conn]bool                         // as introducer: connections that asked for our list
	introSig   string                                           // as introducer: peer list last sent
	introLists map[identity.DeviceID]map[identity.DeviceID]bool // last complete list per introducer
	introSeq   uint64                                           // as introducer: Seq of the last list built
	introSeen  map[identity.DeviceID]introSeen                  // as receiver: last list applied per introducer
	circuits   map[*circuit]struct{}                            // as relay host
	perPeer    map[identity.DeviceID]int                        // as relay host: circuits per peer
	relayUp    map[identity.DeviceID]*rateLimiter               // as relay host: bytes each requester sends
	relayDown  map[identity.DeviceID]*rateLimiter               // as relay host: bytes sent to each requester
	exits      map[transport.Stream]exitSession                 // as exit host
	admin      *admin

	// ctx and wg are the network's: background work (config edits from
	// control messages) is tracked so nothing outlives the node.
	ctx context.Context
	wg  *sync.WaitGroup
}

// goTracked runs f on the network's wait group unless it is stopping.
func (h *host) goTracked(f func()) {
	if h.ctx == nil || h.wg == nil {
		go f() // not started by startNetwork (unit tests)
		return
	}
	if h.ctx.Err() != nil {
		return
	}
	h.wg.Go(f)
}

func newHost(n *Node, nw *network) *host {
	h := &host{
		n: n, nw: nw,
		announced:  map[identity.DeviceID][]string{},
		offers:     map[identity.DeviceID]HostOffer{},
		hostConns:  map[identity.DeviceID]*transport.Conn{},
		found:      map[identity.DeviceID]found{},
		asked:      map[identity.DeviceID]time.Time{},
		pending:    map[uint64]identity.DeviceID{},
		introSent:  map[*transport.Conn]bool{},
		introAsked: map[*transport.Conn]bool{},
		introLists: map[identity.DeviceID]map[identity.DeviceID]bool{},
		introSeen:  map[identity.DeviceID]introSeen{},
		circuits:   map[*circuit]struct{}{},
		perPeer:    map[identity.DeviceID]int{},
		relayUp:    map[identity.DeviceID]*rateLimiter{},
		relayDown:  map[identity.DeviceID]*rateLimiter{},
		exits:      map[transport.Stream]exitSession{},
	}
	h.admin = &admin{n: n, sessions: map[transport.Stream]identity.DeviceID{}}
	pm := nw.peers
	pm.HandleControl(hostOfferType, h.handleOffer)
	pm.HandleControl(rendezvousAnnounceType, h.handleAnnounce)
	pm.HandleControl(rendezvousLookupType, h.handleLookup)
	pm.HandleControl(rendezvousResultType, h.handleResult)
	pm.HandleControl(rendezvousPunchType, h.handlePunch)
	pm.HandleControl(introduceRequestType, h.handleIntroduceRequest)
	pm.HandleControl(introducePeersType, h.handleIntroducePeers)
	return h
}

// onConnected sends our offer, asks introducers for their peers and serves
// the circuit, exit and admin streams the peer opens.
func (h *host) onConnected(ctx context.Context, wg *sync.WaitGroup, c *transport.Conn) {
	go h.sendOffer(c)
	h.maybeIntroduce(c)
	for _, class := range []transport.StreamClass{transport.ClassCircuit, transport.ClassExit, transport.ClassAdmin} {
		wg.Go(func() {
			for {
				st, err := c.AcceptStream(ctx, class)
				if err != nil {
					return
				}
				wg.Go(func() {
					switch class {
					case transport.ClassCircuit:
						h.serveCircuit(ctx, c, st)
					case transport.ClassExit:
						h.serveExit(ctx, c, st)
					case transport.ClassAdmin:
						h.admin.serve(ctx, c, st)
					}
				})
			}
		})
	}
}

// apply re-sends offers, asks newly marked introducers and revokes access
// that a config change took away. Called with the node's config lock held:
// it must not block or read n.Config().
func (h *host) apply() {
	for _, c := range h.nw.peers.Conns() {
		go h.sendOffer(c)
		h.maybeIntroduce(c)
	}
	h.pushIntroductions()
	h.admin.revoke()
	h.revokeCircuits()
	h.revokeExits()
}

func (h *host) offerFor(id identity.DeviceID) HostOffer {
	p := h.n.perms(id)
	return HostOffer{Discovery: p.CanDiscover, Relay: p.CanRelay, Exit: p.CanExit && exitCompiled()}
}

func (h *host) sendOffer(c *transport.Conn) {
	c.Control().SendData(hostOfferType, 0, h.offerFor(c.RemoteID()))
}

// ---- client side ----

func (h *host) handleOffer(c *transport.Conn, msg transport.Message) {
	var o HostOffer
	if json.Unmarshal(msg.Data, &o) != nil {
		return
	}
	id := c.RemoteID()
	h.mu.Lock()
	h.offers[id] = o
	h.hostConns[id] = c
	if o.Discovery {
		clear(h.asked) // a new or changed host: look up again right away
	}
	h.mu.Unlock()
	if o.Discovery {
		go c.Control().SendData(rendezvousAnnounceType, 0, addrsMsg{Addresses: h.ownAddresses()})
	}
	if o.Discovery || o.Relay {
		h.nw.peers.Wake(identity.DeviceID{}) // new candidates for disconnected peers
	}
}

// Offers returns what each connected peer offers this device.
func (h *host) Offers() map[identity.DeviceID]HostOffer {
	h.mu.Lock()
	defer h.mu.Unlock()
	out := map[identity.DeviceID]HostOffer{}
	for id, o := range h.offers {
		if c := h.hostConns[id]; c != nil && c.Err() == nil {
			out[id] = o
		}
	}
	return out
}

func (h *host) ownAddresses() []string {
	out := h.nw.inviteAddresses()
	var keep []string
	for _, a := range out {
		if !strings.HasPrefix(a, transport.SchemeRelay+"://") {
			keep = append(keep, a)
		}
	}
	return keep
}

// lookup is the peer manager's lookup source for target: fresh rendezvous
// results, then circuit:// candidates through every host offering a relay.
// It never blocks (the peer manager holds its lock); stale results trigger
// asynchronous lookups whose answers wake the peer.
func (h *host) lookup(target identity.DeviceID) []string {
	h.mu.Lock()
	defer h.mu.Unlock()
	now := time.Now()
	var out []string
	if f, ok := h.found[target]; ok && now.Before(f.expires) {
		out = append(out, f.addrs...)
	}
	var ask []*transport.Conn
	for id, o := range h.offers {
		c := h.hostConns[id]
		if c == nil || c.Err() != nil || id == target {
			continue
		}
		if o.Relay {
			out = append(out, transport.SchemeCircuit+"://"+id.String())
		}
		if o.Discovery {
			ask = append(ask, c)
		}
	}
	if len(ask) > 0 && now.Sub(h.asked[target]) >= rendezvousRetry {
		h.asked[target] = now
		for _, c := range ask {
			h.seq++
			h.pending[h.seq] = target
			go c.Control().SendData(rendezvousLookupType, h.seq, addrsMsg{DeviceID: target})
		}
	}
	return out
}

func (h *host) handleResult(c *transport.Conn, msg transport.Message) {
	var m addrsMsg
	if json.Unmarshal(msg.Data, &m) != nil {
		return
	}
	h.mu.Lock()
	target, ok := h.pending[msg.ID]
	delete(h.pending, msg.ID)
	h.mu.Unlock()
	if !ok || target != m.DeviceID || len(m.Addresses) == 0 {
		return
	}
	h.learn(target, m.Addresses)
}

// handlePunch: a discovery host tells us a peer is looking for us.
func (h *host) handlePunch(c *transport.Conn, msg transport.Message) {
	var m addrsMsg
	if json.Unmarshal(msg.Data, &m) != nil || !h.nw.peers.IsTrusted(m.DeviceID) {
		return
	}
	h.mu.Lock()
	offered := h.offers[c.RemoteID()].Discovery
	h.mu.Unlock()
	if offered {
		h.learn(m.DeviceID, m.Addresses)
	}
}

func (h *host) learn(target identity.DeviceID, addrs []string) {
	addrs = cleanAddrs(addrs)
	if len(addrs) == 0 {
		return
	}
	h.mu.Lock()
	f := h.found[target]
	if time.Now().After(f.expires) {
		f.addrs = nil
	}
	for _, a := range addrs {
		if !slices.Contains(f.addrs, a) && len(f.addrs) < maxRendezvousAddrs {
			f.addrs = append(f.addrs, a)
		}
	}
	f.expires = time.Now().Add(rendezvousCacheTTL)
	h.found[target] = f
	h.mu.Unlock()
	h.nw.peers.Wake(target)
}

// cleanAddrs keeps quic:// and tcp:// URLs with literal, concrete IPs.
func cleanAddrs(in []string) []string {
	var out []string
	for _, a := range in {
		ad, err := transport.ParseAddr(a)
		if err != nil || ad.Port == 0 {
			continue
		}
		ip, err := netip.ParseAddr(ad.Host)
		if err != nil || ip.IsUnspecified() || ip.IsMulticast() {
			continue
		}
		if !slices.Contains(out, a) {
			out = append(out, a)
		}
		if len(out) == maxRendezvousAddrs {
			break
		}
	}
	return out
}

// ---- discovery host side ----

func (h *host) handleAnnounce(c *transport.Conn, msg transport.Message) {
	var m addrsMsg
	if json.Unmarshal(msg.Data, &m) != nil {
		return
	}
	id := c.RemoteID()
	if !h.n.perms(id).CanDiscover {
		return
	}
	h.mu.Lock()
	h.announced[id] = cleanAddrs(m.Addresses)
	h.mu.Unlock()
}

// addressesOf is what we tell others about id: the addresses it announced
// and, for QUIC, the address its connection to us comes from (its NAT
// mapping when it shares its listen socket). Loopback addresses are only
// given to requesters on this same host.
func (h *host) addressesOf(id identity.DeviceID, c *transport.Conn, forLoopback bool) []string {
	h.mu.Lock()
	addrs := slices.Clone(h.announced[id])
	h.mu.Unlock()
	if c.Transport() == transport.SchemeQUIC {
		if ap, err := netip.ParseAddrPort(c.RemoteAddr().String()); err == nil {
			addrs = append([]string{"quic://" + net.JoinHostPort(ap.Addr().Unmap().String(), strconv.Itoa(int(ap.Port())))}, addrs...)
		}
	}
	var out []string
	for _, a := range cleanAddrs(addrs) {
		ad, _ := transport.ParseAddr(a)
		if ip, _ := netip.ParseAddr(ad.Host); ip.IsLoopback() && !forLoopback {
			continue
		}
		out = append(out, a)
	}
	return out
}

func isLoopbackConn(c *transport.Conn) bool {
	ap, err := netip.ParseAddrPort(c.RemoteAddr().String())
	return err == nil && ap.Addr().Unmap().IsLoopback()
}

func (h *host) handleLookup(c *transport.Conn, msg transport.Message) {
	var m addrsMsg
	if json.Unmarshal(msg.Data, &m) != nil {
		return
	}
	requester, target := c.RemoteID(), m.DeviceID
	reply := addrsMsg{DeviceID: target, Addresses: []string{}}
	switch tc := h.nw.peers.Conn(target); {
	case !h.n.perms(requester).CanDiscover:
		h.n.bus.Publish(events.HostDenied, events.HostDeniedData{DeviceID: requester.String(), Module: "discovery", Reason: "not permitted", Target: target.String()})
	case tc == nil || tc.Err() != nil || target == requester || !h.n.perms(target).CanDiscover:
		// Unknown, offline and non-participating peers look the same.
	default:
		reply.Addresses = h.addressesOf(target, tc, isLoopbackConn(c))
		// Coordinate a hole punch: the target learns where the requester is
		// and dials it while the requester dials the target.
		punch := addrsMsg{DeviceID: requester, Addresses: h.addressesOf(requester, c, isLoopbackConn(tc))}
		go tc.Control().SendData(rendezvousPunchType, 0, punch)
	}
	go c.Control().SendData(rendezvousResultType, msg.ID, reply)
}

// ---- introductions ----

func (h *host) maybeIntroduce(c *transport.Conn) {
	p, ok := h.n.snap.Load().Peer(c.RemoteID())
	if !ok || !p.Introducer {
		return
	}
	h.mu.Lock()
	sent := h.introSent[c]
	h.introSent[c] = true
	for k := range h.introSent {
		if k.Err() != nil {
			delete(h.introSent, k)
		}
	}
	h.mu.Unlock()
	if !sent {
		go c.Control().SendData(introduceRequestType, 0, nil)
	}
}

// handleIntroduceRequest shares our peer list with a peer allowed to discover,
// and remembers to send it again whenever the list changes.
func (h *host) handleIntroduceRequest(c *transport.Conn, _ transport.Message) {
	id := c.RemoteID()
	if !h.n.perms(id).CanDiscover {
		h.n.bus.Publish(events.HostDenied, events.HostDeniedData{DeviceID: id.String(), Module: "discovery", Reason: "introductions not permitted"})
		return
	}
	h.mu.Lock()
	h.introAsked[c] = true
	out := h.nextIntroductions(h.n.snap.Load(), id)
	h.mu.Unlock()
	go c.Control().SendData(introducePeersType, 0, out)
}

// introductionsFor is our peer list as introduced to id.
func introductionsFor(cfg *config.Config, id identity.DeviceID) introduceMsg {
	out := introduceMsg{Peers: []introducedPeer{}, Complete: true}
	for _, p := range cfg.Peers {
		if p.DeviceID == id {
			continue
		}
		if len(out.Peers) == maxIntroducedPeers {
			out.Complete = false
			break
		}
		ip := introducedPeer{DeviceID: p.DeviceID, Name: p.Name}
		for _, a := range p.Addresses {
			if a != "dynamic" && !strings.HasPrefix(a, transport.SchemeCircuit+"://") {
				ip.Addresses = append(ip.Addresses, a)
			}
		}
		out.Peers = append(out.Peers, ip)
	}
	return out
}

// pushIntroductions sends the updated peer list to every connected peer that
// asked for it (and may still discover) when the list changed, so removals
// propagate. Called from apply: never blocks.
func (h *host) pushIntroductions() {
	h.mu.Lock()
	defer h.mu.Unlock()
	// Read the snapshot under h.mu so lists get Seq in the order of the
	// snapshots they were built from.
	cfg := h.n.snap.Load()
	var sig strings.Builder
	for _, p := range cfg.Peers {
		sig.WriteString(p.DeviceID.String())
		sig.WriteString(p.Name)
		sig.WriteString(strings.Join(p.Addresses, ","))
		sig.WriteByte(0)
	}
	if sig.String() == h.introSig {
		return
	}
	first := h.introSig == ""
	h.introSig = sig.String()
	if first {
		return // the list at start-up: askers got it on request
	}
	for c := range h.introAsked {
		id := c.RemoteID()
		if c.Err() != nil {
			delete(h.introAsked, c)
			continue
		}
		if !cfg.Permissions(id).CanDiscover {
			continue
		}
		out := h.nextIntroductions(cfg, id)
		go c.Control().SendData(introducePeersType, 0, out)
	}
}

// nextIntroductions is introductionsFor with the next Seq. h.mu must be held.
func (h *host) nextIntroductions(cfg *config.Config, id identity.DeviceID) introduceMsg {
	h.introSeq++
	out := introductionsFor(cfg, id)
	out.Seq = h.introSeq
	return out
}

// handleIntroducePeers adds the introducer's peers we do not know yet, always
// as restricted: an introducer can never grant a role, override or admin.
// With a complete list it also removes the peers this introducer added that
// it no longer has, unless they were pinned here (see removableIntroduced);
// a peer another introducer still lists is handed over to that one instead.
func (h *host) handleIntroducePeers(c *transport.Conn, msg transport.Message) {
	var m introduceMsg
	if json.Unmarshal(msg.Data, &m) != nil || len(m.Peers) > maxIntroducedPerMsg {
		return
	}
	h.goTracked(func() { h.applyIntroductions(c, m) })
}

// applyIntroductions applies one introduce.peers list from c, unless a newer
// list from the same introducer was already applied.
func (h *host) applyIntroductions(c *transport.Conn, m introduceMsg) {
	introducer := c.RemoteID()
	listed := map[identity.DeviceID]bool{}
	for _, ip := range m.Peers {
		listed[ip.DeviceID] = true
	}
	h.introMu.Lock()
	defer h.introMu.Unlock()
	if p, ok := h.n.snap.Load().Peer(introducer); !ok || !p.Introducer {
		return
	}
	h.mu.Lock()
	if !h.freshIntroduction(introducer, c, m.Seq) {
		h.mu.Unlock()
		return
	}
	if m.Complete {
		h.introLists[introducer] = listed
	} else {
		delete(h.introLists, introducer)
	}
	lists := maps.Clone(h.introLists)
	h.mu.Unlock()
	var added, removed []config.PeerConfig
	err := h.n.editConfig(context.Background(), events.ConfigSourceIntroducer, func(cfg *config.Config) (*config.Config, error) {
		added, removed = nil, nil
		if p, ok := cfg.Peer(introducer); !ok || !p.Introducer {
			return nil, errNoChange
		}
		out := cfg
		if m.Complete {
			for _, p := range cfg.Peers {
				if p.IntroducedBy != introducer || listed[p.DeviceID] || !removableIntroduced(p) {
					continue
				}
				if other := otherIntroducer(cfg, lists, introducer, p.DeviceID); !other.IsEmpty() {
					next, err := out.UpdatePeer(p.DeviceID, func(pc *config.PeerConfig) error { pc.IntroducedBy = other; return nil })
					if err == nil {
						out = next
					}
					continue
				}
				next, err := out.RemovePeer(p.DeviceID)
				if err != nil {
					continue
				}
				out, removed = next, append(removed, p)
			}
		}
		for _, ip := range m.Peers {
			if ip.DeviceID.IsEmpty() || ip.DeviceID == h.n.DeviceID() {
				continue
			}
			if _, ok := out.Peer(ip.DeviceID); ok {
				continue // never touch existing peers
			}
			pc := config.PeerConfig{
				DeviceID:     ip.DeviceID,
				Name:         truncate(ip.Name, 64),
				Addresses:    append([]string{"dynamic"}, validStatic(ip.Addresses)...),
				IntroducedBy: introducer,
			}
			next, err := out.AddPeer(pc)
			if err != nil {
				continue
			}
			out, added = next, append(added, pc)
		}
		if out == cfg {
			return nil, errNoChange
		}
		return out, nil
	})
	if err != nil {
		return
	}
	for _, p := range removed {
		h.n.logger.Info("peer removed by introducer", "device", p.DeviceID, "introducer", introducer)
		h.n.bus.Publish(events.PeerUnintroduced, events.PeerIntroducedData{DeviceID: p.DeviceID.String(), Name: p.Name, Introducer: introducer.String()})
	}
	for _, p := range added {
		h.n.logger.Info("peer added by introducer", "device", p.DeviceID, "introducer", introducer)
		h.n.bus.Publish(events.PeerIntroduced, events.PeerIntroducedData{DeviceID: p.DeviceID.String(), Name: p.Name, Introducer: introducer.String()})
	}
}

// freshIntroduction reports whether a list with seq on c is newer than the
// last one applied from introducer, and records it. Seq is per introducer
// process, so it is compared across that process's connections; once the
// connection of the last applied list is gone (the introducer may have
// restarted and counts from 1 again) any list is accepted. h.mu must be held.
func (h *host) freshIntroduction(introducer identity.DeviceID, c *transport.Conn, seq uint64) bool {
	last, ok := h.introSeen[introducer]
	switch {
	case seq == 0 || !ok:
	case seq > last.seq:
	case last.conn != c && last.conn.Err() != nil:
	default:
		return false
	}
	h.introSeen[introducer] = introSeen{conn: c, seq: seq}
	return true
}

// removableIntroduced reports whether an introduced peer is still exactly as
// its introduction left it. Peers given a role, overrides, the introducer
// flag or autoAccept here are kept when their introducer drops them; so are
// peers edited with v1.peer.set/role or paired here, which clears
// introducedBy (the peer is then pinned).
func removableIntroduced(p config.PeerConfig) bool {
	return !p.IntroducedBy.IsEmpty() && (p.Role == "" || p.Role == config.RoleRestricted) &&
		p.Overrides == nil && !p.Introducer && !p.AutoAccept
}

// otherIntroducer returns another configured introducer whose last
// complete list still has id.
func otherIntroducer(cfg *config.Config, lists map[identity.DeviceID]map[identity.DeviceID]bool, except, id identity.DeviceID) identity.DeviceID {
	for intro, l := range lists {
		if intro == except || !l[id] {
			continue
		}
		if p, ok := cfg.Peer(intro); ok && p.Introducer {
			return intro
		}
	}
	return identity.DeviceID{}
}

// errNoChange aborts an editConfig callback without saving.
var errNoChange = errors.New("no change")

func validStatic(in []string) []string {
	var out []string
	for _, a := range in {
		if ad, err := transport.ParseAddr(a); err == nil && ad.Port != 0 && len(out) < 8 {
			out = append(out, a)
		}
	}
	return out
}

func truncate(s string, n int) string {
	r := []rune(s)
	if len(r) > n {
		return string(r[:n])
	}
	return s
}
