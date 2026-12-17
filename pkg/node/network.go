// Copyright (C) 2026 The lapis-p2p Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package node

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/netip"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/omgitsyasir/lapis-p2p/pkg/appmsg"
	"github.com/omgitsyasir/lapis-p2p/pkg/bridge"
	"github.com/omgitsyasir/lapis-p2p/pkg/capabilities"
	"github.com/omgitsyasir/lapis-p2p/pkg/config"
	"github.com/omgitsyasir/lapis-p2p/pkg/discovery"
	"github.com/omgitsyasir/lapis-p2p/pkg/events"
	"github.com/omgitsyasir/lapis-p2p/pkg/identity"
	"github.com/omgitsyasir/lapis-p2p/pkg/mesh"
	"github.com/omgitsyasir/lapis-p2p/pkg/nat"
	"github.com/omgitsyasir/lapis-p2p/pkg/pairing"
	"github.com/omgitsyasir/lapis-p2p/pkg/peers"
	"github.com/omgitsyasir/lapis-p2p/pkg/proxy"
	"github.com/omgitsyasir/lapis-p2p/pkg/relay"
	"github.com/omgitsyasir/lapis-p2p/pkg/services"
	"github.com/omgitsyasir/lapis-p2p/pkg/transfer"
	"github.com/omgitsyasir/lapis-p2p/pkg/transport"
	"github.com/omgitsyasir/lapis-p2p/pkg/version"
)

// network holds the peer-to-peer services of a running node.
type network struct {
	transport *transport.Transport
	peers     *peers.Manager
	lan       *discovery.Local  // nil when LAN discovery is disabled
	global    *discovery.Global // inert without servers
	nat       *nat.Service
	relay     *relay.Service
	pairing   *pairing.Manager
	services  *services.Manager
	bridge    *bridge.Manager
	transfers *transfer.Manager
	appmsg    *appmsg.Manager
	router    *mesh.Router      // nil unless the mesh is enabled and compiled in
	proxy     *proxy.Server     // nil unless the proxy is enabled and compiled in
	host      *host             // peer-hosted modules, introductions, remote admin
	exit      identity.DeviceID // proxy.exit last applied
}

// apply pushes live-applicable config sections to the running services.
func (nw *network) apply(cfg *config.Config) {
	nw.peers.SetPeers(cfg.Peers)
	nw.services.SetConfig(cfg.Services, cfg.Forwards)
	nw.bridge.SetConfig(cfg.Bridges)
	nw.nat.SetSTUNServers(cfg.NAT.STUNServers)
	if nw.router != nil {
		ids := make([]identity.DeviceID, 0, len(cfg.Peers))
		for _, p := range cfg.Peers {
			ids = append(ids, p.DeviceID)
		}
		nw.router.SetPeers(ids)
	}
	if nw.host != nil {
		nw.host.apply()
	}
	if cfg.Proxy.Exit != nw.exit {
		nw.exit = cfg.Proxy.Exit
		if nw.proxy != nil {
			nw.proxy.CloseIdleConnections()
		}
	}
}

// startNetwork binds the transport and starts every network service.
// Listen, discovery, relay and the other NAT settings are read once;
// changing them requires a daemon restart. nat.stunServers and the peer list
// apply live (see docs/configuration.md, "What applies when").
func (n *Node) startNetwork(ctx context.Context, wg *sync.WaitGroup) (*network, error) {
	cfg := n.Config()
	nw := &network{}
	cert := n.id.TLSCertificate()

	lookup := func(id identity.DeviceID) []string {
		var out []string
		if nw.lan != nil {
			out = nw.lan.Lookup(id)
		}
		for _, a := range append(nw.global.Lookup(id), nw.host.lookup(id)...) {
			if !slices.Contains(out, a) {
				out = append(out, a)
			}
		}
		return out
	}
	nw.peers = peers.New(peers.Options{
		Self:          n.DeviceID(),
		Peers:         cfg.Peers,
		Bus:           n.bus,
		SeenFile:      filepath.Join(n.paths.StateDir, "peers-seen.json"),
		Logger:        n.logger.With("component", "peers"),
		Lookup:        lookup,
		PunchAddrs:    func() []string { return nw.nat.PunchAddrs() },
		PunchLoopback: n.testLoopback,
		OnConnected: func(c *transport.Conn) {
			nw.host.onConnected(ctx, wg, c)
			nw.services.OnConnected(c)
			nw.transfers.OnConnected(c)
			nw.appmsg.OnConnected(c)
			if r := nw.router; r != nil {
				nw.announceIPv4(c)
				wg.Go(func() { r.Attach(ctx, c.RemoteID(), c) })
			}
		},
	})
	nw.appmsg = appmsg.New(appmsg.Options{
		Peers:      nw.peers,
		Bus:        n.bus,
		Logger:     n.logger.With("component", "appmsg"),
		Allowed:    n.appTopicAllowed,
		RateLimit:  func() int { return n.snap.Load().App.RateLimitPerPeer },
		AckTimeout: n.testAppAckTimeout,
		Mute:       n.testAppMute,
		StateDir:   filepath.Join(n.paths.StateDir, "app-queue"),
		Config: func() appmsg.QueueLimits {
			q := n.snap.Load().App.Queue
			return appmsg.QueueLimits{Messages: q.MaxMessagesPerPeer, Bytes: q.MaxBytesPerPeer}
		},
		RetryInterval: n.testAppRetry,
	})
	nw.host = newHost(n, nw)
	nw.host.ctx, nw.host.wg = ctx, wg
	nw.services = services.New(services.Options{
		Peers: nw.peers, Bus: n.bus, Logger: n.logger.With("component", "services"),
		FullAccess: func(id identity.DeviceID) bool { return n.perms(id).AllServices },
	})
	nw.bridge = bridge.New(bridge.Options{Peers: nw.peers, Bus: n.bus, Logger: n.logger.With("component", "bridge")})
	var err error
	nw.transfers, err = transfer.New(transfer.Options{
		Peers:      nw.peers,
		Bus:        n.bus,
		Logger:     n.logger.With("component", "transfer"),
		StateDir:   filepath.Join(n.paths.StateDir, "transfers"),
		Directory:  n.receiveDirectory,
		AutoAccept: func(id identity.DeviceID) bool { return n.perms(id).AutoAcceptTransfers },
		FullAccess: func(id identity.DeviceID) bool { return n.perms(id).AllServices },
		Shares:     func() []config.ShareConfig { return n.snap.Load().Shares },
		RateLimit:  n.testTransferRate,
		Route:      n.transferRoute,
		KeepFinished: func() time.Duration {
			return cmp.Or(n.testTransferKeep, n.snap.Load().Transfer.KeepFinished())
		},
		MaxFinished:   func() int { return n.snap.Load().Transfer.MaxFinishedRecords() },
		SweepInterval: n.testTransferSweep,
	})
	if err != nil {
		return nil, fmt.Errorf("transfer: %w", err)
	}
	if err := n.startMesh(nw, cfg); err != nil {
		return nil, err
	}

	tr, err := transport.New(transport.Options{
		Identity: n.id,
		Listen:   cfg.Listen.Addresses,
		Strict:   cfg.Listen.Strict,
		BindHook: n.testListenHook,
		Authorize: func(id identity.DeviceID, inbound bool) error {
			err := nw.peers.Authorize(id, inbound)
			if errors.Is(err, peers.ErrNotTrusted) && nw.pairing != nil &&
				((inbound && nw.pairing.AllowInbound()) || (!inbound && nw.pairing.AllowDial(id))) {
				return nil // pairing exception; see handleInbound
			}
			return err
		},
		OnReject: nw.peers.OnReject,
		Hello: func() transport.Hello {
			return transport.Hello{DeviceName: n.snap.Load().Device.Name, Version: version.Version, Tier: capabilities.Get().Tier, Features: n.localFeatures()}
		},
		Logger: n.logger.With("component", "transport"),
	})
	if err != nil {
		return nil, err
	}
	nw.transport = tr
	dial := func(ctx context.Context, addr string, expect identity.DeviceID) (*transport.Conn, error) {
		if strings.HasPrefix(addr, transport.SchemeCircuit+"://") {
			return nw.dialCircuit(ctx, addr, expect)
		}
		if strings.HasPrefix(addr, transport.SchemeRelay+"://") {
			raw, err := relay.Dial(ctx, addr, cert, expect)
			if err != nil {
				return nil, err
			}
			c, err := tr.DialRelayed(ctx, raw, expect)
			if err != nil {
				raw.Close()
			}
			return c, err
		}
		return tr.Dial(ctx, addr, expect)
	}
	nw.peers.SetDialer(dialerFunc(dial))

	// Inbound connections from trusted peers go to the peer manager; the
	// only untrusted ones the transport lets through are pairing attempts.
	handleInbound := func(c *transport.Conn) {
		if nw.peers.IsTrusted(c.RemoteID()) {
			nw.peers.Attach(c)
			return
		}
		wg.Go(func() { nw.pairing.HandleInbound(c) })
	}

	nw.nat = nat.New(nat.Options{
		Sockets:     tr,
		STUNServers: cfg.NAT.STUNServers,
		UPnP:        cfg.NAT.UPnP,
		NATPMP:      cfg.NAT.NATPMP,
		Bus:         n.bus,
		Logger:      n.logger.With("component", "nat"),
	})

	nw.relay = relay.NewService(relay.Options{
		Relays: cfg.Relays,
		Cert:   cert,
		Accept: func(ctx context.Context, raw net.Conn) {
			c, err := tr.AcceptRelayed(ctx, raw)
			if err != nil {
				raw.Close()
				n.logger.Debug("relayed session handshake failed", "err", err)
				return
			}
			handleInbound(c)
		},
		Bus:    n.bus,
		Logger: n.logger.With("component", "relay"),
	})

	nw.global, err = discovery.NewGlobal(discovery.GlobalOptions{
		Servers:       cfg.Discovery.Global,
		Cert:          cert,
		Addresses:     nw.announceAddresses,
		OnDiscovered:  func(id identity.DeviceID, _ []string) { nw.peers.Wake(id) },
		IsTrusted:     nw.peers.IsTrusted,
		Bus:           n.bus,
		Logger:        n.logger.With("component", "global-discovery"),
		AllowLoopback: n.testLoopback,
	})
	if err != nil {
		tr.Close()
		return nil, err
	}

	if l := cfg.Discovery.Local; l.Enabled {
		nw.lan = discovery.NewLocal(discovery.Options{
			Self:      n.DeviceID(),
			IPv4Group: l.IPv4Group,
			IPv6Group: l.IPv6Group,
			Interval:  time.Duration(l.IntervalSeconds) * time.Second,
			Addresses: tr.ListenAddrs,
			IsTrusted: nw.peers.IsTrusted,
			OnDiscovered: func(id identity.DeviceID, _ []string) {
				if nw.peers.IsTrusted(id) {
					nw.peers.Wake(id)
				}
			},
			Bus:    n.bus,
			Logger: n.logger.With("component", "discovery"),
		})
	}

	popts := pairing.Options{
		Self:      n.DeviceID(),
		Dial:      dial,
		Addresses: nw.inviteAddresses,
		Name:      func() string { return n.snap.Load().Device.Name },
		IsTrusted: nw.peers.IsTrusted,
		Paired: func(p config.PeerConfig, c *transport.Conn) error {
			if err := n.addPairedPeer(p); err != nil {
				return err
			}
			nw.peers.Attach(c)
			return nil
		},
		Bus:    n.bus,
		Logger: n.logger.With("component", "pairing"),
	}
	if nw.lan != nil {
		popts.Advertise = nw.lan.SetPairTag
		popts.FindLAN = func(tag string) []pairing.Candidate {
			var out []pairing.Candidate
			for _, e := range nw.lan.FindPair(tag) {
				out = append(out, pairing.Candidate{DeviceID: e.DeviceID, Addresses: e.Addresses})
			}
			return out
		}
	}
	nw.pairing = pairing.New(popts)

	if nw.lan != nil {
		wg.Go(func() { nw.lan.Run(ctx) })
	}
	wg.Go(func() { nw.nat.Run(ctx) })
	wg.Go(func() { nw.relay.Run(ctx) })
	wg.Go(func() { nw.global.Run(ctx) })
	if cfg.Proxy.Enabled {
		px, err := proxy.New(proxy.Options{Address: cfg.Proxy.Address, Backend: &proxyBackend{n: n, nw: nw}, Logger: n.logger.With("component", "proxy")})
		switch {
		case errors.Is(err, proxy.ErrNotCompiled):
			n.logger.Warn("proxy.enabled is set but this build has no proxy support (build tag proxy)")
		case err != nil:
			tr.Close()
			return nil, fmt.Errorf("proxy: %w", err)
		default:
			nw.proxy = px
			wg.Go(func() { px.Run(ctx) })
		}
	}
	nw.apply(cfg)
	wg.Go(func() { nw.services.Run(ctx) })
	wg.Go(func() { nw.bridge.Run(ctx) })
	wg.Go(func() { nw.transfers.Run(ctx) })
	wg.Go(func() { nw.appmsg.Run(ctx) })
	if r := nw.router; r != nil {
		wg.Go(func() {
			r.Run(ctx)
			r.Stack().Close()
		})
	}
	// The transport outlives the peer manager: on shutdown peers.Run sends a
	// close frame on every connection, which needs the sockets. Without it the
	// other side waits out the idle timeout. Connections that arrive meanwhile
	// are closed by Attach.
	trCtx, stopTransport := context.WithCancel(context.WithoutCancel(ctx))
	wg.Go(func() { tr.Serve(trCtx, handleInbound) })
	wg.Go(func() {
		defer stopTransport()
		nw.peers.Run(ctx)
	})

	// The control socket already serves: apply what was edited since cfg was
	// read, which commit could not do while n.net was nil.
	n.mu.Lock()
	n.net = nw
	nw.apply(n.cfg)
	dropQueued := nw.appmsg.DropPeers(removedPeers(cfg.Peers, n.cfg.Peers))
	n.mu.Unlock()
	dropQueued()
	return nw, nil
}

type dialerFunc func(ctx context.Context, addr string, expect identity.DeviceID) (*transport.Conn, error)

func (f dialerFunc) Dial(ctx context.Context, addr string, expect identity.DeviceID) (*transport.Conn, error) {
	return f(ctx, addr, expect)
}

// announceAddresses is what global discovery may announce (it filters out
// unroutable ones): listen URLs (unspecified hosts are filled in by the
// server), NAT-discovered external addresses and the joined relay.
func (nw *network) announceAddresses() []string {
	out := slices.Clone(nw.transport.ListenAddrs())
	out = append(out, nw.nat.ExternalAddresses()...)
	if u := nw.relay.URL(); u != "" {
		out = append(out, u)
	}
	return out
}

// inviteAddresses is what an invite URI carries: concrete local addresses
// (for the LAN), external ones, and the relay.
func (nw *network) inviteAddresses() []string {
	out := discovery.ExpandAddresses(nw.transport.ListenAddrs())
	out = append(out, nw.nat.ExternalAddresses()...)
	if u := nw.relay.URL(); u != "" {
		out = append(out, u)
	}
	var keep []string
	for _, a := range out {
		if strings.HasPrefix(a, transport.SchemeRelay+"://") {
			keep = append(keep, a)
			continue
		}
		addr, err := transport.ParseAddr(a)
		if err != nil || addr.Host == "" || slices.Contains(keep, a) {
			continue
		}
		if ip := net.ParseIP(addr.Host); ip != nil && ip.IsUnspecified() {
			continue
		}
		keep = append(keep, a)
	}
	return keep
}

// addPairedPeer persists a peer learnt through pairing, merging it with an
// existing entry if there is one.
func (n *Node) addPairedPeer(p config.PeerConfig) error {
	return n.editConfig(context.Background(), events.ConfigSourcePairing, func(c *config.Config) (*config.Config, error) {
		if _, ok := c.Peer(p.DeviceID); ok {
			// Pairing again refreshes the name and addresses but never changes
			// what the peer may do here (role, overrides, introducer, autoAccept).
			return c.UpdatePeer(p.DeviceID, func(old *config.PeerConfig) error {
				old.Name = cmp.Or(old.Name, p.Name)
				old.IntroducedBy = identity.DeviceID{} // paired here: pinned
				for _, a := range p.Addresses {
					if !slices.Contains(old.Addresses, a) {
						old.Addresses = append(old.Addresses, a)
					}
				}
				return nil
			})
		}
		p.Role, p.Overrides, p.Introducer = "", nil, false // newly paired peers are always restricted
		return c.AddPeer(p)
	})
}

// startMesh creates the netstack and router when mesh.enabled is set and
// the binary has the mesh tag.
func (n *Node) startMesh(nw *network, cfg *config.Config) error {
	if !cfg.Mesh.Enabled {
		return nil
	}
	prefix, err1 := netip.ParsePrefix(cfg.Mesh.IPv6Prefix)
	cidr, err2 := netip.ParsePrefix(cfg.Mesh.IPv4CIDR)
	if err := errors.Join(err1, err2); err != nil {
		return err
	}
	addrs := mesh.Addresses(prefix, cidr, n.DeviceID())
	opts := mesh.Options{IPv6: addrs[0], MTU: cfg.Mesh.MTU}
	if len(addrs) > 1 {
		opts.IPv4 = addrs[1]
	}
	st, err := mesh.NewStack(opts)
	if errors.Is(err, mesh.ErrNotCompiled) {
		n.logger.Warn("mesh.enabled is set but this build has no mesh support (build tag mesh)")
		return nil
	} else if err != nil {
		return fmt.Errorf("mesh: %w", err)
	}
	r := mesh.NewRouter(st, prefix, cidr, nw.peers.Wake)
	r.SetSelf(n.DeviceID())
	nw.router = r
	nw.peers.HandleControl(meshIPv4Type, func(c *transport.Conn, msg transport.Message) {
		var m meshIPv4Msg
		a, err := netip.ParseAddr(m.parse(msg))
		if err != nil {
			return
		}
		d := r.PeerIPv4(c.RemoteID(), a)
		if d.MoveSelf {
			n.moveIPv4(nw, c.RemoteID())
		}
		for _, id := range d.Notify {
			if pc := nw.peers.Conn(id); pc != nil {
				go pc.Control().SendData(meshIPv4ConflictType, 0, meshIPv4Msg{Address: a.String()})
			}
		}
	})
	nw.peers.HandleControl(meshIPv4ConflictType, func(c *transport.Conn, msg transport.Message) {
		var m meshIPv4Msg
		if a, err := netip.ParseAddr(m.parse(msg)); err == nil && a == r.IPv4() {
			n.moveIPv4(nw, identity.DeviceID{})
		}
	})
	nw.services.SetMesh(meshHost{r})
	return nil
}

// Mesh IPv4 negotiation control messages: each node announces its current
// address on every connection and after every move; a node that sees two
// peers claim one address tells the one with the larger DeviceID.
const (
	meshIPv4Type         = "mesh.ipv4"
	meshIPv4ConflictType = "mesh.ipv4.conflict"
)

type meshIPv4Msg struct {
	Address string `json:"address"`
}

func (m *meshIPv4Msg) parse(msg transport.Message) string {
	if json.Unmarshal(msg.Data, m) != nil {
		return ""
	}
	return m.Address
}

func (nw *network) announceIPv4(c *transport.Conn) {
	if a := nw.router.IPv4(); a.IsValid() {
		go c.Control().SendData(meshIPv4Type, 0, meshIPv4Msg{Address: a.String()})
	}
}

// moveIPv4 moves to the next free IPv4 candidate and announces it to every
// connected peer.
func (n *Node) moveIPv4(nw *network, cause identity.DeviceID) {
	prev := nw.router.IPv4()
	a, err := nw.router.MoveIPv4()
	if err != nil {
		n.logger.Warn("mesh IPv4 address collides with a peer and cannot move", "address", prev, "err", err)
		return
	}
	n.logger.Info("mesh IPv4 address collided with a peer; moved", "previous", prev, "address", a)
	d := events.MeshIPv4ChangedData{Address: a.String(), Previous: prev.String()}
	if !cause.IsEmpty() {
		d.DeviceID = cause.String()
	}
	n.bus.Publish(events.MeshIPv4Changed, d)
	for _, c := range nw.peers.Conns() {
		nw.announceIPv4(c)
	}
}

// meshHost exposes services on the mesh netstack (services.MeshHost).
type meshHost struct{ r *mesh.Router }

func (h meshHost) ListenTCP(port uint16) (net.Listener, error)    { return h.r.Stack().ListenTCP(port) }
func (h meshHost) ListenUDP(port uint16) (net.PacketConn, error)  { return h.r.Stack().ListenUDP(port) }
func (h meshHost) PeerFor(a netip.Addr) (identity.DeviceID, bool) { return h.r.PeerFor(a) }

// MeshStack returns the node's mesh netstack (to listen or dial on the
// mesh), or nil when the mesh is not running.
func (n *Node) MeshStack() *mesh.Stack {
	if nw := n.network(); nw != nil && nw.router != nil {
		return nw.router.Stack()
	}
	return nil
}

// receiveDirectory is where incoming transfers go unless approved elsewhere.
func (n *Node) receiveDirectory() string {
	if d := n.snap.Load().Transfer.Directory; d != "" {
		return d
	}
	return filepath.Join(n.paths.StateDir, "received")
}

// transferRoute applies the receiver routes to a tagged offer. A route whose
// directory lies in the profile (written by config.set or a file edit) is
// skipped, so the offer is handled as if it had no route.
func (n *Node) transferRoute(peer identity.DeviceID, tag string) (dir string, autoAccept, ok bool) {
	route, autoAccept, ok := n.snap.Load().MatchTransferRoute(tag, peer)
	if !ok {
		return "", false, false
	}
	dir = filepath.Clean(route.Directory)
	if n.paths.ProtectedDirectory(dir) {
		n.logger.Warn("transfer route ignored: directory inside the profile", "tag", route.Tag, "directory", dir)
		return "", false, false
	}
	return dir, autoAccept, true
}

// Transfers returns the transfer manager of a running node, or nil.
func (n *Node) Transfers() *transfer.Manager {
	if nw := n.network(); nw != nil {
		return nw.transfers
	}
	return nil
}

// Services returns the services manager of a running node, or nil.
func (n *Node) Services() *services.Manager {
	if nw := n.network(); nw != nil {
		return nw.services
	}
	return nil
}

func (n *Node) network() *network {
	n.mu.RLock()
	defer n.mu.RUnlock()
	return n.net
}

// Peers returns the peer manager of a running node, or nil before Run has
// started networking.
func (n *Node) Peers() *peers.Manager {
	if nw := n.network(); nw != nil {
		return nw.peers
	}
	return nil
}

// Transport returns the transport of a running node, or nil.
func (n *Node) Transport() *transport.Transport {
	if nw := n.network(); nw != nil {
		return nw.transport
	}
	return nil
}

// Pairing returns the pairing manager of a running node, or nil.
func (n *Node) Pairing() *pairing.Manager {
	if nw := n.network(); nw != nil {
		return nw.pairing
	}
	return nil
}

// LANDevices returns devices currently seen by LAN discovery.
func (n *Node) LANDevices() []discovery.Entry {
	nw := n.network()
	if nw == nil || nw.lan == nil {
		return []discovery.Entry{}
	}
	return nw.lan.Entries()
}

func (n *Node) listenAddresses() []string {
	if t := n.Transport(); t != nil {
		return t.ListenAddrs()
	}
	return nil
}

// ListenErrors lists listeners that could not bind as configured. It is never
// nil.
func (n *Node) ListenErrors() []events.ListenError {
	if t := n.Transport(); t != nil {
		return t.ListenErrors()
	}
	return []events.ListenError{}
}
