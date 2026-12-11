// Copyright (C) 2026 The lapis-p2p Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package mesh

import (
	"context"
	"errors"
	"net/netip"
	"slices"
	"sync"
	"sync/atomic"

	"github.com/omgitsyasir/lapis-p2p/pkg/identity"
)

// Router connects one local Stack to many peers: outbound packets go to the
// peer owning the destination address, inbound packets are accepted only
// from the address that belongs to the link they arrived on (no spoofing a
// third device's mesh address).
//
// IPv6 addresses are derived from DeviceIDs and never collide in practice.
// IPv4 ranges are small, so each node announces its IPv4 address to its
// peers (see PeerIPv4). Until a peer has announced one, its attempt-0
// candidate (IPv4Candidate) is assumed. When two devices claim the same
// address, the one with the larger DeviceID moves to its next candidate and
// announces again; until then the address routes to the smaller DeviceID.
type Router struct {
	st     *Stack
	prefix netip.Prefix
	cidr   netip.Prefix
	onMiss func(identity.DeviceID)

	mu        sync.Mutex
	self      identity.DeviceID
	attempt   uint32
	peers     []identity.DeviceID
	announced map[identity.DeviceID]netip.Addr
	byAddr    map[netip.Addr]identity.DeviceID
	addrs     map[identity.DeviceID][]netip.Addr
	links     map[identity.DeviceID]PacketLink

	// Dropped counts packets with no route, no link or a spoofed source.
	Dropped atomic.Uint64
}

// Addresses returns id's derived mesh addresses: IPv6, and the attempt-0
// IPv4 candidate when cidr is valid. A running router may use another IPv4
// address after a collision (Router.Addresses).
func Addresses(prefix, cidr netip.Prefix, id identity.DeviceID) []netip.Addr {
	var out []netip.Addr
	if a, err := DeviceIPv6(prefix, id); err == nil {
		out = append(out, a)
	}
	if cidr.IsValid() {
		if a, err := IPv4Candidate(cidr, id, 0); err == nil {
			out = append(out, a)
		}
	}
	return out
}

// NewRouter routes for st. onMiss (optional) is called for packets to a
// known peer without a link, e.g. to dial it on demand.
func NewRouter(st *Stack, prefix, cidr netip.Prefix, onMiss func(identity.DeviceID)) *Router {
	return &Router{
		st: st, prefix: prefix, cidr: cidr, onMiss: onMiss,
		announced: map[identity.DeviceID]netip.Addr{},
		byAddr:    map[netip.Addr]identity.DeviceID{},
		addrs:     map[identity.DeviceID][]netip.Addr{},
		links:     map[identity.DeviceID]PacketLink{},
	}
}

// Stack returns the router's stack.
func (r *Router) Stack() *Stack { return r.st }

// SetSelf tells the router which device it runs on; IPv4 collisions with
// peers are only resolved once it is set.
func (r *Router) SetSelf(id identity.DeviceID) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.self = id
}

// IPv4 returns this device's current mesh IPv4 address.
func (r *Router) IPv4() netip.Addr { return r.st.IPv4() }

// SetPeers replaces the set of routable peers.
func (r *Router) SetPeers(ids []identity.DeviceID) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.peers = slices.Clone(ids)
	for id := range r.announced {
		if !slices.Contains(ids, id) {
			delete(r.announced, id)
		}
	}
	r.rebuild()
}

// rebuild recomputes the address table. Callers hold r.mu.
func (r *Router) rebuild() {
	clear(r.byAddr)
	clear(r.addrs)
	own := r.st.IPv4()
	v4owner := map[netip.Addr]identity.DeviceID{}
	for _, id := range r.peers {
		r.addrs[id] = nil
		if a, err := DeviceIPv6(r.prefix, id); err == nil {
			r.addrs[id] = append(r.addrs[id], a)
			r.byAddr[a] = id
		}
		if !r.cidr.IsValid() {
			continue
		}
		a, ok := r.announced[id]
		if !ok {
			a, _ = IPv4Candidate(r.cidr, id, 0)
		}
		if !a.IsValid() || a == own {
			continue // a collision with us: unroutable until one side moves
		}
		if o, taken := v4owner[a]; !taken || id.Compare(o) < 0 {
			v4owner[a] = id // collisions route to the smaller DeviceID
		}
	}
	for a, id := range v4owner {
		r.addrs[id] = append(r.addrs[id], a)
		r.byAddr[a] = id
	}
	for id := range r.links {
		if _, ok := r.addrs[id]; !ok {
			delete(r.links, id)
		}
	}
}

// Addresses returns the addresses the router currently routes to id.
func (r *Router) Addresses(id identity.DeviceID) []netip.Addr {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Clone(r.addrs[id])
}

// IPv4Decision is what to do after a peer announced its IPv4 address.
type IPv4Decision struct {
	// MoveSelf: the address is ours and we have the larger DeviceID, so we
	// must move (MoveIPv4) and announce again.
	MoveSelf bool
	// Notify lists peers that collide with another peer and must move
	// (they have the larger DeviceID of a colliding pair).
	Notify []identity.DeviceID
}

// PeerIPv4 records the IPv4 address peer id announced and resolves
// collisions: the larger DeviceID of two devices claiming one address moves.
func (r *Router) PeerIPv4(id identity.DeviceID, a netip.Addr) IPv4Decision {
	var d IPv4Decision
	if !a.Is4() || !r.cidr.Contains(a) {
		return d
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if !slices.Contains(r.peers, id) {
		return d
	}
	r.announced[id] = a
	if a == r.st.IPv4() && !r.self.IsEmpty() && r.self.Compare(id) > 0 {
		d.MoveSelf = true // otherwise the peer moves when it hears our announcement
	}
	for other, oa := range r.announced {
		if other != id && oa == a {
			larger := other
			if id.Compare(other) > 0 {
				larger = id
			}
			if larger != r.self {
				d.Notify = append(d.Notify, larger)
			}
		}
	}
	r.rebuild()
	return d
}

// MoveIPv4 switches this device to its next IPv4 candidate that no known
// peer uses, and returns it.
func (r *Router) MoveIPv4() (netip.Addr, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if !r.cidr.IsValid() || r.self.IsEmpty() {
		return netip.Addr{}, errors.New("mesh: IPv4 negotiation is not enabled")
	}
	used := map[netip.Addr]bool{r.st.IPv4(): true}
	for _, id := range r.peers {
		if a, ok := r.announced[id]; ok {
			used[a] = true
		} else if a, err := IPv4Candidate(r.cidr, id, 0); err == nil {
			used[a] = true
		}
	}
	for range 1024 {
		r.attempt++
		a, err := IPv4Candidate(r.cidr, r.self, r.attempt)
		if err != nil {
			return netip.Addr{}, err
		}
		if used[a] {
			continue
		}
		if err := r.st.SetIPv4(a); err != nil {
			return netip.Addr{}, err
		}
		r.rebuild()
		return a, nil
	}
	return netip.Addr{}, errors.New("mesh: no free IPv4 address in range")
}

// PeerFor returns the peer that owns a mesh address.
func (r *Router) PeerFor(a netip.Addr) (identity.DeviceID, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	id, ok := r.byAddr[a.Unmap()]
	return id, ok
}

// Attach makes link the path to id and delivers its inbound packets until
// ctx is done or the link fails. A newer Attach for the same peer takes over
// outbound traffic; the old link's inbound loop ends with the link.
func (r *Router) Attach(ctx context.Context, id identity.DeviceID, link PacketLink) {
	r.mu.Lock()
	if _, ok := r.addrs[id]; !ok {
		r.mu.Unlock()
		return
	}
	r.links[id] = link
	r.mu.Unlock()
	defer func() {
		r.mu.Lock()
		if r.links[id] == link {
			delete(r.links, id)
		}
		r.mu.Unlock()
	}()
	for {
		p, err := link.ReceivePacket(ctx)
		if err != nil {
			return
		}
		src, _, ok := endpoints(p)
		if !ok || src.Is4In6() {
			// IPv4-mapped addresses never appear in IPv6 headers (RFC 4291
			// 2.5.5.2); PeerFor would otherwise judge them as IPv4.
			r.Dropped.Add(1)
			continue
		}
		if owner, known := r.PeerFor(src); !known || owner != id {
			r.Dropped.Add(1) // spoofed or unknown source
			continue
		}
		if r.st.InjectInbound(p) != nil {
			r.Dropped.Add(1)
		}
	}
}

// Run sends the stack's outbound packets to their peers until ctx is done.
func (r *Router) Run(ctx context.Context) error {
	for {
		p, err := r.st.ReadOutbound(ctx)
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			return err
		}
		_, dst, ok := endpoints(p)
		if !ok {
			r.Dropped.Add(1)
			continue
		}
		r.mu.Lock()
		id, known := r.byAddr[dst]
		link := r.links[id]
		r.mu.Unlock()
		switch {
		case !known:
			r.Dropped.Add(1)
		case link == nil:
			r.Dropped.Add(1)
			if r.onMiss != nil {
				r.onMiss(id)
			}
		default:
			if link.SendPacket(p) != nil {
				r.Dropped.Add(1)
			}
		}
	}
}

// endpoints returns the source and destination of an IPv4 or IPv6 packet.
func endpoints(p []byte) (src, dst netip.Addr, ok bool) {
	if len(p) < 1 {
		return src, dst, false
	}
	switch p[0] >> 4 {
	case 4:
		if len(p) < 20 {
			return src, dst, false
		}
		src = netip.AddrFrom4([4]byte(p[12:16]))
		dst = netip.AddrFrom4([4]byte(p[16:20]))
	case 6:
		if len(p) < 40 {
			return src, dst, false
		}
		src = netip.AddrFrom16([16]byte(p[8:24]))
		dst = netip.AddrFrom16([16]byte(p[24:40]))
	default:
		return src, dst, false
	}
	return src, dst, true
}
