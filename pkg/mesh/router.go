// Copyright (C) 2026 The lapis-p2p Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package mesh

import (
	"context"
	"net/netip"
	"sync"
	"sync/atomic"

	"github.com/omgitsyasir/lapis-p2p/pkg/identity"
)

// Router connects one local Stack to many peers: outbound packets go to the
// peer owning the destination address, inbound packets are accepted only
// from the address that belongs to the link they arrived on (no spoofing a
// third device's mesh address).
//
// IPv4 addresses are the attempt-0 candidates (IPv4Candidate); collisions
// in small ranges are not negotiated yet, and a colliding pair is
// unreachable over IPv4 (IPv6 always works).
type Router struct {
	st     *Stack
	prefix netip.Prefix
	cidr   netip.Prefix
	onMiss func(identity.DeviceID)

	mu     sync.Mutex
	byAddr map[netip.Addr]identity.DeviceID
	addrs  map[identity.DeviceID][]netip.Addr
	links  map[identity.DeviceID]PacketLink

	// Dropped counts packets with no route, no link or a spoofed source.
	Dropped atomic.Uint64
}

// Addresses returns id's mesh addresses: IPv6, and IPv4 when cidr is valid.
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
		byAddr: map[netip.Addr]identity.DeviceID{},
		addrs:  map[identity.DeviceID][]netip.Addr{},
		links:  map[identity.DeviceID]PacketLink{},
	}
}

// Stack returns the router's stack.
func (r *Router) Stack() *Stack { return r.st }

// SetPeers replaces the set of routable peers.
func (r *Router) SetPeers(ids []identity.DeviceID) {
	r.mu.Lock()
	defer r.mu.Unlock()
	clear(r.byAddr)
	clear(r.addrs)
	for _, id := range ids {
		as := Addresses(r.prefix, r.cidr, id)
		r.addrs[id] = as
		for _, a := range as {
			if _, taken := r.byAddr[a]; taken && a.Is4() {
				delete(r.byAddr, a) // IPv4 collision: neither gets the address
				continue
			}
			r.byAddr[a] = id
		}
	}
	for id := range r.links {
		if _, ok := r.addrs[id]; !ok {
			delete(r.links, id)
		}
	}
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
		if !ok {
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
