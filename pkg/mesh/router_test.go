// Copyright (C) 2026 The lapis-p2p Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

//go:build mesh

package mesh

import (
	"context"
	"io"
	"net/netip"
	"slices"
	"testing"
	"time"

	"github.com/omgitsyasir/lapis-p2p/pkg/identity"
)

// chanLink is one end of an in-memory packet link.
type chanLink struct {
	in  <-chan []byte
	out chan<- []byte
}

func (l chanLink) SendPacket(p []byte) error {
	l.out <- append([]byte(nil), p...)
	return nil
}

func (l chanLink) ReceivePacket(ctx context.Context) ([]byte, error) {
	select {
	case p := <-l.in:
		return p, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func linkPair() (chanLink, chanLink) {
	a, b := make(chan []byte, 256), make(chan []byte, 256)
	return chanLink{in: a, out: b}, chanLink{in: b, out: a}
}

func TestRouterTCPAndSpoofing(t *testing.T) {
	prefix := netip.MustParsePrefix("fd9d:fdd:6c0::/48")
	cidr := netip.MustParsePrefix("100.112.0.0/16")
	ids := make([]identity.DeviceID, 3)
	for i := range ids {
		id, _ := identity.Generate()
		ids[i] = id.DeviceID()
	}
	newRouter := func(self identity.DeviceID) *Router {
		as := Addresses(prefix, cidr, self)
		st, err := NewStack(Options{IPv6: as[0], IPv4: as[1]})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { st.Close() })
		r := NewRouter(st, prefix, cidr, nil)
		r.SetPeers(ids)
		return r
	}
	a, b := newRouter(ids[0]), newRouter(ids[1])
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	la, lb := linkPair()
	go a.Run(ctx)
	go b.Run(ctx)
	go a.Attach(ctx, ids[1], la)
	go b.Attach(ctx, ids[0], lb)

	ln, err := b.Stack().ListenTCP(7000)
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			go func() { io.Copy(c, c); c.Close() }()
		}
	}()
	for _, dst := range Addresses(prefix, cidr, ids[1]) { // IPv6 and IPv4
		dctx, dcancel := context.WithTimeout(ctx, 10*time.Second)
		c, err := a.Stack().DialTCP(dctx, netip.AddrPortFrom(dst, 7000))
		dcancel()
		if err != nil {
			t.Fatalf("dial %s: %v", dst, err)
		}
		c.Write([]byte("ping"))
		buf := make([]byte, 4)
		c.SetDeadline(time.Now().Add(5 * time.Second))
		if _, err := io.ReadFull(c, buf); err != nil || string(buf) != "ping" {
			t.Fatalf("echo via %s: %q %v", dst, buf, err)
		}
		c.Close()
	}

	// A packet arriving on alice's link that claims to come from a third
	// device is dropped.
	third := Addresses(prefix, cidr, ids[2])[0]
	pkt := make([]byte, 40)
	pkt[0] = 6 << 4
	src, dst := third.As16(), Addresses(prefix, cidr, ids[1])[0].As16()
	copy(pkt[8:24], src[:])
	copy(pkt[24:40], dst[:])
	before := b.Dropped.Load()
	la.SendPacket(pkt) // la.out feeds b's link
	deadline := time.Now().Add(5 * time.Second)
	for b.Dropped.Load() == before {
		if time.Now().After(deadline) {
			t.Fatal("spoofed packet not dropped")
		}
		time.Sleep(10 * time.Millisecond)
	}
	if id, ok := a.PeerFor(dst16(dst)); !ok || id != ids[1] {
		t.Fatal("PeerFor")
	}

	// An IPv6 packet whose source is the sender's own IPv4 address in
	// IPv4-mapped form is dropped as well.
	own := Addresses(prefix, cidr, ids[0])[1]
	mapped := netip.AddrFrom16(own.As16()).As16()
	copy(pkt[8:24], mapped[:])
	before = b.Dropped.Load()
	la.SendPacket(pkt)
	deadline = time.Now().Add(5 * time.Second)
	for b.Dropped.Load() == before {
		if time.Now().After(deadline) {
			t.Fatal("packet with an IPv4-mapped source not dropped")
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func dst16(b [16]byte) netip.Addr { return netip.AddrFrom16(b) }

// TestRouterIPv4Collisions: announced addresses replace guessed ones; two
// peers claiming one address route to the smaller DeviceID and the larger
// is asked to move; a peer claiming our address makes us move only if our
// DeviceID is larger.
func TestRouterIPv4Collisions(t *testing.T) {
	prefix := netip.MustParsePrefix("fd9d:fdd:6c0::/48")
	cidr := netip.MustParsePrefix("100.112.0.0/24")
	ids := make([]identity.DeviceID, 3)
	for i := range ids {
		id, _ := identity.Generate()
		ids[i] = id.DeviceID()
	}
	slices.SortFunc(ids, func(a, b identity.DeviceID) int { return a.Compare(b) })
	small, mid, large := ids[0], ids[1], ids[2]

	as := Addresses(prefix, cidr, mid)
	st, err := NewStack(Options{IPv6: as[0], IPv4: as[1]})
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	r := NewRouter(st, prefix, cidr, nil)
	r.SetSelf(mid)
	r.SetPeers([]identity.DeviceID{small, large})

	// x must not be the attempt-0 guess of any of the three IDs: with random
	// IDs in a /24 a fixed address collided with a guess about 1 run in 125,
	// and the router then (correctly) routed it elsewhere.
	guessed := func(a netip.Addr) bool {
		return slices.ContainsFunc(ids, func(id identity.DeviceID) bool { return Addresses(prefix, cidr, id)[1] == a })
	}
	x := netip.MustParseAddr("100.112.0.77")
	for guessed(x) {
		x = x.Next()
	}
	if d := r.PeerIPv4(large, x); d.MoveSelf || len(d.Notify) != 0 {
		t.Fatalf("first claim: %+v", d)
	}
	if id, ok := r.PeerFor(x); !ok || id != large {
		t.Fatal("announced address not routed")
	}
	if d := r.PeerIPv4(small, x); len(d.Notify) != 1 || d.Notify[0] != large {
		t.Fatalf("third-party collision: %+v", d)
	}
	if id, _ := r.PeerFor(x); id != small {
		t.Fatal("collision should route to the smaller DeviceID")
	}

	// small claims our address: it is smaller, so we move.
	own := r.IPv4()
	if d := r.PeerIPv4(small, own); !d.MoveSelf {
		t.Fatalf("claim on our address by a smaller ID: %+v", d)
	}
	a, err := r.MoveIPv4()
	if err != nil || a == own || r.IPv4() != a || st.IPv4() != a {
		t.Fatalf("move: %v %v", a, err)
	}
	if id, ok := r.PeerFor(own); !ok || id != small {
		t.Fatal("our old address should now route to small")
	}
	// large claims our new address: large moves, not us.
	if d := r.PeerIPv4(large, a); d.MoveSelf {
		t.Fatal("moved for a larger DeviceID")
	}
}
