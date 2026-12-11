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
	"testing"
	"time"
)

func newTestStack(t *testing.T) *Stack {
	t.Helper()
	v6, _ := DeviceIPv6(prefix6, testID(1))
	v4, _ := IPv4Candidate(cidr4, testID(1), 0)
	st, err := NewStack(Options{IPv6: v6, IPv4: v4})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { st.Close() })
	return st
}

// TestLocalTCP exercises the pinned gVisor API end to end: listen and dial
// on the stack's own addresses (HandleLocal), over IPv6 and IPv4.
func TestLocalTCP(t *testing.T) {
	st := newTestStack(t)
	ln, err := st.ListenTCP(7777)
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

	for _, a := range []netip.Addr{st.opts.IPv6, st.opts.IPv4} {
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		c, err := st.DialTCP(ctx, netip.AddrPortFrom(a, 7777))
		cancel()
		if err != nil {
			t.Fatalf("dial %s: %v", a, err)
		}
		c.SetDeadline(time.Now().Add(5 * time.Second))
		if _, err := c.Write([]byte("ping")); err != nil {
			t.Fatal(err)
		}
		buf := make([]byte, 4)
		if _, err := io.ReadFull(c, buf); err != nil || string(buf) != "ping" {
			t.Fatalf("echo via %s: %q %v", a, buf, err)
		}
		c.Close()
	}
}

// TestOutboundPacket checks that traffic to a non-local mesh address leaves
// the stack as a raw IP packet, which is what the peer router will forward.
func TestOutboundPacket(t *testing.T) {
	st := newTestStack(t)
	remote, _ := DeviceIPv6(prefix6, testID(9))
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		st.DialTCP(ctx, netip.AddrPortFrom(remote, 80)) // SYN only; never answered
	}()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	pkt, err := st.ReadOutbound(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if pkt[0]>>4 != 6 {
		t.Fatalf("expected an IPv6 packet, got version %d", pkt[0]>>4)
	}
	if len(pkt) > st.MTU() {
		t.Fatalf("packet %d bytes exceeds MTU %d", len(pkt), st.MTU())
	}
	if err := st.InjectInbound([]byte{0x00}); err == nil {
		t.Fatal("garbage packet accepted")
	}
}

func TestOptionsValidation(t *testing.T) {
	if _, err := NewStack(Options{}); err == nil {
		t.Fatal("missing IPv6 accepted")
	}
	v6, _ := DeviceIPv6(prefix6, testID(1))
	if _, err := NewStack(Options{IPv6: v6, MTU: 1200}); err == nil {
		t.Fatal("MTU below 1280 accepted")
	}
}
