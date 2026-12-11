// Copyright (C) 2026 The lapis-p2p Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package transport

import (
	"bytes"
	"context"
	"errors"
	"testing"
	"time"
)

// TestFlows: both sides allocate flow ID 1 independently and the two flows
// stay apart; mesh packets on the same connection are unaffected; payloads
// over the datagram limit are refused with ErrDatagramTooLarge; TCP has no
// flows.
func TestFlows(t *testing.T) {
	a, b := newNode(t, "alice", loopback()...), newNode(t, "bob", loopback()...)
	out, in := connect(t, a, b, SchemeQUIC)

	recv := func(f *Flow) []byte {
		t.Helper()
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()
		p, err := f.Receive(ctx)
		if err != nil {
			t.Fatal(err)
		}
		return p
	}

	// Flow X: allocated by out. Flow Y: allocated by in. Both get ID 1.
	xid, yid := out.NewFlowID(), in.NewFlowID()
	if xid != 1 || yid != 1 {
		t.Fatalf("ids %d %d", xid, yid)
	}
	xOut, err := out.OpenFlow(xid, true)
	if err != nil {
		t.Fatal(err)
	}
	xIn, _ := in.OpenFlow(xid, false)
	yIn, _ := in.OpenFlow(yid, true)
	yOut, _ := out.OpenFlow(yid, false)
	if _, err := out.OpenFlow(xid, true); !errors.Is(err, ErrFlowExists) {
		t.Fatalf("duplicate flow: %v", err)
	}

	for _, c := range []struct {
		from, to *Flow
		msg      string
	}{{xOut, xIn, "x→"}, {xIn, xOut, "x←"}, {yIn, yOut, "y←"}, {yOut, yIn, "y→"}} {
		if err := c.from.Send([]byte(c.msg)); err != nil {
			t.Fatal(err)
		}
		if got := recv(c.to); string(got) != c.msg {
			t.Fatalf("%s: got %q", c.msg, got)
		}
	}

	// Mesh packets still reach ReceivePacket.
	pkt := append([]byte{0x60}, bytes.Repeat([]byte{1}, 99)...)
	if err := out.SendPacket(pkt); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	got, err := in.ReceivePacket(ctx)
	cancel()
	if err != nil || !bytes.Equal(got, pkt) {
		t.Fatalf("packet: %v %v", got, err)
	}

	if err := xOut.Send(make([]byte, 4000)); !errors.Is(err, ErrDatagramTooLarge) {
		t.Fatalf("oversized: %v", err)
	}

	// A closed flow drops its datagrams; others keep working.
	xIn.Close()
	xOut.Send([]byte("lost"))
	yOut.Send([]byte("kept"))
	if got := recv(yIn); string(got) != "kept" {
		t.Fatalf("got %q", got)
	}
	if _, err := xIn.Receive(t.Context()); err == nil {
		t.Fatal("closed flow received")
	}

	tout, _ := connect(t, a, b, SchemeTCP)
	if _, err := tout.OpenFlow(tout.NewFlowID(), true); !errors.Is(err, ErrNoDatagrams) {
		t.Fatalf("tcp flow: %v", err)
	}
}
