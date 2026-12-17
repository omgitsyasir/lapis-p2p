// Copyright (C) 2026 The lapis-p2p Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package peers

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/omgitsyasir/lapis-p2p/pkg/config"
	"github.com/omgitsyasir/lapis-p2p/pkg/events"
	"github.com/omgitsyasir/lapis-p2p/pkg/identity"
	"github.com/omgitsyasir/lapis-p2p/pkg/transport"
)

type tnode struct {
	id  *identity.Identity
	m   *Manager
	tr  *transport.Transport
	bus *events.Bus
	sub *events.Subscription

	dialer Dialer // defaults to tr
	stop   func() // stops the manager and transport; also run at cleanup
}

func newTNode(t *testing.T, name string, mods ...func(*tnode, *Options)) *tnode {
	t.Helper()
	id, err := identity.Generate()
	if err != nil {
		t.Fatal(err)
	}
	n := &tnode{id: id, bus: events.NewBus()}
	n.sub = n.bus.Subscribe(256)
	opts := Options{
		Self: id.DeviceID(), Bus: n.bus,
		BackoffMin: 100 * time.Millisecond, BackoffMax: time.Second, PingInterval: time.Hour,
		DialTimeout: 3 * time.Second, UpgradeMin: 100 * time.Millisecond, UpgradeMax: time.Second,
	}
	for _, mod := range mods {
		mod(n, &opts)
	}
	n.m = New(opts)
	n.tr, err = transport.New(transport.Options{
		Identity:  id,
		Listen:    []string{"quic://127.0.0.1:0", "tcp://127.0.0.1:0"},
		Authorize: n.m.Authorize,
		OnReject:  n.m.OnReject,
		Hello:     func() transport.Hello { return transport.Hello{DeviceName: name} },
	})
	if err != nil {
		t.Fatal(err)
	}
	if n.dialer == nil {
		n.dialer = n.tr
	}
	n.m.SetDialer(n.dialer)
	// As in the node, the transport outlives the manager so that the manager's
	// close frames are still sent.
	ctx, cancel := context.WithCancel(context.Background())
	trCtx, trCancel := context.WithCancel(context.Background())
	served, ran := make(chan struct{}), make(chan struct{})
	go func() { n.tr.Serve(trCtx, n.m.Attach); close(served) }()
	go func() { n.m.Run(ctx); close(ran) }()
	n.stop = sync.OnceFunc(func() { cancel(); <-ran; trCancel(); <-served })
	t.Cleanup(n.stop)
	return n
}

func (n *tnode) addr(scheme string) string {
	for _, a := range n.tr.ListenAddrs() {
		if strings.HasPrefix(a, scheme) {
			return a
		}
	}
	panic(scheme)
}

// trust adds other to n's peer list with the given addresses.
func (n *tnode) trust(other *tnode, addrs ...string) {
	cur := n.m.List()
	var list []config.PeerConfig
	for _, s := range cur {
		id, _ := identity.ParseDeviceID(s.DeviceID)
		list = append(list, config.PeerConfig{DeviceID: id, Name: s.Name, Addresses: s.Addresses})
	}
	list = append(list, config.PeerConfig{DeviceID: other.id.DeviceID(), Name: "peer", Addresses: addrs})
	n.m.SetPeers(list)
}

func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func connected(n, other *tnode) func() bool {
	return func() bool {
		s, ok := n.m.Get(other.id.DeviceID())
		return ok && s.State == StateConnectedLAN
	}
}

func TestConnectAndPing(t *testing.T) {
	a, b := newTNode(t, "alice"), newTNode(t, "bob")
	b.trust(a) // b accepts a but never dials (no addresses)
	a.trust(b, b.addr("quic"))
	waitFor(t, "a→b connected", connected(a, b))
	waitFor(t, "b sees a", connected(b, a))

	s, _ := a.m.Get(b.id.DeviceID())
	if s.Transport != "quic" || !s.Datagrams || !s.Outbound || s.RemoteName != "bob" || s.ConnectedAt == nil {
		t.Fatalf("status: %+v", s)
	}
	rtt, err := a.m.Ping(t.Context(), b.id.DeviceID())
	// A loopback round trip can measure exactly 0 where the clock is coarse
	// (Windows ticks every ~15.6ms), so only negative values are wrong.
	if err != nil || rtt < 0 {
		t.Fatalf("ping: %v %v", rtt, err)
	}
	if s, _ := a.m.Get(b.id.DeviceID()); s.RTTMillis == nil || *s.RTTMillis < 0 {
		t.Fatalf("RTT not recorded: %v", s.RTTMillis)
	}
}

func TestTCPOnlyPeer(t *testing.T) {
	a, b := newTNode(t, "alice"), newTNode(t, "bob")
	b.trust(a)
	a.trust(b, b.addr("tcp"))
	waitFor(t, "connected over tcp", connected(a, b))
	if s, _ := a.m.Get(b.id.DeviceID()); s.Transport != "tcp" || s.Datagrams {
		t.Fatalf("status: %+v", s)
	}
}

func TestSimultaneousDialKeepsOneConnection(t *testing.T) {
	a, b := newTNode(t, "alice"), newTNode(t, "bob")
	a.trust(b, b.addr("quic"))
	b.trust(a, a.addr("quic"))
	waitFor(t, "both connected", func() bool { return connected(a, b)() && connected(b, a)() })
	// Let any duplicate resolution settle, then both sides must hold the same connection.
	time.Sleep(300 * time.Millisecond)
	ca, cb := a.m.Conn(b.id.DeviceID()), b.m.Conn(a.id.DeviceID())
	if ca == nil || cb == nil {
		t.Fatal("connection lost during duplicate resolution")
	}
	if ca.LocalAddr().String() != cb.RemoteAddr().String() || ca.RemoteAddr().String() != cb.LocalAddr().String() {
		t.Fatalf("sides kept different connections: a %v→%v, b %v→%v", ca.LocalAddr(), ca.RemoteAddr(), cb.LocalAddr(), cb.RemoteAddr())
	}
	// The survivor is the one dialed by the smaller DeviceID.
	smaller := a
	if b.id.DeviceID().Compare(a.id.DeviceID()) < 0 {
		smaller = b
	}
	if c := smaller.m.Conn(otherOf(smaller, a, b).id.DeviceID()); !c.Outbound() {
		t.Fatal("kept connection was not dialed by the smaller DeviceID")
	}
}

// TestSameDialerDuplicatesAgree: two connections dialed by the same device
// (a regular dial racing an on-demand one) can complete in a different order
// on each end. Both ends must still keep the same one; otherwise streams one
// end opens on "its" connection are never served by the other (the CI failure
// of pkg/lapis DialService on Windows).
func TestSameDialerDuplicatesAgree(t *testing.T) {
	a, b := newTNode(t, "alice"), newTNode(t, "bob")
	a.trust(b) // no addresses: neither manager dials on its own
	b.trust(a)
	dial := func() *transport.Conn {
		t.Helper()
		c, err := a.tr.Dial(t.Context(), b.addr("quic"), b.id.DeviceID())
		if err != nil {
			t.Fatal(err)
		}
		return c
	}
	c1 := dial()
	waitFor(t, "b attached the first connection", func() bool { return b.m.Conn(a.id.DeviceID()) != nil })
	c2 := dial()
	waitFor(t, "b saw the second connection", func() bool {
		b.m.mu.Lock()
		defer b.m.mu.Unlock()
		return len(b.m.retiring) > 0
	})
	// b attached c1 then c2; a attaches them the other way round.
	a.m.Attach(c2)
	a.m.Attach(c1)
	ka, kb := a.m.Conn(b.id.DeviceID()).TieBreakKey(), b.m.Conn(a.id.DeviceID()).TieBreakKey()
	if ka == nil || !bytes.Equal(ka, kb) {
		t.Fatalf("ends kept different connections: %x vs %x", ka, kb)
	}
	if bytes.Equal(c1.TieBreakKey(), c2.TieBreakKey()) {
		t.Fatal("two connections share a tie-break key")
	}
}

func otherOf(n, a, b *tnode) *tnode {
	if n == a {
		return b
	}
	return a
}

func TestReconnectAfterDrop(t *testing.T) {
	a, b := newTNode(t, "alice"), newTNode(t, "bob")
	b.trust(a)
	a.trust(b, b.addr("quic"))
	waitFor(t, "connected", connected(a, b))
	first := a.m.Conn(b.id.DeviceID())
	first.Close("simulated drop")
	waitFor(t, "reconnected", func() bool {
		c := a.m.Conn(b.id.DeviceID())
		return c != nil && c != first && c.Err() == nil
	})
	var sawDisconnect bool
	for len(a.sub.C()) > 0 {
		if ev := <-a.sub.C(); ev.Type == events.PeerDisconnected {
			sawDisconnect = true
		}
	}
	if !sawDisconnect {
		t.Fatal("no peer.disconnected event")
	}
}

func TestRemovePeerDisconnectsAndRejects(t *testing.T) {
	a, b := newTNode(t, "alice"), newTNode(t, "bob")
	b.trust(a)
	a.trust(b, b.addr("quic"))
	waitFor(t, "connected", connected(a, b))
	b.m.SetPeers(nil)
	waitFor(t, "a sees disconnect", func() bool {
		s, _ := a.m.Get(b.id.DeviceID())
		return s.State != StateConnectedLAN
	})
	if err := b.m.Authorize(a.id.DeviceID(), true); !errors.Is(err, ErrNotTrusted) {
		t.Fatalf("removed peer still authorized: %v", err)
	}
	// a keeps redialing and b keeps refusing, publishing peer.rejected.
	deadline := time.After(10 * time.Second)
	for {
		select {
		case ev := <-b.sub.C():
			if ev.Type == events.PeerRejected && ev.Data.(events.PeerRejectedData).DeviceID == a.id.DeviceID().String() {
				return
			}
		case <-deadline:
			t.Fatal("no peer.rejected after removal")
		}
	}
}

func TestBackoffGrows(t *testing.T) {
	a := newTNode(t, "alice")
	// A port nobody listens on.
	l, _ := net.Listen("tcp", "127.0.0.1:0")
	dead := "tcp://" + l.Addr().String()
	l.Close()
	ghost, _ := identity.Generate()
	a.m.SetPeers([]config.PeerConfig{{DeviceID: ghost.DeviceID(), Addresses: []string{dead}}})

	var gaps []time.Duration
	var last time.Time
	waitFor(t, "three failed attempts", func() bool {
		s, _ := a.m.Get(ghost.DeviceID())
		if s.NextDialAt != nil && !s.NextDialAt.Equal(last) {
			if !last.IsZero() {
				gaps = append(gaps, s.NextDialAt.Sub(last))
			}
			last = *s.NextDialAt
		}
		return len(gaps) >= 2
	})
	if gaps[1] <= gaps[0] {
		t.Fatalf("backoff did not grow: %v", gaps)
	}
	if s, _ := a.m.Get(ghost.DeviceID()); s.LastError == "" || s.State != StateDisconnected {
		t.Fatalf("status after failures: %+v", s)
	}
}

func TestPeerStatusFeaturesJSON(t *testing.T) {
	b, _ := json.Marshal(Status{})
	if strings.Contains(string(b), "features") {
		t.Fatalf("empty status marshals features: %s", b)
	}
	b, _ = json.Marshal(Status{Features: []string{"transfer"}})
	if !strings.Contains(string(b), `"features":["transfer"]`) {
		t.Fatalf("status = %s", b)
	}
	if StatusFromConfig(config.PeerConfig{}).Features != nil {
		t.Fatal("offline status has features")
	}
	var err error = &UnsupportedError{Feature: "app.messages"}
	var u *UnsupportedError
	if !errors.As(err, &u) || err.Error() != "peer does not support app.messages" {
		t.Fatalf("error = %v", err)
	}
}

// shutdownManager returns a manager, separate from a's own, that trusts b and
// dials it through a's transport, so a test decides when Run stops.
func shutdownManager(a, b *tnode, d Dialer, onConnected func(*transport.Conn)) *Manager {
	m := New(Options{
		Self: a.id.DeviceID(), Bus: events.NewBus(), OnConnected: onConnected,
		// Keep retire timers from firing: Run itself must close duplicates.
		ReplaceGrace: time.Hour,
		Peers:        []config.PeerConfig{{DeviceID: b.id.DeviceID(), Name: "peer", Addresses: []string{b.addr("quic")}}},
	})
	if d != nil {
		m.SetDialer(d)
	}
	return m
}

func TestAttachAfterStopClosesConn(t *testing.T) {
	a, b := newTNode(t, "alice"), newTNode(t, "bob")
	a.trust(b)
	b.trust(a)
	c, err := a.tr.Dial(t.Context(), b.addr("quic"), b.id.DeviceID())
	if err != nil {
		t.Fatal(err)
	}
	m := shutdownManager(a, b, nil, func(*transport.Conn) { t.Error("OnConnected called after stop") })
	sub := m.opts.Bus.Subscribe(16)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if err := m.Run(ctx); err != nil {
		t.Fatal(err)
	}

	m.Attach(c)
	if c.Err() == nil {
		t.Fatal("connection left open")
	}
	if m.Conn(b.id.DeviceID()) != nil {
		t.Fatal("connection adopted after stop")
	}
	m.wg.Wait() // returns at once: Attach started nothing
	select {
	case ev := <-sub.C():
		t.Fatalf("unexpected event %s", ev.Type)
	default:
	}
}

func TestAttachDuringShutdown(t *testing.T) {
	a, b := newTNode(t, "alice"), newTNode(t, "bob")
	a.trust(b)
	b.trust(a)

	var mu sync.Mutex
	var conns []*transport.Conn
	dial := dialerFunc(func(ctx context.Context, addr string, id identity.DeviceID) (*transport.Conn, error) {
		c, err := a.tr.Dial(ctx, addr, id)
		if err == nil {
			mu.Lock()
			conns = append(conns, c)
			mu.Unlock()
		}
		return c, err
	})
	var inbound []*transport.Conn
	for range 8 {
		c, err := dial(t.Context(), b.addr("quic"), b.id.DeviceID())
		if err != nil {
			t.Fatal(err)
		}
		inbound = append(inbound, c)
	}

	m := shutdownManager(a, b, dial, nil)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- m.Run(ctx) }()

	waitCtx, stopWaiting := context.WithCancel(t.Context())
	defer stopWaiting()
	var wg sync.WaitGroup
	for i, c := range inbound {
		wg.Go(func() { m.WaitConn(waitCtx, b.id.DeviceID()) })
		wg.Go(func() { m.Attach(c) })
		if i == len(inbound)/2 {
			cancel()
		}
	}
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("Run did not return")
	}
	stopWaiting()
	wg.Wait()

	// Run has joined every dialing goroutine, so conns is complete.
	mu.Lock()
	defer mu.Unlock()
	for i, c := range conns {
		if c.Err() == nil {
			t.Errorf("connection %d of %d left open", i, len(conns))
		}
	}
}
