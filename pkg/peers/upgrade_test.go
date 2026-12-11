// Copyright (C) 2026 The lapis-p2p Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package peers

import (
	"context"
	"errors"
	"fmt"
	"io"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/omgitsyasir/lapis-p2p/pkg/events"
	"github.com/omgitsyasir/lapis-p2p/pkg/identity"
	"github.com/omgitsyasir/lapis-p2p/pkg/transport"
)

func TestSortCandidates(t *testing.T) {
	in := []string{
		"relay://relay.example:22067/?id=X",
		"tcp://203.0.113.5:2000",
		"quic://203.0.113.5:1000",
		"tcp://192.168.1.10:2000",
		"dynamic",
		"quic://192.168.1.10:1000",
		"udp://192.168.1.10:9",
		"quic://192.168.1.10:1000", // duplicate
		"quic://[fe80::1]:1000",
	}
	want := []string{
		"quic://192.168.1.10:1000", // QUIC, LAN
		"quic://[fe80::1]:1000",    // QUIC, LAN (link-local), lexically after
		"quic://203.0.113.5:1000",  // QUIC, WAN
		"tcp://192.168.1.10:2000",  // TCP, LAN
		"tcp://203.0.113.5:2000",   // TCP, WAN
		"relay://relay.example:22067/?id=X",
	}
	for range 20 { // independent of input order
		got := sortCandidates(in)
		if !slices.Equal(got, want) {
			t.Fatalf("got  %v\nwant %v", got, want)
		}
		slices.Reverse(in)
	}
}

// flakyDialer fails the first QUIC dial, reproducing a transient QUIC
// failure (seen on Windows CI) that used to leave peers on TCP for good.
type flakyDialer struct {
	inner  Dialer
	failed atomic.Bool
}

func (d *flakyDialer) Dial(ctx context.Context, addr string, expect identity.DeviceID) (*transport.Conn, error) {
	if strings.HasPrefix(addr, "quic://") && d.failed.CompareAndSwap(false, true) {
		return nil, errors.New("simulated transient QUIC failure")
	}
	return d.inner.Dial(ctx, addr, expect)
}

func TestUpgradeFromTCPToQUIC(t *testing.T) {
	a := newTNode(t, "alice", func(n *tnode, _ *Options) {
		n.dialer = &flakyDialer{inner: dialerFunc(func(ctx context.Context, addr string, id identity.DeviceID) (*transport.Conn, error) {
			return n.tr.Dial(ctx, addr, id)
		})}
	})
	b := newTNode(t, "bob")
	b.trust(a)
	a.trust(b, b.addr("tcp"), b.addr("quic"))

	waitFor(t, "upgraded to QUIC on both sides", func() bool {
		sa, _ := a.m.Get(b.id.DeviceID())
		sb, _ := b.m.Get(a.id.DeviceID())
		return sa.Transport == "quic" && sb.Transport == "quic"
	})
	var sawTCP, sawUpgrade bool
	for len(a.sub.C()) > 0 {
		ev := <-a.sub.C()
		if ev.Type != events.PeerConnected {
			continue
		}
		d := ev.Data.(events.PeerConnectedData)
		sawTCP = sawTCP || d.Transport == "tcp"
		sawUpgrade = sawUpgrade || (d.Transport == "quic" && d.Upgrade)
	}
	if !sawTCP || !sawUpgrade {
		t.Fatalf("expected a TCP connection then an upgrade event (tcp=%v upgrade=%v)", sawTCP, sawUpgrade)
	}
	// The replaced TCP connection is gone on both sides; one connection remains.
	ca, cb := a.m.Conn(b.id.DeviceID()), b.m.Conn(a.id.DeviceID())
	if ca.LocalAddr().String() != cb.RemoteAddr().String() {
		t.Fatal("sides hold different connections after upgrade")
	}
}

func TestBetterTransportWinsTieBreak(t *testing.T) {
	// Whatever the DeviceIDs, a QUIC connection must beat a TCP one on both
	// sides, even when the TCP one was dialed by the smaller ID.
	for range 3 {
		a, b := newTNode(t, "alice"), newTNode(t, "bob")
		a.trust(b, b.addr("tcp"))
		b.trust(a, a.addr("quic"))
		waitFor(t, "converged on QUIC", func() bool {
			sa, _ := a.m.Get(b.id.DeviceID())
			sb, _ := b.m.Get(a.id.DeviceID())
			return sa.Transport == "quic" && sb.Transport == "quic"
		})
	}
}

// TestHolePunchCoordination connects two peers over TCP with no QUIC
// candidates configured on either side. The only way to QUIC is the punch
// exchange: each side learns the other's "external" QUIC address from it
// (here the loopback listener, standing in for a STUN-mapped address).
func TestHolePunchCoordination(t *testing.T) {
	punchy := func(n *tnode, o *Options) {
		o.PunchLoopback = true
		o.PunchAddrs = func() []string { return []string{n.addr("quic")} }
	}
	a, b := newTNode(t, "alice", punchy), newTNode(t, "bob", punchy)
	b.trust(a) // b knows no address for a at all
	a.trust(b, b.addr("tcp"))
	waitFor(t, "punched to QUIC", func() bool {
		sa, _ := a.m.Get(b.id.DeviceID())
		sb, _ := b.m.Get(a.id.DeviceID())
		return sa.Transport == "quic" && sb.Transport == "quic"
	})
}

func TestPunchOfferFiltering(t *testing.T) {
	m := New(Options{})
	got := m.punchAddrs([]string{
		"quic://198.51.100.7:4000",
		"tcp://198.51.100.7:4000",  // not QUIC
		"quic://evil.example:4000", // hostname
		"quic://127.0.0.1:4000",    // loopback
		"quic://0.0.0.0:4000",      // unspecified
		"quic://[ff02::1]:4000",    // multicast
		"quic://198.51.100.7:4000", // duplicate
	})
	if !slices.Equal(got, []string{"quic://198.51.100.7:4000"}) {
		t.Fatalf("got %v", got)
	}
	var many []string
	for i := range 20 {
		many = append(many, fmt.Sprintf("quic://198.51.100.7:%d", 4000+i))
	}
	if n := len(m.punchAddrs(many)); n != maxPunchAddrs {
		t.Fatalf("offer not capped: %d", n)
	}
}

type dialerFunc func(ctx context.Context, addr string, id identity.DeviceID) (*transport.Conn, error)

func (f dialerFunc) Dial(ctx context.Context, addr string, id identity.DeviceID) (*transport.Conn, error) {
	return f(ctx, addr, id)
}

// TestRetireKeepsActiveStreams: a forwarded stream on the TCP connection
// survives the upgrade to QUIC; the old connection closes once it ends.
func TestRetireKeepsActiveStreams(t *testing.T) {
	first := make(chan *transport.Conn, 1)
	a := newTNode(t, "alice", func(n *tnode, o *Options) {
		n.dialer = &flakyDialer{inner: dialerFunc(func(ctx context.Context, addr string, id identity.DeviceID) (*transport.Conn, error) {
			return n.tr.Dial(ctx, addr, id)
		})}
		o.OnConnected = func(c *transport.Conn) {
			select {
			case first <- c:
			default:
			}
		}
	})
	b := newTNode(t, "bob", func(_ *tnode, o *Options) {
		o.OnConnected = func(c *transport.Conn) {
			go func() { // echo every service stream
				for {
					st, err := c.AcceptService(context.Background())
					if err != nil {
						return
					}
					go func() { io.Copy(st, st); st.Close() }()
				}
			}()
		}
	})
	b.trust(a)
	a.trust(b, b.addr("tcp"), b.addr("quic"))

	old := <-first
	if old.Transport() != "tcp" {
		t.Fatalf("first connection is %s", old.Transport())
	}
	st, err := old.OpenService(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	waitFor(t, "upgraded", func() bool {
		s, _ := a.m.Get(b.id.DeviceID())
		return s.Transport == "quic"
	})
	time.Sleep(3 * time.Second) // past ReplaceGrace (2s)
	st.SetDeadline(time.Now().Add(5 * time.Second))
	if _, err := st.Write([]byte("still here")); err != nil {
		t.Fatalf("stream on the replaced connection was cut: %v", err)
	}
	buf := make([]byte, 10)
	if _, err := io.ReadFull(st, buf); err != nil || string(buf) != "still here" {
		t.Fatalf("echo over the replaced connection: %q %v", buf, err)
	}
	st.Close()
	waitFor(t, "replaced connection closed after its last stream", func() bool { return old.Err() != nil })
}
