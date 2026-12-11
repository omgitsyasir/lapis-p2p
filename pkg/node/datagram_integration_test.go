// Copyright (C) 2026 The lapis-p2p Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package node

import (
	"fmt"
	"math/rand/v2"
	"net"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/omgitsyasir/lapis-p2p/pkg/config"
	"github.com/omgitsyasir/lapis-p2p/pkg/peers"
)

// lossyUDP is a loopback UDP relay in front of a QUIC listener that drops a
// configurable share of packets in both directions, like a bad Wi-Fi link.
type lossyUDP struct {
	pc      net.PacketConn
	target  *net.UDPAddr
	permil  atomic.Int32 // packets dropped per 1000
	mu      sync.Mutex
	clients map[string]*net.UDPConn
}

func newLossyUDP(t *testing.T, target string) *lossyUDP {
	t.Helper()
	ta, err := net.ResolveUDPAddr("udp", target)
	if err != nil {
		t.Fatal(err)
	}
	pc, err := net.ListenPacket("udp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	l := &lossyUDP{pc: pc, target: ta, clients: map[string]*net.UDPConn{}}
	t.Cleanup(func() {
		pc.Close()
		l.mu.Lock()
		for _, c := range l.clients {
			c.Close()
		}
		l.mu.Unlock()
	})
	go l.run()
	return l
}

func (l *lossyUDP) addr() string { return "quic://" + l.pc.LocalAddr().String() }

func (l *lossyUDP) lose() bool { return rand.IntN(1000) < int(l.permil.Load()) }

func (l *lossyUDP) run() {
	buf := make([]byte, 65535)
	for {
		n, from, err := l.pc.ReadFrom(buf)
		if err != nil {
			return
		}
		l.mu.Lock()
		up := l.clients[from.String()]
		if up == nil {
			up, err = net.DialUDP("udp", nil, l.target)
			if err != nil {
				l.mu.Unlock()
				continue
			}
			l.clients[from.String()] = up
			go func() {
				b := make([]byte, 65535)
				for {
					n, err := up.Read(b)
					if err != nil {
						return
					}
					if !l.lose() {
						l.pc.WriteTo(b[:n], from)
					}
				}
			}()
		}
		l.mu.Unlock()
		if !l.lose() {
			up.Write(buf[:n])
		}
	}
}

// udpBurst sends n numbered datagrams through addr, one every interval, and
// returns the sequence numbers whose echo came back.
func udpBurst(t *testing.T, addr string, n int, interval time.Duration) map[int]bool {
	t.Helper()
	c, err := net.Dial("udp", addr)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	got := map[int]bool{}
	var mu sync.Mutex
	done := make(chan struct{})
	go func() {
		defer close(done)
		buf := make([]byte, 2048)
		for {
			c.SetReadDeadline(time.Now().Add(3 * time.Second))
			k, err := c.Read(buf)
			if err != nil {
				return
			}
			if seq, ok := strings.CutPrefix(string(buf[:k]), "echo:seq-"); ok {
				if i, err := strconv.Atoi(seq); err == nil {
					mu.Lock()
					got[i] = true
					mu.Unlock()
				}
			}
		}
	}()
	for i := range n {
		fmt.Fprintf(c, "seq-%d", i)
		time.Sleep(interval)
	}
	<-done
	mu.Lock()
	defer mu.Unlock()
	return got
}

// TestUDPDatagramMode: alice exposes a UDP echo in datagram mode. Over QUIC,
// bob's forward (mode taken from the manifest) carries payloads as QUIC
// datagrams: on a link that loses 20% of packets some payloads are lost but
// later ones keep arriving (no head-of-line blocking), while a stream-mode
// forward over the same link delivers everything. Payloads above the
// datagram limit take the stream. Over TCP the datagram forward falls back to
// the stream framing.
func TestUDPDatagramMode(t *testing.T) {
	port := echoTargets(t)
	expose := func(t *testing.T, d *daemon) {
		t.Helper()
		if err := d.c.Call(t.Context(), "v1.services.expose", ExposeParams{
			Name: "game", Target: "127.0.0.1:" + strconv.Itoa(port), Protocols: []string{"udp"}, AllowAllTrusted: true, Mode: config.ModeDatagram,
		}, nil); err != nil {
			t.Fatal(err)
		}
	}
	waitManifest := func(t *testing.T, d *daemon) {
		t.Helper()
		eventually(t, "manifest", 15*time.Second, func() bool {
			var l ServicesList
			d.c.Call(t.Context(), "v1.services.list", nil, &l)
			return len(l.Available) == 1 && len(l.Available[0].Services) == 1 && l.Available[0].Services[0].Mode == config.ModeDatagram
		})
	}

	t.Run("quic", func(t *testing.T) {
		alice := startDaemon(t, "alice", false, 0)
		bob := startDaemon(t, "bob", false, 0)
		link := newLossyUDP(t, strings.TrimPrefix(alice.addr("quic"), "quic://"))
		alice.addPeer(t, bob)
		bob.addPeerNamed(t, alice, "alice", link.addr())
		expose(t, alice)
		eventually(t, "connected over quic", 15*time.Second, func() bool {
			s := bob.peer(t, alice)
			return s.State == peers.StateConnectedLAN && s.Transport == "quic"
		})
		waitManifest(t, bob)

		dg := bob.connect(t, ConnectParams{Peer: "alice", Service: "game", Listen: "127.0.0.1:0"})
		st := bob.connect(t, ConnectParams{Peer: "alice", Service: "game", Listen: "127.0.0.1:0", Mode: config.ModeStream})
		if dg.Mode != "" || st.Mode != config.ModeStream {
			t.Fatalf("modes %q %q", dg.Mode, st.Mode)
		}
		if got, err := udpRoundTrip(t, dg.Listen, "hello"); err != nil || got != "echo:hello" {
			t.Fatalf("datagram forward: %q %v", got, err)
		}
		// Too large for a QUIC datagram: framed on the stream both ways.
		big := strings.Repeat("x", 1600) // above any QUIC datagram limit, below udpRoundTrip's buffer
		if got, err := udpRoundTrip(t, dg.Listen, big); err != nil || got != "echo:"+big {
			t.Fatalf("large payload: %d bytes, %v", len(got), err)
		}
		if got, err := udpRoundTrip(t, st.Listen, "hello"); err != nil || got != "echo:hello" {
			t.Fatalf("stream forward: %q %v", got, err)
		}

		link.permil.Store(200)
		const n = 200
		got := udpBurst(t, dg.Listen, n, 3*time.Millisecond)
		late := 0
		for i := n * 3 / 4; i < n; i++ {
			if got[i] {
				late++
			}
		}
		t.Logf("datagram mode: %d/%d echoed, %d of the last quarter", len(got), n, late)
		if len(got) == n {
			t.Fatal("every datagram survived a 20% lossy link: payloads are not travelling as datagrams")
		}
		if len(got) < n/4 || late == 0 {
			t.Fatalf("datagram mode stalled: %d/%d echoed, %d late", len(got), n, late)
		}

		got = udpBurst(t, st.Listen, 50, 3*time.Millisecond)
		t.Logf("stream mode: %d/50 echoed", len(got))
		if len(got) != 50 {
			t.Fatalf("stream mode lost payloads on a reliable stream: %d/50", len(got))
		}
	})

	t.Run("tcp-fallback", func(t *testing.T) {
		alice := startDaemon(t, "alice", false, 0)
		bob := startDaemon(t, "bob", false, 0)
		alice.addPeer(t, bob)
		bob.addPeerNamed(t, alice, "alice", alice.addr("tcp"))
		expose(t, alice)
		eventually(t, "connected over tcp", 15*time.Second, func() bool { return bob.peer(t, alice).Transport == "tcp" })
		waitManifest(t, bob)
		dg := bob.connect(t, ConnectParams{Peer: "alice", Service: "game", Listen: "127.0.0.1:0", Mode: config.ModeDatagram})
		if got, err := udpRoundTrip(t, dg.Listen, "hello"); err != nil || got != "echo:hello" {
			t.Fatalf("datagram forward over tcp: %q %v", got, err)
		}
		if got := udpBurst(t, dg.Listen, 50, 2*time.Millisecond); len(got) != 50 {
			t.Fatalf("fallback lost payloads: %d/50", len(got))
		}
	})
}
