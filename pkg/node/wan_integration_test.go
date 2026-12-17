// Copyright (C) 2026 The lapis-p2p Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package node

import (
	"encoding/binary"
	"errors"
	"net"
	"slices"
	"testing"
	"time"

	"github.com/omgitsyasir/lapis-p2p/pkg/config"
	"github.com/omgitsyasir/lapis-p2p/pkg/control"
	"github.com/omgitsyasir/lapis-p2p/pkg/discovery/discotest"
	"github.com/omgitsyasir/lapis-p2p/pkg/events"
	"github.com/omgitsyasir/lapis-p2p/pkg/pairing"
	"github.com/omgitsyasir/lapis-p2p/pkg/peers"
	"github.com/omgitsyasir/lapis-p2p/pkg/relay/relaytest"
)

// stunServer is a minimal RFC 5389 responder on loopback: it answers every
// Binding request with the request's source as XOR-MAPPED-ADDRESS.
func stunServer(t *testing.T) string {
	t.Helper()
	pc, err := net.ListenPacket("udp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { pc.Close() })
	go func() {
		buf := make([]byte, 1500)
		for {
			n, from, err := pc.ReadFrom(buf)
			if err != nil {
				return
			}
			if n < 20 || binary.BigEndian.Uint16(buf) != 0x0001 {
				continue
			}
			ua := from.(*net.UDPAddr)
			resp := make([]byte, 32)
			binary.BigEndian.PutUint16(resp[0:], 0x0101) // Binding success
			binary.BigEndian.PutUint16(resp[2:], 12)
			copy(resp[4:20], buf[4:20]) // cookie + transaction ID
			binary.BigEndian.PutUint16(resp[20:], 0x0020)
			binary.BigEndian.PutUint16(resp[22:], 8)
			resp[25] = 0x01
			binary.BigEndian.PutUint16(resp[26:], uint16(ua.Port)^0x2112)
			ip := ua.IP.To4()
			for i := range 4 {
				resp[28+i] = ip[i] ^ []byte{0x21, 0x12, 0xA4, 0x42}[i]
			}
			pc.WriteTo(resp, from)
		}
	}()
	return pc.LocalAddr().String()
}

// TestGlobalDiscoveryConnects: two devices with LAN discovery off find each
// other only through a (mock) stdiscosrv and connect over QUIC.
func TestGlobalDiscoveryConnects(t *testing.T) {
	srv := discotest.New(t)
	srv.KeepLoopback, srv.RetryAfter = true, 1
	withDisco := func(c *config.Config) { c.Discovery.Global = []string{srv.URL()} }
	alice := startDaemonWith(t, "alice", daemonOpts{loopback: true, mod: withDisco})
	bob := startDaemonWith(t, "bob", daemonOpts{loopback: true, mod: withDisco})
	alice.addPeer(t, bob)
	bob.addPeer(t, alice)
	eventually(t, "connected via global discovery", 30*time.Second, func() bool {
		a := alice.peer(t, bob)
		return a.State == peers.StateConnectedLAN && a.Transport == "quic"
	})
	var st Status
	if err := alice.c.Call(t.Context(), "v1.status", nil, &st); err != nil {
		t.Fatal(err)
	}
	if len(st.GlobalDiscovery) != 1 || st.GlobalDiscovery[0].LastAnnounce == nil || st.GlobalDiscovery[0].Error != "" {
		t.Fatalf("global discovery status %+v", st.GlobalDiscovery)
	}
	if !slices.ContainsFunc(srv.Addresses(alice.id()), func(a string) bool { return slices.Contains(st.Listen, a) }) {
		t.Fatalf("announced %v, listening on %v", srv.Addresses(alice.id()), st.Listen)
	}
}

// TestRelayFallbackAndPunchUpgrade: bob only knows alice's relay address.
// Without STUN the connection stays relayed; with STUN (both sides learn a
// QUIC address on their shared socket) the punch protocol upgrades it.
func TestRelayFallbackAndPunchUpgrade(t *testing.T) {
	for _, withSTUN := range []bool{false, true} {
		name := "relay-only"
		if withSTUN {
			name = "punch-upgrade"
		}
		t.Run(name, func(t *testing.T) {
			rs := relaytest.New(t)
			var stun []string
			if withSTUN {
				stun = []string{stunServer(t)}
			}
			alice := startDaemonWith(t, "alice", daemonOpts{loopback: true, mod: func(c *config.Config) {
				c.Relays = []string{rs.URL()}
				c.NAT.STUNServers = stun
				c.Listen.Addresses = []string{"quic://127.0.0.1:0"} // nothing bob could dial over TCP
			}})
			bob := startDaemonWith(t, "bob", daemonOpts{loopback: true, mod: func(c *config.Config) {
				c.NAT.STUNServers = stun
				c.Listen.Addresses = []string{"quic://127.0.0.1:0"}
			}})
			alice.waitEvent(t, events.RelayJoined, nil)
			var st Status
			if err := alice.c.Call(t.Context(), "v1.status", nil, &st); err != nil || st.Relay == "" {
				t.Fatalf("status relay %q %v", st.Relay, err)
			}
			alice.addPeer(t, bob)
			bob.addPeer(t, alice, st.Relay)

			ev := bob.waitEvent(t, events.PeerConnected, nil)
			if d := ev.Data.(events.PeerConnectedData); d.Transport != "relay" {
				t.Fatalf("first connection: %+v", d)
			}
			if s := bob.peer(t, alice); s.State != peers.StateRelayed {
				t.Fatalf("bob's view: %+v", s)
			}
			var ping PingResult
			if err := bob.c.Call(t.Context(), "v1.peers.ping", PeerParams{DeviceID: alice.id()}, &ping); err != nil {
				t.Fatalf("ping over relay: %v", err)
			}
			if !withSTUN {
				time.Sleep(time.Second)
				if s := bob.peer(t, alice); s.Transport != "relay" {
					t.Fatalf("changed transport without a direct path: %+v", s)
				}
				return
			}
			eventually(t, "upgraded to QUIC by hole punching", 30*time.Second, func() bool {
				a, b := alice.peer(t, bob), bob.peer(t, alice)
				return a.Transport == "quic" && b.Transport == "quic"
			})
		})
	}
}

func readConfig(t *testing.T, d *daemon) *config.Config {
	t.Helper()
	c, err := config.Load(d.n.paths.ConfigFile)
	if err != nil {
		t.Fatal(err)
	}
	return c
}

func TestPairingInvite(t *testing.T) {
	alice := startDaemon(t, "alice", false, 0)
	bob := startDaemon(t, "bob", false, 0)
	mallory := startDaemon(t, "mallory", false, 0)
	aliceSub := alice.n.Events().Subscribe(64, peerLifecycleTypes...)
	defer aliceSub.Close()
	bobSub := bob.n.Events().Subscribe(64, peerLifecycleTypes...)
	defer bobSub.Close()

	var info pairing.Info
	if err := alice.c.Call(t.Context(), "v1.pair.start", PairStartParams{Mode: "invite"}, &info); err != nil {
		t.Fatal(err)
	}
	if info.URI == "" || info.Code != "" {
		t.Fatalf("%+v", info)
	}

	// A tampered secret fails with the auth error code and persists nothing.
	inv, _ := pairing.ParseInvite(info.URI)
	inv.Secret = "0000000000000000000000000Z"
	var rerr *control.Error
	if err := mallory.c.Call(t.Context(), "v1.pair.accept", PairAcceptParams{Code: inv.URI()}, nil); !errors.As(err, &rerr) || rerr.Code != control.CodeAuthFailed {
		t.Fatalf("tampered invite: %v", err)
	}
	if len(readConfig(t, alice).Peers) != 0 || len(readConfig(t, mallory).Peers) != 0 {
		t.Fatal("failed pairing persisted a peer")
	}

	var st peers.Status
	if err := bob.c.Call(t.Context(), "v1.pair.accept", PairAcceptParams{Code: info.URI}, &st); err != nil {
		t.Fatal(err)
	}
	if st.DeviceID != alice.id().String() || st.Name != "alice" {
		t.Fatalf("bob's new peer: %+v", st)
	}
	alice.waitEvent(t, events.PairSucceeded, nil)
	if p, ok := readConfig(t, alice).Peer(bob.id()); !ok || p.Name != "bob" || !p.HasDynamic() {
		t.Fatalf("alice persisted %+v %v", p, ok)
	}
	if _, ok := readConfig(t, bob).Peer(alice.id()); !ok {
		t.Fatal("bob did not persist alice")
	}
	// The pairing connection became the peer connection.
	eventually(t, "connected after pairing", 10*time.Second, func() bool {
		return alice.peer(t, bob).ConnectedAt != nil && bob.peer(t, alice).ConnectedAt != nil
	})
	// Already paired: refused before dialing.
	if err := bob.c.Call(t.Context(), "v1.pair.accept", PairAcceptParams{Code: info.URI}, nil); !errors.As(err, &rerr) || rerr.Code != control.CodeConflict {
		t.Fatalf("re-pairing: %v", err)
	}
	// Single use.
	if err := mallory.c.Call(t.Context(), "v1.pair.accept", PairAcceptParams{Code: info.URI}, nil); !errors.As(err, &rerr) || rerr.Code != control.CodeAuthFailed {
		t.Fatalf("reused invite: %v", err)
	}
	if err := mallory.c.Call(t.Context(), "v1.pair.accept", PairAcceptParams{Code: "not a code"}, nil); !errors.As(err, &rerr) || rerr.Code != control.CodeInvalidParams {
		t.Fatalf("garbage: %v", err)
	}
	// Exactly one peer.added each; the failed attempts yield nothing.
	for _, c := range []struct {
		sub   *events.Subscription
		other *daemon
		name  string
	}{{aliceSub, bob, "bob"}, {bobSub, alice, "alice"}} {
		want := events.PeerAddedData{DeviceID: c.other.id().String(), Name: c.name, Role: config.RoleRestricted, Source: events.ConfigSourcePairing}
		if got := queued(c.sub); len(got) != 1 || got[0].Data != want {
			t.Fatalf("peer events for %s: %+v", c.name, got)
		}
	}
}

func TestPairingLANCode(t *testing.T) {
	if !multicastAvailable() {
		t.Skip("no multicast-capable interface")
	}
	group := randomGroupPort()
	alice := startDaemon(t, "alice", true, group)
	bob := startDaemon(t, "bob", true, group)

	var info pairing.Info
	if err := alice.c.Call(t.Context(), "v1.pair.start", PairStartParams{Mode: "code", TTLSeconds: 120}, &info); err != nil {
		t.Fatal(err)
	}
	code, err := pairing.ParseCode(info.Code)
	if err != nil {
		t.Fatal(err)
	}
	wrong := pairing.Code{Room: code.Room, Secret: "ZZZZZZZZ"}
	var rerr *control.Error
	if err := bob.c.Call(t.Context(), "v1.pair.accept", PairAcceptParams{Code: wrong.String()}, nil); !errors.As(err, &rerr) || rerr.Code != control.CodeAuthFailed {
		t.Fatalf("wrong code: %v", err)
	}
	if len(readConfig(t, alice).Peers)+len(readConfig(t, bob).Peers) != 0 {
		t.Fatal("wrong code persisted a peer")
	}
	if err := bob.c.Call(t.Context(), "v1.pair.accept", PairAcceptParams{Code: info.Code, Name: "Alice's PC"}, nil); err != nil {
		t.Fatal(err)
	}
	if p, ok := readConfig(t, bob).Peer(alice.id()); !ok || p.Name != "Alice's PC" {
		t.Fatalf("bob persisted %+v", p)
	}
	alice.waitEvent(t, events.PairSucceeded, nil)
	if _, ok := readConfig(t, alice).Peer(bob.id()); !ok {
		t.Fatal("alice did not persist bob")
	}
	var open []pairing.Info
	alice.c.Call(t.Context(), "v1.pair.list", nil, &open)
	if len(open) != 0 {
		t.Fatalf("session still open: %+v", open)
	}
}

// TestPairingInviteViaRelay: the host is reachable only through its relay;
// the invite carries the relay URL and pairing runs over the relayed stream
// (channel binding included).
func TestPairingInviteViaRelay(t *testing.T) {
	rs := relaytest.New(t)
	alice := startDaemonWith(t, "alice", daemonOpts{mod: func(c *config.Config) { c.Relays = []string{rs.URL()} }})
	bob := startDaemon(t, "bob", false, 0)
	alice.waitEvent(t, events.RelayJoined, nil)
	var info pairing.Info
	if err := alice.c.Call(t.Context(), "v1.pair.start", PairStartParams{Mode: "invite"}, &info); err != nil {
		t.Fatal(err)
	}
	inv, _ := pairing.ParseInvite(info.URI)
	var relayOnly []string
	for _, a := range inv.Addresses {
		if len(a) > 8 && a[:8] == "relay://" {
			relayOnly = append(relayOnly, a)
		}
	}
	if len(relayOnly) != 1 {
		t.Fatalf("invite addresses %v", inv.Addresses)
	}
	inv.Addresses = relayOnly
	if err := bob.c.Call(t.Context(), "v1.pair.accept", PairAcceptParams{Code: inv.URI()}, nil); err != nil {
		t.Fatal(err)
	}
	if rs.Sessions.Load() == 0 {
		t.Fatal("pairing did not go through the relay")
	}
	eventually(t, "relayed peer connection", 10*time.Second, func() bool {
		return bob.peer(t, alice).State == peers.StateRelayed
	})
}

// TestSTUNServersApplyLive: nat.stunServers is applied without a restart,
// in both directions, and an unrelated edit leaves the external addresses as
// they are (that it does not re-query is checked by
// TestSTUNServersLiveRequeriesOnChange in pkg/nat).
func TestSTUNServersApplyLive(t *testing.T) {
	d := startDaemonWith(t, "alice", daemonOpts{loopback: true, mod: func(c *config.Config) {
		c.Listen.Addresses = []string{"quic://127.0.0.1:0"}
	}})
	if st := d.statusOf(t); len(st.ExternalAddresses) != 0 || len(st.NATMappings) != 0 {
		t.Fatalf("external addresses before STUN: %+v", st)
	}
	set := func(path, value string) {
		t.Helper()
		if err := d.c.Call(t.Context(), "v1.config.set", ConfigSetParams{Path: path, Value: []byte(value)}, nil); err != nil {
			t.Fatalf("config set %s: %v", path, err)
		}
	}
	natAddrs := func(ev events.Event) int { return len(ev.Data.(events.NATChangedData).ExternalAddresses) }

	set("nat.stunServers", `["`+stunServer(t)+`"]`)
	d.waitEvent(t, events.NATChanged, func(ev events.Event) bool { return natAddrs(ev) > 0 })
	st := d.statusOf(t)
	own := d.addr("quic")
	if !slices.Contains(st.ExternalAddresses, own) {
		t.Fatalf("external %v does not contain the listen address %s", st.ExternalAddresses, own)
	}
	if !slices.ContainsFunc(st.NATMappings, func(m events.NATMapping) bool { return m.Method == "stun" }) {
		t.Fatalf("no stun mapping: %+v", st.NATMappings)
	}

	set("device.name", `"x"`)
	d.waitEvent(t, events.ConfigChanged, nil)
	select {
	case ev := <-d.sub.C():
		if ev.Type == events.NATChanged {
			t.Fatalf("unrelated edit published nat.changed: %+v", ev.Data)
		}
	case <-time.After(500 * time.Millisecond):
	}

	set("nat.stunServers", `[]`)
	d.waitEvent(t, events.NATChanged, func(ev events.Event) bool { return natAddrs(ev) == 0 })
	if st := d.statusOf(t); len(st.ExternalAddresses) != 0 || len(st.NATMappings) != 0 {
		t.Fatalf("results survived an empty list: %+v", st)
	}
}
