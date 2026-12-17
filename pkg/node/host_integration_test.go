// Copyright (C) 2026 The lapis-p2p Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package node

import (
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/omgitsyasir/lapis-p2p/pkg/config"
	"github.com/omgitsyasir/lapis-p2p/pkg/events"
	"github.com/omgitsyasir/lapis-p2p/pkg/peers"
	"github.com/omgitsyasir/lapis-p2p/pkg/transport"
)

// hostTrio starts a host and two peers that trust each other with
// "dynamic" addresses only and no LAN or global discovery: they can only
// find each other through the host (two peers behind NATs that each reach
// the host).
func hostTrio(t *testing.T, mod func(*config.Config)) (host, alice, bob *daemon) {
	t.Helper()
	host = startDaemonWith(t, "host", daemonOpts{mod: mod})
	alice = startDaemon(t, "alice", false, 0)
	bob = startDaemon(t, "bob", false, 0)
	host.addPeerNamed(t, alice, "alice")
	host.addPeerNamed(t, bob, "bob")
	alice.addPeerNamed(t, host, "host", host.addr("quic"))
	bob.addPeerNamed(t, host, "host", host.addr("quic"))
	alice.addPeerNamed(t, bob, "bob")
	bob.addPeerNamed(t, alice, "alice")
	connected(t, host, alice)
	connected(t, host, bob)
	return host, alice, bob
}

// TestPeerHostedDiscovery: alice and bob find each other's addresses through
// the host's discovery server (only once the host allows it) and connect
// directly, not through the host.
func TestPeerHostedDiscovery(t *testing.T) {
	host, alice, bob := hostTrio(t, func(c *config.Config) { c.DiscoveryServer.Enabled = true })

	// Restricted peers are offered nothing; with only alice allowed, bob
	// takes no part in discovery and stays hidden.
	host.setRole(t, alice, config.RoleFull)
	time.Sleep(2 * time.Second)
	if alice.peer(t, bob).ConnectedAt != nil {
		t.Fatal("alice reached bob before the host allowed bob to take part")
	}

	host.setRole(t, bob, config.RoleFull)
	// DiscoveredAddresses is a live view of the host lookup cache, filled by
	// two async control messages (the reply to alice's own lookup and the
	// host's punch). The connection can come up (bob dialled alice) before
	// either is handled, and an empty early reply stops alice asking again
	// for rendezvousRetry (15s); every alice.peer call re-asks once that
	// expires. So poll for the addresses too instead of reading them once.
	var st peers.Status
	eventually(t, "alice↔bob connected directly with discovered addresses", 45*time.Second, func() bool {
		st = alice.peer(t, bob)
		return st.ConnectedAt != nil && st.Transport != transport.SchemeRelay && len(st.DiscoveredAddresses) > 0
	})
	hasScheme := func(a string) bool { return strings.HasPrefix(a, "quic://") || strings.HasPrefix(a, "tcp://") }
	if st.State != peers.StateConnectedLAN || !slices.ContainsFunc(st.DiscoveredAddresses, hasScheme) {
		t.Fatalf("alice's view of bob: %+v", st)
	}
	if host.n.network().host.CircuitCount() != 0 {
		t.Fatal("discovery-only host relayed")
	}
}

// TestPeerHostedRelay: with only a relay server on the host, alice and bob
// connect through a circuit (end-to-end TLS; the host sees ciphertext), the
// circuit limit per peer is enforced, and peers without canRelay are refused.
func TestPeerHostedRelay(t *testing.T) {
	host, alice, bob := hostTrio(t, func(c *config.Config) {
		c.RelayServer.Enabled = true
		c.RelayServer.MaxCircuitsPerPeer = 1
	})
	// Only alice may relay: her circuits to (restricted) bob are refused.
	host.setRole(t, alice, config.RoleFull)
	host.waitEvent(t, events.HostDenied, func(ev events.Event) bool {
		d := ev.Data.(events.HostDeniedData)
		return d.Module == "relay" && d.DeviceID == alice.id().String() && d.Target == bob.id().String()
	})
	if alice.peer(t, bob).ConnectedAt != nil {
		t.Fatal("circuit to a peer without canRelay")
	}

	host.setRole(t, bob, config.RoleFull)
	eventually(t, "alice↔bob relayed through the host", 30*time.Second, func() bool {
		a, b := alice.peer(t, bob), bob.peer(t, alice)
		return a.State == peers.StateRelayed && b.State == peers.StateRelayed
	})
	host.waitEvent(t, events.CircuitOpened, nil)
	if st := alice.peer(t, bob); st.Transport != transport.SchemeRelay || !strings.HasPrefix(st.RemoteAddress, "circuit://") {
		t.Fatalf("alice's view of bob: %+v", st)
	}
	// Traffic flows end to end (a control-stream ping over the circuit).
	var ping PingResult
	if err := alice.c.Call(t.Context(), "v1.peers.ping", PeerParams{DeviceID: bob.id()}, &ping); err != nil {
		t.Fatalf("ping over circuit: %v", err)
	}

	// maxCircuitsPerPeer = 1: a second circuit involving alice is refused.
	if st, err := openCircuit(t.Context(), alice.n.Peers().Conn(host.id()), bob.id()); err == nil {
		st.Close()
		t.Fatal("second circuit accepted beyond maxCircuitsPerPeer")
	} else if !strings.Contains(err.Error(), "too many circuits") {
		t.Fatalf("second circuit: %v", err)
	}
	if n := host.n.network().host.CircuitCount(); n != 1 {
		t.Fatalf("host relays %d circuits, want 1", n)
	}

	// Taking canRelay away closes the circuit.
	host.c.Call(t.Context(), "v1.peer.set", PeerSetParams{Peer: "bob", Overrides: map[string]*bool{"canRelay": new(false)}}, nil)
	host.waitEvent(t, events.CircuitClosed, nil)
	eventually(t, "circuit gone", 15*time.Second, func() bool { return alice.peer(t, bob).ConnectedAt == nil })
}
