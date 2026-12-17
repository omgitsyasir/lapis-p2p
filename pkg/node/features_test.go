// Copyright (C) 2026 The lapis-p2p Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package node

import (
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/omgitsyasir/lapis-p2p/pkg/capabilities"
	"github.com/omgitsyasir/lapis-p2p/pkg/control"
	"github.com/omgitsyasir/lapis-p2p/pkg/events"
	"github.com/omgitsyasir/lapis-p2p/pkg/identity"
	"github.com/omgitsyasir/lapis-p2p/pkg/transport"
)

func TestPeerFeatures(t *testing.T) {
	both := []string{"app.messages", "transfer", "transfer.multisource", "transfer.tag"}
	alice := startDaemonWith(t, "alice", daemonOpts{loopback: true})
	bob := startDaemonWith(t, "bob", daemonOpts{loopback: true, dropFeatures: []string{"transfer.multisource"}})
	carol := startDaemonWith(t, "carol", daemonOpts{loopback: true, dropFeatures: both})
	alice.addPeer(t, bob, bob.addr("quic"))
	alice.addPeer(t, carol, carol.addr("quic"))
	bob.addPeer(t, alice)
	carol.addPeer(t, alice)

	connected := func(d, other *daemon) bool { return d.peer(t, other).State.Connected() }
	eventually(t, "alice connected to bob and carol", 15*time.Second, func() bool {
		return connected(alice, bob) && connected(alice, carol)
	})
	eventually(t, "bob and carol connected to alice", 15*time.Second, func() bool {
		return connected(bob, alice) && connected(carol, alice)
	})

	if got := alice.peer(t, bob).Features; !slices.Equal(got, []string{"app.messages", "transfer", "transfer.tag"}) {
		t.Fatalf("alice sees bob features %v", got)
	}
	if got := alice.peer(t, carol).Features; len(got) != 0 {
		t.Fatalf("alice sees carol features %v", got)
	}
	if got := bob.peer(t, alice).Features; !slices.Equal(got, both) {
		t.Fatalf("bob sees alice features %v", got)
	}
	if got := carol.peer(t, alice).Features; !slices.Equal(got, both) {
		t.Fatalf("carol sees alice features %v", got)
	}

	// Raw JSON: omitempty means carol has no features key at all.
	var raw []map[string]any
	if err := alice.c.Call(t.Context(), "v1.peers.list", nil, &raw); err != nil {
		t.Fatal(err)
	}
	for _, m := range raw {
		_, has := m["features"]
		switch m["deviceId"] {
		case carol.id().String():
			if has {
				t.Fatalf("carol status has a features key: %v", m)
			}
		case bob.id().String():
			if !has {
				t.Fatalf("bob status has no features key: %v", m)
			}
		}
	}

	// Alice's events for bob and carol arrive in either order; collect both.
	seen := map[string][]string{}
	for len(seen) < 2 {
		ev := alice.waitEvent(t, events.PeerConnected, func(e events.Event) bool {
			id := e.Data.(events.PeerConnectedData).DeviceID
			_, dup := seen[id]
			return !dup && (id == bob.id().String() || id == carol.id().String())
		})
		d := ev.Data.(events.PeerConnectedData)
		seen[d.DeviceID] = d.Features
	}
	if got := seen[bob.id().String()]; !slices.Equal(got, []string{"app.messages", "transfer", "transfer.tag"}) {
		t.Fatalf("peer.connected bob features %v", got)
	}
	if got := seen[carol.id().String()]; len(got) != 0 {
		t.Fatalf("peer.connected carol features %v", got)
	}
	ev := bob.waitEvent(t, events.PeerConnected, nil)
	if got := ev.Data.(events.PeerConnectedData).Features; !slices.Equal(got, both) {
		t.Fatalf("peer.connected alice (bob's view) features %v", got)
	}

	m := alice.n.Peers()
	for _, c := range []struct {
		id                 identity.DeviceID
		feat               string
		connected, hasFeat bool
	}{
		{bob.id(), "transfer", true, true},
		{bob.id(), "transfer.multisource", true, false},
		{carol.id(), "transfer", true, false},
		{mustTestID(t), "transfer", false, false},
	} {
		if conn, has := m.HasFeature(c.id, c.feat); conn != c.connected || has != c.hasFeat {
			t.Fatalf("HasFeature(%s, %s) = %v, %v", c.id.Short(), c.feat, conn, has)
		}
	}

	start := time.Now()
	err := alice.n.requirePeerFeature(carol.id(), "transfer")
	var re *control.Error
	if !errors.As(err, &re) || re.Code != control.CodeUnavailable || re.Message != "peer does not support transfer" || re.Reason() != control.ReasonPeerUnsupported {
		t.Fatalf("requirePeerFeature(carol) = %v", err)
	}
	if feat, _ := re.Detail("feature"); feat != "transfer" {
		t.Fatalf("data.feature = %v", feat)
	}
	if time.Since(start) >= time.Second {
		t.Fatal("requirePeerFeature was not immediate")
	}
	if err := alice.n.requirePeerFeature(bob.id(), "transfer"); err != nil {
		t.Fatalf("requirePeerFeature(bob) = %v", err)
	}

	bob.stop()
	eventually(t, "bob disconnected", 15*time.Second, func() bool { return !connected(alice, bob) })
	if conn, has := m.HasFeature(bob.id(), "transfer"); conn || has {
		t.Fatalf("HasFeature after stop = %v, %v", conn, has)
	}
	err = alice.n.requirePeerFeature(bob.id(), "transfer")
	if !errors.As(err, &re) || re.Code != control.CodeUnavailable || re.Message != "peer is not connected" || re.Reason() != control.ReasonPeerNotConnected {
		t.Fatalf("requirePeerFeature(stopped bob) = %v", err)
	}
}

func mustTestID(t *testing.T) identity.DeviceID {
	t.Helper()
	id, err := identity.Generate()
	if err != nil {
		t.Fatal(err)
	}
	return id.DeviceID()
}

func TestWireFeaturesAreCapabilities(t *testing.T) {
	known := map[string]bool{}
	for _, f := range capabilities.Get().Features {
		known[f.Name] = true
	}
	var names []string
	for _, f := range wireFeatures {
		if !known[f.name] {
			t.Errorf("wire feature %q is not a capabilities feature", f.name)
		}
		names = append(names, f.name)
	}
	if !slices.Equal(transport.CleanFeatures(names), names) {
		t.Errorf("registry names are not valid, sorted and unique: %v", names)
	}
	if !slices.Contains(names, "transfer") {
		t.Error("registry lacks transfer")
	}
	n := &Node{}
	if got := n.localFeatures(); !slices.Equal(got, names) {
		t.Errorf("localFeatures = %v, want %v", got, names)
	}
	n.testDropFeatures = []string{"transfer.multisource"}
	want := slices.DeleteFunc(slices.Clone(names), func(s string) bool { return s == "transfer.multisource" })
	if got := n.localFeatures(); !slices.Equal(got, want) {
		t.Errorf("with drop: %v, want %v", got, want)
	}
}
