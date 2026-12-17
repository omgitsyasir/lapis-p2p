// Copyright (C) 2026 The lapis-p2p Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package node

import (
	"context"
	"encoding/json"
	"slices"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/omgitsyasir/lapis-p2p/pkg/config"
	"github.com/omgitsyasir/lapis-p2p/pkg/events"
	"github.com/omgitsyasir/lapis-p2p/pkg/identity"
)

var peerLifecycleTypes = []string{string(events.PeerAdded), string(events.PeerRemoved), string(events.PeerUpdated)}

// queued returns the events buffered on sub without waiting.
func queued(sub *events.Subscription) []events.Event {
	var out []events.Event
	for len(sub.C()) > 0 {
		out = append(out, <-sub.C())
	}
	return out
}

func newDeviceID(t *testing.T) identity.DeviceID {
	t.Helper()
	k, err := identity.Generate()
	if err != nil {
		t.Fatal(err)
	}
	return k.DeviceID()
}

func TestPeerEventsEveryEditPath(t *testing.T) {
	p := testPaths(t)
	initTestProfile(t, p, "a", false, 0)
	n, done := startNode(t, p)
	defer stopNode(t, n, done)
	sub := n.Events().Subscribe(1024, append([]string{string(events.ConfigChanged)}, peerLifecycleTypes...)...)
	defer sub.Close()
	ctx := t.Context()
	call := func(method string, params any) func() error {
		return func() error { return n.Call(ctx, method, params, nil) }
	}
	id, id2, id3 := newDeviceID(t), newDeviceID(t), newDeviceID(t)
	peer := func(id identity.DeviceID) config.PeerConfig {
		return config.PeerConfig{DeviceID: id, Addresses: []string{"dynamic"}}
	}

	// step runs one edit that must yield config.changed and one peer event.
	step := func(label string, edit func() error, typ events.Type, source string) any {
		t.Helper()
		if err := edit(); err != nil {
			t.Fatalf("%s: %v", label, err)
		}
		got := queued(sub)
		if len(got) != 2 || got[0].Type != events.ConfigChanged || got[1].Type != typ {
			t.Fatalf("%s: events %+v", label, got)
		}
		c := got[0].Data.(events.ConfigChangedData)
		if c.Source != source || c.Version != fileVersion(t, p.ConfigFile) {
			t.Fatalf("%s: config.changed %+v", label, c)
		}
		return got[1].Data
	}
	added := func(label string, edit func() error, id identity.DeviceID, name, source string) {
		t.Helper()
		want := events.PeerAddedData{DeviceID: id.String(), Name: name, Role: config.RoleRestricted, Source: source}
		if d := step(label, edit, events.PeerAdded, source); d != want {
			t.Fatalf("%s: %+v", label, d)
		}
	}
	removed := func(label string, edit func() error, id identity.DeviceID, name, source string) {
		t.Helper()
		want := events.PeerRemovedData{DeviceID: id.String(), Name: name, Source: source}
		if d := step(label, edit, events.PeerRemoved, source); d != want {
			t.Fatalf("%s: %+v", label, d)
		}
	}
	updated := func(label string, edit func() error, name, role, changed string) {
		t.Helper()
		d := step(label, edit, events.PeerUpdated, "rpc").(events.PeerUpdatedData)
		if d.DeviceID != id.String() || d.Name != name || d.Role != role || !slices.Equal(d.Changed, []string{changed}) {
			t.Fatalf("%s: %+v", label, d)
		}
	}

	added("peers.add", call("v1.peers.add", PeerAddParams{DeviceID: id, Name: "one"}), id, "one", "rpc")
	updated("peer.set", call("v1.peer.set", PeerSetParams{Peer: id.String(), Name: new("two")}), "two", "restricted", "name")
	updated("peer.role", call("v1.peer.role", PeerRoleParams{Peer: id.String(), Role: config.RoleFull}), "two", "full", "role")
	updated("config.set", call("v1.config.set", ConfigSetParams{Path: "peers.0.name", Value: json.RawMessage(`"three"`)}), "three", "full", "name")
	cfg := n.Config()
	cfg.Peers[0].Name = "four"
	updated("config.replace", call("v1.config.replace", ConfigReplaceParams{Config: cfg}), "four", "full", "name")
	removed("config.unset", call("v1.config.unset", ConfigUnsetParams{Path: "peers.0"}), id, "four", "rpc")
	added("EditConfig", func() error {
		_, err := n.EditConfig(ctx, func(c *config.Config) error {
			c.Peers = append(c.Peers, peer(id2))
			return nil
		})
		return err
	}, id2, "", "rpc")
	removed("SetConfig", func() error {
		c := n.Config()
		c.Peers = []config.PeerConfig{}
		return n.SetConfig(c, "test")
	}, id2, "", "test")
	paired := peer(id3)
	paired.Name = "paired"
	added("addPairedPeer", func() error { return n.addPairedPeer(paired) }, id3, "paired", "pairing")

	// Edits that leave the peer as it was publish config.changed only.
	for label, edit := range map[string]func() error{
		"non-peer edit": call("v1.config.set", ConfigSetParams{Path: "/extensions/com.example", Value: json.RawMessage(`{}`)}),
		"same role":     call("v1.peer.role", PeerRoleParams{Peer: id3.String(), Role: config.RoleRestricted}),
		"paired again":  func() error { return n.addPairedPeer(paired) },
	} {
		if err := edit(); err != nil {
			t.Fatalf("%s: %v", label, err)
		}
		if got := queued(sub); len(got) != 1 || got[0].Type != events.ConfigChanged {
			t.Fatalf("%s: events %+v", label, got)
		}
	}
	// Failed edits publish nothing.
	for label, edit := range map[string]func() error{
		"duplicate add": call("v1.peers.add", PeerAddParams{DeviceID: id3}),
		"invalid set":   call("v1.config.set", ConfigSetParams{Path: "peers.0.role", Value: json.RawMessage(`"boss"`)}),
		"stale version": call("v1.peers.remove", PeerRemoveParams{DeviceID: id3, ConfigCAS: ConfigCAS{IfVersion: "stale"}}),
	} {
		if err := edit(); err == nil {
			t.Fatalf("%s succeeded", label)
		}
		if got := queued(sub); len(got) != 0 {
			t.Fatalf("%s: events %+v", label, got)
		}
	}
	removed("peers.remove", call("v1.peers.remove", PeerRemoveParams{DeviceID: id3}), id3, "paired", "rpc")
}

func TestPeerEventsCommitOrder(t *testing.T) {
	p := testPaths(t)
	initTestProfile(t, p, "a", false, 0)
	n, done := startNode(t, p)
	defer stopNode(t, n, done)
	sub := n.Events().Subscribe(1024, append([]string{string(events.ConfigChanged)}, peerLifecycleTypes...)...)
	defer sub.Close()

	id := newDeviceID(t)
	var ok atomic.Int64
	var wg sync.WaitGroup
	for range 4 {
		wg.Go(func() {
			for range 10 {
				// "exists" and "not found" are expected; only successes count.
				if n.Call(context.Background(), "v1.peers.add", PeerAddParams{DeviceID: id}, nil) == nil {
					ok.Add(1)
				}
				if n.Call(context.Background(), "v1.peers.remove", PeerRemoveParams{DeviceID: id}, nil) == nil {
					ok.Add(1)
				}
			}
		})
	}
	wg.Wait()

	got := queued(sub)
	if ok.Load() == 0 || len(got) != 2*int(ok.Load()) {
		t.Fatalf("%d events for %d successful edits", len(got), ok.Load())
	}
	present := false
	for i := 0; i < len(got); i += 2 {
		want := events.PeerAdded
		if present {
			want = events.PeerRemoved
		}
		if got[i].Type != events.ConfigChanged || got[i+1].Type != want {
			t.Fatalf("event %d: %s, %s; want config.changed, %s", i, got[i].Type, got[i+1].Type, want)
		}
		present = !present
	}
	if _, final := n.Config().Peer(id); final != present {
		t.Fatalf("last event says present=%v, config says %v", present, final)
	}
}

func TestPeerEventsNotAtStart(t *testing.T) {
	add := func(id identity.DeviceID) func(*config.Config) {
		return func(c *config.Config) {
			c.Peers = append(c.Peers, config.PeerConfig{DeviceID: id, Addresses: []string{"dynamic"}})
		}
	}
	paths, _ := initProfile(t, "a", add(newDeviceID(t)))
	check := func() {
		t.Helper()
		// startDaemonWith subscribes before Run and returns after daemon.started.
		d := startDaemonWith(t, "a", daemonOpts{paths: paths})
		for _, ev := range queued(d.sub) {
			if slices.Contains(peerLifecycleTypes, string(ev.Type)) {
				t.Fatalf("%s at start: %+v", ev.Type, ev.Data)
			}
		}
		d.stop()
	}
	check()
	cfg, err := config.Load(paths.ConfigFile)
	if err != nil {
		t.Fatal(err)
	}
	add(newDeviceID(t))(cfg)
	if err := config.Save(paths.ConfigFile, cfg); err != nil {
		t.Fatal(err)
	}
	check()
}
