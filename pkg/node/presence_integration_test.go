// Copyright (C) 2026 The lapis-p2p Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package node

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/omgitsyasir/lapis-p2p/pkg/events"
)

func TestPresenceOverRPC(t *testing.T) {
	ap, _ := initProfile(t, "alice", nil)
	alice := startDaemonWith(t, "alice", daemonOpts{paths: ap})
	bob := startDaemon(t, "bob", false, 0)
	bob.addPeer(t, alice)
	// Subscribed before the add, so the add's config.changed is the only one.
	changes := alice.n.Events().Subscribe(64, string(events.ConfigChanged))
	defer changes.Close()
	alice.addPeer(t, bob, bob.addr("quic"))
	if got := queued(changes); len(got) != 1 {
		t.Fatalf("peers.add: %+v", got)
	}
	version := fileVersion(t, ap.ConfigFile)
	file, err := os.ReadFile(ap.ConfigFile)
	if err != nil {
		t.Fatal(err)
	}
	unchanged := func(label string) {
		t.Helper()
		now, err := os.ReadFile(ap.ConfigFile)
		if err != nil || !bytes.Equal(now, file) || getVersioned(t, alice.n).Version != version {
			t.Fatalf("%s: presence changed the config (%v)", label, err)
		}
		if got := queued(changes); len(got) != 0 {
			t.Fatalf("%s: events %+v", label, got)
		}
	}
	// list returns bob's entry as raw JSON.
	list := func(d *daemon) (lastSeenAt, lastAddress string) {
		t.Helper()
		var out []struct {
			DeviceID    string `json:"deviceId"`
			LastSeenAt  string `json:"lastSeenAt"`
			LastAddress string `json:"lastAddress"`
		}
		if err := d.c.Call(t.Context(), "v1.peers.list", nil, &out); err != nil {
			t.Fatal(err)
		}
		for _, s := range out {
			if s.DeviceID == bob.id().String() {
				return s.LastSeenAt, s.LastAddress
			}
		}
		t.Fatalf("bob not listed: %+v", out)
		return "", ""
	}
	parse := func(s string) time.Time {
		t.Helper()
		at, err := time.Parse(time.RFC3339Nano, s)
		if err != nil || !strings.HasSuffix(s, "Z") {
			t.Fatalf("lastSeenAt %q: %v", s, err)
		}
		return at
	}

	alice.waitEvent(t, events.PeerConnected, nil)
	seen, addr := list(alice)
	parse(seen)
	if addr != alice.peer(t, bob).RemoteAddress || addr == "" {
		t.Fatalf("lastAddress %q", addr)
	}
	unchanged("connected")

	connected(t, alice, bob) // else bob may not close the connection
	bob.stop()
	ev := alice.waitEvent(t, events.PeerDisconnected, nil)
	var data struct {
		LastSeenAt time.Time `json:"lastSeenAt"`
	}
	b, err := json.Marshal(ev.Data)
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(b, &data); err != nil || data.LastSeenAt.IsZero() {
		t.Fatalf("peer.disconnected %s: %v", b, err)
	}
	seen, _ = list(alice)
	if !parse(seen).Equal(data.LastSeenAt) {
		t.Fatalf("status %s, event %v", seen, data.LastSeenAt)
	}
	unchanged("disconnected")

	alice.stop()
	if _, err := os.Stat(filepath.Join(ap.StateDir, "peers-seen.json")); err != nil {
		t.Fatal(err)
	}
	alice = startDaemonWith(t, "alice", daemonOpts{paths: ap})
	if got, gotAddr := list(alice); got != seen || gotAddr != addr {
		t.Fatalf("after restart: %q %q, want %q %q", got, gotAddr, seen, addr)
	}

	schema, err := json.Marshal(RPCSchema()["x-methods"].(map[string]any)["v1.peers.list"])
	if err != nil {
		t.Fatal(err)
	}
	var method struct {
		Result struct {
			Items struct {
				Properties map[string]struct {
					Description string `json:"description"`
				} `json:"properties"`
			} `json:"items"`
		} `json:"result"`
	}
	if err := json.Unmarshal(schema, &method); err != nil {
		t.Fatal(err)
	}
	if d := method.Result.Items.Properties["lastSeenAt"].Description; !strings.Contains(d, "RFC 3339") {
		t.Fatalf("lastSeenAt description %q (%s)", d, schema)
	}
}

// A clean stop closes the connections before the sockets, so the other side
// learns of it from the close frame and not from the 45s idle timeout.
func TestCleanStopDisconnectsPeerPromptly(t *testing.T) {
	alice, bob := startDaemon(t, "alice", false, 0), startDaemon(t, "bob", false, 0)
	bob.addPeer(t, alice)
	alice.addPeer(t, bob, bob.addr("quic"))
	connected(t, alice, bob)
	bob.stop()
	eventually(t, "alice sees bob gone", 10*time.Second, func() bool {
		return !alice.peer(t, bob).State.Connected()
	})
}
