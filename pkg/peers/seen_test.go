// Copyright (C) 2026 The lapis-p2p Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package peers

import (
	"bytes"
	"encoding/json"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/omgitsyasir/lapis-p2p/pkg/config"
	"github.com/omgitsyasir/lapis-p2p/pkg/events"
	"github.com/omgitsyasir/lapis-p2p/pkg/identity"
)

// presencePair returns a manager keeping presence in file, connected to
// nothing yet, and the peer it will dial.
func presencePair(t *testing.T, file string) (a, b *tnode) {
	t.Helper()
	a = newTNode(t, "alice", func(_ *tnode, o *Options) { o.SeenFile, o.SeenRefresh = file, 50*time.Millisecond })
	b = newTNode(t, "bob")
	b.trust(a)
	return a, b
}

func status(t *testing.T, m *Manager, id identity.DeviceID) Status {
	t.Helper()
	s, ok := m.Get(id)
	if !ok {
		t.Fatalf("no peer %s", id)
	}
	return s
}

func readSeen(t *testing.T, file string) (seenFile, error) {
	t.Helper()
	var f seenFile
	data, err := os.ReadFile(file)
	if err == nil {
		err = json.Unmarshal(data, &f)
	}
	return f, err
}

// waitSeenEvent returns the data of the next event of typ.
func waitSeenEvent(t *testing.T, n *tnode, typ events.Type) any {
	t.Helper()
	deadline := time.After(10 * time.Second)
	for {
		select {
		case e := <-n.sub.C():
			if e.Type == typ {
				return e.Data
			}
		case <-deadline:
			t.Fatalf("no %s", typ)
		}
	}
}

func TestPeerLastSeenConnectRefreshDisconnect(t *testing.T) {
	file := filepath.Join(t.TempDir(), "peers-seen.json")
	a, b := presencePair(t, file)
	bid := b.id.DeviceID()
	a.trust(b)
	if s := status(t, a.m, bid); s.LastSeenAt != nil || s.LastAddress != "" {
		t.Fatalf("never connected: %v %q", s.LastSeenAt, s.LastAddress)
	}
	a.m.SetPeers([]config.PeerConfig{{DeviceID: bid, Addresses: []string{b.addr("quic")}}})
	a.m.Wake(bid)
	waitFor(t, "connected", connected(a, b))
	// The file is written before peer.connected, not before the state shows.
	waitSeenEvent(t, a, events.PeerConnected)
	s := status(t, a.m, bid)
	if s.LastSeenAt == nil || s.LastSeenAt.Location() != time.UTC || s.LastAddress != s.RemoteAddress {
		t.Fatalf("connected: %+v", s)
	}
	first := *s.LastSeenAt
	// The periodic refresh updates memory before the file, so first may be newer
	// than what is on disk for a moment.
	waitFor(t, "file caught up", func() bool {
		f, err := readSeen(t, file)
		r := f.Peers[bid.String()]
		return err == nil && !r.LastSeenAt.Before(first) && r.LastAddress == s.LastAddress
	})
	waitFor(t, "refresh", func() bool { return status(t, a.m, bid).LastSeenAt.After(first) })

	// Stopped before it registered the connection, bob would not close it.
	waitFor(t, "bob connected", connected(b, a))
	b.stop()
	ev := waitSeenEvent(t, a, events.PeerDisconnected).(events.PeerDisconnectedData)
	last := status(t, a.m, bid).LastSeenAt
	if ev.LastSeenAt.IsZero() || last == nil || !ev.LastSeenAt.Equal(*last) || ev.LastSeenAt.Before(first) {
		t.Fatalf("event %v, status %v, connect %v", ev.LastSeenAt, last, first)
	}
	a.m.refreshSeen() // a disconnected peer is not refreshed
	if got := status(t, a.m, bid).LastSeenAt; !got.Equal(*last) {
		t.Fatalf("advanced while disconnected: %v -> %v", last, got)
	}
}

func TestPeerLastSeenPersistsAcrossRestart(t *testing.T) {
	file := filepath.Join(t.TempDir(), "peers-seen.json")
	a, b := presencePair(t, file)
	bid := b.id.DeviceID()
	a.trust(b, b.addr("quic"))
	waitFor(t, "connected", connected(a, b))
	a.stop()
	before := status(t, a.m, bid)
	after := status(t, New(Options{Self: a.id.DeviceID(), SeenFile: file, Peers: []config.PeerConfig{{DeviceID: bid}}}), bid)
	if before.LastSeenAt == nil || after.LastSeenAt == nil || !after.LastSeenAt.Equal(*before.LastSeenAt) ||
		after.LastAddress == "" || after.LastAddress != before.LastAddress {
		t.Fatalf("before %v %q, after %v %q", before.LastSeenAt, before.LastAddress, after.LastSeenAt, after.LastAddress)
	}
}

func TestPeerLastSeenPrunedOnRemoval(t *testing.T) {
	file := filepath.Join(t.TempDir(), "peers-seen.json")
	stranger, err := identity.Generate()
	if err != nil {
		t.Fatal(err)
	}
	seed, err := json.Marshal(seenFile{V: seenVersion, Peers: map[string]seenRecord{
		stranger.DeviceID().String(): {LastSeenAt: time.Now().UTC(), LastAddress: "127.0.0.1:1"},
	}})
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(file, seed, 0o600); err != nil {
		t.Fatal(err)
	}
	a, b := presencePair(t, file)
	bid := b.id.DeviceID()
	has := func(id identity.DeviceID) bool {
		f, err := readSeen(t, file)
		_, ok := f.Peers[id.String()]
		return err != nil || ok // a failed read is retried by waitFor
	}
	waitFor(t, "stranger pruned", func() bool { return !has(stranger.DeviceID()) })
	a.trust(b, b.addr("quic"))
	waitSeenEvent(t, a, events.PeerConnected) // the file is written before it
	if !has(bid) {
		t.Fatal("no record after connect")
	}
	a.m.SetPeers(nil)
	waitFor(t, "record removed", func() bool { return !has(bid) })
	a.trust(b)
	if s := status(t, a.m, bid); s.LastSeenAt != nil || s.LastAddress != "" {
		t.Fatalf("re-added: %v %q", s.LastSeenAt, s.LastAddress)
	}
}

func TestPeerLastSeenCorruptFile(t *testing.T) {
	file := filepath.Join(t.TempDir(), "peers-seen.json")
	if err := os.WriteFile(file, []byte("{not json"), 0o600); err != nil {
		t.Fatal(err)
	}
	a, b := presencePair(t, file)
	bid := b.id.DeviceID()
	a.trust(b)
	if s := status(t, a.m, bid); s.LastSeenAt != nil {
		t.Fatalf("presence from garbage: %v", s.LastSeenAt)
	}
	a.m.SetPeers([]config.PeerConfig{{DeviceID: bid, Addresses: []string{b.addr("quic")}}})
	a.m.Wake(bid)
	waitSeenEvent(t, a, events.PeerConnected) // the file is written before it
	f, err := readSeen(t, file)
	if _, ok := f.Peers[bid.String()]; err != nil || !ok || f.V != seenVersion {
		t.Fatalf("file %+v, %v", f, err)
	}
}

func TestPeerSeenSaveFailureWarnsOnce(t *testing.T) {
	blocker := filepath.Join(t.TempDir(), "blocker")
	var log bytes.Buffer
	m := New(Options{
		SeenFile: filepath.Join(blocker, "peers-seen.json"),
		Logger:   slog.New(slog.NewTextHandler(&log, &slog.HandlerOptions{Level: slog.LevelDebug})),
	})
	// save tries one write and returns the level it logged at, if any.
	save := func() string {
		t.Helper()
		log.Reset()
		m.mu.Lock()
		m.seenDirty = true
		m.mu.Unlock()
		m.saveSeen()
		_, rest, _ := strings.Cut(log.String(), "level=")
		level, _, _ := strings.Cut(rest, " ")
		return level
	}
	block := func() {
		t.Helper()
		if err := os.RemoveAll(blocker); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(blocker, nil, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	block() // a file where the directory should be
	for i, want := range []string{"WARN", "DEBUG", "DEBUG"} {
		if got := save(); got != want {
			t.Fatalf("failure %d logged %q, want %s", i, got, want)
		}
	}
	if err := os.Remove(blocker); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(blocker, 0o700); err != nil {
		t.Fatal(err)
	}
	if got := save(); got != "" {
		t.Fatalf("successful write logged %q", got)
	}
	block()
	if got := save(); got != "WARN" {
		t.Fatalf("failure after a success logged %q", got)
	}
}
