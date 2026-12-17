// Copyright (C) 2026 The lapis-p2p Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package transfer

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/omgitsyasir/lapis-p2p/pkg/identity"
	"github.com/omgitsyasir/lapis-p2p/pkg/peers"
	"github.com/omgitsyasir/lapis-p2p/pkg/transport"
)

// noPeers is a Peers with no connections.
type noPeers struct{}

func (noPeers) Conn(identity.DeviceID) *transport.Conn { return nil }
func (noPeers) WaitConn(context.Context, identity.DeviceID) (*transport.Conn, error) {
	return nil, errors.New("not connected")
}
func (noPeers) IsTrusted(identity.DeviceID) bool           { return true }
func (noPeers) Conns() []*transport.Conn                   { return nil }
func (noPeers) HandleControl(string, peers.ControlHandler) {}

// seedRecord writes a record and its manifest file as a previous run would
// have left them.
func seedRecord(t *testing.T, m *Manager, s Status, notified bool) {
	t.Helper()
	b, err := json.Marshal(&record{Status: s, Notified: notified})
	if err != nil {
		t.Fatal(err)
	}
	for path, data := range map[string][]byte{m.recordPath(s.ID): b, m.manifestPath(s.ID): []byte("{}")} {
		if err := os.WriteFile(path, data, 0o600); err != nil {
			t.Fatal(err)
		}
	}
}

func ids(list []Status) []string {
	out := []string{}
	for _, s := range list {
		out = append(out, s.ID)
	}
	return out
}

func onDisk(m *Manager, id string) (record, manifest bool) {
	_, err1 := os.Stat(m.recordPath(id))
	_, err2 := os.Stat(m.manifestPath(id))
	return err1 == nil, err2 == nil
}

var allStates = []string{
	StateRequested, StateOffered, StatePending, StateActive, StateWaiting,
	StateCompleted, StateFailed, StateCancelled, StateRejected,
}

func TestSweepPrunesOnlyFinalRecords(t *testing.T) {
	dir := t.TempDir()
	seed := &Manager{opts: Options{StateDir: dir}} // only for the file names
	now := time.Now().UTC()
	var kept, gone []string
	unfinished := 0
	for _, state := range allStates {
		for age, at := range map[string]time.Time{"old": now.Add(-30 * 24 * time.Hour), "new": now} {
			for _, d := range []string{"in", "out"} {
				id := state + age + d + "0000"
				seedRecord(t, seed, Status{ID: id, Direction: d, State: state, CreatedAt: at, UpdatedAt: at}, false)
				if final(state) && age == "old" {
					gone = append(gone, id)
					continue
				}
				kept = append(kept, id)
				if !final(state) {
					unfinished++
				}
			}
		}
	}
	m, err := New(Options{Peers: noPeers{}, StateDir: dir, KeepFinished: func() time.Duration { return time.Hour }})
	if err != nil {
		t.Fatal(err)
	}
	got := ids(m.List())
	slices.Sort(got)
	slices.Sort(kept)
	if !slices.Equal(got, kept) {
		t.Fatalf("kept %v, want %v", got, kept)
	}
	for _, id := range gone {
		if r, man := onDisk(m, id); r || man {
			t.Errorf("%s still on disk (record %v, manifest %v)", id, r, man)
		}
	}
	for _, id := range kept {
		if r, _ := onDisk(m, id); !r {
			t.Errorf("%s record removed", id)
		}
	}
	if n := m.Unfinished(); n != unfinished {
		t.Fatalf("Unfinished() = %d, want %d", n, unfinished)
	}

	// A late writer holding a forgotten record must not bring it back.
	m.mu.Lock()
	m.persist(&record{Status: Status{ID: gone[0]}})
	m.mu.Unlock()
	if r, _ := onDisk(m, gone[0]); r {
		t.Fatal("a forgotten record was written again")
	}
}

func TestSweepMaxFinishedAndTicker(t *testing.T) {
	dir := t.TempDir()
	seed := &Manager{opts: Options{StateDir: dir}}
	now := time.Now().UTC()
	for i := range 6 {
		at := now.Add(time.Duration(i-10) * time.Minute)
		seedRecord(t, seed, Status{ID: fmt.Sprintf("final%03d", i), Direction: "out", State: StateFailed, CreatedAt: at, UpdatedAt: at}, false)
	}
	old := now.Add(-time.Hour)
	seedRecord(t, seed, Status{ID: "untold00", Direction: "in", State: StateCompleted, CreatedAt: old, UpdatedAt: old}, false)
	seedRecord(t, seed, Status{ID: "pending0", Direction: "in", State: StatePending, CreatedAt: now, UpdatedAt: old}, false)

	var keep atomic.Int64
	keep.Store(int64(24 * time.Hour))
	m, err := New(Options{
		Peers: noPeers{}, StateDir: dir, SweepInterval: 20 * time.Millisecond,
		KeepFinished: func() time.Duration { return time.Duration(keep.Load()) },
		MaxFinished:  func() int { return 2 },
	})
	if err != nil {
		t.Fatal(err)
	}
	if got, want := ids(m.List()), []string{"untold00", "final004", "final005", "pending0"}; !slices.Equal(got, want) {
		t.Fatalf("after the first sweep %v, want %v", got, want)
	}

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- m.Run(ctx) }()
	defer cancel()
	keep.Store(int64(time.Nanosecond))
	for deadline := time.Now().Add(10 * time.Second); len(m.List()) != 1; time.Sleep(5 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("finished transfers not swept: %v", ids(m.List()))
		}
	}
	if got := ids(m.List()); !slices.Equal(got, []string{"pending0"}) || m.Unfinished() != 1 {
		t.Fatalf("left %v, unfinished %d", got, m.Unfinished())
	}
	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("Run did not return")
	}
}

func TestQueryFilters(t *testing.T) {
	dir := t.TempDir()
	seed := &Manager{opts: Options{StateDir: dir}}
	now := time.Now().UTC().Add(-time.Hour)
	at := func(i int) time.Time { return now.Add(time.Duration(i) * time.Minute) }
	for _, s := range []Status{
		// "record0b" and "record0c" share a creation time: the ID orders them.
		{ID: "record0c", Direction: "in", Peer: "alice", State: StatePending, Tag: "game", CreatedAt: at(2), UpdatedAt: at(2)},
		{ID: "record0b", Direction: "out", Peer: "bob", State: StateOffered, CreatedAt: at(2), UpdatedAt: at(9)},
		{ID: "record0e", Direction: "in", Peer: "bob", State: StateFailed, Tag: "game", CreatedAt: at(4), UpdatedAt: at(4)},
		{ID: "record0a", Direction: "out", Peer: "alice", State: StateCompleted, Tag: "mod", CreatedAt: at(1), UpdatedAt: at(1)},
		{ID: "record0d", Direction: "in", Peer: "alice", State: StateCompleted, CreatedAt: at(3), UpdatedAt: at(3)},
	} {
		seedRecord(t, seed, s, true)
	}
	m, err := New(Options{Peers: noPeers{}, StateDir: dir})
	if err != nil {
		t.Fatal(err)
	}
	query := func(f Filter) []string {
		t.Helper()
		out, err := m.Query(f)
		if err != nil {
			t.Fatal(err)
		}
		return ids(out)
	}
	all := []string{"record0a", "record0b", "record0c", "record0d", "record0e"}
	if !slices.Equal(query(Filter{}), all) || !slices.Equal(ids(m.List()), all) {
		t.Fatalf("all = %v, list = %v", query(Filter{}), ids(m.List()))
	}
	for name, c := range map[string]struct {
		f    Filter
		want []string
	}{
		"peer":      {Filter{Peer: "bob"}, []string{"record0b", "record0e"}},
		"direction": {Filter{Direction: "out"}, []string{"record0a", "record0b"}},
		"tag":       {Filter{Tag: "game"}, []string{"record0c", "record0e"}},
		"states":    {Filter{States: []string{StatePending, StateFailed}}, []string{"record0c", "record0e"}},
		"since":     {Filter{Since: at(4)}, []string{"record0b", "record0e"}},
		"combined":  {Filter{Peer: "alice", Direction: "in", States: []string{StateCompleted}}, []string{"record0d"}},
		"none":      {Filter{Tag: "gam"}, []string{}},
	} {
		if got := query(c.f); !slices.Equal(got, c.want) {
			t.Errorf("%s: %v, want %v", name, got, c.want)
		}
	}

	for _, f := range []Filter{{Limit: 2}, {Limit: 1, Direction: "in"}} {
		var pages []string
		page := f
		for {
			got := query(page)
			if len(got) > f.Limit {
				t.Fatalf("page of %d with limit %d", len(got), f.Limit)
			}
			if len(got) == 0 {
				break
			}
			pages = append(pages, got...)
			page.Cursor = got[len(got)-1]
		}
		f.Limit = 0
		if !slices.Equal(pages, query(f)) {
			t.Errorf("pages %v, want %v", pages, query(f))
		}
	}
	// The cursor's own record need not match the filter.
	if got := query(Filter{Cursor: "record0b", Peer: "alice"}); !slices.Equal(got, []string{"record0c", "record0d"}) {
		t.Errorf("after record0b: %v", got)
	}
	if _, err := m.Query(Filter{Cursor: "nosuchid"}); !errors.Is(err, ErrInvalid) {
		t.Fatalf("unknown cursor: %v", err)
	}
}
