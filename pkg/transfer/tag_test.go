// Copyright (C) 2026 The lapis-p2p Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package transfer

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/omgitsyasir/lapis-p2p/pkg/config"
	"github.com/omgitsyasir/lapis-p2p/pkg/events"
)

// oldOffer is offerMsg as v0.1.0 had it.
type oldOffer struct {
	ID       string `json:"id"`
	Name     string `json:"name"`
	Files    int    `json:"files"`
	Bytes    int64  `json:"bytes"`
	Manifest Hash   `json:"manifest"`
	Share    string `json:"share,omitempty"`
}

func TestValidTagAndOfferWireCompat(t *testing.T) {
	for tag, want := range map[string]bool{
		"a": true, "game.save-1_x": true, "9": true, strings.Repeat("a", 64): true,
		"": false, "A": false, ".a": false, "-a": false, "_a": false, "a b": false, "a/b": false, `a\b`: false,
		"a\n": false, "é": false, strings.Repeat("a", 65): false,
	} {
		if got := config.ValidTransferTag(tag); got != want {
			t.Errorf("ValidTransferTag(%q) = %v", tag, got)
		}
	}

	old := oldOffer{ID: "abcdefgh", Name: "n", Files: 1, Bytes: 2, Manifest: HashOf([]byte("m")), Share: "s"}
	cur := offerMsg{ID: old.ID, Name: old.Name, Files: old.Files, Bytes: old.Bytes, Manifest: old.Manifest, Share: old.Share}
	oldB, err := json.Marshal(old)
	if err != nil {
		t.Fatal(err)
	}
	curB, err := json.Marshal(cur)
	if err != nil || string(curB) != string(oldB) {
		t.Fatalf("untagged offer = %s, v0.1.0 = %s (%v)", curB, oldB, err)
	}
	cur.Tag = "game"
	tagged, err := json.Marshal(cur)
	if err != nil {
		t.Fatal(err)
	}
	var got oldOffer
	if err := json.Unmarshal(tagged, &got); err != nil || got != old {
		t.Fatalf("v0.1.0 decoding a tagged offer = %+v, %v", got, err)
	}
	var fromOld offerMsg
	if err := json.Unmarshal(oldB, &fromOld); err != nil || fromOld.Tag != "" || fromOld.ID != old.ID {
		t.Fatalf("decoding a v0.1.0 offer = %+v, %v", fromOld, err)
	}
}

func TestEventDataCarriesTagAndDestination(t *testing.T) {
	bus := events.NewBus()
	sub := bus.Subscribe(4, string(events.TransferFailed))
	defer sub.Close()
	m, err := New(Options{Peers: noPeers{}, Bus: bus, StateDir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	for _, dir := range []string{"in", "out"} {
		r := &record{Status: Status{
			ID: "record0" + dir, Direction: dir, State: StatePending, Tag: "game", Share: "maps", Directory: "/dest",
		}}
		want := ""
		if dir == "in" {
			want = "/dest"
		}
		m.mu.Lock()
		m.recs[r.ID] = r
		d := r.data()
		m.finish(r, StateFailed, "boom")
		m.mu.Unlock()
		if d.Tag != "game" || d.Share != "maps" || d.Directory != want {
			t.Fatalf("%s data = %+v", dir, d)
		}
		f := (<-sub.C()).Data.(events.TransferFailedData) // published synchronously
		if f.Tag != "game" || f.Share != "maps" || f.Directory != want {
			t.Fatalf("%s failed event = %+v", dir, f)
		}
	}
	if n := m.Unfinished(); n != 0 {
		t.Fatalf("Unfinished() = %d", n)
	}
}
