// Copyright (C) 2026 The lapis-p2p Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package node

import (
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/omgitsyasir/lapis-p2p/pkg/config"
	"github.com/omgitsyasir/lapis-p2p/pkg/control"
	"github.com/omgitsyasir/lapis-p2p/pkg/events"
	"github.com/omgitsyasir/lapis-p2p/pkg/identity"
	"github.com/omgitsyasir/lapis-p2p/pkg/transfer"
)

// copyTree copies a directory tree, keeping modification times, the way a
// device that received it with lapis-p2p holds it.
func copyTree(t *testing.T, src, dst string) {
	t.Helper()
	type dirTime struct {
		path string
		mod  time.Time
	}
	var dirs []dirTime
	err := filepath.WalkDir(src, func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		rel, _ := filepath.Rel(src, p)
		out := filepath.Join(dst, rel)
		fi, err := d.Info()
		if err != nil {
			return err
		}
		if d.IsDir() {
			dirs = append(dirs, dirTime{out, fi.ModTime()})
			return os.MkdirAll(out, 0o755)
		}
		b, err := os.ReadFile(p)
		if err != nil {
			return err
		}
		if err := os.WriteFile(out, b, 0o644); err != nil {
			return err
		}
		return os.Chtimes(out, fi.ModTime(), fi.ModTime())
	})
	if err != nil {
		t.Fatal(err)
	}
	for _, d := range dirs {
		os.Chtimes(d.path, d.mod, d.mod)
	}
}

// buildTree writes the test "build": a large multi-chunk file and a few
// small ones.
func buildTree(t *testing.T, root string, big int) {
	t.Helper()
	randomFile(t, filepath.Join(root, "game.pak"), big)
	randomFile(t, filepath.Join(root, "bin", "game.exe"), 300<<10)
	randomFile(t, filepath.Join(root, "bin", "readme.txt"), 1234)
}

// holder starts a daemon sharing dir as "build" with the given peers
// allowed (alice must already be running so her DeviceID is known).
func holder(t *testing.T, name, dir string, allow ...identity.DeviceID) *daemon {
	t.Helper()
	return startDaemonWith(t, name, daemonOpts{mod: func(c *config.Config) {
		c.Shares = []config.ShareConfig{{Name: "build", Path: dir, Allow: allow}}
	}})
}

// link makes a and b trust each other, a dialing b.
func link(t *testing.T, a, b *daemon, aName, bName string) {
	t.Helper()
	a.addPeerNamed(t, b, bName, b.addr("quic"))
	b.addPeerNamed(t, a, aName)
	eventually(t, aName+" connected to "+bName, 15*time.Second, func() bool {
		return strings.HasPrefix(string(a.peer(t, b).State), "connected")
	})
}

func (d *daemon) pull(t *testing.T, p TransferPullParams) transfer.Status {
	t.Helper()
	var st transfer.Status
	if err := d.c.Call(t.Context(), "v1.transfer.pull", p, &st); err != nil {
		t.Fatalf("pull: %v", err)
	}
	return st
}

func sameTree(t *testing.T, want, got string) {
	t.Helper()
	w, g := treeOf(t, want), treeOf(t, got)
	if len(w) != len(g) {
		t.Fatalf("trees differ: %d vs %d entries", len(w), len(g))
	}
	for k, v := range w {
		if g[k] != v {
			t.Fatalf("%s differs", k)
		}
	}
}

// TestTransferMultiSource: alice pulls a build from bob while carol holds
// an identical copy: chunks come from both (non-overlapping, so nothing is
// received twice), every file is verified, and both sources are reported.
func TestTransferMultiSource(t *testing.T) {
	const big = 24 << 20
	dest := t.TempDir()
	alice := startDaemonWith(t, "alice", daemonOpts{rate: 4 << 20})
	bobDir, carolDir := filepath.Join(t.TempDir(), "build"), filepath.Join(t.TempDir(), "build")
	buildTree(t, bobDir, big)
	copyTree(t, bobDir, carolDir)
	bob := holder(t, "bob", bobDir, alice.id())
	carol := holder(t, "carol", carolDir, alice.id())
	link(t, alice, bob, "alice", "bob")
	link(t, alice, carol, "alice", "carol")

	st := alice.pull(t, TransferPullParams{Peer: "bob", Share: "build", Directory: dest, Sources: []string{"carol"}})
	if len(st.Sources) != 1 || st.Sources[0].Peer != carol.id().String() {
		t.Fatalf("sources: %+v", st.Sources)
	}
	alice.waitEvent(t, events.TransferSource, func(ev events.Event) bool {
		d := ev.Data.(events.TransferSourceData)
		return d.ID == st.ID && d.DeviceID == carol.id().String() && d.State == transfer.SourceActive
	})
	done := alice.waitTransfer(t, st.ID, transfer.StateCompleted, 60*time.Second)
	bob.waitTransfer(t, st.ID, transfer.StateCompleted, 10*time.Second)
	sameTree(t, bobDir, filepath.Join(dest, "build"))

	fromCarol := done.Sources[0].Bytes
	fromBob := done.BytesReceived - fromCarol
	t.Logf("received %d bytes: %d from bob, %d from carol", done.BytesReceived, fromBob, fromCarol)
	if fromCarol < big/8 || fromBob < big/8 {
		t.Fatalf("chunks were not split between the sources: bob %d, carol %d", fromBob, fromCarol)
	}
	if done.BytesReceived != done.BytesTotal {
		t.Fatalf("overlapping chunk ranges: received %d for %d", done.BytesReceived, done.BytesTotal)
	}
	if done.Sources[0].State != transfer.SourceActive {
		t.Fatalf("source state: %+v", done.Sources[0])
	}
}

// TestTransferMultiSourceFailover: one source (the secondary, then the
// primary) shuts down in the middle of a multi-source transfer; the other
// takes over its unfinished chunks and the files arrive intact.
func TestTransferMultiSourceFailover(t *testing.T) {
	for _, drop := range []string{"carol", "bob"} {
		t.Run("drop "+drop, func(t *testing.T) {
			const big = 32 << 20
			dest := t.TempDir()
			alice := startDaemonWith(t, "alice", daemonOpts{rate: 3 << 20})
			bobDir, carolDir := filepath.Join(t.TempDir(), "build"), filepath.Join(t.TempDir(), "build")
			buildTree(t, bobDir, big)
			copyTree(t, bobDir, carolDir)
			bob := holder(t, "bob", bobDir, alice.id())
			carol := holder(t, "carol", carolDir, alice.id())
			link(t, alice, bob, "alice", "bob")
			link(t, alice, carol, "alice", "carol")

			st := alice.pull(t, TransferPullParams{Peer: "bob", Share: "build", Directory: dest, Sources: []string{"carol=build"}})
			eventually(t, "both sources delivering", 30*time.Second, func() bool {
				s := alice.transfer(t, st.ID)
				return len(s.Sources) == 1 && s.Sources[0].Bytes >= 2<<20 && s.BytesReceived-s.Sources[0].Bytes >= 2<<20
			})
			victim := map[string]*daemon{"bob": bob, "carol": carol}[drop]
			victim.stop()
			before := alice.transfer(t, st.ID)
			if before.BytesDone >= before.BytesTotal {
				t.Fatal("finished before the source was dropped")
			}
			done := alice.waitTransfer(t, st.ID, transfer.StateCompleted, 90*time.Second)
			sameTree(t, carolDir, filepath.Join(dest, "build"))
			t.Logf("dropped %s at %d MiB; received %d bytes for %d", drop, before.BytesDone>>20, done.BytesReceived, done.BytesTotal)
			if done.BytesReceived > done.BytesTotal+8*transfer.MaxChunk {
				t.Fatalf("failover re-fetched too much: %d for %d", done.BytesReceived, done.BytesTotal)
			}
			if drop == "carol" {
				if s := done.Sources[0]; s.State != transfer.SourceUnavailable {
					t.Fatalf("dropped source state: %+v", s)
				}
			}
			for _, f := range []string{"game.pak", "bin/game.exe"} {
				if _, err := os.Stat(filepath.Join(dest, "build", filepath.FromSlash(f)+transfer.TempSuffix)); !os.IsNotExist(err) {
					t.Fatalf("staging file left behind: %v", err)
				}
			}
		})
	}
}

// TestTransferSourcePermissions: sources are only used when they hold the
// identical manifest in a share the receiver may pull. A share that does
// not allow alice is refused like an unknown one, different content is a
// mismatch, an automatically probed peer with identical content is added,
// and unknown or malformed sources are parameter errors.
func TestTransferSourcePermissions(t *testing.T) {
	dest := t.TempDir()
	alice := startDaemonWith(t, "alice", daemonOpts{rate: 8 << 20})
	stranger, _ := identity.Generate()

	bobDir := filepath.Join(t.TempDir(), "build")
	buildTree(t, bobDir, 6<<20)
	carolDir, daveDir, erinDir := filepath.Join(t.TempDir(), "build"), filepath.Join(t.TempDir(), "build"), filepath.Join(t.TempDir(), "build")
	copyTree(t, bobDir, carolDir)
	copyTree(t, bobDir, daveDir)
	copyTree(t, bobDir, erinDir)
	// erin's copy differs in one byte of one file.
	f := filepath.Join(erinDir, "bin", "readme.txt")
	b, _ := os.ReadFile(f)
	fi, _ := os.Stat(f)
	b[0] ^= 1
	os.WriteFile(f, b, 0o644)
	os.Chtimes(f, fi.ModTime(), fi.ModTime())

	bob := holder(t, "bob", bobDir, alice.id())
	carol := holder(t, "carol", carolDir, alice.id())
	dave := holder(t, "dave", daveDir, stranger.DeviceID()) // does not allow alice
	erin := holder(t, "erin", erinDir, alice.id())
	link(t, alice, bob, "alice", "bob")
	link(t, alice, carol, "alice", "carol")
	link(t, alice, dave, "alice", "dave")
	link(t, alice, erin, "alice", "erin")

	for _, p := range []TransferPullParams{
		{Peer: "bob", Share: "build", Sources: []string{stranger.DeviceID().String()}},
		{Peer: "bob", Share: "build", Sources: []string{"carol=../etc"}},
		{Peer: "bob", Share: "build", Sources: []string{"nobody"}},
	} {
		if err := alice.c.Call(t.Context(), "v1.transfer.pull", p, nil); !isCode(err, control.CodeInvalidParams) {
			t.Errorf("pull %+v: %v", p.Sources, err)
		}
	}

	st := alice.pull(t, TransferPullParams{Peer: "bob", Share: "build", Directory: dest, Sources: []string{"dave", "erin"}, AutoSources: true})
	done := alice.waitTransfer(t, st.ID, transfer.StateCompleted, 60*time.Second)
	sameTree(t, bobDir, filepath.Join(dest, "build"))
	states := map[string]string{}
	for _, s := range done.Sources {
		states[s.Peer] = s.State
		if s.Peer == carol.id().String() && !s.Auto {
			t.Errorf("carol not marked as found automatically: %+v", s)
		}
	}
	want := map[string]string{
		carol.id().String(): transfer.SourceActive,
		dave.id().String():  transfer.SourceRefused,
		erin.id().String():  transfer.SourceMismatch,
	}
	for id, w := range want {
		if states[id] != w {
			t.Errorf("source %s: state %q, want %q (all: %+v)", id[:7], states[id], w, done.Sources)
		}
	}
	if len(done.Sources) != 3 {
		t.Errorf("sources: %+v", done.Sources)
	}
	for _, s := range done.Sources {
		if s.State != transfer.SourceActive && s.Bytes != 0 {
			t.Errorf("unusable source delivered data: %+v", s)
		}
		if s.Peer == dave.id().String() && !strings.Contains(s.Error, "share not available") {
			t.Errorf("refusal leaks more than 'share not available': %q", s.Error)
		}
	}

	// Adding sources afterwards: finished transfers conflict, unknown IDs
	// are parameter errors.
	if err := alice.c.Call(t.Context(), "v1.transfer.sources", TransferSourcesParams{ID: st.ID, Sources: []string{"carol"}}, nil); !isCode(err, control.CodeConflict) {
		t.Errorf("sources on a finished transfer: %v", err)
	}
	if err := alice.c.Call(t.Context(), "v1.transfer.sources", TransferSourcesParams{ID: "doesnotexist", AutoSources: true}, nil); !isCode(err, control.CodeInvalidParams) {
		t.Errorf("sources on an unknown transfer: %v", err)
	}

	// A pushed transfer needs an explicit share reference for its sources.
	src := filepath.Join(t.TempDir(), "x.bin")
	randomFile(t, src, 1000)
	out := bob.send(t, "alice", src)
	alice.waitTransfer(t, out.ID, transfer.StatePending, 10*time.Second)
	var added transfer.Status
	if err := alice.c.Call(t.Context(), "v1.transfer.sources", TransferSourcesParams{ID: out.ID, Sources: []string{"carol=build/bin"}}, &added); err != nil {
		t.Fatal(err)
	}
	if len(added.Sources) != 1 || added.Sources[0].Share != "build/bin" {
		t.Fatalf("added sources: %+v", added.Sources)
	}
}
