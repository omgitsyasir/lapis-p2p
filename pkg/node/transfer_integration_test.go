// Copyright (C) 2026 The lapis-p2p Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package node

import (
	"bytes"
	"crypto/rand"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/omgitsyasir/lapis-p2p/pkg/config"
	"github.com/omgitsyasir/lapis-p2p/pkg/control"
	"github.com/omgitsyasir/lapis-p2p/pkg/events"
	"github.com/omgitsyasir/lapis-p2p/pkg/identity"
	"github.com/omgitsyasir/lapis-p2p/pkg/transfer"
)

func randomFile(t *testing.T, path string, n int) []byte {
	t.Helper()
	b := make([]byte, n)
	rand.Read(b)
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, b, 0o644); err != nil {
		t.Fatal(err)
	}
	return b
}

func (d *daemon) transfer(t *testing.T, id string) transfer.Status {
	t.Helper()
	var l []transfer.Status
	if err := d.c.Call(t.Context(), "v1.transfer.list", nil, &l); err != nil {
		t.Fatal(err)
	}
	for _, s := range l {
		if s.ID == id {
			return s
		}
	}
	return transfer.Status{}
}

func (d *daemon) waitTransfer(t *testing.T, id, state string, timeout time.Duration) transfer.Status {
	t.Helper()
	var st transfer.Status
	eventually(t, "transfer "+id+" "+state, timeout, func() bool {
		st = d.transfer(t, id)
		if st.State == transfer.StateFailed && state != transfer.StateFailed {
			t.Fatalf("transfer failed: %s", st.Error)
		}
		return st.State == state
	})
	return st
}

func (d *daemon) send(t *testing.T, peer, path string) transfer.Status {
	t.Helper()
	var st transfer.Status
	if err := d.c.Call(t.Context(), "v1.transfer.send", TransferSendParams{Peer: peer, Path: path}, &st); err != nil {
		t.Fatalf("send: %v", err)
	}
	return st
}

// treeOf maps every file below root (slash paths) to its content, and
// lists directories with a trailing slash.
func treeOf(t *testing.T, root string) map[string]string {
	t.Helper()
	out := map[string]string{}
	filepath.WalkDir(root, func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			t.Fatal(err)
		}
		rel, _ := filepath.Rel(root, p)
		rel = filepath.ToSlash(rel)
		if d.IsDir() {
			out[rel+"/"] = ""
			return nil
		}
		b, _ := os.ReadFile(p)
		out[rel] = string(b)
		return nil
	})
	return out
}

func pairTransfers(t *testing.T, aliceOpts, bobOpts daemonOpts, bobAutoAccept bool) (*daemon, *daemon) {
	t.Helper()
	alice := startDaemonWith(t, "alice", aliceOpts)
	bob := startDaemonWith(t, "bob", bobOpts)
	alice.addPeerNamed(t, bob, "bob", bob.addr("quic"))
	if err := bob.c.Call(t.Context(), "v1.peers.add", PeerAddParams{DeviceID: alice.id(), Name: "alice", AutoAccept: bobAutoAccept}, nil); err != nil {
		t.Fatal(err)
	}
	return alice, bob
}

// TestTransferDirectory: a directory tree (nested files, an empty
// directory, a multi-chunk file) needs bob's approval, lands intact with no
// staging files left, and both sides report completion. A second offer is
// rejected. Pulling from a share works only for allowed shares.
func TestTransferDirectory(t *testing.T) {
	src := t.TempDir()
	root := filepath.Join(src, "My Game")
	randomFile(t, filepath.Join(root, "saves", "slot1.sav"), 3<<20+12345)
	randomFile(t, filepath.Join(root, "saves", "slot2.sav"), 1000)
	randomFile(t, filepath.Join(root, "config.ini"), 0)
	os.MkdirAll(filepath.Join(root, "screenshots"), 0o755)

	shareDir := t.TempDir()
	randomFile(t, filepath.Join(shareDir, "maps", "arena.map"), 200<<10)
	alice, bob := pairTransfers(t, daemonOpts{mod: func(c *config.Config) {
		c.Shares = []config.ShareConfig{{Name: "content", Path: shareDir, AllowAllTrusted: true}, {Name: "secret", Path: src}}
	}}, daemonOpts{}, false)

	st := alice.send(t, "bob", root)
	if st.Direction != "out" || st.Files != 3 || st.Name != "My Game" || st.State != transfer.StateOffered {
		t.Fatalf("send: %+v", st)
	}
	ev := bob.waitEvent(t, events.TransferOffered, nil).Data.(events.TransferOfferedData)
	if ev.ID != st.ID || ev.AutoAccept || ev.Files != 3 || ev.Bytes != st.BytesTotal {
		t.Fatalf("offer: %+v", ev)
	}
	if s := bob.transfer(t, st.ID); s.State != transfer.StatePending {
		t.Fatalf("not waiting for approval: %+v", s)
	}
	dest := t.TempDir()
	var ap transfer.Status
	if err := bob.c.Call(t.Context(), "v1.transfer.approve", TransferApproveParams{ID: st.ID, Directory: dest}, &ap); err != nil {
		t.Fatal(err)
	}
	if err := bob.c.Call(t.Context(), "v1.transfer.approve", TransferApproveParams{ID: st.ID}, nil); !isCode(err, control.CodeConflict) {
		t.Fatalf("second approve: %v", err)
	}
	done := bob.waitTransfer(t, st.ID, transfer.StateCompleted, 30*time.Second)
	alice.waitTransfer(t, st.ID, transfer.StateCompleted, 10*time.Second)
	if done.BytesDone != st.BytesTotal || done.BytesReceived != st.BytesTotal {
		t.Fatalf("counters: %+v", done)
	}
	want, got := treeOf(t, src), treeOf(t, dest)
	delete(want, "./")
	delete(got, "./")
	if len(want) != len(got) {
		t.Fatalf("trees differ:\nwant %v\ngot  %v", slices.Sorted(keys(want)), slices.Sorted(keys(got)))
	}
	for k, v := range want {
		if got[k] != v {
			t.Fatalf("%s differs", k)
		}
	}

	// Rejecting: the sender learns about it.
	st2 := alice.send(t, bob.id().String(), filepath.Join(root, "saves", "slot2.sav"))
	bob.waitTransfer(t, st2.ID, transfer.StatePending, 10*time.Second)
	if err := bob.c.Call(t.Context(), "v1.transfer.reject", TransferIDParams{ID: st2.ID}, nil); err != nil {
		t.Fatal(err)
	}
	alice.waitTransfer(t, st2.ID, transfer.StateRejected, 10*time.Second)

	// Pull from an allowed share (accepted automatically) and from one bob
	// may not use (refused like an unknown one).
	pullDest := t.TempDir()
	var pl transfer.Status
	if err := bob.c.Call(t.Context(), "v1.transfer.pull", TransferPullParams{Peer: "alice", Share: "content/maps", Directory: pullDest}, &pl); err != nil {
		t.Fatal(err)
	}
	bob.waitTransfer(t, pl.ID, transfer.StateCompleted, 20*time.Second)
	a, _ := os.ReadFile(filepath.Join(shareDir, "maps", "arena.map"))
	b, _ := os.ReadFile(filepath.Join(pullDest, "maps", "arena.map"))
	if len(a) == 0 || !bytes.Equal(a, b) {
		t.Fatal("pulled file differs")
	}
	for _, ref := range []string{"secret", "nope", "content/../x"} {
		var s transfer.Status
		err := bob.c.Call(t.Context(), "v1.transfer.pull", TransferPullParams{Peer: "alice", Share: ref}, &s)
		if ref == "content/../x" {
			if err == nil {
				t.Fatal("escaping pull accepted")
			}
			continue
		}
		if err != nil {
			t.Fatal(err)
		}
		f := bob.waitTransfer(t, s.ID, transfer.StateRejected, 10*time.Second)
		if !strings.Contains(f.Error, "share not available") {
			t.Fatalf("pull %s: %+v", ref, f)
		}
	}
}

func keys(m map[string]string) func(func(string) bool) {
	return func(yield func(string) bool) {
		for k := range m {
			if !yield(k) {
				return
			}
		}
	}
}

// TestTransferResumeAndDelta: bob (autoAccept for alice, receive rate
// limited) loses the connection in the middle of a 16 MiB transfer; it
// resumes on reconnect without re-fetching verified chunks. Then one byte of
// the file changes and it is sent again: only the changed chunk(s) travel,
// the rest is reused from bob's copy.
func TestTransferResumeAndDelta(t *testing.T) {
	const size = 16 << 20
	src := filepath.Join(t.TempDir(), "world.dat")
	data := randomFile(t, src, size)
	dest := t.TempDir()
	alice, bob := pairTransfers(t, daemonOpts{}, daemonOpts{rate: 6 << 20, mod: func(c *config.Config) {
		c.Transfer.Directory = dest
	}}, true)

	st := alice.send(t, "bob", src)
	ev := bob.waitEvent(t, events.TransferOffered, nil).Data.(events.TransferOfferedData)
	if !ev.AutoAccept {
		t.Fatalf("not auto-accepted: %+v", ev)
	}
	eventually(t, "a third received", 30*time.Second, func() bool {
		return bob.transfer(t, st.ID).BytesDone >= size/3
	})
	c := bob.n.Peers().Conn(alice.id())
	c.Close("test: link dropped")
	before := bob.transfer(t, st.ID)
	if before.BytesDone >= size {
		t.Fatal("finished before the link was dropped")
	}
	if _, err := os.Stat(filepath.Join(dest, "world.dat"+transfer.TempSuffix)); err != nil {
		t.Fatalf("no staging file while interrupted: %v", err)
	}
	done := bob.waitTransfer(t, st.ID, transfer.StateCompleted, 60*time.Second)
	t.Logf("interrupted at %d MiB; received %d bytes in total for %d (%.1f%% extra)", before.BytesDone>>20, done.BytesReceived, size,
		100*float64(done.BytesReceived-size)/size)
	if done.BytesReceived > size+transfer.MaxChunk {
		t.Fatalf("resume re-fetched verified chunks: received %d for %d", done.BytesReceived, size)
	}
	if bob.n.Peers().Conn(alice.id()) == c {
		t.Fatal("the connection was not replaced")
	}
	got, _ := os.ReadFile(filepath.Join(dest, "world.dat"))
	if !bytes.Equal(got, data) {
		t.Fatal("received file differs")
	}
	if _, err := os.Stat(filepath.Join(dest, "world.dat"+transfer.TempSuffix)); !os.IsNotExist(err) {
		t.Fatalf("staging file left behind: %v", err)
	}

	// Delta sync: flip one byte in the middle and send again.
	data[size/2] ^= 0x5a
	if err := os.WriteFile(src, data, 0o644); err != nil {
		t.Fatal(err)
	}
	st2 := alice.send(t, "bob", src)
	d2 := bob.waitTransfer(t, st2.ID, transfer.StateCompleted, 30*time.Second)
	t.Logf("delta: received %d bytes, reused %d", d2.BytesReceived, d2.BytesReused)
	if d2.BytesReceived == 0 || d2.BytesReceived > 2*transfer.MaxChunk || d2.BytesReused < size-2*transfer.MaxChunk {
		t.Fatalf("delta sync: %+v", d2)
	}
	got, _ = os.ReadFile(filepath.Join(dest, "world.dat"))
	if !bytes.Equal(got, data) {
		t.Fatal("updated file differs")
	}
}

// TestTransferValidation: unknown peers, relative paths and unknown IDs are
// parameter errors; cancelling twice conflicts.
func TestTransferValidation(t *testing.T) {
	alice, bob := pairTransfers(t, daemonOpts{}, daemonOpts{}, false)
	stranger, _ := identity.Generate()
	for _, p := range []TransferSendParams{
		{Peer: stranger.DeviceID().String(), Path: t.TempDir()},
		{Peer: "bob", Path: "relative/path"},
		{Peer: "bob", Path: filepath.Join(t.TempDir(), "missing")},
	} {
		if err := alice.c.Call(t.Context(), "v1.transfer.send", p, nil); !isCode(err, control.CodeInvalidParams) {
			t.Errorf("send %+v: %v", p, err)
		}
	}
	if err := bob.c.Call(t.Context(), "v1.transfer.approve", TransferApproveParams{ID: "doesnotexist"}, nil); !isCode(err, control.CodeInvalidParams) {
		t.Errorf("approve unknown: %v", err)
	}
	f := filepath.Join(t.TempDir(), "x.bin")
	randomFile(t, f, 1000)
	st := alice.send(t, "bob", f)
	bob.waitTransfer(t, st.ID, transfer.StatePending, 10*time.Second)
	if err := alice.c.Call(t.Context(), "v1.transfer.cancel", TransferIDParams{ID: st.ID}, nil); err != nil {
		t.Fatal(err)
	}
	bob.waitTransfer(t, st.ID, transfer.StateCancelled, 10*time.Second)
	if err := alice.c.Call(t.Context(), "v1.transfer.cancel", TransferIDParams{ID: st.ID}, nil); !isCode(err, control.CodeConflict) {
		t.Errorf("second cancel: %v", err)
	}
}

func isCode(err error, code int) bool {
	var re *control.Error
	return errors.As(err, &re) && re.Code == code
}
