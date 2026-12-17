// Copyright (C) 2026 The lapis-p2p Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package transfer

import (
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"
)

// outsideDir is a directory beyond the destination that nothing may touch.
func outsideDir(t *testing.T) string {
	t.Helper()
	d := t.TempDir()
	if err := os.WriteFile(filepath.Join(d, "sentinel"), []byte("keep"), 0o600); err != nil {
		t.Fatal(err)
	}
	return d
}

func untouched(t *testing.T, outside string) {
	t.Helper()
	got, err := os.ReadDir(outside)
	if err != nil || len(got) != 1 || got[0].Name() != "sentinel" {
		t.Fatalf("outside: %v %v", got, err)
	}
	wantFile(t, filepath.Join(outside, "sentinel"), "keep")
}

func wantFile(t *testing.T, path, content string) {
	t.Helper()
	if b, err := os.ReadFile(path); err != nil || string(b) != content {
		t.Fatalf("%s: %q %v, want %q", path, b, err, content)
	}
}

func mkdirs(t *testing.T, dirs ...string) {
	t.Helper()
	for _, d := range dirs {
		if err := os.MkdirAll(d, 0o755); err != nil {
			t.Fatal(err)
		}
	}
}

// refused waits for the transfer to fail because of the link at rel.
func refused(t *testing.T, h *hostile, id, rel string) Status {
	t.Helper()
	st := h.finished(t, id)
	if st.State != StateFailed || !strings.Contains(st.Error, ErrUnsafeDestination.Error()) ||
		!strings.Contains(st.Error, `"`+rel+`"`) || !strings.Contains(st.Error, "target directory") {
		t.Fatalf("want a refusal naming %q: %+v", rel, st)
	}
	return st
}

// notified waits until the sender has been told the outcome.
func notified(t *testing.T, h *hostile, id string) {
	t.Helper()
	for deadline := time.Now().Add(10 * time.Second); ; time.Sleep(5 * time.Millisecond) {
		h.m.mu.Lock()
		ok := h.m.recs[id].Notified
		h.m.mu.Unlock()
		if ok {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("sender of %s not told", id)
		}
	}
}

func TestReceiveRefusesLinkedDirectory(t *testing.T) {
	for _, tc := range []struct {
		name, at string
		inside   bool // the link stays inside the destination
	}{
		{"top directory", "n", false},
		{"subdirectory", "n/sub", false},
		{"link within the destination", "n/sub", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newHostile(t)
			outside := outsideDir(t)
			target := outside
			if tc.inside {
				target = filepath.Join(h.dest, "other")
				mkdirs(t, target)
			}
			link := filepath.Join(h.dest, filepath.FromSlash(tc.at))
			mkdirs(t, filepath.Dir(link))
			makeDirLink(t, target, link)
			before := h.tree(t)
			// n/a and n/empty sort before the link: preflight must come first.
			h.offer(t, "linkdir00001", oneFile("n", []string{"n/a", "n/sub/g"}, "n", "n/empty", "n/sub"), nil)
			refused(t, h, "linkdir00001", tc.at)
			notified(t, h, "linkdir00001")
			untouched(t, outside)
			if got := h.tree(t); !slices.Equal(got, before) {
				t.Fatalf("wrote before refusing: %v, was %v", got, before)
			}
		})
	}
}

func TestReceiveIntoLinkedRoot(t *testing.T) {
	h := newHostile(t)
	actual := filepath.Join(h.root, "real")
	mkdirs(t, actual)
	if err := os.Remove(h.dest); err != nil {
		t.Fatal(err)
	}
	makeDirLink(t, actual, h.dest)
	h.offer(t, "linkroot0001", oneFile("n", []string{"n/f"}, "n"), nil)
	if st := h.finished(t, "linkroot0001"); st.State != StateCompleted {
		t.Fatalf("%+v", st)
	}
	wantFile(t, filepath.Join(actual, "n", "f"), payload)
}

func TestReceiveRefusesLinkAtFileName(t *testing.T) {
	for _, name := range []string{"f", "f" + TempSuffix} {
		t.Run(name, func(t *testing.T) {
			h := newHostile(t)
			outside := outsideDir(t)
			link := filepath.Join(h.dest, "n", name)
			mkdirs(t, filepath.Dir(link))
			makeDirLink(t, outside, link)
			h.offer(t, "linkname0001", oneFile("n", []string{"n/f"}), nil)
			refused(t, h, "linkname0001", "n/"+name)
			notified(t, h, "linkname0001")
			untouched(t, outside)
			if _, err := os.Readlink(link); err != nil {
				t.Fatalf("the link is gone: %v", err)
			}
		})
	}
}

// A link to a file at the file's name or its staging name. makeFileLink makes
// a symlink on Unix and, as file symlinks need a privilege on Windows, a
// reparse point of the link kind there.
func TestReceiveRefusesFileLink(t *testing.T) {
	for _, tc := range []struct {
		name, at string
		dangling bool
	}{
		{"file", "f", false},
		{"staging", "f" + TempSuffix, false},
		{"dangling staging", "f" + TempSuffix, true}, // O_CREAT would create the target
		{"dangling file", "f", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newHostile(t)
			outside := outsideDir(t)
			target := filepath.Join(outside, "sentinel")
			if tc.dangling {
				target = filepath.Join(outside, "new")
			}
			link := filepath.Join(h.dest, "n", tc.at)
			mkdirs(t, filepath.Dir(link))
			makeFileLink(t, target, link)
			h.offer(t, "filelink0001", oneFile("n", []string{"n/f"}), nil)
			refused(t, h, "filelink0001", "n/"+tc.at)
			notified(t, h, "filelink0001")
			untouched(t, outside)
			if fi, err := os.Lstat(link); err != nil || fi.Mode().IsRegular() {
				t.Fatalf("the link is gone: %v %v", fi, err)
			}
		})
	}
}

// Something that is neither a file nor a link (a FIFO on Unix, a socket on
// Windows) must not be read or written: it is replaced.
func TestReceiveReplacesSpecialFile(t *testing.T) {
	for _, name := range []string{"f", "f" + TempSuffix} {
		t.Run(name, func(t *testing.T) {
			h := newHostile(t)
			special := filepath.Join(h.dest, "n", name)
			mkdirs(t, filepath.Dir(special))
			makeSpecial(t, special)
			if fi, err := os.Lstat(special); err != nil || fi.Mode().IsRegular() || fi.IsDir() {
				t.Fatalf("not a special file: %v %v", fi, err)
			}
			h.offer(t, "special00001", oneFile("n", []string{"n/f"}), nil)
			if st := h.finished(t, "special00001"); st.State != StateCompleted {
				t.Fatalf("%+v", st)
			}
			wantFile(t, filepath.Join(h.dest, "n", "f"), payload)
			if _, err := os.Lstat(filepath.Join(h.dest, "n", "f"+TempSuffix)); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("staging left: %v", err)
			}
		})
	}
}

func TestReceiveReplacesHardLinkedStaging(t *testing.T) {
	h := newHostile(t)
	victim := filepath.Join(t.TempDir(), "victim")
	if err := os.WriteFile(victim, []byte("keep"), 0o600); err != nil {
		t.Fatal(err)
	}
	tmp := filepath.Join(h.dest, "n", "f"+TempSuffix)
	mkdirs(t, filepath.Dir(tmp))
	if err := os.Link(victim, tmp); err != nil {
		t.Fatal(err)
	}
	h.offer(t, "hardlink0001", oneFile("n", []string{"n/f"}), nil)
	if st := h.finished(t, "hardlink0001"); st.State != StateCompleted {
		t.Fatalf("%+v", st)
	}
	wantFile(t, victim, "keep")
	wantFile(t, filepath.Join(h.dest, "n", "f"), payload)
	if _, err := os.Lstat(tmp); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("staging left: %v", err)
	}
}

func TestRefusedTransferStaysFailed(t *testing.T) {
	h := newHostile(t)
	outside := outsideDir(t)
	makeDirLink(t, outside, filepath.Join(h.dest, "n"))
	man := oneFile("n", []string{"n/f"})
	h.offer(t, "stays0000001", man, nil)
	refused(t, h, "stays0000001", "n")
	notified(t, h, "stays0000001")
	first, _ := h.m.Get("stays0000001") // telling the sender touched the record
	before := h.tree(t)

	// Offers are handled in order: the good one proves the repeat was seen.
	h.offer(t, "stays0000001", man, nil)
	h.offer(t, "stays0000002", oneFile("good", []string{"good"}), nil)
	if st := h.finished(t, "stays0000002"); st.State != StateCompleted {
		t.Fatalf("%+v", st)
	}
	st, _ := h.m.Get("stays0000001")
	h.m.mu.Lock()
	working := h.m.workers["stays0000001"] != nil
	h.m.mu.Unlock()
	if working || st.State != StateFailed || st.Error != first.Error || !st.UpdatedAt.Equal(first.UpdatedAt) {
		t.Fatalf("refused transfer ran again: working=%v %+v", working, st)
	}
	untouched(t, outside)
	want := append(before, "a/b/dest/good")
	slices.Sort(want)
	got := h.tree(t)
	slices.Sort(got)
	if !slices.Equal(got, want) {
		t.Fatalf("tree: %v, want %v", got, want)
	}

	// A failure the sender missed is told again when it reconnects.
	h.m.mu.Lock()
	h.m.recs["stays0000001"].Notified = false
	h.m.mu.Unlock()
	h.m.OnConnected(h.conn.local)
	notified(t, h, "stays0000001")
}

func TestRemoveStagingDoesNotFollowLinks(t *testing.T) {
	dest, outside := t.TempDir(), t.TempDir()
	victim := filepath.Join(outside, "f"+TempSuffix)
	if err := os.WriteFile(victim, []byte("keep"), 0o600); err != nil {
		t.Fatal(err)
	}
	makeDirLink(t, outside, filepath.Join(dest, "n"))
	man := oneFile("n", []string{"n/f"})
	removeStaging(man, dest, NewBitmap(1))
	wantFile(t, victim, "keep")
	if _, err := os.Readlink(filepath.Join(dest, "n")); err != nil {
		t.Fatalf("the link is gone: %v", err)
	}

	// Control: a real staging file is removed.
	dest = t.TempDir()
	tmp := filepath.Join(dest, "n", "f"+TempSuffix)
	mkdirs(t, filepath.Dir(tmp))
	if err := os.WriteFile(tmp, []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	removeStaging(man, dest, NewBitmap(1))
	if _, err := os.Lstat(tmp); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("staging left: %v", err)
	}
}

func TestDestTreeChecks(t *testing.T) {
	dest, outside := t.TempDir(), outsideDir(t)
	makeDirLink(t, outside, filepath.Join(dest, "link"))
	if err := os.WriteFile(filepath.Join(dest, "file"), nil, 0o600); err != nil {
		t.Fatal(err)
	}
	if tr, err := openDest(filepath.Join(dest, "none"), false); tr != nil || err != nil {
		t.Fatalf("missing destination: %v %v", tr, err)
	}
	tr, err := openDest(dest, true)
	if err != nil {
		t.Fatal(err)
	}
	defer tr.Close()

	for _, rel := range []string{"link", "link/x"} {
		if _, err := tr.dir(rel, true); !errors.Is(err, ErrUnsafeDestination) {
			t.Fatalf("dir %s: %v", rel, err)
		}
	}
	if _, err := tr.entry(tr.root, "link", "link"); !errors.Is(err, ErrUnsafeDestination) {
		t.Fatalf("entry link: %v", err)
	}
	for _, man := range []*Manifest{oneFile("link", []string{"link"}), oneFile("link", nil, "link")} {
		if err := tr.preflight(man, NewBitmap(1)); !errors.Is(err, ErrUnsafeDestination) {
			t.Fatalf("preflight: %v", err)
		}
	}
	untouched(t, outside)

	if _, err := tr.dir("file/x", true); err == nil || errors.Is(err, ErrUnsafeDestination) {
		t.Fatalf("file as directory: %v", err)
	}
	if p, err := tr.dir("missing/deep", false); p != nil || err != nil {
		t.Fatalf("missing: %v %v", p, err)
	}
	if _, err := os.Lstat(filepath.Join(dest, "missing")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("created: %v", err)
	}
	if _, err := tr.dir("made/sub", true); err != nil {
		t.Fatal(err)
	}
	if fi, err := os.Lstat(filepath.Join(dest, "made", "sub")); err != nil || !fi.IsDir() {
		t.Fatalf("made: %v %v", fi, err)
	}

	// A directory swapped for a link after it was checked: the held handle
	// still is the checked directory.
	p, err := tr.dir("held", true)
	if err != nil {
		t.Fatal(err)
	}
	moved := filepath.Join(dest, "moved")
	if err := os.Rename(filepath.Join(dest, "held"), moved); err != nil {
		t.Fatal(err)
	}
	makeDirLink(t, outside, filepath.Join(dest, "held"))
	f, err := tr.staging(p, "f"+TempSuffix, "held/f"+TempSuffix)
	if err != nil {
		t.Fatal(err)
	}
	f.Close()
	untouched(t, outside)
	if _, err := os.Lstat(filepath.Join(moved, "f"+TempSuffix)); err != nil {
		t.Fatal(err)
	}
}

func TestSurrogateTags(t *testing.T) {
	for tag, want := range map[uint32]bool{
		0xA0000003: true,  // junction, volume mount point
		0xA000000C: true,  // symbolic link
		0x20001234: true,  // a surrogate nobody knows yet
		0x9000001A: false, // cloud files (OneDrive)
		0x80000013: false, // deduplication
		0x80000017: false, // WOF compression
		0x9000001C: false, // ProjFS
		0:          false,
	} {
		if isSurrogate(tag) != want {
			t.Errorf("tag %#x: surrogate %v", tag, !want)
		}
	}
}
