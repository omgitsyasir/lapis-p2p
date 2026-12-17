// Copyright (C) 2026 The lapis-p2p Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package transfer

import (
	"encoding/binary"
	"io/fs"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"testing"

	"golang.org/x/sys/windows"
)

// makeDirLink makes a junction, which needs no privilege.
func makeDirLink(t *testing.T, target, link string) {
	t.Helper()
	if out, err := exec.Command("cmd", "/c", "mklink", "/J", link, target).CombinedOutput(); err != nil {
		t.Fatalf("mklink /J %s %s: %v: %s", link, target, err, out)
	}
}

// makeFileLink makes a file that is a reparse point of the link kind; it has no
// target.
func makeFileLink(t *testing.T, _, link string) {
	t.Helper()
	if err := os.WriteFile(link, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	setReparse(t, link, surrogateTag)
}

// makeSpecial leaves a Unix socket at path. It is bound in a short directory,
// as socket addresses are limited in length, and moved into place.
func makeSpecial(t *testing.T, path string) {
	t.Helper()
	dir, err := os.MkdirTemp("", "lp2p")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(dir) })
	l, err := net.ListenUnix("unix", &net.UnixAddr{Name: filepath.Join(dir, "s"), Net: "unix"})
	if err != nil {
		t.Fatal(err)
	}
	l.SetUnlinkOnClose(false)
	l.Close()
	if err := os.Rename(filepath.Join(dir, "s"), path); err != nil {
		t.Fatal(err)
	}
}

// Third-party reparse tags, which any user may set.
const (
	plainTag     = 0x00001234 // not a surrogate
	surrogateTag = 0x20001234 // a link of a kind nobody knows
)

// setReparse turns the existing file or empty directory p into a reparse point.
func setReparse(t *testing.T, p string, tag uint32) {
	t.Helper()
	name, err := windows.UTF16PtrFromString(p)
	if err != nil {
		t.Fatal(err)
	}
	h, err := windows.CreateFile(name, windows.GENERIC_WRITE, 0, nil, windows.OPEN_EXISTING,
		windows.FILE_FLAG_OPEN_REPARSE_POINT|windows.FILE_FLAG_BACKUP_SEMANTICS, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer windows.CloseHandle(h)
	// REPARSE_GUID_DATA_BUFFER: tag, data length, reserved, GUID, data.
	b := make([]byte, 24+4)
	binary.LittleEndian.PutUint32(b, tag)
	binary.LittleEndian.PutUint16(b[4:], 4)
	copy(b[8:24], "lapis-test-guid!")
	var n uint32
	if err := windows.DeviceIoControl(h, windows.FSCTL_SET_REPARSE_POINT, &b[0], uint32(len(b)), nil, 0, &n, nil); err != nil {
		t.Fatalf("set reparse tag %#x on %s: %v", tag, p, err)
	}
}

func TestJunctionLstatMode(t *testing.T) {
	dir := t.TempDir()
	mkdirs(t, filepath.Join(dir, "target"), filepath.Join(dir, "plain"))
	if err := os.WriteFile(filepath.Join(dir, "file"), nil, 0o600); err != nil {
		t.Fatal(err)
	}
	makeDirLink(t, filepath.Join(dir, "target"), filepath.Join(dir, "junction"))
	root, err := os.OpenRoot(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer root.Close()
	for name, want := range map[string]bool{"junction": true, "plain": false, "file": false} {
		fi, err := root.Lstat(name)
		if err != nil {
			t.Fatal(err)
		}
		if link, err := isLink(root, name, fi); err != nil || link != want {
			t.Fatalf("%s: link %v %v (mode %v)", name, link, err, fi.Mode())
		}
		if want && (fi.IsDir() || fi.Mode()&fs.ModeSymlink != 0) {
			t.Fatalf("junction mode %v", fi.Mode())
		}
	}
}

// Links are told apart by the surrogate bit of the tag, not by known tags.
func TestReparseTagSurrogate(t *testing.T) {
	dir := t.TempDir()
	write := func(name string) string {
		p := filepath.Join(dir, name)
		if err := os.WriteFile(p, []byte("x"), 0o600); err != nil {
			t.Fatal(err)
		}
		return p
	}
	setReparse(t, write("plain"), plainTag)
	setReparse(t, write("surrogate"), surrogateTag)
	mkdirs(t, filepath.Join(dir, "surrogatedir"))
	setReparse(t, filepath.Join(dir, "surrogatedir"), surrogateTag)
	root, err := os.OpenRoot(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer root.Close()
	for name, want := range map[string]uint32{"plain": plainTag, "surrogate": surrogateTag, "surrogatedir": surrogateTag} {
		tag, err := reparseTag(root, name)
		if err != nil || tag != want {
			t.Fatalf("%s: tag %#x %v", name, tag, err)
		}
		fi, err := root.Lstat(name)
		if err != nil {
			t.Fatal(err)
		}
		if link, err := isLink(root, name, fi); err != nil || link != (want == surrogateTag) {
			t.Fatalf("%s: link %v %v (mode %v)", name, link, err, fi.Mode())
		}
	}

	for _, name := range []string{"f", "f" + TempSuffix} {
		h := newHostile(t)
		p := filepath.Join(h.dest, "n", name)
		mkdirs(t, filepath.Dir(p))
		if err := os.WriteFile(p, []byte("x"), 0o600); err != nil {
			t.Fatal(err)
		}
		setReparse(t, p, surrogateTag)
		h.offer(t, "surrogate001", oneFile("n", []string{"n/f"}), nil)
		refused(t, h, "surrogate001", "n/"+name)
		notified(t, h, "surrogate001")
	}

	// Accepted: a reparse point that is not a link is an ordinary file to be
	// replaced.
	h := newHostile(t)
	p := filepath.Join(h.dest, "n", "f")
	mkdirs(t, filepath.Dir(p))
	if err := os.WriteFile(p, []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	setReparse(t, p, plainTag)
	h.offer(t, "plaintag0001", oneFile("n", []string{"n/f"}), nil)
	if st := h.finished(t, "plaintag0001"); st.State != StateCompleted {
		t.Fatalf("%+v", st)
	}
	wantFile(t, p, payload)
}
