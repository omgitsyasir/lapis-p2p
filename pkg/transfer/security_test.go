// Copyright (C) 2026 The lapis-p2p Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package transfer

import (
	"encoding/binary"
	"encoding/json"
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/omgitsyasir/lapis-p2p/pkg/identity"
	"github.com/omgitsyasir/lapis-p2p/pkg/transport"
)

const payload = "data"

// unsafeNames are names no peer may get written: "..", absolute paths, drive
// letters and stream syntax. root is a real directory, so that a broken check
// would aim inside the tree the tests watch.
func unsafeNames(root string) []string {
	slash := filepath.ToSlash(root)
	return []string{
		"", ".", "..", "../x", "..\\x", "x/..", "x/../../y", "x\\..\\..\\y",
		slash + "/escape", strings.TrimPrefix(slash, filepath.VolumeName(root)) + "/escape",
		filepath.Join(root, "escape"), "/etc/passwd", "\\x",
		"//host/share/x", "\\\\host\\share\\x",
		"C:/x", "C:\\x", "C:x", "c:", "x:stream", "x::$DATA",
	}
}

func oneFile(name string, paths []string, dirs ...string) *Manifest {
	m := &Manifest{Version: ManifestVersion, Name: name, Files: []FileEntry{}, Dirs: dirs}
	for _, p := range paths {
		h := HashOf([]byte(payload))
		m.Files = append(m.Files, FileEntry{Path: p, Size: int64(len(payload)), Hash: h, Chunks: []ChunkRef{{Hash: h, Size: int32(len(payload))}}})
	}
	return m
}

// unsafeManifests have a safe offer name "n" and one unsafe entry each.
func unsafeManifests(root string) map[string]*Manifest {
	out := map[string]*Manifest{}
	add := func(p string) {
		out["file "+strconv.Quote(p)] = oneFile("n", []string{p})
		out["dir "+strconv.Quote(p)] = oneFile("n", nil, p)
	}
	for _, p := range unsafeNames(root) {
		add(p)
		// Under the transfer's own name, so the prefix rule lets it by.
		if p != "" {
			add("n/" + p)
		}
	}
	for _, p := range []string{"n/../../escaped", "n/sub/../../../escaped", "n\\..\\..\\escaped", "n/C:x", "beside"} {
		add(p)
	}
	return out
}

func TestManifestRejectsUnsafePaths(t *testing.T) {
	root := t.TempDir()
	if err := oneFile("n", []string{"n/f"}, "n").Validate(); err != nil {
		t.Fatalf("control manifest: %v", err)
	}
	for label, m := range unsafeManifests(root) {
		if m.Validate() == nil {
			t.Errorf("%s accepted", label)
		}
	}
	for _, name := range unsafeNames(root) {
		// Entries lie under the name, so only the name check can refuse.
		for label, m := range map[string]*Manifest{
			"empty":     oneFile(name, nil),
			"with file": oneFile(name, []string{name + "/f"}),
		} {
			if m.Validate() == nil {
				t.Errorf("name %q (%s) accepted", name, label)
			}
		}
	}
}

// hostile is a manager fed by a peer that offers and serves whatever the test
// wants over a real connection.
type hostile struct {
	m    *Manager
	conn *end
	root string // everything the manager may touch is below root
	dest string // the configured destination, root/a/b/dest

	mu        sync.Mutex
	manifests map[string][]byte // by transfer ID
}

func newHostile(t *testing.T) *hostile {
	t.Helper()
	h := &hostile{root: t.TempDir(), manifests: map[string][]byte{}}
	h.dest = filepath.Join(h.root, "a", "b", "dest")
	if err := os.MkdirAll(h.dest, 0o755); err != nil {
		t.Fatal(err)
	}
	dial := dialer(t)
	h.conn = dial()
	peers := &switchPeers{}
	peers.set(h.conn.local)
	h.m = newTestManager(t, Options{
		Peers:      peers,
		AutoAccept: func(identity.DeviceID) bool { return true },
		Directory:  func() string { return h.dest },
	})
	var wg sync.WaitGroup
	t.Cleanup(func() {
		h.conn.remote.Close("")
		h.conn.local.Close("")
		wg.Wait()
	})
	wg.Go(func() { // the node's control loop
		for {
			msg, err := h.conn.local.Control().Receive()
			if err != nil {
				return
			}
			if msg.Type == msgOffer {
				h.m.handleOffer(h.conn.local, msg)
			}
		}
	})
	wg.Go(func() {
		for {
			st, err := h.conn.remote.AcceptBulk(t.Context())
			if err != nil {
				return
			}
			h.serve(st)
		}
	})
	wg.Go(func() { // drain the manager's answers
		for {
			select {
			case <-h.conn.msgs:
			case <-h.conn.remote.Done():
				return
			}
		}
	})
	return h
}

func (h *hostile) serve(st transport.Stream) {
	defer st.Close()
	var req bulkRequest
	if readJSON(st, &req) != nil {
		return
	}
	if writeJSON(st, bulkResponse{}) != nil {
		return
	}
	switch req.Op {
	case opManifest:
		h.mu.Lock()
		raw := h.manifests[req.ID]
		h.mu.Unlock()
		st.Write(append(binary.BigEndian.AppendUint32(nil, uint32(len(raw))), raw...))
	case opChunks: // every file is the one chunk of payload
		b := binary.BigEndian.AppendUint32(nil, 0)
		b = binary.BigEndian.AppendUint32(b, uint32(len(payload)))
		b = append(b, payload...)
		st.Write(binary.BigEndian.AppendUint32(b, endOfChunks))
	}
}

// offer sends an offer whose name, count and size agree with man, and serves
// raw (default: man's encoding) as its manifest.
func (h *hostile) offer(t *testing.T, id string, man *Manifest, raw []byte) {
	t.Helper()
	if raw == nil {
		var err error
		if raw, _, err = man.Encode(); err != nil {
			t.Fatal(err)
		}
	}
	h.mu.Lock()
	h.manifests[id] = raw
	h.mu.Unlock()
	o := offerMsg{ID: id, Name: man.Name, Files: len(man.Files), Bytes: man.TotalSize(), Manifest: HashOf(raw)}
	if err := h.conn.remote.Control().SendData(msgOffer, 0, o); err != nil {
		t.Fatal(err)
	}
}

// finished waits until the transfer reaches a final state.
func (h *hostile) finished(t *testing.T, id string) Status {
	t.Helper()
	deadline := time.After(10 * time.Second)
	tick := time.NewTicker(5 * time.Millisecond)
	defer tick.Stop()
	for {
		st, ok := h.m.Get(id)
		if ok && final(st.State) {
			return st
		}
		select {
		case <-tick.C:
		case <-deadline:
			t.Fatalf("transfer %s not finished: %+v", id, st)
		}
	}
}

// tree lists everything below root.
func (h *hostile) tree(t *testing.T) []string {
	t.Helper()
	var out []string
	err := filepath.WalkDir(h.root, func(p string, _ fs.DirEntry, err error) error {
		if err != nil || p == h.root {
			return err
		}
		rel, err := filepath.Rel(h.root, p)
		out = append(out, filepath.ToSlash(rel))
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	return out
}

func TestIncomingRejectsUnsafeNames(t *testing.T) {
	h := newHostile(t)
	empty := []string{"a", "a/b", "a/b/dest"}

	// Unsafe offer names. Messages are handled in order, so once the good
	// offer behind them completes, all of them have been handled.
	for i, name := range unsafeNames(h.root) {
		h.offer(t, "badname"+strconv.Itoa(1000+i), oneFile(name, []string{name}), nil)
	}
	h.offer(t, "sentinel0001", oneFile("good", []string{"good"}), nil)
	if st := h.finished(t, "sentinel0001"); st.State != StateCompleted {
		t.Fatalf("good offer: %+v", st)
	}
	if got := h.m.List(); len(got) != 1 {
		t.Fatalf("unsafe offers were recorded: %v", ids(got))
	}
	want := append(slices.Clone(empty), "a/b/dest/good")
	if got := h.tree(t); !slices.Equal(got, want) {
		t.Fatalf("tree after unsafe offers: %v", got)
	}

	// Safe, auto-accepted offers whose served manifest is unsafe.
	i := 0
	for label, man := range unsafeManifests(h.root) {
		i++
		id := "badpath" + strconv.Itoa(1000+i)
		h.offer(t, id, man, nil)
		if st := h.finished(t, id); st.State != StateFailed {
			t.Errorf("%s: %+v", label, st)
		}
		if got := h.tree(t); !slices.Equal(got, want) {
			t.Fatalf("%s wrote: %v", label, got)
		}
	}
}

func TestReceiveCreatesNoLinks(t *testing.T) {
	outside := t.TempDir()
	if err := os.WriteFile(filepath.Join(outside, "secret"), []byte(payload), 0o600); err != nil {
		t.Fatal(err)
	}
	src := filepath.Join(t.TempDir(), "n")
	for _, d := range []string{"sub", "empty"} {
		if err := os.MkdirAll(filepath.Join(src, d), 0o755); err != nil {
			t.Fatal(err)
		}
	}
	for _, f := range []string{"f", "sub/g"} {
		if err := os.WriteFile(filepath.Join(src, filepath.FromSlash(f)), []byte(payload), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	// Links in the source, where this system lets the test make them.
	for link, target := range map[string]string{"filelink": filepath.Join(outside, "secret"), "dirlink": outside} {
		if err := os.Symlink(target, filepath.Join(src, link)); err != nil {
			t.Logf("no source symlink: %v", err)
		}
	}
	man, _, err := Build(src)
	if err != nil {
		t.Fatal(err)
	}
	// The same manifest, with fields that would describe links elsewhere.
	raw, _, err := man.Encode()
	if err != nil {
		t.Fatal(err)
	}
	var loose map[string]any
	if err := json.Unmarshal(raw, &loose); err != nil {
		t.Fatal(err)
	}
	loose["links"] = []any{map[string]any{"path": "n/link", "target": outside}}
	for _, f := range loose["files"].([]any) {
		e := f.(map[string]any)
		e["type"], e["symlink"], e["target"], e["mode"] = "symlink", "../../../x", outside, 0o120777
	}
	if raw, err = json.Marshal(loose); err != nil {
		t.Fatal(err)
	}

	h := newHostile(t)
	h.offer(t, "nolinks00001", man, raw)
	if st := h.finished(t, "nolinks00001"); st.State != StateCompleted {
		t.Fatalf("%+v", st)
	}
	var got []string
	err = filepath.WalkDir(h.dest, func(p string, _ fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		fi, err := os.Lstat(p)
		if err != nil {
			return err
		}
		if !fi.Mode().IsRegular() && !fi.Mode().IsDir() {
			t.Errorf("%s is %v", p, fi.Mode())
		}
		rel, err := filepath.Rel(h.dest, p)
		got = append(got, filepath.ToSlash(rel))
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	if want := []string{".", "n", "n/empty", "n/f", "n/sub", "n/sub/g"}; !slices.Equal(got, want) {
		t.Fatalf("received %v, want %v", got, want)
	}
}

// TestTransferCreatesNoLinkCalls guards the source of this package: it must
// not call anything that makes a symlink, hard link or junction.
func TestTransferCreatesNoLinkCalls(t *testing.T) {
	files, err := filepath.Glob("*.go")
	if err != nil {
		t.Fatal(err)
	}
	banned := []string{"Symlink", "Link", "CreateSymbolicLink", "CreateHardLink", "DeviceIoControl", "FSCTL_SET_REPARSE_POINT"}
	checked := 0
	for _, name := range files {
		if strings.HasSuffix(name, "_test.go") {
			continue
		}
		f, err := parser.ParseFile(token.NewFileSet(), name, nil, 0)
		if err != nil {
			t.Fatal(err)
		}
		checked++
		ast.Inspect(f, func(n ast.Node) bool {
			switch n := n.(type) {
			case *ast.SelectorExpr:
				if slices.Contains(banned, n.Sel.Name) {
					t.Errorf("%s uses %s", name, n.Sel.Name)
				}
			case *ast.BasicLit:
				if strings.Contains(strings.ToLower(n.Value), "mklink") {
					t.Errorf("%s runs mklink", name)
				}
			}
			return true
		})
	}
	if checked == 0 {
		t.Fatal("no source files checked")
	}
}
