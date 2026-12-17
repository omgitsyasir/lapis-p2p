// Copyright (C) 2026 The lapis-p2p Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package transfer

import (
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/omgitsyasir/lapis-p2p/pkg/identity"
)

// TestBatches: batches cover every missing chunk exactly once, in order,
// and a single source gets one request.
func TestBatches(t *testing.T) {
	for _, tc := range []struct{ missing, sources int }{{0, 1}, {1, 1}, {100, 1}, {1, 3}, {7, 2}, {64, 2}, {1000, 3}, {5000, 16}} {
		missing := make([]int, tc.missing)
		for i := range missing {
			missing[i] = i * 2
		}
		bs := batches(missing, tc.sources)
		if tc.sources == 1 && len(bs) != 1 {
			t.Errorf("%+v: %d batches for one source", tc, len(bs))
		}
		var all []int
		for _, b := range bs {
			if tc.sources > 1 && (len(b) == 0 || len(b) > maxBatch) {
				t.Errorf("%+v: batch of %d", tc, len(b))
			}
			all = append(all, b...)
		}
		if len(all) != len(missing) {
			t.Fatalf("%+v: %d chunks in batches, want %d", tc, len(all), len(missing))
		}
		for i := range all {
			if all[i] != missing[i] {
				t.Fatalf("%+v: batches reorder or overlap", tc)
			}
		}
		if tc.sources > 1 && tc.missing >= 4*tc.sources && len(bs) < tc.sources {
			t.Errorf("%+v: only %d batches", tc, len(bs))
		}
	}
}

// TestManifestStableAcrossCopies: a copy whose times were set from the
// manifest (what a receiver does) builds the identical manifest, even when
// the original time has sub-microsecond digits a file system may not keep.
func TestManifestStableAcrossCopies(t *testing.T) {
	a, b := filepath.Join(t.TempDir(), "x"), filepath.Join(t.TempDir(), "x")
	for _, d := range []string{a, b} {
		if err := os.MkdirAll(d, 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(d, "f.bin"), []byte("same content"), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	orig := time.Date(2026, 5, 4, 3, 2, 1, 123456789, time.UTC)
	os.Chtimes(filepath.Join(a, "f.bin"), orig, orig)
	ma, _, err := Build(a)
	if err != nil {
		t.Fatal(err)
	}
	if got := ma.Files[0].ModTime; got.Nanosecond()%1000 != 0 {
		t.Fatalf("manifest time not truncated to microseconds: %v", got)
	}
	os.Chtimes(filepath.Join(b, "f.bin"), ma.Files[0].ModTime, ma.Files[0].ModTime)
	mb, _, err := Build(b)
	if err != nil {
		t.Fatal(err)
	}
	_, ha, _ := ma.Encode()
	_, hb, _ := mb.Encode()
	if ha != hb {
		t.Fatal("a received copy builds a different manifest")
	}
	if !unchanged(ma, filepath.Dir(a)) {
		t.Fatal("unchanged tree reported as changed")
	}
	os.WriteFile(filepath.Join(a, "f.bin"), []byte("other content"), 0o644)
	if unchanged(ma, filepath.Dir(a)) {
		t.Fatal("changed tree reported as unchanged")
	}
}

func TestValidShareRef(t *testing.T) {
	for ref, ok := range map[string]bool{
		"build": true, "build/": true, "build/bin": true, "build/bin/x.exe": true,
		"": false, "Build": false, "build/../x": false, "../x": false, "build/a\\b": false, "build/c:": false,
	} {
		if ValidShareRef(ref) != ok {
			t.Errorf("ValidShareRef(%q) = %v", ref, !ok)
		}
	}
}

type trustAll struct {
	Peers   // only IsTrusted is used
	trusted map[identity.DeviceID]bool
}

func (p trustAll) IsTrusted(id identity.DeviceID) bool { return p.trusted[id] }

func TestBuildRejectsUnsupportedNamesWithErrInvalid(t *testing.T) {
	dir := t.TempDir()
	bad := filepath.Join(dir, "x"+TempSuffix)
	if err := os.WriteFile(bad, []byte("x"), 0o644); err != nil {
		t.Fatal(err)
	}
	_, _, err := Build(bad)
	if !errors.Is(err, ErrInvalid) || !strings.Contains(err.Error(), "unsupported name") {
		t.Fatalf("unsupported name: %v", err)
	}
	if _, _, err := Build(filepath.Join(dir, "missing")); !errors.Is(err, fs.ErrNotExist) || errors.Is(err, ErrInvalid) {
		t.Fatalf("missing path: %v", err)
	}

	// checkSources only consults the trusted-peer set.
	a, b := mustID(t), mustID(t)
	m := &Manager{opts: Options{Peers: trustAll{trusted: map[identity.DeviceID]bool{a: true}}}}
	if _, err := m.checkSources("primary", []Source{{Peer: "not-an-id"}}); !errors.Is(err, ErrInvalid) {
		t.Fatalf("bad source id: %v", err)
	}
	if _, err := m.checkSources("primary", []Source{{Peer: a.String(), Share: "Bad Share"}}); !errors.Is(err, ErrInvalid) {
		t.Fatalf("bad share ref: %v", err)
	}
	if _, err := m.checkSources("primary", []Source{{Peer: b.String()}}); !errors.Is(err, ErrUnknownPeer) || errors.Is(err, ErrInvalid) {
		t.Fatalf("untrusted source: %v", err)
	}
}

func mustID(t *testing.T) identity.DeviceID {
	t.Helper()
	id, err := identity.Generate()
	if err != nil {
		t.Fatal(err)
	}
	return id.DeviceID()
}
