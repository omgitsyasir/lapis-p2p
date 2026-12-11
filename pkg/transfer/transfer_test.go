// Copyright (C) 2026 The lapis-p2p Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package transfer

import (
	"bytes"
	"encoding/json"
	"math/rand/v2"
	"os"
	"path/filepath"
	"testing"
)

func randomBytes(seed uint64, n int) []byte {
	r := rand.New(rand.NewPCG(seed, seed^0x9e3779b97f4a7c15))
	b := make([]byte, n)
	for i := range b {
		b[i] = byte(r.Uint32())
	}
	return b
}

func chunksOf(t *testing.T, b []byte) ([]Chunk, Hash) {
	t.Helper()
	var out []Chunk
	h, err := Split(bytes.NewReader(b), func(c Chunk, data []byte) error {
		if HashOf(data) != c.Hash {
			t.Fatal("hash mismatch")
		}
		out = append(out, c)
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	return out, h
}

func TestSplitBoundsAndDeterminism(t *testing.T) {
	data := randomBytes(1, 8<<20)
	cs, whole := chunksOf(t, data)
	if whole != HashOf(data) {
		t.Fatal("whole-file hash differs from BLAKE3 of the data")
	}
	var off int64
	for i, c := range cs {
		if c.Offset != off {
			t.Fatalf("chunk %d offset %d, want %d", i, c.Offset, off)
		}
		if c.Size > MaxChunk || (c.Size < MinChunk && i != len(cs)-1) {
			t.Fatalf("chunk %d size %d out of bounds", i, c.Size)
		}
		off += int64(c.Size)
	}
	if off != int64(len(data)) {
		t.Fatal("chunks do not cover the data")
	}
	avg := len(data) / len(cs)
	t.Logf("%d chunks, average %d KiB", len(cs), avg>>10)
	if avg < 128<<10 || avg > 512<<10 {
		t.Fatalf("average chunk size %d far from %d", avg, AvgChunk)
	}
	again, _ := chunksOf(t, data)
	if len(again) != len(cs) || again[len(again)-1] != cs[len(cs)-1] {
		t.Fatal("chunking is not deterministic")
	}
	// Chunk boundaries are part of the protocol (both sides chunk
	// independently): pin the gear table and the first boundaries.
	if gear[0] != 0x5ea745fb86717d6b || cs[0].Size != 155695 || cs[1].Size != 297832 || cs[2].Size != 89788 {
		t.Fatalf("chunking changed: gear[0]=%#x sizes %d %d %d", gear[0], cs[0].Size, cs[1].Size, cs[2].Size)
	}

	empty, h := chunksOf(t, nil)
	if len(empty) != 0 || h != HashOf(nil) {
		t.Fatal("empty input")
	}
}

// TestSplitLocality: changing one byte changes at most two chunks, and an
// insertion near the start leaves the later chunks intact.
func TestSplitLocality(t *testing.T) {
	data := randomBytes(2, 6<<20)
	a, _ := chunksOf(t, data)
	set := map[Hash]bool{}
	for _, c := range a {
		set[c.Hash] = true
	}
	differ := func(b []byte) int {
		cs, _ := chunksOf(t, b)
		n := 0
		for _, c := range cs {
			if !set[c.Hash] {
				n++
			}
		}
		return n
	}
	mod := bytes.Clone(data)
	mod[3<<20] ^= 0xff
	if n := differ(mod); n < 1 || n > 2 {
		t.Fatalf("1-byte change altered %d chunks", n)
	}
	ins := append(append(bytes.Clone(data[:1000]), 'x'), data[1000:]...)
	if n := differ(ins); n < 1 || n > 2 {
		t.Fatalf("1-byte insertion altered %d chunks", n)
	}
}

func TestValidPath(t *testing.T) {
	for p, ok := range map[string]bool{
		"save.dat": true, "dir/sub/file.txt": true, "Saves/slot 1.sav": true,
		"": false, "/etc/passwd": false, "../x": false, "a/../b": false, "a//b": false, "./a": false,
		`a\b`: false, "C:/x": false, "file.txt:stream": false, "a/": false, "x" + TempSuffix: false,
		"trailing.": false, "space ": false, "NUL": filepath.Separator != '\\', "a/\x00": false,
	} {
		if got := ValidPath(p); got != ok {
			t.Errorf("ValidPath(%q) = %v, want %v", p, got, ok)
		}
	}
}

func TestBitmapJSON(t *testing.T) {
	b := NewBitmap(20)
	for _, i := range []int{0, 7, 8, 19} {
		b.Set(i)
	}
	b.Clear(7)
	raw, _ := json.Marshal(b)
	var back Bitmap
	if err := json.Unmarshal(raw, &back); err != nil {
		t.Fatal(err)
	}
	if back.Count() != 3 || !back.Has(19) || back.Has(7) || back.Has(25) || !back.fits(20) || back.fits(25) {
		t.Fatalf("bitmap %s → %v", raw, back)
	}
}

func TestBuildAndValidate(t *testing.T) {
	root := filepath.Join(t.TempDir(), "game")
	os.MkdirAll(filepath.Join(root, "saves", "empty"), 0o755)
	os.WriteFile(filepath.Join(root, "saves", "slot1.sav"), randomBytes(3, 300<<10), 0o644)
	os.WriteFile(filepath.Join(root, "config.ini"), []byte("x=1"), 0o644)
	os.WriteFile(filepath.Join(root, "old.bin"+TempSuffix), []byte("partial"), 0o644)
	m, base, err := Build(root)
	if err != nil {
		t.Fatal(err)
	}
	if base != filepath.Dir(root) || m.Name != "game" || len(m.Files) != 2 || m.Files[0].Path != "game/config.ini" {
		t.Fatalf("manifest %+v base %s", m, base)
	}
	if len(m.Dirs) != 3 || m.Dirs[2] != "game/saves/empty" {
		t.Fatalf("dirs %v", m.Dirs)
	}
	if err := m.Validate(); err != nil {
		t.Fatal(err)
	}
	bad := *m
	bad.Files = append([]FileEntry{}, m.Files...)
	bad.Files[0].Path = "../escape"
	if bad.Validate() == nil {
		t.Fatal("escaping path accepted")
	}
	// Paths outside the transfer's own name would land beside it in the
	// receiver's destination directory (and could replace other files there).
	for _, p := range []string{"other/bin/game.exe", "gamex/config.ini", "GAME/config.ini", "config.ini"} {
		bad.Files[0].Path = p
		if bad.Validate() == nil {
			t.Fatalf("path %q outside the transfer accepted", p)
		}
	}
	bad.Files[0].Path = "game/config.ini"
	bad.Dirs = append([]string{}, m.Dirs...)
	bad.Dirs[0] = "elsewhere"
	if bad.Validate() == nil {
		t.Fatal("directory outside the transfer accepted")
	}
	bad.Dirs = m.Dirs
	bad.Files[0].Path = "game/CONFIG.INI"
	bad.Files = append(bad.Files, m.Files[0])
	if bad.Validate() == nil {
		t.Fatal("case-insensitive duplicate accepted")
	}
	// A single file is its own name.
	single := filepath.Join(t.TempDir(), "save.dat")
	os.WriteFile(single, []byte("x"), 0o644)
	sm, _, err := Build(single)
	if err != nil || sm.Validate() != nil || sm.Files[0].Path != "save.dat" {
		t.Fatalf("single file manifest: %+v %v", sm, err)
	}
}
