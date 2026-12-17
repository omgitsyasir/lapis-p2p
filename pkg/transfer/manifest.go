// Copyright (C) 2026 The lapis-p2p Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package transfer

import (
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/omgitsyasir/lapis-p2p/internal/errtag"
)

// ManifestVersion is the manifest format (and chunking parameters) version.
const ManifestVersion = 1

// Limits on what a received manifest may describe.
const (
	maxFiles        = 1 << 20
	maxManifestSize = 256 << 20
)

// TempSuffix marks files being received; they are renamed into place once
// complete and verified.
const TempSuffix = ".lapis-tmp"

// Manifest describes the files of one transfer.
type Manifest struct {
	Version int         `json:"v"`
	Name    string      `json:"name"`
	Files   []FileEntry `json:"files"`
	Dirs    []string    `json:"dirs,omitempty"` // every directory, so empty ones are created too
}

// FileEntry is one file: slash-separated relative path, content root hash
// and chunk list. Chunk offsets follow from the sizes.
type FileEntry struct {
	Path    string     `json:"path"`
	Size    int64      `json:"size"`
	ModTime time.Time  `json:"modTime"`
	Exec    bool       `json:"exec,omitempty"`
	Hash    Hash       `json:"hash"` // BLAKE3-256 of the whole file
	Chunks  []ChunkRef `json:"chunks"`
}

// ChunkRef identifies one chunk of a file.
type ChunkRef struct {
	Hash Hash  `json:"h"`
	Size int32 `json:"s"`
}

// Offsets returns each chunk's offset.
func (f *FileEntry) Offsets() []int64 {
	out := make([]int64, len(f.Chunks))
	var off int64
	for i, c := range f.Chunks {
		out[i] = off
		off += int64(c.Size)
	}
	return out
}

// TotalSize sums the file sizes.
func (m *Manifest) TotalSize() int64 {
	var n int64
	for _, f := range m.Files {
		n += f.Size
	}
	return n
}

// ValidPath reports whether p is a safe relative slash path to write under a
// destination directory on every platform: no absolute paths, no "..", no
// drive letters or alternate data streams, no reserved Windows names, and
// never a staging file name.
func ValidPath(p string) bool {
	if p == "" || len(p) > 4096 || strings.ContainsAny(p, "\\:\x00") || path.Clean(p) != p || strings.HasPrefix(p, "/") {
		return false
	}
	if strings.HasSuffix(p, TempSuffix) {
		return false
	}
	for _, part := range strings.Split(p, "/") {
		if part == "" || part == "." || part == ".." || strings.TrimRight(part, ". ") != part {
			return false // Windows silently strips trailing dots and spaces
		}
	}
	return filepath.IsLocal(filepath.FromSlash(p))
}

// Validate checks a manifest received from a peer.
func (m *Manifest) Validate() error {
	if m.Version != ManifestVersion {
		return fmt.Errorf("transfer: unsupported manifest version %d", m.Version)
	}
	if !ValidPath(m.Name) || strings.Contains(m.Name, "/") {
		return fmt.Errorf("transfer: invalid name %q", m.Name)
	}
	if len(m.Files) > maxFiles || len(m.Dirs) > maxFiles {
		return errors.New("transfer: too many entries")
	}
	// Everything lives under the transfer's own name (the sent file, or the
	// sent directory's tree), so an offer can never write beside it in the
	// destination directory.
	inside := func(p string) bool { return p == m.Name || strings.HasPrefix(p, m.Name+"/") }
	seen := map[string]bool{}
	for _, d := range m.Dirs {
		if !ValidPath(d) || !inside(d) {
			return fmt.Errorf("transfer: invalid directory %q", d)
		}
		seen[strings.ToLower(d)] = true
	}
	for _, f := range m.Files {
		if !ValidPath(f.Path) || !inside(f.Path) {
			return fmt.Errorf("transfer: invalid path %q", f.Path)
		}
		key := strings.ToLower(f.Path) // case-insensitive file systems
		if seen[key] {
			return fmt.Errorf("transfer: duplicate path %q", f.Path)
		}
		seen[key] = true
		var sum int64
		for _, c := range f.Chunks {
			if c.Size <= 0 || c.Size > MaxChunk {
				return fmt.Errorf("transfer: bad chunk size in %q", f.Path)
			}
			sum += int64(c.Size)
		}
		if f.Size < 0 || sum != f.Size {
			return fmt.Errorf("transfer: chunk sizes of %q do not add up", f.Path)
		}
	}
	return nil
}

// Encode returns the manifest's canonical bytes and their BLAKE3 hash.
func (m *Manifest) Encode() ([]byte, Hash, error) {
	b, err := json.Marshal(m)
	if err != nil {
		return nil, Hash{}, err
	}
	return b, HashOf(b), nil
}

// Build scans root (a file or a directory), chunks and hashes every regular
// file, and returns the manifest plus the directory its paths are relative
// to. A directory's own name is the first path element of its entries.
// Symlinks and other special files are skipped.
func Build(root string) (*Manifest, string, error) {
	root, err := filepath.Abs(root)
	if err != nil {
		return nil, "", err
	}
	fi, err := os.Stat(root)
	if err != nil {
		return nil, "", err
	}
	base := filepath.Dir(root)
	m := &Manifest{Version: ManifestVersion, Name: filepath.Base(root), Files: []FileEntry{}}
	if !ValidPath(m.Name) {
		return nil, "", errtag.Tag(fmt.Errorf("transfer: cannot send %q: unsupported name", root), ErrInvalid)
	}
	add := func(p string, fi fs.FileInfo) error {
		rel, err := filepath.Rel(base, p)
		if err != nil {
			return err
		}
		rel = filepath.ToSlash(rel)
		if !ValidPath(rel) {
			return errtag.Tag(fmt.Errorf("transfer: cannot send %q: unsupported file name", p), ErrInvalid)
		}
		fe, err := chunkFile(p)
		if err != nil {
			return err
		}
		fe.Path, fe.ModTime, fe.Exec = rel, modTime(fi.ModTime()), fi.Mode()&0o111 != 0
		m.Files = append(m.Files, fe)
		return nil
	}
	if fi.Mode().IsRegular() {
		if err := add(root, fi); err != nil {
			return nil, "", err
		}
		return m, base, nil
	}
	if !fi.IsDir() {
		return nil, "", errtag.Tag(fmt.Errorf("transfer: %s is not a regular file or directory", root), ErrInvalid)
	}
	err = filepath.WalkDir(root, func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			rel, _ := filepath.Rel(base, p)
			rel = filepath.ToSlash(rel)
			if !ValidPath(rel) {
				return fmt.Errorf("transfer: cannot send %q: unsupported directory name", p)
			}
			m.Dirs = append(m.Dirs, rel)
			return nil
		}
		if !d.Type().IsRegular() || strings.HasSuffix(p, TempSuffix) {
			return nil // symlinks, devices, and our own partial downloads
		}
		info, err := d.Info()
		if err != nil {
			return err
		}
		return add(p, info)
	})
	if err != nil {
		return nil, "", err
	}
	slices.SortFunc(m.Files, func(a, b FileEntry) int { return strings.Compare(a.Path, b.Path) })
	slices.Sort(m.Dirs)
	if len(m.Files) > maxFiles {
		return nil, "", errors.New("transfer: too many files")
	}
	return m, base, nil
}

// modTime is a file time as manifests record it: UTC, truncated to whole
// microseconds. Every supported file system stores that exactly (NTFS keeps
// 100ns units, ext4 and btrfs nanoseconds), so a received copy, whose times
// are set from the manifest, builds the identical manifest on any platform
// and can serve as a source of a multi-source transfer.
func modTime(t time.Time) time.Time { return t.UTC().Truncate(time.Microsecond) }

// chunkFile chunks and hashes one file.
func chunkFile(p string) (FileEntry, error) {
	f, err := os.Open(p)
	if err != nil {
		return FileEntry{}, err
	}
	defer f.Close()
	fe := FileEntry{Chunks: []ChunkRef{}}
	h, err := Split(f, func(c Chunk, _ []byte) error {
		fe.Chunks = append(fe.Chunks, ChunkRef{Hash: c.Hash, Size: int32(c.Size)})
		fe.Size += int64(c.Size)
		return nil
	})
	if err != nil {
		return FileEntry{}, fmt.Errorf("transfer: reading %s: %w", p, err)
	}
	fe.Hash = h
	return fe, nil
}

// localChunks indexes the chunks of an existing local file by hash, for
// reuse (delta sync). A missing file yields an empty index.
func localChunks(p string) map[Hash]Chunk {
	out := map[Hash]Chunk{}
	f, err := os.Open(p)
	if err != nil {
		return out
	}
	defer f.Close()
	if fi, err := f.Stat(); err != nil || !fi.Mode().IsRegular() {
		return out
	}
	Split(f, func(c Chunk, _ []byte) error {
		out[c.Hash] = c
		return nil
	})
	return out
}
