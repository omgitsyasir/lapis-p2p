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
	"path"
	"strings"
)

// ErrUnsafeDestination ends an incoming transfer whose destination holds a
// symbolic link, junction or mount point below the destination directory.
var ErrUnsafeDestination = errors.New("transfer: unsafe destination")

// nameSurrogate is the reparse tag bit tested by IsReparseTagNameSurrogate:
// the entry stands for another named entity.
const nameSurrogate = 0x20000000

// isSurrogate reports a reparse tag of the link kind, known or not.
func isSurrogate(tag uint32) bool { return tag&nameSurrogate != 0 }

// isLink reports whether the entry name of p, described by fi (its Lstat),
// redirects elsewhere. Reparse points that do not (cloud files, deduplicated
// or compressed files) are not links.
func isLink(p *os.Root, name string, fi fs.FileInfo) (bool, error) {
	if fi.Mode()&fs.ModeSymlink != 0 {
		return true, nil
	}
	tag, err := reparseTag(p, name)
	return isSurrogate(tag), err
}

// plainFile reports a regular file, or one behind a reparse point that is not
// a link.
func plainFile(m fs.FileMode) bool { return m.Type()&^fs.ModeIrregular == 0 }

func unsafeEntry(rel, what string) error {
	return permanent("%w: %q %s; links below the destination directory are never followed (remove it, or route or approve the transfer into its target directory)",
		ErrUnsafeDestination, rel, what)
}

// lstatEntry describes the entry name of p without following it: nil if it is
// missing, an error if it is a link. rel names it in errors.
func lstatEntry(p *os.Root, name, rel string) (fs.FileInfo, error) {
	fi, err := p.Lstat(name)
	if errors.Is(err, fs.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, permanent("transfer: %w", err)
	}
	link, err := isLink(p, name, fi)
	if errors.Is(err, fs.ErrNotExist) {
		return nil, nil // gone since the Lstat
	}
	if err != nil {
		return nil, permanent("transfer: %s: %w", rel, err)
	}
	if link {
		return nil, unsafeEntry(rel, "is a symbolic link, junction or mount point")
	}
	return fi, nil
}

// destTree gives handle-relative access below a destination directory. Every
// directory on the way down is checked not to be a link, and everything is
// then done through the handle of the checked directory.
type destTree struct {
	root  *os.Root
	names []string   // components of the current directory
	roots []*os.Root // their verified handles
}

// openDest opens the destination directory dir, which may itself be, or lie
// behind, a link the user chose. Without create a missing dir is (nil, nil).
func openDest(dir string, create bool) (*destTree, error) {
	if create {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			return nil, permanent("transfer: %w", err)
		}
	}
	root, err := os.OpenRoot(dir)
	if !create && errors.Is(err, fs.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, permanent("transfer: %w", err)
	}
	return &destTree{root: root}, nil
}

func (t *destTree) Close() {
	t.pop(0)
	t.root.Close()
}

// pop closes all but the first n directory handles.
func (t *destTree) pop(n int) {
	for _, r := range t.roots[n:] {
		r.Close()
	}
	t.names, t.roots = t.names[:n], t.roots[:n]
}

// dir returns the handle of the directory rel (a clean slash path), valid
// until the next call. With create missing directories are made; without it a
// missing one is (nil, nil).
func (t *destTree) dir(rel string, create bool) (*os.Root, error) {
	var parts []string
	if rel != "." {
		parts = strings.Split(rel, "/")
	}
	keep := 0
	for keep < len(parts) && keep < len(t.names) && parts[keep] == t.names[keep] {
		keep++
	}
	t.pop(keep)
	p := t.root
	if keep > 0 {
		p = t.roots[keep-1]
	}
	for i := keep; i < len(parts); i++ {
		name, at := parts[i], path.Join(parts[:i+1]...)
		fi, err := lstatEntry(p, name, at)
		if err != nil {
			return nil, err
		}
		if fi == nil {
			if !create {
				return nil, nil
			}
			if err := p.Mkdir(name, 0o755); err != nil && !errors.Is(err, fs.ErrExist) {
				return nil, permanent("transfer: %w", err)
			}
			if fi, err = lstatEntry(p, name, at); err != nil {
				return nil, err
			}
		}
		if fi == nil || !fi.IsDir() {
			return nil, permanent("transfer: %q is not a directory", at)
		}
		sub, err := p.OpenRoot(name)
		if err != nil {
			return nil, permanent("transfer: %w", err)
		}
		// OpenRoot follows a link put there since the Lstat.
		if sfi, err := sub.Stat("."); err != nil || !os.SameFile(fi, sfi) {
			sub.Close()
			return nil, unsafeEntry(at, "changed while it was opened")
		}
		t.names, t.roots = append(t.names, name), append(t.roots, sub)
		p = sub
	}
	return p, nil
}

// entry is lstatEntry for a name that is to be a file.
func (t *destTree) entry(p *os.Root, name, rel string) (fs.FileInfo, error) {
	fi, err := lstatEntry(p, name, rel)
	if fi != nil && fi.IsDir() {
		return nil, permanent("transfer: %q is a directory", rel)
	}
	return fi, err
}

// staging opens the staging file name of p for writing. An existing one is
// kept (resume) unless it is not a plain file of its own: a hard link would
// make the writes change the other name's content.
func (t *destTree) staging(p *os.Root, name, rel string) (*os.File, error) {
	fi, err := t.entry(p, name, rel)
	if err != nil {
		return nil, err
	}
	if fi != nil && plainFile(fi.Mode()) {
		f, err := p.OpenFile(name, os.O_RDWR, 0)
		if err != nil {
			return nil, permanent("transfer: %w", err)
		}
		sfi, err := f.Stat()
		if err != nil || !os.SameFile(fi, sfi) {
			f.Close()
			return nil, unsafeEntry(rel, "changed while it was opened")
		}
		n, err := linkCount(f)
		if err != nil {
			f.Close()
			return nil, permanent("transfer: %w", err)
		}
		if n <= 1 && plainFile(sfi.Mode()) {
			return f, nil
		}
		f.Close()
	}
	if fi != nil {
		if err := p.Remove(name); err != nil {
			return nil, permanent("transfer: %w", err)
		}
	}
	f, err := p.OpenFile(name, os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o644)
	if err != nil {
		return nil, permanent("transfer: %w", err)
	}
	return f, nil
}

// preflight refuses links anywhere the unfinished part of man would go, before
// anything is written.
func (t *destTree) preflight(man *Manifest, done Bitmap) error {
	for _, d := range man.Dirs {
		if _, err := t.dir(d, false); err != nil {
			return err
		}
	}
	for i, f := range man.Files {
		if done.Has(i) {
			continue
		}
		p, err := t.dir(path.Dir(f.Path), false)
		if err != nil {
			return err
		}
		if p == nil {
			continue
		}
		base := path.Base(f.Path)
		if _, err := t.entry(p, base, f.Path); err != nil {
			return err
		}
		if _, err := t.entry(p, base+TempSuffix, f.Path+TempSuffix); err != nil {
			return err
		}
	}
	return nil
}
