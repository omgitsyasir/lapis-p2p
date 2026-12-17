// Copyright (C) 2026 The lapis-p2p Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package config

import (
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
)

func TestProtectedDirectory(t *testing.T) {
	base := t.TempDir()
	p := &Paths{ConfigDir: filepath.Join(base, "cfg", "p"), StateDir: filepath.Join(base, "state", "p")}
	if err := p.EnsureDirs(); err != nil {
		t.Fatal(err)
	}
	received := filepath.Join(p.StateDir, "received")
	check := func(p *Paths, dir string, want bool) {
		t.Helper()
		if got := p.ProtectedDirectory(dir); got != want {
			t.Errorf("ProtectedDirectory(%q) = %v, want %v", dir, got, want)
		}
	}
	for _, d := range []string{
		p.ConfigDir, p.StateDir, base, filepath.Join(base, "cfg"),
		filepath.Join(p.ConfigDir, "x"), filepath.Join(p.StateDir, "transfers"),
		filepath.Join(received, "..", "transfers"), "relative/dir", "",
	} {
		check(p, d, true)
	}
	for _, d := range []string{received, filepath.Join(received, "blobs"), t.TempDir(), p.ConfigDir + "-other"} {
		check(p, d, false)
	}

	// --home puts the state directory inside the config directory.
	home, err := ResolvePaths(t.TempDir(), "p")
	if err != nil {
		t.Fatal(err)
	}
	check(home, filepath.Join(home.StateDir, "received"), false)
	check(home, filepath.Join(home.ConfigDir, "x"), true)

	// A symlink into the profile, with a part that does not exist yet.
	link := filepath.Join(t.TempDir(), "link")
	if err := os.Symlink(p.ConfigDir, link); err == nil {
		check(p, link, true)
		check(p, filepath.Join(link, "new", "sub"), true)
	} else {
		t.Logf("symlinks unavailable: %v", err)
	}

	// Windows and macOS file systems ignore case.
	if runtime.GOOS == "windows" || runtime.GOOS == "darwin" {
		check(p, strings.ToUpper(p.ConfigDir), true)
		check(p, filepath.Join(strings.ToUpper(p.ConfigDir), "new"), true)
		check(p, strings.ToUpper(base), true)
	}
	if runtime.GOOS == "windows" {
		check(p, p.ConfigDir+". ", true)
	}
}
