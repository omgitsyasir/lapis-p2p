// Copyright (C) 2026 The lapis-p2p Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package config

import (
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"runtime"
	"strings"
)

// DefaultProfile is used when no --profile is given.
const DefaultProfile = "default"

var profileRE = regexp.MustCompile(`^[a-z0-9][a-z0-9._-]{0,63}$`)

// ValidateProfileName checks a profile name: lower-case letters, digits, '.',
// '_' and '-', starting with a letter or digit, at most 64 characters.
func ValidateProfileName(name string) error {
	if !profileRE.MatchString(name) {
		return fmt.Errorf("invalid profile name %q: must match %s", name, profileRE)
	}
	return nil
}

// Paths is the on-disk layout of one profile.
type Paths struct {
	Profile   string `json:"profile"`
	ConfigDir string `json:"configDir"`
	StateDir  string `json:"stateDir"`

	ConfigFile      string `json:"configFile"`
	CertFile        string `json:"certFile"`
	KeyFile         string `json:"keyFile"`
	TokenFile       string `json:"tokenFile" desc:"Bearer token for the localhost HTTP API."`
	LockFile        string `json:"lockFile"`
	HTTPAddressFile string `json:"httpAddressFile" desc:"Written by the daemon with the bound HTTP API address."`

	// ControlAddress is a Unix socket path (Linux) or a named pipe path (Windows).
	ControlAddress string `json:"controlAddress"`
}

// ResolvePaths computes the layout for profile. If home is non-empty every
// file lives under home/<profile> (tests, portable installs, sandboxed apps);
// otherwise the platform's standard per-user directories are used.
func ResolvePaths(home, profile string) (*Paths, error) {
	if err := ValidateProfileName(profile); err != nil {
		return nil, err
	}
	var configDir, stateDir string
	if home != "" {
		abs, err := filepath.Abs(home)
		if err != nil {
			return nil, err
		}
		configDir = filepath.Join(abs, profile)
		stateDir = filepath.Join(configDir, "state")
	} else {
		var err error
		if configDir, stateDir, err = defaultDirs(profile); err != nil {
			return nil, fmt.Errorf("resolve profile directories: %w", err)
		}
	}
	ctl, err := controlAddress(home != "", configDir, profile)
	if err != nil {
		return nil, err
	}
	return &Paths{
		Profile:         profile,
		ConfigDir:       configDir,
		StateDir:        stateDir,
		ConfigFile:      filepath.Join(configDir, "config.json"),
		CertFile:        filepath.Join(configDir, "cert.pem"),
		KeyFile:         filepath.Join(configDir, "key.pem"),
		TokenFile:       filepath.Join(configDir, "api-token"),
		LockFile:        filepath.Join(configDir, "daemon.lock"),
		HTTPAddressFile: filepath.Join(stateDir, "http-address"),
		ControlAddress:  ctl,
	}, nil
}

// EnsureDirs creates the profile directories with owner-only permissions.
func (p *Paths) EnsureDirs() error {
	for _, d := range []string{p.ConfigDir, p.StateDir} {
		if err := os.MkdirAll(d, 0o700); err != nil {
			return err
		}
	}
	return nil
}

// ProtectedDirectory reports whether dir must not receive routed transfers:
// a relative path, the profile's config or state directory, a parent of
// either, or a path inside them other than below <state>/received. Both the
// written and the symlink-resolved forms are checked; either one protects.
func (p *Paths) ProtectedDirectory(dir string) bool {
	if !filepath.IsAbs(dir) {
		return true
	}
	return protectedForm(filepath.Clean(dir), p.ConfigDir, p.StateDir) ||
		protectedForm(resolveExisting(dir), resolveExisting(p.ConfigDir), resolveExisting(p.StateDir))
}

func protectedForm(dir, configDir, stateDir string) bool {
	switch {
	case within(configDir, dir) || within(stateDir, dir):
		return true
	case within(dir, filepath.Join(stateDir, "received")):
		return false // the default destination, even below ConfigDir (--home)
	}
	return within(dir, configDir) || within(dir, stateDir)
}

// within reports whether p is base or lies below it.
func within(p, base string) bool {
	k, b := pathKey(p), pathKey(base)
	sep := string(filepath.Separator)
	return k == b || strings.HasPrefix(k, strings.TrimSuffix(b, sep)+sep)
}

// resolveExisting resolves symlinks in the longest existing part of p; the
// rest (a directory not created yet) is appended unchanged.
func resolveExisting(p string) string {
	p = filepath.Clean(p)
	rest := ""
	for q := p; ; {
		if r, err := filepath.EvalSymlinks(q); err == nil {
			return filepath.Join(r, rest)
		}
		parent := filepath.Dir(q)
		if parent == q {
			return p
		}
		rest = filepath.Join(filepath.Base(q), rest)
		q = parent
	}
}

func isWindows() bool { return runtime.GOOS == "windows" }
