// Copyright (C) 2026 The lapis-p2p Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

//go:build !windows

package config

import (
	"fmt"
	"os"
	"path/filepath"
)

// maxSocketPath is the portable limit for sockaddr_un.sun_path (104 on BSDs, 108 on Linux).
const maxSocketPath = 104

func defaultDirs(profile string) (configDir, stateDir string, err error) {
	cfgBase, err := os.UserConfigDir() // $XDG_CONFIG_HOME or ~/.config
	if err != nil {
		return "", "", err
	}
	stateBase := os.Getenv("XDG_STATE_HOME")
	if !filepath.IsAbs(stateBase) {
		home, err := os.UserHomeDir()
		if err != nil {
			return "", "", err
		}
		stateBase = filepath.Join(home, ".local", "state")
	}
	return filepath.Join(cfgBase, "lapis-p2p", profile), filepath.Join(stateBase, "lapis-p2p", profile), nil
}

func controlAddress(customHome bool, configDir, profile string) (string, error) {
	var p string
	if !customHome {
		if rt := os.Getenv("XDG_RUNTIME_DIR"); filepath.IsAbs(rt) {
			p = filepath.Join(rt, "lapis-p2p", profile+".sock")
		}
	}
	if p == "" {
		p = filepath.Join(configDir, "control.sock")
	}
	if len(p) >= maxSocketPath {
		return "", fmt.Errorf("control socket path too long (%d bytes, max %d): %s; use a shorter --home", len(p), maxSocketPath-1, p)
	}
	return p, nil
}
