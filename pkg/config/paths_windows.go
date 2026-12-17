// Copyright (C) 2026 The lapis-p2p Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

//go:build windows

package config

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"os"
	"path/filepath"
	"strings"
)

func defaultDirs(profile string) (configDir, stateDir string, err error) {
	roaming, err := os.UserConfigDir() // %AppData%
	if err != nil {
		return "", "", err
	}
	local := os.Getenv("LocalAppData")
	if local == "" {
		return "", "", errors.New("%LocalAppData% is not set")
	}
	return filepath.Join(roaming, "lapis-p2p", profile), filepath.Join(local, "lapis-p2p", profile), nil
}

// pathKey is the form of a path used for comparisons: Windows ignores case,
// the \\?\ prefix and trailing dots and spaces of a name.
func pathKey(p string) string {
	parts := strings.Split(strings.TrimPrefix(filepath.Clean(p), `\\?\`), `\`)
	for i, s := range parts {
		parts[i] = strings.TrimRight(s, ". ")
	}
	return strings.ToLower(strings.Join(parts, `\`))
}

// controlAddress returns a named pipe path. Pipe names are machine-global, so
// the name includes a hash of the (per-user) profile directory; the pipe's
// security descriptor, not its name, is what restricts access.
func controlAddress(_ bool, configDir, profile string) (string, error) {
	sum := sha256.Sum256([]byte(strings.ToLower(filepath.Clean(configDir))))
	return `\\.\pipe\lapis-p2p-` + hex.EncodeToString(sum[:8]) + "-" + profile, nil
}
