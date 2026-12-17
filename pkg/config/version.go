// Copyright (C) 2026 The lapis-p2p Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package config

import (
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"

	"lukechampine.com/blake3"
)

// versionLen is the length of a config version in hex characters.
const versionLen = 16

// VersionOf returns the config version of a config file's bytes: the first 16
// lowercase hex characters of their BLAKE3-256 hash. It is neither secret nor
// an authenticator.
func VersionOf(data []byte) string {
	sum := blake3.Sum256(data)
	return hex.EncodeToString(sum[:versionLen/2])
}

// ValidVersion reports whether s has the form of a config version (16
// lowercase hex characters).
func ValidVersion(s string) bool {
	if len(s) != versionLen {
		return false
	}
	for _, r := range s {
		if (r < '0' || r > '9') && (r < 'a' || r > 'f') {
			return false
		}
	}
	return true
}

// LoadVersioned is Load that also returns the version of the bytes read.
func LoadVersioned(path string) (*Config, string, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, "", fmt.Errorf("config: %w", err)
	}
	c, err := Parse(data)
	if err != nil {
		return nil, "", fmt.Errorf("config: %s: %w", path, err)
	}
	return c, VersionOf(data), nil
}

// SaveVersioned is Save that also returns the version of the bytes written.
func SaveVersioned(path string, c *Config) (string, error) {
	c.normalize()
	if err := c.Validate(); err != nil {
		return "", fmt.Errorf("config: refusing to save invalid config: %w", err)
	}
	data, err := json.MarshalIndent(c, "", "  ")
	if err != nil {
		return "", fmt.Errorf("config: %w", err)
	}
	data = append(data, '\n')
	if err := WriteFileAtomic(path, data, 0o600); err != nil {
		return "", err
	}
	return VersionOf(data), nil
}

// ErrVersionMismatch means the config changed since the version the caller
// gave.
var ErrVersionMismatch = errors.New("config version mismatch")

// VersionMismatchError is the error CheckVersion returns for a stale version;
// errors.Is(err, ErrVersionMismatch) is true for it.
type VersionMismatchError struct {
	Current  string // the version the config has
	Expected string // the version the caller gave
}

func (e *VersionMismatchError) Error() string {
	return fmt.Sprintf("%v: the config is at version %s, not %s", ErrVersionMismatch, e.Current, e.Expected)
}

// Is makes errors.Is(e, ErrVersionMismatch) true.
func (e *VersionMismatchError) Is(target error) bool { return target == ErrVersionMismatch }

// CheckVersion implements ifVersion: nil if ifVersion is empty or equals
// current, a *FieldError if it is not a version at all, else a
// *VersionMismatchError.
func CheckVersion(current, ifVersion string) error {
	switch {
	case ifVersion == "" || ifVersion == current:
		return nil
	case !ValidVersion(ifVersion):
		return &FieldError{Path: "ifVersion", Message: "must be 16 lowercase hex characters"}
	}
	return &VersionMismatchError{Current: current, Expected: ifVersion}
}
