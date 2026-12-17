// Copyright (C) 2026 The lapis-p2p Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package config

import (
	"bytes"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"testing"
)

func TestConfigVersionOfSavedBytes(t *testing.T) {
	path := filepath.Join(t.TempDir(), "config.json")
	save := func(c *Config) string {
		t.Helper()
		v, err := SaveVersioned(path, c)
		if err != nil {
			t.Fatal(err)
		}
		data, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		if v != VersionOf(data) || !ValidVersion(v) {
			t.Fatalf("version %q, file has %q", v, VersionOf(data))
		}
		if _, got, err := LoadVersioned(path); err != nil || got != v {
			t.Fatalf("LoadVersioned: %q, %v; want %q", got, err, v)
		}
		return v
	}
	c := Default()
	v1 := save(c)
	if again := save(c); again != v1 {
		t.Fatalf("same config, versions %q and %q", v1, again)
	}
	c.Device.Name = "other"
	if v2 := save(c); v2 == v1 {
		t.Fatal("version did not change with device.name")
	}
}

func TestLoadVersionedHashesDiskBytes(t *testing.T) {
	path := filepath.Join(t.TempDir(), "config.json")
	pretty, err := json.Marshal(Default())
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, pretty, 0o600); err != nil { // compact: not what Save writes
		t.Fatal(err)
	}
	c, v, err := LoadVersioned(path)
	if err != nil {
		t.Fatal(err)
	}
	if v != VersionOf(pretty) {
		t.Fatalf("version %q, want the hash of the raw bytes %q", v, VersionOf(pretty))
	}
	if _, err := Load(path); err != nil {
		t.Fatal(err)
	}
	if after, err := os.ReadFile(path); err != nil || !bytes.Equal(after, pretty) {
		t.Fatalf("Load rewrote the file (%v)", err)
	}
	saved, err := SaveVersioned(path, c)
	if err != nil {
		t.Fatal(err)
	}
	if saved == v {
		t.Fatal("canonical form should have another version")
	}
}

func TestCheckVersion(t *testing.T) {
	const cur = "0123456789abcdef"
	for _, tc := range []struct {
		name, ifVersion string
		malformed       bool
		mismatch        bool
	}{
		{name: "empty", ifVersion: ""},
		{name: "equal", ifVersion: cur},
		{name: "15 chars", ifVersion: cur[:15], malformed: true},
		{name: "17 chars", ifVersion: cur + "0", malformed: true},
		{name: "uppercase", ifVersion: "0123456789ABCDEF", malformed: true},
		{name: "not hex", ifVersion: "0123456789abcdeg", malformed: true},
		{name: "stale", ifVersion: "fedcba9876543210", mismatch: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := CheckVersion(cur, tc.ifVersion)
			var field *FieldError
			var stale *VersionMismatchError
			switch {
			case tc.malformed:
				if !errors.As(err, &field) || field.Path != "ifVersion" || errors.Is(err, ErrVersionMismatch) {
					t.Fatalf("err = %v", err)
				}
			case tc.mismatch:
				if !errors.Is(err, ErrVersionMismatch) || !errors.As(err, &stale) || stale.Current != cur || stale.Expected != tc.ifVersion {
					t.Fatalf("err = %#v", err)
				}
			case err != nil:
				t.Fatal(err)
			}
			if tc.ifVersion != "" && ValidVersion(tc.ifVersion) == tc.malformed {
				t.Fatalf("ValidVersion(%q) disagrees", tc.ifVersion)
			}
		})
	}
}
