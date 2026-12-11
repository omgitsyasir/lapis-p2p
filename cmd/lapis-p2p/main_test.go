// Copyright (C) 2026 The lapis-p2p Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package main

import (
	"bytes"
	"encoding/json"
	"os"
	"strings"
	"testing"

	"github.com/omgitsyasir/lapis-p2p/pkg/control"
)

// TestExitCodes pins the CLI's exit-code and JSON-output contract.
func TestExitCodes(t *testing.T) {
	home, err := os.MkdirTemp("", "lp2p")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(home) })
	t.Setenv("LAPIS_P2P_HOME", home)
	t.Setenv("LAPIS_P2P_PROFILE", "")

	cases := []struct {
		args     []string
		code     int
		jsonKind string // expected error kind, "" for success
	}{
		{[]string{"config", "show", "--json"}, ExitNotInitialized, "not_initialized"},
		{[]string{"init", "--json"}, ExitOK, ""},
		{[]string{"init", "--json"}, ExitOK, ""},
		{[]string{"status", "--json"}, ExitNotRunning, "daemon_not_running"},
		{[]string{"config", "set", "mesh.mtu", "10", "--json"}, ExitInvalidConfig, "invalid"},
		{[]string{"config", "set", "mesh.enabled", "true", "--json"}, ExitOK, ""},
		{[]string{"config", "get", "mesh.enabled", "--json"}, ExitOK, ""},
		{[]string{"--profile", "BAD", "init", "--json"}, ExitUsage, "usage"},
		{[]string{"nonsense", "--json"}, ExitUsage, "usage"},
		{[]string{"capabilities", "--json"}, ExitOK, ""},
		{[]string{"schema", "config"}, ExitOK, ""},
		{[]string{"version", "--json"}, ExitOK, ""},
	}
	for _, tc := range cases {
		var out, errOut bytes.Buffer
		code := run(tc.args, &out, &errOut)
		name := strings.Join(tc.args, " ")
		if code != tc.code {
			t.Errorf("%s: exit %d, want %d (stdout %q, stderr %q)", name, code, tc.code, out.String(), errOut.String())
			continue
		}
		var v map[string]any
		if err := json.Unmarshal(out.Bytes(), &v); err != nil {
			if tc.args[0] == "config" && tc.args[1] == "get" {
				continue // scalar JSON value
			}
			t.Errorf("%s: stdout is not one JSON object: %q", name, out.String())
			continue
		}
		e, isErr := v["error"].(map[string]any)
		if (tc.jsonKind != "") != isErr || (isErr && e["kind"] != tc.jsonKind) {
			t.Errorf("%s: got %v, want error kind %q", name, v, tc.jsonKind)
		}
	}
}

func TestClassifyAuthFailed(t *testing.T) {
	code, kind := classify(control.Errorf(control.CodeAuthFailed, "pairing: wrong code"))
	if code != ExitAuth || kind != "auth_failed" {
		t.Fatalf("got %d %q", code, kind)
	}
	if code, _ := classify(control.Errorf(control.CodeInvalidParams, "x")); code != ExitInvalidConfig {
		t.Fatalf("invalid params → %d", code)
	}
}
