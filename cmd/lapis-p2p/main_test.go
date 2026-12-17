// Copyright (C) 2026 The lapis-p2p Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/omgitsyasir/lapis-p2p/pkg/control"
	"github.com/omgitsyasir/lapis-p2p/pkg/lapis"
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

func TestJSONErrorReason(t *testing.T) {
	run := func(jsonMode bool, err error) (int, string, string) {
		var out, errOut bytes.Buffer
		a := &App{Globals: &Globals{JSON: jsonMode}, stdout: &out, stderr: &errOut}
		return a.fail(err), out.String(), errOut.String()
	}

	code, out, _ := run(true, control.ReasonError(control.ReasonWrongCode, "pairing: wrong code"))
	var v struct {
		Error map[string]any `json:"error"`
	}
	if err := json.Unmarshal([]byte(out), &v); err != nil {
		t.Fatalf("not JSON: %q", out)
	}
	if code != ExitAuth || v.Error["kind"] != "auth_failed" || v.Error["reason"] != "wrong-code" ||
		v.Error["message"] != "rpc error -32004: pairing: wrong code" || v.Error["exitCode"] != float64(ExitAuth) {
		t.Fatalf("code %d, error %v", code, v.Error)
	}

	for _, err := range []error{errors.New("plain"), control.Errorf(control.CodeConflict, "no reason")} {
		_, out, _ := run(true, err)
		if strings.Contains(out, `"reason"`) {
			t.Errorf("unexpected reason for %v: %s", err, out)
		}
	}

	code, out, errOut := run(false, control.ReasonError(control.ReasonWrongCode, "pairing: wrong code"))
	if code != ExitAuth || out != "" || errOut != "lapis-p2p: rpc error -32004: pairing: wrong code\n" {
		t.Fatalf("plain mode: code %d stdout %q stderr %q", code, out, errOut)
	}
}

func TestJSONErrorReasonFromDaemon(t *testing.T) {
	home, err := os.MkdirTemp("", "lp2p")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(home) })
	t.Setenv("LAPIS_P2P_HOME", home)
	t.Setenv("LAPIS_P2P_PROFILE", "")

	n, err := lapis.Open(filepath.Join(home, "default"), lapis.WithControlSocket(true), lapis.WithConfig(func(c *lapis.Config) error {
		c.Listen.Addresses = []string{"quic://127.0.0.1:0", "tcp://127.0.0.1:0"}
		c.Discovery.Local.Enabled = false
		c.NAT.UPnP, c.NAT.NATPMP = false, false
		return nil
	}))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { n.Close() })

	var out, errOut bytes.Buffer
	if code := run([]string{"approve", "nope", "--json"}, &out, &errOut); code != ExitInvalidConfig {
		t.Fatalf("approve: exit %d, stdout %q stderr %q", code, out.String(), errOut.String())
	}
	var v struct {
		Error map[string]any `json:"error"`
	}
	if err := json.Unmarshal(out.Bytes(), &v); err != nil || v.Error["kind"] != "invalid" || v.Error["reason"] != "not-found" {
		t.Fatalf("approve: %q (%v)", out.String(), err)
	}

	out.Reset()
	errOut.Reset()
	if code := run([]string{"transfers", "--json"}, &out, &errOut); code != ExitOK || strings.Contains(out.String(), `"error"`) {
		t.Fatalf("transfers: exit %d, stdout %q stderr %q", code, out.String(), errOut.String())
	}
}
