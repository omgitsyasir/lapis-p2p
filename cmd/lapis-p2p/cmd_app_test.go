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
	"path/filepath"
	"strings"
	"testing"

	"github.com/omgitsyasir/lapis-p2p/pkg/config"
	"github.com/omgitsyasir/lapis-p2p/pkg/lapis"
)

func TestAppCLI(t *testing.T) {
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
	closed := false
	t.Cleanup(func() {
		if !closed {
			n.Close()
		}
	})

	do := func(args ...string) (int, string, string) {
		t.Helper()
		var out, errOut bytes.Buffer
		code := run(args, &out, &errOut)
		return code, out.String(), errOut.String()
	}
	errReason := func(out string) (kind, reason string) {
		var v struct {
			Error map[string]any `json:"error"`
		}
		if err := json.Unmarshal([]byte(out), &v); err != nil {
			t.Fatalf("not a JSON error: %q", out)
		}
		kind, _ = v.Error["kind"].(string)
		reason, _ = v.Error["reason"].(string)
		return
	}

	// Topics through the daemon.
	if code, out, e := do("app", "topics", "set", "com.example.app", "--all-trusted", "--json"); code != ExitOK {
		t.Fatalf("topics set: %d %q %q", code, out, e)
	}
	code, out, e := do("app", "topics", "--json")
	var list []config.AppTopicConfig
	if code != ExitOK || json.Unmarshal([]byte(out), &list) != nil || len(list) != 1 || list[0].Topic != "com.example.app" || !list[0].AllowAllTrusted {
		t.Fatalf("topics list: %d %q %q", code, out, e)
	}
	if code, out, _ := do("app", "topics"); code != ExitOK || !strings.Contains(out, "com.example.app") {
		t.Fatalf("human list: %d %q", code, out)
	}
	if code, out, e := do("app", "topics", "remove", "com.example.app", "--json"); code != ExitOK {
		t.Fatalf("topics remove: %d %q %q", code, out, e)
	}
	code, out, _ = do("app", "topics", "remove", "com.example.app", "--json")
	if kind, reason := errReason(out); code != ExitInvalidConfig || kind != "invalid" || reason != "not-found" {
		t.Fatalf("remove again: %d %q", code, out)
	}

	// send: bad peer, bad JSON, no allow flags.
	code, out, _ = do("app", "send", "nobody", "com.example.app", "{}", "--json")
	if _, reason := errReason(out); code != ExitInvalidConfig || reason != "unknown-peer" {
		t.Fatalf("send to unknown peer: %d %q", code, out)
	}
	code, out, _ = do("app", "send", "x", "t", "not-json", "--json")
	if kind, _ := errReason(out); code != ExitInvalidConfig || kind != "invalid" {
		t.Fatalf("send with bad JSON: %d %q", code, out)
	}
	code, out, _ = do("app", "topics", "set", "t", "--json")
	if kind, _ := errReason(out); code != ExitUsage || kind != "usage" {
		t.Fatalf("topics set without who: %d %q", code, out)
	}

	// events --topic is accepted by the parser.
	if code, out, _ := do("events", "--help"); code != ExitOK || !strings.Contains(out, "--topic") {
		t.Fatalf("events --help: %d %q", code, out)
	}

	// With the daemon stopped, topics are edited and read in the config file.
	if err := n.Close(); err != nil {
		t.Log(err)
	}
	closed = true
	if code, out, e := do("app", "topics", "set", "com.example.off", "--role", "full,admin", "--json"); code != ExitOK {
		t.Fatalf("offline set: %d %q %q", code, out, e)
	}
	code, out, e = do("app", "topics", "--json")
	list = nil
	if code != ExitOK || json.Unmarshal([]byte(out), &list) != nil || len(list) != 1 || list[0].Topic != "com.example.off" || len(list[0].Roles) != 2 {
		t.Fatalf("offline list: %d %q %q", code, out, e)
	}
	if code, out, _ := do("app", "topics", "remove", "com.example.off", "--json"); code != ExitOK {
		t.Fatalf("offline remove: %d %q", code, out)
	}
	// send needs the daemon.
	if code, _, _ := do("app", "send", "x", "t", "{}", "--json"); code != ExitNotRunning {
		t.Fatalf("send without a daemon: exit %d", code)
	}
}
