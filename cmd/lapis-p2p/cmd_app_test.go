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
	"time"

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

// TestAppCLIQueue drives the queue commands against an offline peer.
func TestAppCLIQueue(t *testing.T) {
	home, err := os.MkdirTemp("", "lp2p")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(home) })
	t.Setenv("LAPIS_P2P_HOME", home)
	t.Setenv("LAPIS_P2P_PROFILE", "")

	quiet := func(c *lapis.Config) error {
		c.Listen.Addresses = []string{"quic://127.0.0.1:0"}
		c.Discovery.Local.Enabled = false
		c.NAT.UPnP, c.NAT.NATPMP = false, false
		return nil
	}
	// The other node only lends its identity; it is offline.
	other, err := lapis.Open(filepath.Join(home, "other"), lapis.WithConfig(quiet))
	if err != nil {
		t.Fatal(err)
	}
	peerID := other.ID()
	other.Close()

	n, err := lapis.Open(filepath.Join(home, "default"), lapis.WithControlSocket(true), lapis.WithConfig(quiet))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { n.Close() })
	if _, err := n.AddPeer(t.Context(), lapis.PeerSpec{ID: peerID, Name: "bob", Addresses: []string{"quic://127.0.0.1:1"}}); err != nil {
		t.Fatal(err)
	}

	do := func(args ...string) (int, string, string) {
		t.Helper()
		var out, errOut bytes.Buffer
		code := run(args, &out, &errOut)
		return code, out.String(), errOut.String()
	}

	code, out, e := do("app", "send", "bob", "com.example.app", `{"a":1}`, "--queue", "--ttl", "2h", "--timeout", "0s", "--json")
	var res struct{ ID, State string }
	if code != ExitOK || json.Unmarshal([]byte(out), &res) != nil || res.State != "queued" || res.ID == "" {
		t.Fatalf("send --queue: %d %q %q", code, out, e)
	}
	if code, out, e := do("app", "send", "bob", "com.example.app", "2", "--queue", "--timeout", "0s"); code != ExitOK || !strings.HasPrefix(out, "Queued ") {
		t.Fatalf("human send: %d %q %q", code, out, e)
	}

	code, out, e = do("app", "pending", "--json")
	var list []struct {
		ID, Peer, Topic      string
		CreatedAt, ExpiresAt time.Time
	}
	if code != ExitOK || json.Unmarshal([]byte(out), &list) != nil || len(list) != 2 || list[0].ID != res.ID || list[0].Peer != peerID.String() {
		t.Fatalf("pending: %d %q %q", code, out, e)
	}
	if ttl := list[0].ExpiresAt.Sub(list[0].CreatedAt); ttl != 2*time.Hour {
		t.Fatalf("ttl %v", ttl)
	}
	if code, out, e := do("app", "pending", "bob"); code != ExitOK || !strings.Contains(out, res.ID) {
		t.Fatalf("human pending: %d %q %q", code, out, e)
	}

	if code, out, e := do("app", "cancel", res.ID, "--json"); code != ExitOK {
		t.Fatalf("cancel: %d %q %q", code, out, e)
	}
	list = nil
	code, out, e = do("app", "pending", "--json")
	if code != ExitOK || json.Unmarshal([]byte(out), &list) != nil || len(list) != 1 || list[0].ID == res.ID {
		t.Fatalf("pending after cancel: %d %q %q", code, out, e)
	}

	errOf := func(out string) (kind, reason string) {
		var v struct {
			Error struct{ Kind, Reason string }
		}
		if err := json.Unmarshal([]byte(out), &v); err != nil {
			t.Fatalf("not a JSON error: %q", out)
		}
		return v.Error.Kind, v.Error.Reason
	}
	code, out, _ = do("app", "cancel", "nope", "--json")
	if _, reason := errOf(out); code != ExitInvalidConfig || reason != "not-found" {
		t.Fatalf("cancel nope: %d %q", code, out)
	}
	for _, ttl := range []string{"200h", "0s"} {
		code, out, _ = do("app", "send", "bob", "com.example.app", "1", "--queue", "--ttl", ttl, "--json")
		if kind, _ := errOf(out); code != ExitInvalidConfig || kind != "invalid" {
			t.Fatalf("--ttl %s: %d %q", ttl, code, out)
		}
	}
}
