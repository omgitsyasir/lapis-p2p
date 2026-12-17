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
	"slices"
	"testing"

	"github.com/omgitsyasir/lapis-p2p/pkg/identity"
	"github.com/omgitsyasir/lapis-p2p/pkg/lapis"
	"github.com/omgitsyasir/lapis-p2p/pkg/node"
	"github.com/omgitsyasir/lapis-p2p/pkg/peers"
)

// cliJSON runs the CLI with --json, requires exit code want and decodes stdout.
func cliJSON[T any](t *testing.T, want int, args ...string) T {
	t.Helper()
	code, out := runCLI(t, "", append(args, "--json")...)
	if code != want {
		t.Fatalf("%v: exit %d, want %d: %s", args, code, want, out)
	}
	var v T
	if err := json.Unmarshal([]byte(out), &v); err != nil {
		t.Fatalf("%v: %q: %v", args, out, err)
	}
	return v
}

type cliError struct {
	Error struct {
		Kind   string `json:"kind"`
		Reason string `json:"reason"`
	} `json:"error"`
}

// cliFails requires the given exit code, error kind and reason.
func cliFails(t *testing.T, code int, kind, reason string, args ...string) {
	t.Helper()
	e := cliJSON[cliError](t, code, args...).Error
	if e.Kind != kind || e.Reason != reason {
		t.Fatalf("%v: kind %q reason %q, want %q %q", args, e.Kind, e.Reason, kind, reason)
	}
}

func testDeviceID(t *testing.T) identity.DeviceID {
	t.Helper()
	id, err := identity.Generate()
	if err != nil {
		t.Fatal(err)
	}
	return id.DeviceID()
}

func TestCLIConfigIfVersionOffline(t *testing.T) {
	cfgHome(t, true)
	const path = "/extensions/com.example.test"
	got := cliJSON[node.ConfigGetResult](t, ExitOK, "config", "get", "device.name", "--with-version")
	if len(got.Version) != 16 || got.Value == nil {
		t.Fatalf("get --with-version: %+v", got)
	}
	if show := cliJSON[node.ConfigGetResult](t, ExitOK, "config", "show", "--with-version"); show.Version != got.Version {
		t.Fatalf("show version %q != %q", show.Version, got.Version)
	}
	set := cliJSON[node.EditOK](t, ExitOK, "config", "set", path, "1", "--if-version", got.Version)
	if !set.OK || len(set.ConfigVersion) != 16 || set.ConfigVersion == got.Version {
		t.Fatalf("set: %+v", set)
	}
	before, err := os.ReadFile(cfgFile(t))
	if err != nil {
		t.Fatal(err)
	}
	cliFails(t, ExitError, "error", "version-mismatch", "config", "set", path, "2", "--if-version", got.Version)
	cliFails(t, ExitError, "error", "version-mismatch", "config", "unset", path, "--if-version", got.Version)
	cliFails(t, ExitError, "error", "version-mismatch", "app", "topics", "set", "com.example", "--all-trusted", "--if-version", got.Version)
	cliFails(t, ExitInvalidConfig, "invalid", "invalid", "config", "set", path, "2", "--if-version", "XYZ")
	if after, _ := os.ReadFile(cfgFile(t)); !bytes.Equal(before, after) {
		t.Fatal("a failed edit changed the file")
	}
	topic := cliJSON[node.AppTopicEditResult](t, ExitOK, "app", "topics", "set", "com.example", "--all-trusted", "--if-version", set.ConfigVersion)
	rm := cliJSON[node.EditOK](t, ExitOK, "app", "topics", "remove", "com.example", "--if-version", topic.ConfigVersion)
	cliFails(t, ExitInvalidConfig, "invalid", "not-found", "app", "topics", "remove", "com.example")
	unset := cliJSON[node.EditOK](t, ExitOK, "config", "unset", path, "--if-version", rm.ConfigVersion)
	now := cliJSON[node.ConfigGetResult](t, ExitOK, "config", "show", "--with-version")
	if unset.ConfigVersion != now.Version {
		t.Fatalf("unset version %q, config is at %q", unset.ConfigVersion, now.Version)
	}
}

func TestCLISharesOffline(t *testing.T) {
	cfgHome(t, true)
	dir := t.TempDir()
	id := testDeviceID(t)
	added := cliJSON[node.ShareEditResult](t, ExitOK, "shares", "add", "s", dir)
	if added.Name != "s" || added.Path != dir || added.Allow == nil || len(added.ConfigVersion) != 16 {
		t.Fatalf("add: %+v", added)
	}
	cliFails(t, ExitError, "error", "exists", "shares", "add", "s", dir)
	cliJSON[node.ShareEditResult](t, ExitOK, "shares", "add", "s", dir, "--replace")
	cliFails(t, ExitInvalidConfig, "invalid", "invalid", "shares", "add", "Bad_Name", dir)
	cliFails(t, ExitInvalidConfig, "invalid", "invalid", "shares", "add", "r", "relative/path")
	allowed := cliJSON[node.ShareEditResult](t, ExitOK, "shares", "allow", "s", "--add", id.String())
	if !slices.Equal(allowed.Allow, []identity.DeviceID{id}) {
		t.Fatalf("allow: %+v", allowed)
	}
	cliFails(t, ExitInvalidConfig, "invalid", "invalid", "shares", "allow", "s")
	cliFails(t, ExitInvalidConfig, "invalid", "invalid", "shares", "allow", "s", "--add", id.String(), "--remove", id.String())
	cliFails(t, ExitInvalidConfig, "invalid", "not-found", "shares", "allow", "nope", "--add", id.String())
	cliFails(t, ExitInvalidConfig, "invalid", "not-found", "services", "allow", "nope", "--add", id.String())
	cliFails(t, ExitError, "error", "version-mismatch", "shares", "remove", "s", "--if-version", added.ConfigVersion)
	for _, args := range [][]string{{"shares"}, {"shares", "list"}} {
		list := cliJSON[[]node.ShareEditResult](t, ExitOK, args...)
		if len(list) != 1 || list[0].Name != "s" || !slices.Equal(list[0].Allow, []identity.DeviceID{id}) {
			t.Fatalf("%v: %+v", args, list)
		}
	}
	cliFails(t, ExitInvalidConfig, "invalid", "not-found", "shares", "remove", "nope")
	if rm := cliJSON[node.EditOK](t, ExitOK, "shares", "remove", "s", "--if-version", allowed.ConfigVersion); !rm.OK {
		t.Fatalf("remove: %+v", rm)
	}
	if list := cliJSON[[]node.ShareEditResult](t, ExitOK, "shares"); len(list) != 0 {
		t.Fatalf("after remove: %+v", list)
	}
}

func TestCLISharesViaDaemon(t *testing.T) {
	home := cfgHome(t, false)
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
	dir := t.TempDir()
	id := testDeviceID(t)
	status := func() node.Status { return cliJSON[node.Status](t, ExitOK, "status") }

	start := status().ConfigVersion
	added := cliJSON[node.ShareEditResult](t, ExitOK, "shares", "add", "s", dir, "--if-version", start)
	if added.ConfigVersion != status().ConfigVersion || len(n.Config().Shares) != 1 {
		t.Fatalf("add: %+v", added)
	}
	cliFails(t, ExitError, "error", "exists", "shares", "add", "s", dir)
	cliFails(t, ExitError, "error", "version-mismatch", "shares", "remove", "s", "--if-version", start)
	cliJSON[node.ShareEditResult](t, ExitOK, "shares", "allow", "s", "--add", id.String())
	if got := n.Config().Shares[0].Allow; !slices.Equal(got, []identity.DeviceID{id}) {
		t.Fatalf("allow: %v", got)
	}
	if list := cliJSON[[]node.ShareEditResult](t, ExitOK, "shares"); len(list) != 1 || list[0].Name != "s" {
		t.Fatalf("list: %+v", list)
	}
	cliJSON[node.EditOK](t, ExitOK, "shares", "remove", "s")
	cliFails(t, ExitInvalidConfig, "invalid", "not-found", "shares", "remove", "s")
	if got := n.Config().Shares; len(got) != 0 {
		t.Fatalf("remove: %v", got)
	}

	if code, out := runCLI(t, "", "expose", "--name", "web", "--target", "127.0.0.1:2283", "--allow", id.String(), "--json"); code != ExitOK {
		t.Fatalf("expose: %d %s", code, out)
	}
	svc := cliJSON[node.ServiceEditResult](t, ExitOK, "services", "allow", "web", "--remove", id.String())
	if svc.Name != "web" || len(svc.Allow) != 0 || len(n.Config().Services[0].Allow) != 0 || svc.ConfigVersion != status().ConfigVersion {
		t.Fatalf("services allow: %+v", svc)
	}

	cliFails(t, ExitError, "error", "version-mismatch", "config", "set", "device.name", "x", "--if-version", start)
	set := cliJSON[node.EditOK](t, ExitOK, "config", "set", "device.name", "x", "--if-version", svc.ConfigVersion)
	if set.ConfigVersion != status().ConfigVersion {
		t.Fatalf("config set version %q", set.ConfigVersion)
	}
	if got := cliJSON[node.ConfigGetResult](t, ExitOK, "config", "get", "device.name", "--with-version"); got.Value != "x" || got.Version != set.ConfigVersion {
		t.Fatalf("get --with-version: %+v", got)
	}
	topic := cliJSON[node.AppTopicEditResult](t, ExitOK, "app", "topics", "set", "com.example", "--all-trusted", "--if-version", set.ConfigVersion)
	rm := cliJSON[node.EditOK](t, ExitOK, "app", "topics", "remove", "com.example", "--if-version", topic.ConfigVersion)
	if rm.ConfigVersion != status().ConfigVersion {
		t.Fatalf("topics remove version %q", rm.ConfigVersion)
	}
}

func TestCLIServicesListDefault(t *testing.T) {
	cfgHome(t, true)
	if code, out := runCLI(t, "", "expose", "--name", "web", "--target", "127.0.0.1:2283", "--allow-all-trusted", "--json"); code != ExitOK {
		t.Fatalf("expose: %d %s", code, out)
	}
	code, short := runCLI(t, "", "services", "--json")
	code2, long := runCLI(t, "", "services", "list", "--json")
	if code != ExitOK || code2 != ExitOK || short != long {
		t.Fatalf("services %d %s / services list %d %s", code, short, code2, long)
	}
	var keys map[string]json.RawMessage
	if err := json.Unmarshal([]byte(short), &keys); err != nil {
		t.Fatal(err)
	}
	var l node.ServicesList
	if err := json.Unmarshal([]byte(short), &l); err != nil {
		t.Fatal(err)
	}
	if len(keys) != 3 || len(l.Exposed) != 1 || l.Exposed[0].Name != "web" || l.Available == nil || l.Forwards == nil {
		t.Fatalf("shape: %s", short)
	}
}

func TestPeersRemoveIfRoleCLI(t *testing.T) {
	id := testDeviceID(t).String()
	// check runs the same steps offline and through a daemon.
	check := func(t *testing.T) {
		cliJSON[peers.Status](t, ExitOK, "peers", "add", id)
		list := func() []peers.Status { return cliJSON[[]peers.Status](t, ExitOK, "peers", "list") }
		cliFails(t, ExitError, "error", "role-mismatch", "peers", "remove", id, "--if-role", "admin")
		if len(list()) != 1 {
			t.Fatalf("peer not kept: %+v", list())
		}
		cliJSON[map[string]bool](t, ExitOK, "peers", "remove", id, "--if-role", "restricted")
		if len(list()) != 0 {
			t.Fatalf("peer not removed: %+v", list())
		}
	}
	t.Run("offline", func(t *testing.T) {
		cfgHome(t, true)
		check(t)
	})
	t.Run("daemon", func(t *testing.T) {
		home := cfgHome(t, false)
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
		check(t)
		cliFails(t, ExitError, "error", "invite-too-large", "pair", "--invite", "--no-wait", "--max-bytes", "10")
	})
}
