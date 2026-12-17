// Copyright (C) 2026 The lapis-p2p Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package main

import (
	"bytes"
	"os"
	"path/filepath"
	"testing"

	"github.com/omgitsyasir/lapis-p2p/pkg/config"
	"github.com/omgitsyasir/lapis-p2p/pkg/lapis"
	"github.com/omgitsyasir/lapis-p2p/pkg/node"
	"github.com/omgitsyasir/lapis-p2p/pkg/transfer"
)

func TestCLITransferRoutesOffline(t *testing.T) {
	home := cfgHome(t, true)
	peer := testDeviceID(t).String()
	dir := t.TempDir()

	set := cliJSON[node.TransferRouteEditResult](t, ExitOK, "transfers", "routes", "set", "t.a", dir, "--from", peer, "--auto-accept")
	if set.Tag != "t.a" || set.Directory != dir || !set.AutoAccept || len(set.ConfigVersion) != 16 {
		t.Fatalf("set: %+v", set)
	}
	for _, args := range [][]string{{"transfers", "routes"}, {"transfers", "routes", "list"}} {
		list := cliJSON[[]config.TransferRouteConfig](t, ExitOK, args...)
		if len(list) != 1 || list[0].Tag != "t.a" || list[0].Directory != dir {
			t.Fatalf("%v: %+v", args, list)
		}
	}
	before, err := os.ReadFile(cfgFile(t))
	if err != nil {
		t.Fatal(err)
	}
	cliFails(t, ExitError, "error", "version-mismatch", "transfers", "routes", "set", "t.b", dir, "--all-trusted", "--if-version", "0000000000000000")
	cliFails(t, ExitError, "error", "version-mismatch", "transfers", "routes", "remove", "t.a", "--if-version", "0000000000000000")
	cliFails(t, ExitInvalidConfig, "invalid", "invalid", "transfers", "routes", "set", "t.b", "relative/dir", "--all-trusted")
	cliFails(t, ExitInvalidConfig, "invalid", "invalid", "transfers", "routes", "set", "t.b", home, "--all-trusted")
	cliFails(t, ExitInvalidConfig, "invalid", "invalid", "transfers", "routes", "set", "Bad", dir, "--all-trusted")
	cliFails(t, ExitInvalidConfig, "invalid", "invalid", "transfers", "routes", "set", "t.b", dir+string(filepath.Separator)+"..", "--all-trusted")
	cliFails(t, ExitInvalidConfig, "invalid", "not-found", "transfers", "routes", "remove", "t.zzz")
	if code, out := runCLI(t, "", "transfers", "routes", "set", "t.b", dir, "--json"); code != ExitUsage || errKind(t, out) != "usage" {
		t.Fatalf("set without senders: %d %s", code, out)
	}
	if after, _ := os.ReadFile(cfgFile(t)); !bytes.Equal(before, after) {
		t.Fatal("a failed edit changed the file")
	}
	rm := cliJSON[node.EditOK](t, ExitOK, "transfers", "routes", "remove", "t.a", "--if-version", set.ConfigVersion)
	if !rm.OK || rm.ConfigVersion == set.ConfigVersion {
		t.Fatalf("remove: %+v", rm)
	}
}

func TestCLITransfersViaDaemon(t *testing.T) {
	home := cfgHome(t, false)
	n, err := lapis.Open(filepath.Join(home, "default"), lapis.WithControlSocket(true), lapis.WithConfig(func(c *lapis.Config) error {
		c.Listen.Addresses = []string{"quic://127.0.0.1:0"}
		c.Discovery.Local.Enabled = false
		c.NAT.UPnP, c.NAT.NATPMP = false, false
		return nil
	}))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { n.Close() })

	bare := cliJSON[[]transfer.Status](t, ExitOK, "transfers")
	listed := cliJSON[[]transfer.Status](t, ExitOK, "transfers", "list")
	if bare == nil || len(bare) != 0 || len(listed) != 0 {
		t.Fatalf("lists: %+v %+v", bare, listed)
	}
	cliJSON[[]transfer.Status](t, ExitOK, "transfers", "list", "--state", "completed", "--limit", "5", "--since", "2026-01-02T03:04:05Z", "--direction", "in", "--tag", "t.a")
	cliFails(t, ExitInvalidConfig, "invalid", "not-found", "transfers", "get", "bogus")
	set := cliJSON[node.TransferRouteEditResult](t, ExitOK, "transfers", "routes", "set", "t.a", t.TempDir(), "--all-trusted")
	if set.ConfigVersion == "" || set.ConfigVersion != n.ConfigVersion() {
		t.Fatalf("set: %+v, daemon version %q", set, n.ConfigVersion())
	}
	if list := cliJSON[[]config.TransferRouteConfig](t, ExitOK, "transfers", "routes"); len(list) != 1 {
		t.Fatalf("routes: %+v", list)
	}
	cliFails(t, ExitError, "error", "version-mismatch", "transfers", "routes", "remove", "t.a", "--if-version", "0000000000000000")
	cliJSON[node.EditOK](t, ExitOK, "transfers", "routes", "remove", "t.a")
	for _, args := range [][]string{{"transfers", "list", "--direction", "sideways"}, {"transfers", "list", "--since", "yesterday"}} {
		if code, out := runCLI(t, "", append(args, "--json")...); code != ExitUsage || errKind(t, out) != "usage" {
			t.Fatalf("%v: %d %s", args, code, out)
		}
	}
}
