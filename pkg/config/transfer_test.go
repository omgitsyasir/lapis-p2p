// Copyright (C) 2026 The lapis-p2p Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package config

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/omgitsyasir/lapis-p2p/pkg/identity"
)

func TestTransferConfigDefaults(t *testing.T) {
	check := func(name string, c *Config) {
		t.Helper()
		tc := c.Transfer
		if tc.Routes == nil || len(tc.Routes) != 0 || tc.KeepFinishedHours != 168 || tc.MaxFinished != 10000 {
			t.Fatalf("%s: transfer = %+v", name, tc)
		}
		if err := c.Validate(); err != nil {
			t.Fatalf("%s: %v", name, err)
		}
	}
	check("default", Default())

	// A v0.1.0-shaped file has none of the new keys.
	b, err := json.Marshal(Default())
	if err != nil {
		t.Fatal(err)
	}
	var raw map[string]any
	if err := json.Unmarshal(b, &raw); err != nil {
		t.Fatal(err)
	}
	raw["transfer"] = map[string]any{}
	if b, err = json.Marshal(raw); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "config.json")
	if err := os.WriteFile(path, b, 0o600); err != nil {
		t.Fatal(err)
	}
	c, err := Load(path)
	if err != nil {
		t.Fatal(err)
	}
	check("loaded", c)

	var zero TransferConfig
	if zero.KeepFinished() != 168*time.Hour || zero.MaxFinishedRecords() != 10000 {
		t.Fatalf("zero getters = %v, %d", zero.KeepFinished(), zero.MaxFinishedRecords())
	}
}

func TestTransferConfigValidation(t *testing.T) {
	dir := t.TempDir()
	route := func(tag, d string) TransferRouteConfig {
		return TransferRouteConfig{Tag: tag, Directory: d, FromPeers: []identity.DeviceID{{1}}}
	}
	one := func(r TransferRouteConfig) func(*TransferConfig) {
		return func(tc *TransferConfig) { tc.Routes = []TransferRouteConfig{r} }
	}
	cases := []struct {
		name string
		mod  func(*TransferConfig)
		path string // "" for a valid config
	}{
		{"valid", one(route("game.save-1_x", dir)), ""},
		{"max tag", one(route(strings.Repeat("a", 64), dir)), ""},
		{"upper case", one(route("Game", dir)), "transfer.routes[0].tag"},
		{"leading dot", one(route(".game", dir)), "transfer.routes[0].tag"},
		{"long", one(route(strings.Repeat("a", 65), dir)), "transfer.routes[0].tag"},
		{"empty", one(route("", dir)), "transfer.routes[0].tag"},
		{"duplicate", func(tc *TransferConfig) { tc.Routes = []TransferRouteConfig{route("a", dir), route("a", dir)} }, "transfer.routes[1].tag"},
		{"relative", one(route("a", "some/dir")), "transfer.routes[0].directory"},
		{"dotdot", one(route("a", dir+string(filepath.Separator)+".."+string(filepath.Separator)+"x")), "transfer.routes[0].directory"},
		{"empty id", one(TransferRouteConfig{Tag: "a", Directory: dir, FromPeers: []identity.DeviceID{{}}}), "transfer.routes[0].fromPeers[0]"},
		{"keep negative", func(tc *TransferConfig) { tc.KeepFinishedHours = -1 }, "transfer.keepFinishedHours"},
		{"keep large", func(tc *TransferConfig) { tc.KeepFinishedHours = 87601 }, "transfer.keepFinishedHours"},
		{"max negative", func(tc *TransferConfig) { tc.MaxFinished = -1 }, "transfer.maxFinished"},
		{"max large", func(tc *TransferConfig) { tc.MaxFinished = 1000001 }, "transfer.maxFinished"},
	}
	for _, tc := range cases {
		c := Default()
		tc.mod(&c.Transfer)
		err := c.Validate()
		if tc.path == "" {
			if err != nil {
				t.Errorf("%s: %v", tc.name, err)
			}
			continue
		}
		var fe *FieldError
		if !errors.As(err, &fe) || fe.Path != tc.path {
			t.Errorf("%s: error = %v, want a field error at %s", tc.name, err, tc.path)
		}
	}
}

func TestTransferRouteEdits(t *testing.T) {
	a, b := identity.DeviceID{1}, identity.DeviceID{2}
	c := Default()
	from := []identity.DeviceID{a}
	c1 := c.SetTransferRoute(TransferRouteConfig{Tag: "x", Directory: "/one", FromPeers: from})
	c2 := c1.SetTransferRoute(TransferRouteConfig{Tag: "y", Directory: "/two"})
	from[0] = b
	if len(c.Transfer.Routes) != 0 || len(c1.Transfer.Routes) != 1 || !slices.Equal(c1.Transfer.Routes[0].FromPeers, []identity.DeviceID{a}) {
		t.Fatalf("originals changed or aliased: %+v %+v", c.Transfer.Routes, c1.Transfer.Routes)
	}
	if c2.Transfer.Routes[1].FromPeers == nil {
		t.Fatal("fromPeers is nil")
	}
	c3 := c2.SetTransferRoute(TransferRouteConfig{Tag: "x", Directory: "/three"})
	if len(c3.Transfer.Routes) != 2 || c3.Transfer.Routes[0].Directory != "/three" || c3.Transfer.Routes[1].Tag != "y" ||
		c2.Transfer.Routes[0].Directory != "/one" {
		t.Fatalf("replace: %+v", c3.Transfer.Routes)
	}
	c4, err := c3.RemoveTransferRoute("x")
	if err != nil || len(c4.Transfer.Routes) != 1 || c4.Transfer.Routes[0].Tag != "y" || len(c3.Transfer.Routes) != 2 {
		t.Fatalf("remove: %v %+v", err, c4)
	}
	if _, err := c4.RemoveTransferRoute("x"); !errors.Is(err, ErrTransferRouteNotFound) {
		t.Fatalf("unknown tag: %v", err)
	}
}

func TestMatchTransferRoute(t *testing.T) {
	listed, restricted, denied, stranger := identity.DeviceID{1}, identity.DeviceID{2}, identity.DeviceID{3}, identity.DeviceID{4}
	no := false
	c := Default()
	c.Peers = []PeerConfig{
		{DeviceID: listed, Role: RoleFull},
		{DeviceID: restricted, IntroducedBy: listed},
		{DeviceID: denied, Overrides: &PeerOverrides{AutoAcceptTransfers: &no}},
	}
	c.Transfer.Routes = []TransferRouteConfig{
		{Tag: "listed", Directory: "/l", AutoAccept: true, FromPeers: []identity.DeviceID{listed, denied, stranger}},
		{Tag: "all", Directory: "/a", AllowAllTrusted: true},
	}
	cases := []struct {
		tag      string
		id       identity.DeviceID
		ok, auto bool
	}{
		{"listed", listed, true, true},
		{"listed", denied, true, false},
		{"listed", restricted, false, false},
		{"listed", stranger, false, false}, // listed but not paired
		{"all", listed, true, false},
		{"all", restricted, true, false},
		{"all", stranger, false, false},
		{"", listed, false, false},
		{"other", listed, false, false},
	}
	for _, tc := range cases {
		route, auto, ok := c.MatchTransferRoute(tc.tag, tc.id)
		if ok != tc.ok || auto != tc.auto || (ok && route.Tag != tc.tag) {
			t.Errorf("match(%q, %v) = %+v, %v, %v", tc.tag, tc.id[0], route, auto, ok)
		}
	}
}
