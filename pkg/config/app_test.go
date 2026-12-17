// Copyright (C) 2026 The lapis-p2p Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package config

import (
	"errors"
	"strings"
	"testing"

	"github.com/omgitsyasir/lapis-p2p/pkg/identity"
)

func TestAppConfigDefaultsAndValidate(t *testing.T) {
	c := Default()
	if len(c.App.Topics) != 0 || c.App.Topics == nil || c.App.RateLimitPerPeer != 50 {
		t.Fatalf("defaults: %+v", c.App)
	}
	if err := c.Validate(); err != nil {
		t.Fatal(err)
	}
	c.App.RateLimitPerPeer = 0
	c.normalize()
	if c.App.RateLimitPerPeer != 50 {
		t.Fatalf("0 normalized to %d", c.App.RateLimitPerPeer)
	}

	for name, mod := range map[string]func(*Config){
		"bad topic":       func(c *Config) { c.App.Topics = []AppTopicConfig{{Topic: "Bad Topic"}} },
		"empty topic":     func(c *Config) { c.App.Topics = []AppTopicConfig{{Topic: ""}} },
		"duplicate topic": func(c *Config) { c.App.Topics = []AppTopicConfig{{Topic: "t"}, {Topic: "t"}} },
		"empty allow id":  func(c *Config) { c.App.Topics = []AppTopicConfig{{Topic: "t", Allow: []identity.DeviceID{{}}}} },
		"unknown role":    func(c *Config) { c.App.Topics = []AppTopicConfig{{Topic: "t", Roles: []string{"root"}}} },
		"duplicate role":  func(c *Config) { c.App.Topics = []AppTopicConfig{{Topic: "t", Roles: []string{"full", "full"}}} },
		"rate -1":         func(c *Config) { c.App.RateLimitPerPeer = -1 },
		"rate 10001":      func(c *Config) { c.App.RateLimitPerPeer = 10001 },
	} {
		c := Default()
		mod(c)
		c.normalize()
		if err := c.Validate(); err == nil {
			t.Errorf("%s: accepted", name)
		} else if !strings.Contains(err.Error(), "app.") {
			t.Errorf("%s: error does not name the app path: %v", name, err)
		}
	}

	// An entry that allows nobody is valid in a config file; only the RPC refuses to create one.
	c = Default()
	c.App.Topics = []AppTopicConfig{{Topic: "t"}}
	c.normalize()
	if err := c.Validate(); err != nil {
		t.Errorf("empty entry: %v", err)
	}
	c.App.RateLimitPerPeer = 10000
	if err := c.Validate(); err != nil {
		t.Errorf("rate 10000: %v", err)
	}
}

func TestAppTopicAllows(t *testing.T) {
	r, f, a, listed, stranger := roleID(1), roleID(2), roleID(3), roleID(4), roleID(9)
	c := Default()
	c.Peers = []PeerConfig{
		{DeviceID: r}, {DeviceID: f, Role: RoleFull}, {DeviceID: a, Role: RoleAdmin}, {DeviceID: listed},
	}
	c.App.Topics = []AppTopicConfig{
		{Topic: "t.list", Allow: []identity.DeviceID{listed}},
		{Topic: "t.all", AllowAllTrusted: true},
		{Topic: "t.full", Roles: []string{RoleFull}},
		{Topic: "t.every", Roles: []string{RoleRestricted, RoleFull, RoleAdmin}},
	}
	c.normalize()
	if err := c.Validate(); err != nil {
		t.Fatal(err)
	}
	check := func(topic string, id identity.DeviceID, want bool) {
		t.Helper()
		if got := c.AppTopicAllows(topic, id); got != want {
			t.Errorf("AppTopicAllows(%s, %v) = %v, want %v", topic, id[0], got, want)
		}
	}
	check("t.list", listed, true)
	check("t.list", r, false)
	check("t.all", r, true)
	check("t.all", stranger, false) // allowAllTrusted never admits an unpaired device
	check("t.full", f, true)
	check("t.full", a, false) // admin is a role of its own
	check("t.full", r, false)
	check("t.every", r, true)
	check("t.every", f, true)
	check("t.every", a, true)
	check("t.every", stranger, false) // nor does listing every role
	check("t.unknown", f, false)

	// A role change applies without editing the topic.
	next, err := c.UpdatePeer(r, func(p *PeerConfig) error { p.Role = RoleFull; return nil })
	if err != nil {
		t.Fatal(err)
	}
	if c.AppTopicAllows("t.full", r) || !next.AppTopicAllows("t.full", r) {
		t.Error("role change did not change access")
	}
}

func TestSetRemoveAppTopic(t *testing.T) {
	c := Default()
	one := c.SetAppTopic(AppTopicConfig{Topic: "t.a", AllowAllTrusted: true})
	if len(c.App.Topics) != 0 || len(one.App.Topics) != 1 {
		t.Fatalf("copy semantics: %d, %d", len(c.App.Topics), len(one.App.Topics))
	}
	two := one.SetAppTopic(AppTopicConfig{Topic: "t.b", Roles: []string{RoleFull}})
	repl := two.SetAppTopic(AppTopicConfig{Topic: "t.a", Roles: []string{RoleAdmin}})
	if len(repl.App.Topics) != 2 || repl.App.Topics[0].Topic != "t.a" || repl.App.Topics[0].AllowAllTrusted || repl.App.Topics[0].Roles[0] != RoleAdmin {
		t.Fatalf("replace in place: %+v", repl.App.Topics)
	}
	if !two.App.Topics[0].AllowAllTrusted {
		t.Fatal("original changed")
	}
	if err := repl.Validate(); err != nil {
		t.Fatal(err)
	}
	out, err := repl.RemoveAppTopic("t.a")
	if err != nil || len(out.App.Topics) != 1 || out.App.Topics[0].Topic != "t.b" || len(repl.App.Topics) != 2 {
		t.Fatalf("remove: %+v, %v", out, err)
	}
	if _, err := repl.RemoveAppTopic("nope"); !errors.Is(err, ErrAppTopicNotFound) {
		t.Fatalf("unknown topic: %v", err)
	}
}

func TestAppConfigAbsentInOldFile(t *testing.T) {
	old := `{"version":1,"device":{"name":"x"},"listen":{"addresses":["quic://127.0.0.1:20001"],"strict":false},
		"discovery":{"local":{"enabled":false,"ipv4Group":"239.192.152.149:24827","ipv6Group":"[ff12::4c50:3250]:24827","intervalSeconds":30},"global":[]},
		"nat":{"upnp":false,"natpmp":false,"stunServers":[]},"relays":[],"rendezvous":[],"control":{"http":{"enabled":false,"address":"127.0.0.1:0"}},
		"mesh":{"enabled":false,"ipv6Prefix":"fd9d:fdd:6c0::/48","ipv4Cidr":"100.112.0.0/16","mtu":1280},"peers":[]}`
	c, err := Parse([]byte(old))
	if err != nil {
		t.Fatalf("old config: %v", err)
	}
	if c.App.RateLimitPerPeer != 50 || c.App.Topics == nil || len(c.App.Topics) != 0 {
		t.Fatalf("defaults not applied: %+v", c.App)
	}
	bad := strings.Replace(old, `"peers":[]`, `"peers":[],"app":{"topics":[],"rateLimitPerPeer":5,"bogus":1}`, 1)
	if _, err := Parse([]byte(bad)); err == nil {
		t.Fatal("unknown key under app accepted")
	}
}

func TestAppQueueConfigValidate(t *testing.T) {
	c := Default()
	if c.App.Queue.MaxMessagesPerPeer != 256 || c.App.Queue.MaxBytesPerPeer != 4194304 {
		t.Fatalf("defaults: %+v", c.App.Queue)
	}
	c.App.Queue = AppQueueConfig{}
	c.normalize()
	if c.App.Queue.MaxMessagesPerPeer != 256 || c.App.Queue.MaxBytesPerPeer != 4194304 {
		t.Fatalf("0 normalized to %+v", c.App.Queue)
	}
	for _, tc := range []struct {
		messages, bytes int
		ok              bool
	}{
		{-1, 65536, false}, {10001, 65536, false}, {1, -1, false}, {1, 65535, false}, {1, 268435457, false},
		{1, 65536, true}, {10000, 268435456, true},
	} {
		c := Default()
		c.App.Queue = AppQueueConfig{MaxMessagesPerPeer: tc.messages, MaxBytesPerPeer: tc.bytes}
		c.normalize()
		err := c.Validate()
		if (err == nil) != tc.ok {
			t.Errorf("queue %d/%d: %v", tc.messages, tc.bytes, err)
		}
		if err != nil && !strings.Contains(err.Error(), "app.queue.") {
			t.Errorf("error does not name the queue path: %v", err)
		}
	}
}
