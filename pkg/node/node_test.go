// Copyright (C) 2026 The lapis-p2p Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package node

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/omgitsyasir/lapis-p2p/pkg/config"
	"github.com/omgitsyasir/lapis-p2p/pkg/control"
	"github.com/omgitsyasir/lapis-p2p/pkg/events"
)

func testPaths(t *testing.T) *config.Paths {
	t.Helper()
	// Short base dir: the control socket path must fit in sun_path.
	home, err := os.MkdirTemp("", "lp2p")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(home) })
	p, err := config.ResolvePaths(home, "t")
	if err != nil {
		t.Fatal(err)
	}
	return p
}

func TestInitIsIdempotent(t *testing.T) {
	p := testPaths(t)
	a, err := Init(p, InitOptions{DeviceName: "deck"})
	if err != nil {
		t.Fatal(err)
	}
	if !a.CreatedIdentity || !a.CreatedConfig {
		t.Fatalf("first init created nothing: %+v", a)
	}
	b, err := Init(p, InitOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if b.CreatedIdentity || b.CreatedConfig || b.DeviceID != a.DeviceID {
		t.Fatalf("second init changed state: %+v", b)
	}
	cfg, err := config.Load(p.ConfigFile)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Device.Name != "deck" {
		t.Fatalf("device name %q", cfg.Device.Name)
	}
	for _, a := range cfg.Listen.Addresses {
		if strings.HasSuffix(a, ":0") {
			t.Fatalf("listen port not pinned: %s", a)
		}
	}
}

func TestOpenUninitialized(t *testing.T) {
	if _, err := Open(Options{Paths: testPaths(t)}); !errors.Is(err, ErrNotInitialized) {
		t.Fatalf("got %v, want ErrNotInitialized", err)
	}
}

func startNode(t *testing.T, p *config.Paths) (*Node, chan error) {
	t.Helper()
	n, err := Open(Options{Paths: p})
	if err != nil {
		t.Fatal(err)
	}
	started := n.Events().Subscribe(4, string(events.DaemonStarted))
	done := make(chan error, 1)
	go func() { done <- n.Run(t.Context()) }()
	select {
	case <-started.C():
	case err := <-done:
		t.Fatalf("Run returned early: %v", err)
	case <-time.After(5 * time.Second):
		t.Fatal("daemon did not start")
	}
	started.Close()
	return n, done
}

func TestDaemonLifecycle(t *testing.T) {
	p := testPaths(t)
	initTestProfile(t, p, "a", false, 0)
	n, done := startNode(t, p)

	// A second daemon on the same profile is refused.
	n2, _ := Open(Options{Paths: p})
	if err := n2.Run(t.Context()); !errors.Is(err, ErrAlreadyRunning) {
		t.Fatalf("second daemon: %v", err)
	}

	c, err := control.Dial(t.Context(), p.ControlAddress)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()

	var st Status
	if err := c.Call(t.Context(), "v1.status", nil, &st); err != nil {
		t.Fatal(err)
	}
	if st.DeviceID != n.DeviceID().String() || st.Mesh.IPv6 == "" {
		t.Fatalf("status: %+v", st)
	}

	evs, err := c.Subscribe(t.Context(), control.SubscribeParams{})
	if err != nil {
		t.Fatal(err)
	}
	if err := c.Call(t.Context(), "v1.config.set", ConfigSetParams{Path: "mesh.enabled", Value: []byte("true")}, nil); err != nil {
		t.Fatal(err)
	}
	if ev := <-evs; ev.Type != events.ConfigChanged {
		t.Fatalf("got %s, want config.changed", ev.Type)
	}
	saved, _ := config.Load(p.ConfigFile)
	if !saved.Mesh.Enabled {
		t.Fatal("config.set was not persisted")
	}

	var rerr *control.Error
	err = c.Call(t.Context(), "v1.config.set", ConfigSetParams{Path: "mesh.mtu", Value: []byte("10")}, nil)
	if !errors.As(err, &rerr) || rerr.Code != control.CodeInvalidParams {
		t.Fatalf("invalid set: %v", err)
	}

	if err := c.Call(t.Context(), "v1.daemon.shutdown", nil, nil); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("daemon did not stop")
	}

	// The profile can be started again after a clean stop.
	_, done = startNode(t, p)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	c2, err := control.Dial(ctx, p.ControlAddress)
	if err != nil {
		t.Fatal(err)
	}
	c2.Call(ctx, "v1.daemon.shutdown", nil, nil)
	c2.Close()
	<-done
}

func TestRPCSchema(t *testing.T) {
	m := RPCSchema()["x-methods"].(map[string]any)
	for _, name := range []string{"v1.status", "v1.capabilities", "v1.config.get", "v1.config.set", "v1.daemon.shutdown", "v1.events.subscribe"} {
		if _, ok := m[name]; !ok {
			t.Errorf("schema missing %s", name)
		}
	}
}

func TestA6RPCSchema(t *testing.T) {
	methods := RPCSchema()["x-methods"].(map[string]any)
	type object struct {
		Properties map[string]any `json:"properties"`
	}
	schema := func(name string) (params, result object) {
		t.Helper()
		m, ok := methods[name]
		if !ok {
			t.Fatalf("schema lacks %s", name)
		}
		b, err := json.Marshal(m)
		if err != nil {
			t.Fatal(err)
		}
		var doc struct {
			Params object          `json:"params"`
			Result json.RawMessage `json:"result"`
		}
		if err := json.Unmarshal(b, &doc); err != nil {
			t.Fatal(err)
		}
		json.Unmarshal(doc.Result, &result) // not an object for list results
		return doc.Params, result
	}
	for _, name := range []string{
		"v1.config.set", "v1.config.unset", "v1.config.replace", "v1.peers.add", "v1.peers.remove", "v1.peer.role", "v1.peer.set",
		"v1.services.expose", "v1.services.unexpose", "v1.services.allow", "v1.shares.add", "v1.shares.remove", "v1.shares.allow",
		"v1.app.topics.set", "v1.app.topics.remove", "v1.exit.use",
	} {
		params, result := schema(name)
		if params.Properties["ifVersion"] == nil {
			t.Errorf("%s params lack ifVersion", name)
		}
		if result.Properties["configVersion"] == nil {
			t.Errorf("%s result lacks configVersion", name)
		}
	}
	if _, result := schema("v1.status"); result.Properties["configVersion"] == nil {
		t.Error("v1.status result lacks configVersion")
	}
	if params, _ := schema("v1.config.get"); params.Properties["withVersion"] == nil {
		t.Error("v1.config.get params lack withVersion")
	}
	schema("v1.shares.list")
	if params, _ := schema("v1.app.send"); params.Properties["ifVersion"] != nil {
		t.Error("v1.app.send must not take ifVersion")
	}
}

func TestRunReloadsConfigEditedAfterOpen(t *testing.T) {
	p := testPaths(t)
	initTestProfile(t, p, "alice", false, 0)
	n, err := Open(Options{Paths: p, NoControlSocket: true})
	if err != nil {
		t.Fatal(err)
	}
	cfg, err := config.Load(p.ConfigFile)
	if err != nil {
		t.Fatal(err)
	}
	cfg.Device.Name = "edited-offline"
	version, err := config.SaveVersioned(p.ConfigFile, cfg)
	if err != nil {
		t.Fatal(err)
	}
	started := n.Events().Subscribe(4, string(events.DaemonStarted))
	defer started.Close()
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- n.Run(ctx) }()
	defer func() { cancel(); <-done }()
	select {
	case <-started.C():
	case err := <-done:
		done <- err
		t.Fatalf("Run: %v", err)
	}
	if got := n.Config().Device.Name; got != "edited-offline" || n.snap.Load().Device.Name != got || n.ConfigVersion() != version {
		t.Fatalf("running config %q (version %s, want %s)", got, n.ConfigVersion(), version)
	}
	// A later daemon edit keeps the offline one.
	if _, err := n.EditConfig(ctx, func(c *config.Config) error { c.App.RateLimitPerPeer++; return nil }); err != nil {
		t.Fatal(err)
	}
	if saved, err := config.Load(p.ConfigFile); err != nil || saved.Device.Name != "edited-offline" {
		t.Fatalf("offline edit lost: %v", err)
	}
}
