// Copyright (C) 2026 The lapis-p2p Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package node

import (
	"context"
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
	if _, err := Init(p, InitOptions{DeviceName: "a"}); err != nil {
		t.Fatal(err)
	}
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
