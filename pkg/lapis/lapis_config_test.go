// Copyright (C) 2026 The lapis-p2p Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package lapis_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/omgitsyasir/lapis-p2p/pkg/config"
	"github.com/omgitsyasir/lapis-p2p/pkg/identity"
	"github.com/omgitsyasir/lapis-p2p/pkg/lapis"
	"github.com/omgitsyasir/lapis-p2p/pkg/node"
)

func TestEditConfig(t *testing.T) {
	n := open(t, t.TempDir(), "alice")
	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	defer cancel()
	put := func(c *lapis.Config, key string) {
		if c.Extensions == nil {
			c.Extensions = map[string]json.RawMessage{}
		}
		c.Extensions[key] = json.RawMessage(`true`)
	}

	evs := n.Events(ctx, "config.changed")
	v1 := n.ConfigVersion()
	if err := n.EditConfig(ctx, func(c *lapis.Config) error { put(c, "com.example"); return nil }); err != nil {
		t.Fatal(err)
	}
	v2 := n.ConfigVersion()
	if v2 == v1 || n.Config().Extensions["com.example"] == nil {
		t.Fatalf("edit not applied: %s -> %s", v1, v2)
	}
	select {
	case <-evs:
	case <-ctx.Done():
		t.Fatal("no config.changed")
	}

	sentinel := errors.New("sentinel")
	if err := n.EditConfig(ctx, func(c *lapis.Config) error { put(c, "com.lost"); return sentinel }); !errors.Is(err, sentinel) {
		t.Fatalf("got %v, want the callback's error", err)
	}
	err := n.EditConfig(ctx, func(c *lapis.Config) error { c.Mesh.MTU = 10; return nil })
	if lapis.ReasonOf(err) != "invalid" {
		t.Fatalf("invalid config: %v (reason %q)", err, lapis.ReasonOf(err))
	}
	if n.ConfigVersion() != v2 || n.Config().Extensions["com.lost"] != nil {
		t.Fatal("a failed edit changed the config")
	}

	const edits = 20
	errs := make([]error, edits)
	var wg sync.WaitGroup
	for i := range edits {
		key := fmt.Sprintf("com.example.k%d", i)
		wg.Go(func() {
			if i%2 == 0 {
				errs[i] = n.EditConfig(ctx, func(c *lapis.Config) error { put(c, key); return nil })
				return
			}
			errs[i] = n.Call(ctx, "v1.config.set", node.ConfigSetParams{Path: "/extensions/" + key, Value: []byte(`true`)}, nil)
		})
	}
	wg.Wait()
	for i := range edits {
		if errs[i] != nil {
			t.Fatalf("edit %d: %v", i, errs[i])
		}
		if key := fmt.Sprintf("com.example.k%d", i); n.Config().Extensions[key] == nil {
			t.Errorf("lost update: %s", key)
		}
	}

	inside, release := make(chan struct{}), make(chan struct{})
	first := make(chan error, 1)
	go func() {
		first <- n.EditConfig(ctx, func(*lapis.Config) error { close(inside); <-release; return nil })
	}()
	<-inside
	short, cancelShort := context.WithTimeout(ctx, 100*time.Millisecond)
	defer cancelShort()
	if err := n.EditConfig(short, func(*lapis.Config) error { return nil }); !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("second edit while the lock is held: %v", err)
	}
	close(release)
	if err := <-first; err != nil {
		t.Fatal(err)
	}

	if err := n.UpdateConfig(ctx, func(c *lapis.Config) error { put(c, "com.example.update"); return nil }); err != nil {
		t.Fatal(err)
	}
	if n.Config().Extensions["com.example.update"] == nil {
		t.Fatal("UpdateConfig not applied")
	}
}

func TestLapisShares(t *testing.T) {
	n := open(t, t.TempDir(), "alice")
	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	defer cancel()
	dir := t.TempDir()
	peer := identity.NewDeviceID([]byte("bob"))

	s, err := n.AddShare(ctx, lapis.Share{Name: "a", Path: dir}, false)
	if err != nil || s.Name != "a" || s.Path != dir {
		t.Fatalf("AddShare: %+v %v", s, err)
	}
	if _, err := n.AddShare(ctx, lapis.Share{Name: "a", Path: dir}, false); lapis.ReasonOf(err) != "exists" {
		t.Fatalf("AddShare existing: %v", err)
	}
	if _, err := n.AddShare(ctx, lapis.Share{Name: "a", Path: dir, AllowAllTrusted: true}, true); err != nil {
		t.Fatal(err)
	}
	if s, err = n.AllowShare(ctx, "a", []lapis.DeviceID{peer}, nil); err != nil || !slices.Equal(s.Allow, []lapis.DeviceID{peer}) {
		t.Fatalf("AllowShare: %+v %v", s, err)
	}
	list, err := n.Shares(ctx)
	if err != nil || len(list) != 1 || !list[0].AllowAllTrusted || !slices.Equal(list[0].Allow, []lapis.DeviceID{peer}) {
		t.Fatalf("Shares: %+v %v", list, err)
	}

	if err := n.Expose(ctx, lapis.Service{Name: "svc", Target: "127.0.0.1:9"}); err != nil {
		t.Fatal(err)
	}
	svc, err := n.AllowService(ctx, "svc", []lapis.DeviceID{peer}, nil)
	if err != nil || svc.Name != "svc" || !slices.Equal(svc.Allow, []lapis.DeviceID{peer}) {
		t.Fatalf("AllowService: %+v %v", svc, err)
	}

	if err := n.RemoveShare(ctx, "a"); err != nil {
		t.Fatal(err)
	}
	if err := n.RemoveShare(ctx, "a"); lapis.ReasonOf(err) != "not-found" {
		t.Fatalf("RemoveShare unknown: %v", err)
	}
}

func TestLapisFriendsSafety(t *testing.T) {
	n := open(t, t.TempDir(), "alice")
	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	defer cancel()
	id := identity.NewDeviceID([]byte("bob"))
	if err := n.EditConfig(ctx, func(c *lapis.Config) error {
		next, err := c.AddPeer(config.PeerConfig{DeviceID: id, Role: lapis.RoleFull})
		if err == nil {
			*c = *next
		}
		return err
	}); err != nil {
		t.Fatal(err)
	}
	err := n.RemovePeerIfRole(ctx, id, lapis.RoleRestricted)
	if lapis.ReasonOf(err) != "role-mismatch" {
		t.Fatalf("mismatch: %v", err)
	}
	if err := n.RemovePeerIfRole(ctx, id, lapis.RoleFull); err != nil || len(n.Config().Peers) != 0 {
		t.Fatalf("matching role: %v", err)
	}
	if _, err := n.StartPairingLimited(ctx, lapis.PairInvite, time.Minute, 10); lapis.ReasonOf(err) != "invite-too-large" {
		t.Fatalf("tiny limit: %v", err)
	}
	s, err := n.StartPairingLimited(ctx, lapis.PairInvite, time.Minute, 2048)
	if err != nil || s.URI == "" || len(s.URI) > 2048 {
		t.Fatalf("2048: %q, %v", s.URI, err)
	}
}
