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
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/omgitsyasir/lapis-p2p/pkg/config"
	"github.com/omgitsyasir/lapis-p2p/pkg/control"
	"github.com/omgitsyasir/lapis-p2p/pkg/events"
	"github.com/omgitsyasir/lapis-p2p/pkg/identity"
	"github.com/omgitsyasir/lapis-p2p/pkg/transfer"
)

// wantRPC fails unless err is an RPC error with that code and reason.
func wantRPC(t *testing.T, what string, err error, code int, reason string) *control.Error {
	t.Helper()
	var re *control.Error
	if !errors.As(err, &re) || re.Code != code || re.Reason() != reason {
		t.Fatalf("%s: got %v, want code %d reason %s", what, err, code, reason)
	}
	return re
}

func shareNames(c *config.Config) []string {
	out := []string{}
	for _, s := range c.Shares {
		out = append(out, s.Name)
	}
	return out
}

func TestSharesTyped(t *testing.T) {
	alice := startDaemon(t, "alice", false, 0)
	bob := startDaemon(t, "bob", false, 0)
	alice.addPeerNamed(t, bob, "bob")
	bob.addPeerNamed(t, alice, "alice", alice.addr("quic"))
	connected(t, alice, bob)
	ctx := t.Context()

	file := filepath.Join(t.TempDir(), "a.txt")
	if err := os.WriteFile(file, []byte("hello"), 0o600); err != nil {
		t.Fatal(err)
	}
	add := func(p ShareAddParams) (ShareEditResult, error) {
		var res ShareEditResult
		err := alice.c.Call(ctx, "v1.shares.add", p, &res)
		return res, err
	}
	res, err := add(ShareAddParams{Name: "a", Path: file})
	if err != nil || res.Name != "a" || res.Path != file || res.Allow == nil || res.ConfigVersion != alice.n.ConfigVersion() {
		t.Fatalf("shares.add: %+v %v", res, err)
	}
	_, err = add(ShareAddParams{Name: "a", Path: file})
	wantRPC(t, "add again", err, control.CodeConflict, control.ReasonExists)
	if res, err = add(ShareAddParams{Name: "a", Path: file, Replace: true}); err != nil || res.Name != "a" {
		t.Fatalf("replace: %+v %v", res, err)
	}
	_, err = add(ShareAddParams{Name: "Bad Name", Path: file})
	wantRPC(t, "bad name", err, control.CodeInvalidParams, control.ReasonInvalid)
	_, err = add(ShareAddParams{Name: "rel", Path: "relative/path"})
	wantRPC(t, "relative path", err, control.CodeInvalidParams, control.ReasonInvalid)

	var list []config.ShareConfig
	if err := alice.c.Call(ctx, "v1.shares.list", nil, &list); err != nil || len(list) != 1 || list[0].Name != "a" || list[0].Path != file {
		t.Fatalf("shares.list: %+v %v", list, err)
	}

	var allowed ShareEditResult
	if err := alice.c.Call(ctx, "v1.shares.allow", AllowEditParams{Name: "a", Add: []identity.DeviceID{bob.id()}}, &allowed); err != nil ||
		!slices.Equal(allowed.Allow, []identity.DeviceID{bob.id()}) || allowed.ConfigVersion != alice.n.ConfigVersion() {
		t.Fatalf("shares.allow: %+v %v", allowed, err)
	}
	var pulled transfer.Status
	if err := bob.c.Call(ctx, "v1.transfer.pull", TransferPullParams{Peer: "alice", Share: "a", Directory: t.TempDir()}, &pulled); err != nil {
		t.Fatal(err)
	}
	bob.waitTransfer(t, pulled.ID, transfer.StateCompleted, 20*time.Second)

	wantRPC(t, "remove unknown", alice.c.Call(ctx, "v1.shares.remove", ShareNameParams{Name: "nope"}, nil), control.CodeInvalidParams, control.ReasonNotFound)
	wantRPC(t, "allow unknown", alice.c.Call(ctx, "v1.shares.allow", AllowEditParams{Name: "nope", Add: []identity.DeviceID{bob.id()}}, nil), control.CodeInvalidParams, control.ReasonNotFound)
	for what, p := range map[string]AllowEditParams{
		"empty lists": {Name: "a"},
		"id in both":  {Name: "a", Add: []identity.DeviceID{bob.id()}, Remove: []identity.DeviceID{bob.id()}},
	} {
		wantRPC(t, what, alice.c.Call(ctx, "v1.shares.allow", p, nil), control.CodeInvalidParams, control.ReasonInvalid)
	}

	const writers = 10
	errs := make([]error, writers+1)
	var wg sync.WaitGroup
	for i := range writers {
		wg.Go(func() {
			v, _ := json.Marshal(config.ShareConfig{Name: fmt.Sprintf("s%d", i), Path: file})
			errs[i] = alice.n.Call(context.Background(), "v1.config.set", ConfigSetParams{Path: "shares.-", Value: v}, nil)
		})
	}
	wg.Go(func() {
		errs[writers] = alice.n.Call(context.Background(), "v1.shares.remove", ShareNameParams{Name: "a"}, nil)
	})
	wg.Wait()
	if err := errors.Join(errs...); err != nil {
		t.Fatal(err)
	}
	got := shareNames(alice.n.Config())
	slices.Sort(got)
	want := []string{}
	for i := range writers {
		want = append(want, fmt.Sprintf("s%d", i))
	}
	if !slices.Equal(got, want) {
		t.Fatalf("shares = %v, want %v", got, want)
	}
}

func TestServicesAllow(t *testing.T) {
	p := testPaths(t)
	initTestProfile(t, p, "a", false, 0)
	n, done := startNode(t, p)
	defer stopNode(t, n, done)
	ctx := t.Context()
	bob := identity.NewDeviceID([]byte("bob"))
	if err := n.Call(ctx, "v1.services.expose", ExposeParams{Name: "svc", Target: "127.0.0.1:9"}, nil); err != nil {
		t.Fatal(err)
	}
	allow := func(params AllowEditParams, want []identity.DeviceID) {
		t.Helper()
		var res ServiceEditResult
		if err := n.Call(ctx, "v1.services.allow", params, &res); err != nil {
			t.Fatal(err)
		}
		if res.Name != "svc" || !slices.Equal(res.Allow, want) || !slices.Equal(n.Config().Services[0].Allow, want) || res.ConfigVersion != n.ConfigVersion() {
			t.Fatalf("services.allow %+v: %+v", params, res)
		}
	}
	old := n.ConfigVersion()
	add := AllowEditParams{Name: "svc", Add: []identity.DeviceID{bob}}
	allow(add, []identity.DeviceID{bob})
	allow(add, []identity.DeviceID{bob})

	stale := AllowEditParams{Name: "svc", Remove: []identity.DeviceID{bob}, ConfigCAS: ConfigCAS{IfVersion: old}}
	wantRPC(t, "stale", n.Call(ctx, "v1.services.allow", stale, nil), control.CodeConflict, control.ReasonVersionMismatch)
	if !slices.Equal(n.Config().Services[0].Allow, []identity.DeviceID{bob}) {
		t.Fatal("a stale edit changed the allow list")
	}
	allow(AllowEditParams{Name: "svc", Remove: []identity.DeviceID{bob}}, []identity.DeviceID{})
	wantRPC(t, "unknown service", n.Call(ctx, "v1.services.allow", AllowEditParams{Name: "nope", Add: []identity.DeviceID{bob}}, nil), control.CodeInvalidParams, control.ReasonNotFound)
}

func TestTypedEditsIfVersion(t *testing.T) {
	p := testPaths(t)
	initTestProfile(t, p, "a", false, 0)
	n, done := startNode(t, p)
	defer stopNode(t, n, done)
	ctx := t.Context()
	sub := n.Events().Subscribe(256, string(events.ConfigChanged))
	defer sub.Close()

	stale := n.ConfigVersion()
	// A key that stays, so no later state has the first version again.
	if err := n.Call(ctx, "v1.config.set", ConfigSetParams{Path: "/extensions/com.example", Value: json.RawMessage(`1`)}, nil); err != nil {
		t.Fatal(err)
	}
	configChanges(sub)

	x := identity.NewDeviceID([]byte("x"))
	ids := []identity.DeviceID{x}
	dir := t.TempDir()
	cas := func(v string) ConfigCAS { return ConfigCAS{IfVersion: v} }
	for _, tc := range []struct {
		method string
		params func(ifVersion string) any
	}{
		{"v1.peers.add", func(v string) any { return PeerAddParams{DeviceID: x, Name: "x", ConfigCAS: cas(v)} }},
		{"v1.peer.role", func(v string) any { return PeerRoleParams{Peer: x.String(), Role: config.RoleFull, ConfigCAS: cas(v)} }},
		{"v1.peer.set", func(v string) any {
			name := "y"
			return PeerSetParams{Peer: x.String(), Name: &name, ConfigCAS: cas(v)}
		}},
		{"v1.services.expose", func(v string) any { return ExposeParams{Name: "svc", Target: "127.0.0.1:9", ConfigCAS: cas(v)} }},
		{"v1.services.allow", func(v string) any { return AllowEditParams{Name: "svc", Add: ids, ConfigCAS: cas(v)} }},
		{"v1.shares.add", func(v string) any { return ShareAddParams{Name: "a", Path: dir, ConfigCAS: cas(v)} }},
		{"v1.shares.allow", func(v string) any { return AllowEditParams{Name: "a", Add: ids, ConfigCAS: cas(v)} }},
		{"v1.app.topics.set", func(v string) any { return AppTopicSetParams{Topic: "t", Allow: ids, ConfigCAS: cas(v)} }},
		{"v1.exit.use", func(v string) any { return ExitUseParams{Peer: x.String(), ConfigCAS: cas(v)} }},
		{"v1.exit.use", func(v string) any { return ExitUseParams{Peer: "off", ConfigCAS: cas(v)} }},
		{"v1.app.topics.remove", func(v string) any { return AppTopicRemoveParams{Topic: "t", ConfigCAS: cas(v)} }},
		{"v1.shares.remove", func(v string) any { return ShareNameParams{Name: "a", ConfigCAS: cas(v)} }},
		{"v1.services.unexpose", func(v string) any { return UnexposeParams{Name: "svc", ConfigCAS: cas(v)} }},
		{"v1.peers.remove", func(v string) any { return PeerRemoveParams{DeviceID: x, ConfigCAS: cas(v)} }},
	} {
		var st Status
		if err := n.Call(ctx, "v1.status", nil, &st); err != nil {
			t.Fatal(err)
		}
		re := wantRPC(t, tc.method+" stale", n.Call(ctx, tc.method, tc.params(stale), nil), control.CodeConflict, control.ReasonVersionMismatch)
		if cur, _ := re.Detail("currentVersion"); cur != st.ConfigVersion {
			t.Fatalf("%s: currentVersion = %v, want %s", tc.method, cur, st.ConfigVersion)
		}
		if v := fileVersion(t, p.ConfigFile); v != st.ConfigVersion || len(configChanges(sub)) != 0 {
			t.Fatalf("%s: a stale edit changed the config", tc.method)
		}

		var res ConfigVersioned
		if err := n.Call(ctx, tc.method, tc.params(st.ConfigVersion), &res); err != nil {
			t.Fatalf("%s: %v", tc.method, err)
		}
		if err := n.Call(ctx, "v1.status", nil, &st); err != nil {
			t.Fatal(err)
		}
		changes := configChanges(sub)
		if len(changes) == 0 || res.ConfigVersion != st.ConfigVersion || changes[len(changes)-1].Version != res.ConfigVersion {
			t.Fatalf("%s: result %q, status %q, events %+v", tc.method, res.ConfigVersion, st.ConfigVersion, changes)
		}
	}
}

func TestEditLockSerializesAllWriters(t *testing.T) {
	p := testPaths(t)
	initTestProfile(t, p, "a", false, 0)
	n, done := startNode(t, p)
	defer stopNode(t, n, done)

	const each = 5
	dir := t.TempDir()
	id := func(kind string, i int) identity.DeviceID {
		return identity.NewDeviceID(fmt.Appendf(nil, "%s-%d", kind, i))
	}
	call := func(method string, params any) error { return n.Call(context.Background(), method, params, nil) }
	writers := []func(i int) error{
		func(i int) error {
			return call("v1.config.set", ConfigSetParams{Path: fmt.Sprintf("/extensions/com.example.set%d", i), Value: json.RawMessage(`true`)})
		},
		func(i int) error { return call("v1.peers.add", PeerAddParams{DeviceID: id("add", i)}) },
		func(i int) error {
			return call("v1.shares.add", ShareAddParams{Name: fmt.Sprintf("s%d", i), Path: dir})
		},
		func(i int) error {
			return call("v1.app.topics.set", AppTopicSetParams{Topic: fmt.Sprintf("t%d", i), AllowAllTrusted: true})
		},
		func(i int) error {
			return call("v1.services.expose", ExposeParams{Name: fmt.Sprintf("v%d", i), Target: "127.0.0.1:9"})
		},
		func(i int) error {
			_, err := n.EditConfig(context.Background(), func(c *config.Config) error {
				if c.Extensions == nil {
					c.Extensions = map[string]json.RawMessage{}
				}
				c.Extensions[fmt.Sprintf("com.example.go%d", i)] = json.RawMessage(`true`)
				return nil
			})
			return err
		},
		func(i int) error {
			return n.addPairedPeer(config.PeerConfig{DeviceID: id("pair", i), Addresses: []string{"dynamic"}})
		},
	}
	errs := make([]error, len(writers)*each)
	var wg sync.WaitGroup
	for w, f := range writers {
		for i := range each {
			wg.Go(func() { errs[w*each+i] = f(i) })
		}
	}
	wg.Wait()
	if err := errors.Join(errs...); err != nil {
		t.Fatal(err)
	}
	c, version, err := config.LoadVersioned(p.ConfigFile)
	if err != nil {
		t.Fatal(err)
	}
	if version != n.ConfigVersion() {
		t.Errorf("version %s, file %s", n.ConfigVersion(), version)
	}
	if len(c.Peers) != 2*each || len(c.Shares) != each || len(c.App.Topics) != each || len(c.Services) != each || len(c.Extensions) != 2*each {
		t.Errorf("lost edits: %d peers, %d shares, %d topics, %d services, %d extensions",
			len(c.Peers), len(c.Shares), len(c.App.Topics), len(c.Services), len(c.Extensions))
	}
}
