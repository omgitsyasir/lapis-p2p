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
	"sync"
	"testing"

	"github.com/omgitsyasir/lapis-p2p/pkg/config"
	"github.com/omgitsyasir/lapis-p2p/pkg/control"
	"github.com/omgitsyasir/lapis-p2p/pkg/events"
	"github.com/omgitsyasir/lapis-p2p/pkg/identity"
)

// stopNode shuts a node from startNode down and waits for Run to return.
func stopNode(t *testing.T, n *Node, done chan error) {
	t.Helper()
	n.Shutdown("test")
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}

// configChanges returns the config.changed payloads queued on sub. Publishing
// happens before the edit returns, so nothing is still in flight.
func configChanges(sub interface{ C() <-chan events.Event }) []events.ConfigChangedData {
	var out []events.ConfigChangedData
	for {
		select {
		case ev := <-sub.C():
			if d, ok := ev.Data.(events.ConfigChangedData); ok {
				out = append(out, d)
			}
		default:
			return out
		}
	}
}

func fileVersion(t *testing.T, path string) string {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	return config.VersionOf(data)
}

type versionedConfig struct {
	Version string         `json:"version"`
	Value   *config.Config `json:"value"`
}

func getVersioned(t *testing.T, n *Node) versionedConfig {
	t.Helper()
	var v versionedConfig
	if err := n.Call(t.Context(), "v1.config.get", ConfigGetParams{WithVersion: true}, &v); err != nil {
		t.Fatal(err)
	}
	return v
}

func TestConfigCAS(t *testing.T) {
	p := testPaths(t)
	initTestProfile(t, p, "a", false, 0)
	n, done := startNode(t, p)
	defer stopNode(t, n, done)
	ctx := t.Context()
	c, err := control.Dial(ctx, p.ControlAddress)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	sub := n.Events().Subscribe(64, string(events.ConfigChanged))
	defer sub.Close()

	const path = "/extensions/com.example"
	get := func() (string, json.RawMessage) {
		t.Helper()
		var v struct {
			Version string          `json:"version"`
			Value   json.RawMessage `json:"value"`
		}
		if err := c.Call(ctx, "v1.config.get", ConfigGetParams{WithVersion: true}, &v); err != nil {
			t.Fatal(err)
		}
		return v.Version, v.Value
	}
	v1, value := get()
	var st Status
	if err := c.Call(ctx, "v1.status", nil, &st); err != nil {
		t.Fatal(err)
	}
	if !config.ValidVersion(v1) || st.ConfigVersion != v1 || len(value) == 0 {
		t.Fatalf("get version %q, status %q", v1, st.ConfigVersion)
	}

	set := func(value, ifVersion string) (EditOK, error) {
		var res EditOK
		err := c.Call(ctx, "v1.config.set", ConfigSetParams{Path: path, Value: json.RawMessage(value), ConfigCAS: ConfigCAS{IfVersion: ifVersion}}, &res)
		return res, err
	}
	res, err := set(`1`, v1)
	v2 := res.ConfigVersion
	if err != nil || !res.OK || v2 == v1 || !config.ValidVersion(v2) {
		t.Fatalf("set: %+v, %v", res, err)
	}
	if got := configChanges(sub); len(got) != 1 || got[0] != (events.ConfigChangedData{Source: "rpc", Version: v2}) {
		t.Fatalf("config.changed = %+v, want rpc %s", got, v2)
	}

	mismatch := func(what string, err error) {
		t.Helper()
		var rerr *control.Error
		if !errors.As(err, &rerr) || rerr.Code != control.CodeConflict || rerr.Reason() != control.ReasonVersionMismatch {
			t.Fatalf("%s: %v", what, err)
		}
		if cur, _ := rerr.Detail("currentVersion"); cur != v2 {
			t.Fatalf("%s: currentVersion = %v, want %s", what, cur, v2)
		}
	}
	_, err = set(`2`, v1)
	mismatch("set", err)
	mismatch("unset", c.Call(ctx, "v1.config.unset", ConfigUnsetParams{Path: path, ConfigCAS: ConfigCAS{IfVersion: v1}}, nil))
	mismatch("replace", c.Call(ctx, "v1.config.replace", ConfigReplaceParams{Config: n.Config(), ConfigCAS: ConfigCAS{IfVersion: v1}}, nil))
	var rerr *control.Error
	if _, err = set(`2`, "XYZ"); !errors.As(err, &rerr) || rerr.Code != control.CodeInvalidParams || rerr.Reason() != control.ReasonInvalid {
		t.Fatalf("malformed ifVersion: %v", err)
	}
	if got := string(n.Config().Extensions["com.example"]); got != "1" || n.ConfigVersion() != v2 {
		t.Fatalf("value %s version %s after rejected edits", got, n.ConfigVersion())
	}
	if got := configChanges(sub); len(got) != 0 {
		t.Fatalf("rejected edits published %+v", got)
	}

	if res, err = set(`3`, ""); err != nil || res.ConfigVersion == v2 {
		t.Fatalf("set without ifVersion: %+v, %v", res, err)
	}
	var bare int
	if err := c.Call(ctx, "v1.config.get", ConfigPathParams{Path: path}, &bare); err != nil || bare != 3 {
		t.Fatalf("bare get = %d, %v", bare, err)
	}
}

func TestConfigReplaceVsPairing(t *testing.T) {
	p := testPaths(t)
	initTestProfile(t, p, "a", false, 0)
	n, done := startNode(t, p)
	defer stopNode(t, n, done)
	sub := n.Events().Subscribe(1024, string(events.ConfigChanged))
	defer sub.Close()

	newPeer := func(s string) config.PeerConfig {
		return config.PeerConfig{DeviceID: identity.NewDeviceID([]byte(s)), Name: s, Addresses: []string{"dynamic"}}
	}
	replace := func(c *config.Config, ifVersion string) error {
		return n.Call(context.Background(), "v1.config.replace", ConfigReplaceParams{Config: c, ConfigCAS: ConfigCAS{IfVersion: ifVersion}}, nil)
	}
	has := func(id identity.DeviceID) bool { _, ok := n.Config().Peer(id); return ok }

	// Sequential: a replace built before pairing saved is refused.
	stale := getVersioned(t, n)
	first := newPeer("first")
	if err := n.addPairedPeer(first); err != nil {
		t.Fatal(err)
	}
	if got := configChanges(sub); len(got) != 1 || got[0].Source != events.ConfigSourcePairing {
		t.Fatalf("pairing event = %+v", got)
	}
	if err := replace(stale.Value, stale.Version); control.ReasonOf(err) != control.ReasonVersionMismatch {
		t.Fatalf("stale replace: %v", err)
	}
	if !has(first.DeviceID) {
		t.Fatal("paired peer lost")
	}

	// Concurrent, with and without ifVersion.
	for round := range 40 {
		cas := round < 20
		base := getVersioned(t, n)
		base.Value.Extensions = map[string]json.RawMessage{"com.example": json.RawMessage(fmt.Sprint(round))}
		ifVersion := ""
		if cas {
			ifVersion = base.Version
		}
		peer := newPeer(fmt.Sprintf("peer-%d", round))
		var pairErr, replaceErr error
		var wg sync.WaitGroup
		wg.Go(func() { pairErr = n.addPairedPeer(peer) })
		wg.Go(func() { replaceErr = replace(base.Value, ifVersion) })
		wg.Wait()
		if pairErr != nil {
			t.Fatalf("round %d: pairing: %v", round, pairErr)
		}
		if replaceErr != nil && (!cas || control.ReasonOf(replaceErr) != control.ReasonVersionMismatch) {
			t.Fatalf("round %d: replace: %v", round, replaceErr)
		}
		if cas && !has(peer.DeviceID) {
			t.Fatalf("round %d: paired peer lost", round)
		}
		if _, err := config.Load(p.ConfigFile); err != nil {
			t.Fatalf("round %d: %v", round, err)
		}
		got := configChanges(sub)
		want := fileVersion(t, p.ConfigFile)
		if len(got) == 0 || got[len(got)-1].Version != want || n.ConfigVersion() != want {
			t.Fatalf("round %d: events %+v, node %s, file %s", round, got, n.ConfigVersion(), want)
		}
	}
}

func TestConfigVersionStableAcrossRestart(t *testing.T) {
	p := testPaths(t)
	initTestProfile(t, p, "a", false, 0)
	n, done := startNode(t, p)
	if err := n.Call(t.Context(), "v1.config.set", ConfigSetParams{Path: "/extensions/com.example", Value: []byte(`1`)}, nil); err != nil {
		t.Fatal(err)
	}
	v := n.ConfigVersion()
	stopNode(t, n, done)

	check := func(n *Node, want string) {
		t.Helper()
		var st Status
		if err := n.Call(t.Context(), "v1.status", nil, &st); err != nil {
			t.Fatal(err)
		}
		if got := getVersioned(t, n).Version; got != want || st.ConfigVersion != want {
			t.Fatalf("get %s, status %s, want %s", got, st.ConfigVersion, want)
		}
	}
	n, done = startNode(t, p)
	check(n, v)
	stopNode(t, n, done)

	cfg, err := config.Load(p.ConfigFile)
	if err != nil {
		t.Fatal(err)
	}
	cfg.Device.Name = "edited offline"
	if err := config.Save(p.ConfigFile, cfg); err != nil {
		t.Fatal(err)
	}
	want := fileVersion(t, p.ConfigFile)
	if want == v {
		t.Fatal("offline edit kept the version")
	}
	n, done = startNode(t, p)
	defer stopNode(t, n, done)
	check(n, want)
}

func TestConfigChangedSchema(t *testing.T) {
	p := testPaths(t)
	initTestProfile(t, p, "a", false, 0)
	n, done := startNode(t, p)
	defer stopNode(t, n, done)
	sub := n.Events().Subscribe(64, string(events.ConfigChanged))
	defer sub.Close()

	for _, tc := range []struct {
		source string
		edit   func() error
	}{
		{events.ConfigSourceRPC, func() error {
			return n.Call(t.Context(), "v1.config.set", ConfigSetParams{Path: "/extensions/com.example", Value: []byte(`1`)}, nil)
		}},
		{events.ConfigSourcePairing, func() error {
			return n.addPairedPeer(config.PeerConfig{DeviceID: identity.NewDeviceID([]byte("b"))})
		}},
		{events.ConfigSourceRPC, func() error {
			_, err := n.EditConfig(t.Context(), func(c *config.Config) error { c.Device.Name = "edited"; return nil })
			return err
		}},
		{events.ConfigSourceIntroducer, func() error {
			c := n.Config()
			c.Device.Name = "introduced"
			return n.SetConfig(c, events.ConfigSourceIntroducer)
		}},
	} {
		if err := tc.edit(); err != nil {
			t.Fatalf("%s: %v", tc.source, err)
		}
		got := configChanges(sub)
		if len(got) != 1 || got[0].Source != tc.source || !events.KnownConfigSource(got[0].Source) ||
			!config.ValidVersion(got[0].Version) || got[0].Version != n.ConfigVersion() {
			t.Fatalf("%s: events %+v, version %s", tc.source, got, n.ConfigVersion())
		}
	}

	raw, err := json.Marshal(events.JSONSchema())
	if err != nil {
		t.Fatal(err)
	}
	var s struct {
		OneOf []struct {
			Properties struct {
				Type struct {
					Const string `json:"const"`
				} `json:"type"`
				Data struct {
					Properties map[string]map[string]any `json:"properties"`
				} `json:"data"`
			} `json:"properties"`
		} `json:"oneOf"`
	}
	if err := json.Unmarshal(raw, &s); err != nil {
		t.Fatal(err)
	}
	found := false
	for _, v := range s.OneOf {
		if v.Properties.Type.Const == string(events.ConfigChanged) {
			source, ok := v.Properties.Data.Properties["source"]
			if _, enum := source["enum"]; !ok || enum {
				t.Fatalf("source schema = %v", source)
			}
			found = true
		}
	}
	if !found {
		t.Fatal("no config.changed in the events schema")
	}
}
