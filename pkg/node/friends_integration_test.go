// Copyright (C) 2026 The lapis-p2p Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package node

import (
	"encoding/json"
	"errors"
	"os"
	"slices"
	"testing"

	"github.com/omgitsyasir/lapis-p2p/pkg/config"
	"github.com/omgitsyasir/lapis-p2p/pkg/control"
	"github.com/omgitsyasir/lapis-p2p/pkg/events"
	"github.com/omgitsyasir/lapis-p2p/pkg/identity"
	"github.com/omgitsyasir/lapis-p2p/pkg/pairing"
)

func TestAppQueueDroppedOnPeerRemovalEveryPath(t *testing.T) {
	d := startDaemon(t, "alice", false, 0)
	others := func(c *config.Config, id identity.DeviceID) []config.PeerConfig {
		return slices.DeleteFunc(slices.Clone(c.Peers), func(p config.PeerConfig) bool { return p.DeviceID == id })
	}
	call := func(method string, params any) error { return d.c.Call(t.Context(), method, params, nil) }
	paths := []struct {
		name   string
		remove func(id identity.DeviceID) error
	}{
		{"peers.remove", func(id identity.DeviceID) error {
			return call("v1.peers.remove", PeerRemoveParams{DeviceID: id})
		}},
		{"config.unset", func(identity.DeviceID) error {
			// The peer under test is the only one.
			return call("v1.config.unset", ConfigUnsetParams{Path: "/peers/0"})
		}},
		{"config.set", func(id identity.DeviceID) error {
			v, err := json.Marshal(others(getVersioned(t, d.n).Value, id))
			if err != nil {
				return err
			}
			return call("v1.config.set", ConfigSetParams{Path: "peers", Value: v})
		}},
		{"config.replace", func(id identity.DeviceID) error {
			c := getVersioned(t, d.n).Value
			c.Peers = others(c, id)
			return call("v1.config.replace", ConfigReplaceParams{Config: c})
		}},
		{"EditConfig", func(id identity.DeviceID) error {
			_, err := d.n.EditConfig(t.Context(), func(c *config.Config) error {
				c.Peers = others(c, id)
				return nil
			})
			return err
		}},
		{"introducer", func(id identity.DeviceID) error {
			return d.n.editConfig(t.Context(), events.ConfigSourceIntroducer, func(c *config.Config) (*config.Config, error) {
				return c.RemovePeer(id)
			})
		}},
	}
	for _, p := range paths {
		t.Run(p.name, func(t *testing.T) {
			id := absentPeer(t, d, "bob")
			msg := d.mustQueue(t, "bob", "t.a", `1`)
			if _, err := os.Stat(d.queueFile(id)); err != nil {
				t.Fatal(err)
			}
			sub := d.n.Events().Subscribe(64, string(events.ConfigChanged), string(events.PeerRemoved), string(events.AppExpired))
			defer sub.Close()
			if err := p.remove(id); err != nil {
				t.Fatal(err)
			}
			got := queued(sub)
			var types []events.Type
			for _, e := range got {
				types = append(types, e.Type)
			}
			if !slices.Equal(types, []events.Type{events.ConfigChanged, events.PeerRemoved, events.AppExpired}) {
				t.Fatalf("events %v", types)
			}
			if e := got[2].Data.(events.AppExpiredData); e.ID != msg || e.Reason != "peer removed" {
				t.Fatalf("app.expired: %+v", e)
			}
			if l := d.pending(t, ""); len(l) != 0 {
				t.Fatalf("pending: %+v", l)
			}
			if _, err := os.Stat(d.queueFile(id)); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("queue file: %v", err)
			}
			if err := call("v1.peers.add", PeerAddParams{DeviceID: id, Name: "bob"}); err != nil {
				t.Fatal(err)
			}
			if l := d.pending(t, ""); len(l) != 0 {
				t.Fatalf("pending after re-adding: %+v", l)
			}
			if err := call("v1.peers.remove", PeerRemoveParams{DeviceID: id}); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestPairStartMaxBytes(t *testing.T) {
	d := startDaemon(t, "alice", false, 0)
	start := func(maxBytes int) (pairing.Info, error) {
		var info pairing.Info
		err := d.c.Call(t.Context(), "v1.pair.start", PairStartParams{Mode: pairing.ModeInvite, MaxBytes: maxBytes}, &info)
		return info, err
	}
	_, err := start(10)
	re := wantRPC(t, "tiny limit", err, control.CodeUnavailable, control.ReasonInviteTooLarge)
	v, _ := re.Detail("minBytes")
	minBytes, ok := v.(float64)
	if !ok || minBytes <= 10 {
		t.Fatalf("minBytes %v", v)
	}
	var open []pairing.Info
	if err := d.c.Call(t.Context(), "v1.pair.list", nil, &open); err != nil || len(open) != 0 {
		t.Fatalf("pair.list: %+v, %v", open, err)
	}
	info, err := start(int(minBytes))
	if err != nil || len(info.URI) > int(minBytes) {
		t.Fatalf("at minBytes %v: %q, %v", minBytes, info.URI, err)
	}
	if _, err := pairing.ParseInvite(info.URI); err != nil {
		t.Fatal(err)
	}
	_, err = start(-1)
	wantRPC(t, "negative", err, control.CodeInvalidParams, control.ReasonInvalid)
	wantParam(t, "v1.pair.start", "maxBytes")
}

// wantParam checks that the RPC schema lists a parameter of method.
func wantParam(t *testing.T, method, name string) {
	t.Helper()
	raw, err := json.Marshal(RPCSchema()["x-methods"].(map[string]any)[method])
	if err != nil {
		t.Fatal(err)
	}
	var m struct {
		Params struct {
			Properties map[string]any `json:"properties"`
		} `json:"params"`
	}
	if err := json.Unmarshal(raw, &m); err != nil || m.Params.Properties[name] == nil {
		t.Fatalf("%s schema lacks %s: %s (%v)", method, name, raw, err)
	}
}

func TestPeersRemoveIfRole(t *testing.T) {
	d := startDaemon(t, "alice", false, 0)
	id := absentPeer(t, d, "bob")
	before := getVersioned(t, d.n).Version
	file, err := os.ReadFile(d.n.paths.ConfigFile)
	if err != nil {
		t.Fatal(err)
	}
	sub := d.n.Events().Subscribe(64, string(events.ConfigChanged), string(events.PeerRemoved))
	defer sub.Close()
	remove := func(role, ifVersion string) error {
		p := PeerRemoveParams{DeviceID: id, IfRole: role}
		p.IfVersion = ifVersion
		return d.c.Call(t.Context(), "v1.peers.remove", p, nil)
	}

	re := wantRPC(t, "mismatch", remove("admin", ""), control.CodeConflict, control.ReasonRoleMismatch)
	if cur, _ := re.Detail("currentRole"); cur != "restricted" {
		t.Fatalf("currentRole %v", cur)
	}
	wantRPC(t, "bogus", remove("root", ""), control.CodeInvalidParams, control.ReasonInvalid)
	wantRPC(t, "stale", remove("admin", "0000000000000000"), control.CodeConflict, control.ReasonVersionMismatch)
	now, err := os.ReadFile(d.n.paths.ConfigFile)
	if err != nil || string(now) != string(file) || getVersioned(t, d.n).Version != before {
		t.Fatalf("config changed by a refused removal (%v)", err)
	}
	if got := queued(sub); len(got) != 0 {
		t.Fatalf("events: %+v", got)
	}
	if err := remove("restricted", before); err != nil {
		t.Fatal(err)
	}
	if len(getVersioned(t, d.n).Value.Peers) != 0 {
		t.Fatal("peer not removed")
	}
	wantParam(t, "v1.peers.remove", "ifRole")
}
