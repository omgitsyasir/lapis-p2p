// Copyright (C) 2026 The lapis-p2p Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package node

import (
	"reflect"
	"slices"
	"testing"

	"github.com/omgitsyasir/lapis-p2p/pkg/config"
	"github.com/omgitsyasir/lapis-p2p/pkg/events"
	"github.com/omgitsyasir/lapis-p2p/pkg/identity"
)

func TestPeerChanges(t *testing.T) {
	var ids [4]identity.DeviceID
	for i := range ids {
		k, err := identity.Generate()
		if err != nil {
			t.Fatal(err)
		}
		ids[i] = k.DeviceID()
	}
	base := config.PeerConfig{DeviceID: ids[0], Name: "a", Addresses: []string{"dynamic"}}
	other := config.PeerConfig{DeviceID: ids[1], Name: "b"}
	with := func(f func(*config.PeerConfig)) config.PeerConfig {
		p := base
		p.Addresses = slices.Clone(base.Addresses)
		f(&p)
		return p
	}
	// set is a peer with every optional setting on.
	set := with(func(p *config.PeerConfig) {
		p.AutoAccept, p.Introducer, p.IntroducedBy = true, true, ids[3]
		p.Overrides = &config.PeerOverrides{CanExit: new(false)}
	})
	updated := func(p config.PeerConfig, f func(*events.PeerUpdatedData), changed ...string) peerEvent {
		d := events.PeerUpdatedData{DeviceID: p.DeviceID.String(), Name: p.Name, Role: p.EffectiveRole(), Changed: changed}
		if f != nil {
			f(&d)
		}
		return peerEvent{events.PeerUpdated, d}
	}
	one := func(p config.PeerConfig) []config.PeerConfig { return []config.PeerConfig{p} }

	type testCase struct {
		name      string
		old, next []config.PeerConfig
		want      []peerEvent
	}
	cases := []testCase{
		{name: "identical", old: one(set), next: one(set)},
		{name: "reorder", old: []config.PeerConfig{base, other}, next: []config.PeerConfig{other, base}},
		{name: "default role spelled out", old: one(base), next: one(with(func(p *config.PeerConfig) { p.Role = config.RoleRestricted }))},
		{name: "empty overrides", old: one(base), next: one(with(func(p *config.PeerConfig) { p.Overrides = &config.PeerOverrides{} }))},
		{name: "add", next: one(base), want: []peerEvent{{events.PeerAdded, events.PeerAddedData{DeviceID: ids[0].String(), Name: "a", Role: "restricted", Source: "rpc"}}}},
		{name: "remove", old: one(base), want: []peerEvent{{events.PeerRemoved, events.PeerRemovedData{DeviceID: ids[0].String(), Name: "a", Source: "rpc"}}}},
	}
	field := func(name string, old, next config.PeerConfig, f func(*events.PeerUpdatedData)) {
		cases = append(cases, testCase{name, one(old), one(next), []peerEvent{updated(next, f, name)}})
	}
	field("name", base, with(func(p *config.PeerConfig) { p.Name = "z" }), nil)
	field("role", base, with(func(p *config.PeerConfig) { p.Role = config.RoleFull }), nil)
	field("addresses", base, with(func(p *config.PeerConfig) { p.Addresses = []string{"dynamic", "tcp://127.0.0.1:1"} }),
		func(d *events.PeerUpdatedData) { d.Addresses = new([]string{"dynamic", "tcp://127.0.0.1:1"}) })
	field("autoAccept", base, with(func(p *config.PeerConfig) { p.AutoAccept = true }),
		func(d *events.PeerUpdatedData) { d.AutoAccept = new(true) })
	field("overrides", base, with(func(p *config.PeerConfig) { p.Overrides = &config.PeerOverrides{CanExit: new(false)} }),
		func(d *events.PeerUpdatedData) { d.Overrides = new(map[string]bool{"canExit": false}) })
	field("introducer", base, with(func(p *config.PeerConfig) { p.Introducer = true }),
		func(d *events.PeerUpdatedData) { d.Introducer = new(true) })
	field("introducedBy", base, with(func(p *config.PeerConfig) { p.IntroducedBy = ids[3] }),
		func(d *events.PeerUpdatedData) { d.IntroducedBy = new(ids[3].String()) })

	// A relay token never appears in an event.
	field("addresses", base, with(func(p *config.PeerConfig) { p.Addresses = []string{"tcp://127.0.0.1:1?token=secret"} }),
		func(d *events.PeerUpdatedData) { d.Addresses = new([]string{"tcp://127.0.0.1:1?token=REDACTED"}) })
	cleared := with(func(p *config.PeerConfig) { p.Addresses = nil })
	cases = append(cases, testCase{"cleared values", one(set), one(cleared), []peerEvent{updated(cleared, func(d *events.PeerUpdatedData) {
		d.Addresses, d.AutoAccept, d.Overrides = new([]string{}), new(false), new(map[string]bool{})
		d.Introducer, d.IntroducedBy = new(false), new("")
	}, "addresses", "autoAccept", "overrides", "introducer", "introducedBy")}})

	renamed := with(func(p *config.PeerConfig) { p.Name, p.Role = "z", config.RoleAdmin })
	cases = append(cases, testCase{
		"mixed",
		[]config.PeerConfig{base, other},
		[]config.PeerConfig{renamed, {DeviceID: ids[2], Name: "c"}},
		[]peerEvent{
			{events.PeerRemoved, events.PeerRemovedData{DeviceID: ids[1].String(), Name: "b", Source: "rpc"}},
			{events.PeerAdded, events.PeerAddedData{DeviceID: ids[2].String(), Name: "c", Role: "restricted", Source: "rpc"}},
			updated(renamed, nil, "name", "role"),
		},
	})

	for _, tc := range cases {
		if got := peerChanges(tc.old, tc.next, "rpc"); !reflect.DeepEqual(got, tc.want) {
			t.Errorf("%s: got %+v, want %+v", tc.name, got, tc.want)
		}
	}

	next := with(func(p *config.PeerConfig) { p.Addresses = []string{"tcp://127.0.0.1:1"} })
	got := peerChanges(one(base), one(next), "rpc")
	(*got[0].data.(events.PeerUpdatedData).Addresses)[0] = "mutated"
	if next.Addresses[0] != "tcp://127.0.0.1:1" {
		t.Fatal("payload aliases the config")
	}
}
