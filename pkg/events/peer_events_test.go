// Copyright (C) 2026 The lapis-p2p Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package events

import (
	"encoding/json"
	"reflect"
	"slices"
	"strings"
	"testing"
)

func TestPeerLifecycleSubscriptionFilters(t *testing.T) {
	b := NewBus()
	lifecycle := []Type{PeerAdded, PeerRemoved, PeerUpdated}
	for _, tc := range []struct {
		name string
		o    SubscribeOptions
		want []Type
	}{
		{"exact other", SubscribeOptions{Types: []string{string(PeerConnected)}}, nil},
		{"config.changed", SubscribeOptions{Types: []string{string(ConfigChanged)}}, []Type{ConfigChanged}},
		{"peer.*", SubscribeOptions{Types: []string{"peer.*"}}, lifecycle},
		{"no filter", SubscribeOptions{}, append([]Type{ConfigChanged}, lifecycle...)},
		{"topics only", SubscribeOptions{Topics: []string{"t.a"}}, nil},
		{"peer.* with topics", SubscribeOptions{Types: []string{"peer.*"}, Topics: []string{"t.a"}}, lifecycle},
	} {
		tc.o.Buffer = 16
		s := b.SubscribeWith(tc.o)
		b.Publish(ConfigChanged, ConfigChangedData{Source: "rpc"})
		b.Publish(PeerAdded, PeerAddedData{})
		b.Publish(PeerRemoved, PeerRemovedData{})
		b.Publish(PeerUpdated, PeerUpdatedData{})
		var got []Type
		for len(s.C()) > 0 {
			got = append(got, (<-s.C()).Type)
		}
		s.Close()
		if !slices.Equal(got, tc.want) {
			t.Errorf("%s: got %v, want %v", tc.name, got, tc.want)
		}
	}
}

func TestPeerDisconnectedSchemaHasLastSeenAt(t *testing.T) {
	raw, err := json.Marshal(JSONSchema())
	if err != nil {
		t.Fatal(err)
	}
	var schema struct {
		OneOf []struct {
			Properties struct {
				Type struct {
					Const Type `json:"const"`
				} `json:"type"`
				Data struct {
					Properties map[string]struct {
						Format      string `json:"format"`
						Description string `json:"description"`
					} `json:"properties"`
					Required []string `json:"required"`
				} `json:"data"`
			} `json:"properties"`
		} `json:"oneOf"`
	}
	if err := json.Unmarshal(raw, &schema); err != nil {
		t.Fatal(err)
	}
	for _, v := range schema.OneOf {
		if v.Properties.Type.Const != PeerDisconnected {
			continue
		}
		data := v.Properties.Data
		p := data.Properties["lastSeenAt"]
		if p.Format != "date-time" || !strings.Contains(p.Description, "RFC 3339") {
			t.Fatalf("lastSeenAt = %+v", p)
		}
		if !slices.Contains(data.Required, "lastSeenAt") {
			t.Fatalf("required = %v", data.Required)
		}
		return
	}
	t.Fatal("no peer.disconnected variant")
}

func TestPeerLifecycleSchema(t *testing.T) {
	raw, err := json.Marshal(JSONSchema())
	if err != nil {
		t.Fatal(err)
	}
	type object struct {
		Properties map[string]struct {
			Const       string   `json:"const"`
			Description string   `json:"description"`
			Enum        []string `json:"enum"`
		} `json:"properties"`
		Required []string `json:"required"`
	}
	var schema struct {
		OneOf []struct {
			Properties struct {
				Type struct {
					Const Type `json:"const"`
				} `json:"type"`
				Data json.RawMessage `json:"data"`
			} `json:"properties"`
		} `json:"oneOf"`
	}
	if err := json.Unmarshal(raw, &schema); err != nil {
		t.Fatal(err)
	}
	want := map[Type]string{
		PeerAdded:   "deviceId,name,role,source",
		PeerRemoved: "deviceId,name,source",
		PeerUpdated: "changed,deviceId,name,role",
	}
	seen := 0
	for _, v := range schema.OneOf {
		typ := v.Properties.Type.Const
		req, ok := want[typ]
		if !ok {
			continue
		}
		seen++
		var data object
		if err := json.Unmarshal(v.Properties.Data, &data); err != nil {
			t.Fatal(err)
		}
		slices.Sort(data.Required)
		if got := strings.Join(data.Required, ","); got != req {
			t.Errorf("%s: required %s, want %s", typ, got, req)
		}
		if len(data.Properties["role"].Enum) != 0 {
			t.Errorf("%s: role has an enum", typ)
		}
		if typ == PeerUpdated {
			for _, f := range []string{"addresses", "autoAccept", "overrides", "introducer", "introducedBy"} {
				if data.Properties[f].Description == "" {
					t.Errorf("%s: %s has no description", typ, f)
				}
			}
		}
	}
	if seen != len(want) {
		t.Fatalf("schema has %d peer lifecycle variants", seen)
	}

	keys := func(d PeerUpdatedData) map[string]json.RawMessage {
		b, err := json.Marshal(d)
		if err != nil {
			t.Fatal(err)
		}
		var m map[string]json.RawMessage
		if err := json.Unmarshal(b, &m); err != nil {
			t.Fatal(err)
		}
		return m
	}
	if m := keys(PeerUpdatedData{}); len(m) != 4 {
		t.Errorf("nil pointers not omitted: %v", m)
	}
	full := keys(PeerUpdatedData{Addresses: new([]string{}), AutoAccept: new(false), Overrides: new(map[string]bool{}), Introducer: new(false), IntroducedBy: new("")})
	for f, val := range map[string]string{"addresses": "[]", "autoAccept": "false", "overrides": "{}", "introducer": "false", "introducedBy": `""`} {
		if string(full[f]) != val {
			t.Errorf("%s = %s, want %s", f, full[f], val)
		}
	}
	topic := reflect.TypeFor[TopicEvent]()
	for _, d := range []any{PeerAddedData{}, PeerRemovedData{}, PeerUpdatedData{}} {
		if reflect.TypeOf(d).Implements(topic) {
			t.Errorf("%T implements TopicEvent", d)
		}
	}
}
