// Copyright (C) 2026 The lapis-p2p Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package events

import (
	"bufio"
	"bytes"
	"encoding/json"
	"slices"
	"strings"
	"testing"

	"github.com/omgitsyasir/lapis-p2p/pkg/identity"
)

func TestFilterAndOrder(t *testing.T) {
	b := NewBus()
	all := b.Subscribe(10)
	daemon := b.Subscribe(10, "daemon.*")
	exact := b.Subscribe(10, string(ConfigChanged))
	defer all.Close()
	defer daemon.Close()
	defer exact.Close()

	b.Publish(DaemonStarted, nil)
	b.Publish(ConfigChanged, nil)
	b.Publish(DaemonStopping, nil)

	if n := len(all.C()); n != 3 {
		t.Fatalf("all got %d events", n)
	}
	if n := len(daemon.C()); n != 2 {
		t.Fatalf("daemon.* got %d events", n)
	}
	if n := len(exact.C()); n != 1 {
		t.Fatalf("exact got %d events", n)
	}
	var last uint64
	for range 3 {
		ev := <-all.C()
		if ev.Seq != last+1 {
			t.Fatalf("seq %d after %d", ev.Seq, last)
		}
		last = ev.Seq
	}
}

func TestPrefixFilterNeedsDot(t *testing.T) {
	b := NewBus()
	s := b.Subscribe(10, "daemon.*")
	defer s.Close()
	b.Publish("daemonx.foo", nil)
	if len(s.C()) != 0 {
		t.Fatal("prefix filter matched without a dot boundary")
	}
}

func TestSlowSubscriberGetsDropNotice(t *testing.T) {
	b := NewBus()
	s := b.Subscribe(2)
	defer s.Close()
	for range 5 {
		b.Publish(ConfigChanged, nil)
	}
	// Buffer held events 1 and 2; 3,4,5 were dropped.
	<-s.C()
	<-s.C()
	b.Publish(DaemonStopping, nil)
	notice := <-s.C()
	if notice.Type != EventsDropped || notice.Data.(EventsDroppedData).Count != 3 {
		t.Fatalf("got %+v, want drop notice with count 3", notice)
	}
	if ev := <-s.C(); ev.Type != DaemonStopping || ev.Seq != 6 {
		t.Fatalf("got %+v after notice", ev)
	}
}

func TestCloseIsIdempotent(t *testing.T) {
	b := NewBus()
	s := b.Subscribe(1)
	s.Close()
	s.Close()
	b.Publish(ConfigChanged, nil) // must not panic on a closed channel
	if _, ok := <-s.C(); ok {
		t.Fatal("channel not closed")
	}
}

func TestNDJSON(t *testing.T) {
	var buf bytes.Buffer
	enc := NewNDJSONEncoder(&buf)
	enc.Encode(Event{Seq: 1, Type: DaemonStarted, Data: DaemonStartedData{DeviceID: "X"}})
	enc.Encode(Event{Seq: 2, Type: DaemonStopping})
	sc := bufio.NewScanner(&buf)
	lines := 0
	for sc.Scan() {
		var m map[string]any
		if err := json.Unmarshal(sc.Bytes(), &m); err != nil {
			t.Fatalf("line %d not JSON: %v", lines, err)
		}
		lines++
	}
	if lines != 2 {
		t.Fatalf("got %d lines", lines)
	}
}

func TestSchemaCoversAllTypes(t *testing.T) {
	s := JSONSchema()
	if got, want := len(s["oneOf"].([]any)), len(Descriptors()); got != want {
		t.Fatalf("schema has %d variants, want %d", got, want)
	}
	if _, err := json.Marshal(s); err != nil {
		t.Fatal(err)
	}
}

func TestPeerConnectedSchemaHasFeatures(t *testing.T) {
	raw, err := json.Marshal(JSONSchema())
	if err != nil {
		t.Fatal(err)
	}
	var s map[string]any
	if err := json.Unmarshal(raw, &s); err != nil {
		t.Fatal(err)
	}
	var data map[string]any
	for _, v := range s["oneOf"].([]any) {
		props := v.(map[string]any)["properties"].(map[string]any)
		if props["type"].(map[string]any)["const"] == string(PeerConnected) {
			data = props["data"].(map[string]any)
		}
	}
	if data == nil {
		t.Fatal("no peer.connected variant")
	}
	f, ok := data["properties"].(map[string]any)["features"].(map[string]any)
	if !ok {
		t.Fatal("peer.connected data has no features property")
	}
	if f["type"] != "array" || f["items"].(map[string]any)["type"] != "string" {
		t.Fatalf("features schema = %v", f)
	}
	if d, _ := f["description"].(string); d == "" {
		t.Fatal("features has no description")
	}
	if req, _ := data["required"].([]any); slices.Contains(req, any("features")) {
		t.Fatal("features must be optional")
	}

	without, _ := json.Marshal(PeerConnectedData{DeviceID: "x"})
	if strings.Contains(string(without), "features") {
		t.Fatalf("empty features marshalled: %s", without)
	}
	with, _ := json.Marshal(PeerConnectedData{DeviceID: "x", Features: []string{"transfer"}})
	if !strings.Contains(string(with), `"features":["transfer"]`) {
		t.Fatalf("features missing: %s", with)
	}
}

func TestConfigChangedSourceIsOpenString(t *testing.T) {
	raw, err := json.Marshal(JSONSchema())
	if err != nil {
		t.Fatal(err)
	}
	var s map[string]any
	if err := json.Unmarshal(raw, &s); err != nil {
		t.Fatal(err)
	}
	var data map[string]any
	for _, v := range s["oneOf"].([]any) {
		props := v.(map[string]any)["properties"].(map[string]any)
		if props["type"].(map[string]any)["const"] == string(ConfigChanged) {
			data = props["data"].(map[string]any)
		}
	}
	if data == nil {
		t.Fatal("no config.changed variant")
	}
	props := data["properties"].(map[string]any)
	source := props["source"].(map[string]any)
	if _, ok := source["enum"]; ok || source["type"] != "string" {
		t.Fatalf("source must be an open string: %v", source)
	}
	desc, _ := source["description"].(string)
	for _, known := range []string{"rpc", "init", "pairing", "introducer", "remote:<DeviceID>", "expiry"} {
		if !strings.Contains(desc, known) {
			t.Errorf("source description %q does not name %q", desc, known)
		}
	}
	version, ok := props["version"].(map[string]any)
	if !ok || version["type"] != "string" {
		t.Fatalf("version schema = %v", props["version"])
	}
	if req, _ := data["required"].([]any); !slices.Contains(req, any("version")) {
		t.Fatal("version must be required")
	}

	remote := ConfigSourceRemotePrefix + identity.NewDeviceID([]byte("admin")).String()
	for _, known := range []string{ConfigSourceRPC, ConfigSourceInit, ConfigSourcePairing, ConfigSourceIntroducer, ConfigSourceExpiry, remote} {
		if !KnownConfigSource(known) {
			t.Errorf("KnownConfigSource(%q) = false", known)
		}
	}
	for _, unknown := range []string{"", "other", "remote:", "remote:junk"} {
		if KnownConfigSource(unknown) {
			t.Errorf("KnownConfigSource(%q) = true", unknown)
		}
	}
}
