// Copyright (C) 2026 The lapis-p2p Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package events

import (
	"encoding/json"
	"strings"
	"testing"
	"time"
)

func appMsg(topic string) AppMessageData {
	return AppMessageData{ID: "x", DeviceID: "d", Topic: topic, Data: json.RawMessage(`1`), ReceivedAt: time.Unix(0, 0).UTC()}
}

func TestSubscribeTopicFilter(t *testing.T) {
	b := NewBus()
	s := b.SubscribeWith(SubscribeOptions{Buffer: 16, Types: []string{string(AppMessage)}, Topics: []string{"t.a", "t.b.*"}})
	defer s.Close()
	for _, topic := range []string{"t.a", "t.b.c", "t.ab", "t.b", "t.c"} {
		b.Publish(AppMessage, appMsg(topic))
	}
	b.Publish(AppDenied, AppDeniedData{Topic: "t.a"}) // another type
	var got []string
	for len(s.C()) > 0 {
		ev := <-s.C()
		if ev.Type != AppMessage {
			t.Fatalf("unexpected type %s through an app.message filter", ev.Type)
		}
		got = append(got, ev.Data.(AppMessageData).Topic)
	}
	if strings.Join(got, ",") != "t.a,t.b.c" {
		t.Fatalf("delivered topics %v", got)
	}

	// Topics without types default to app.*: app events on those topics only.
	only := b.SubscribeWith(SubscribeOptions{Buffer: 16, Topics: []string{"t.a"}})
	defer only.Close()
	b.Publish(AppDenied, AppDeniedData{Topic: "t.a"})
	b.Publish(AppDenied, AppDeniedData{Topic: "t.z"})
	b.Publish(ConfigChanged, ConfigChangedData{Source: "rpc"})
	b.Publish(PeerConnected, PeerConnectedData{})
	if n := len(only.C()); n != 1 {
		t.Fatalf("topics-only subscription got %d events, want 1", n)
	}
	if ev := <-only.C(); ev.Type != AppDenied {
		t.Fatalf("got %s", ev.Type)
	}

	// A plain subscription with a type filter sees every topic.
	plain := b.Subscribe(16, "app.*")
	defer plain.Close()
	b.Publish(AppMessage, appMsg("anything"))
	b.Publish(AppMessage, appMsg("else"))
	if n := len(plain.C()); n != 2 {
		t.Fatalf("plain app.* subscription got %d", n)
	}

	// Topics given, types given: other types are untouched by topics.
	mixed := b.SubscribeWith(SubscribeOptions{Buffer: 16, Types: []string{"app.*", "config.*"}, Topics: []string{"t.a"}})
	defer mixed.Close()
	b.Publish(ConfigChanged, ConfigChangedData{Source: "rpc"})
	b.Publish(AppMessage, appMsg("t.zzz"))
	if n := len(mixed.C()); n != 1 {
		t.Fatalf("mixed subscription got %d events, want only config.changed", n)
	}
}

func TestPublishCountedReceivers(t *testing.T) {
	b := NewBus()
	if _, n := b.PublishCounted(AppMessage, appMsg("t.a")); n != 0 {
		t.Fatalf("no subscribers counted %d", n)
	}
	other := b.SubscribeWith(SubscribeOptions{Buffer: 4, Topics: []string{"t.other"}})
	if _, n := b.PublishCounted(AppMessage, appMsg("t.a")); n != 0 {
		t.Fatalf("subscriber on another topic counted: %d", n)
	}
	one := b.SubscribeWith(SubscribeOptions{Buffer: 4, Topics: []string{"t.a"}})
	if _, n := b.PublishCounted(AppMessage, appMsg("t.a")); n != 1 {
		t.Fatalf("matching subscriber counted %d", n)
	}
	two := b.Subscribe(4)
	if _, n := b.PublishCounted(AppMessage, appMsg("t.a")); n != 2 {
		t.Fatalf("two subscribers counted %d", n)
	}
	if b.Subscribers() != 3 {
		t.Fatalf("Subscribers = %d", b.Subscribers())
	}
	one.Close()
	two.Close()
	other.Close()
	if _, n := b.PublishCounted(AppMessage, appMsg("t.a")); n != 0 || b.Subscribers() != 0 {
		t.Fatalf("after Close: counted %d, %d subscribers", n, b.Subscribers())
	}

	// A subscriber whose buffer is full is not a receiver.
	full := b.Subscribe(1)
	defer full.Close()
	if _, n := b.PublishCounted(AppMessage, appMsg("t.a")); n != 1 {
		t.Fatalf("first publish counted %d", n)
	}
	if _, n := b.PublishCounted(AppMessage, appMsg("t.a")); n != 0 {
		t.Fatalf("publish into a full buffer counted %d", n)
	}
	<-full.C()
	// The drop notice goes first; the event itself is only counted once it fits.
	if _, n := b.PublishCounted(AppMessage, appMsg("t.a")); n != 0 {
		t.Fatalf("drop notice occupies the buffer, counted %d", n)
	}
	if ev := <-full.C(); ev.Type != EventsDropped {
		t.Fatalf("expected the drop notice first, got %s", ev.Type)
	}
}

func TestAppEventPayloads(t *testing.T) {
	var _ TopicEvent = AppMessageData{}
	var _ TopicEvent = AppDeniedData{}
	m := AppMessageData{ID: "i", DeviceID: "d", Topic: "t.a", Data: json.RawMessage(`{"k":1}`), ReceivedAt: time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)}
	if m.EventTopic() != "t.a" || (AppDeniedData{Topic: "t.b"}).EventTopic() != "t.b" {
		t.Fatal("EventTopic")
	}
	b, err := json.Marshal(m)
	if err != nil {
		t.Fatal(err)
	}
	if string(b) != `{"id":"i","deviceId":"d","topic":"t.a","data":{"k":1},"receivedAt":"2026-01-02T03:04:05Z"}` {
		t.Fatalf("JSON = %s", b)
	}
	schema, err := json.Marshal(JSONSchema())
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{`"app.message"`, `"app.denied"`, `"receivedAt"`, `"deviceId"`} {
		if !strings.Contains(string(schema), want) {
			t.Errorf("schema lacks %s", want)
		}
	}
}
