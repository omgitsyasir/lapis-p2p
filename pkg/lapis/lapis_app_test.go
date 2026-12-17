// Copyright (C) 2026 The lapis-p2p Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package lapis_test

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/omgitsyasir/lapis-p2p/pkg/identity"
	"github.com/omgitsyasir/lapis-p2p/pkg/lapis"
)

// TestAppMessagesEmbedded drives app messages through pkg/lapis only.
func TestAppMessagesEmbedded(t *testing.T) {
	dir := t.TempDir()
	alice := open(t, dir, "alice")
	bob := open(t, dir, "bob")
	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	defer cancel()
	if _, err := alice.AddPeer(ctx, lapis.PeerSpec{ID: bob.ID(), Name: "bob", Addresses: []string{quicAddr(t, bob)}}); err != nil {
		t.Fatal(err)
	}
	if _, err := bob.AddPeer(ctx, lapis.PeerSpec{ID: alice.ID(), Name: "alice"}); err != nil {
		t.Fatal(err)
	}
	if err := alice.WaitConnected(ctx, bob.ID()); err != nil {
		t.Fatal(err)
	}

	entry, err := bob.SetAppTopic(ctx, lapis.AppTopic{Topic: "com.example.app", Allow: []identity.DeviceID{alice.ID()}})
	if err != nil || entry.Topic != "com.example.app" {
		t.Fatalf("SetAppTopic: %+v, %v", entry, err)
	}
	if list, err := bob.AppTopics(ctx); err != nil || len(list) != 1 {
		t.Fatalf("AppTopics: %+v, %v", list, err)
	}

	// No listener yet.
	_, err = alice.SendApp(ctx, "bob", "com.example.app", map[string]int{"n": 1})
	if lapis.ReasonOf(err) != "no-receiver" {
		t.Fatalf("without a listener: %v (reason %q)", err, lapis.ReasonOf(err))
	}

	lctx, stop := context.WithCancel(ctx)
	msgs, err := bob.AppMessages(lctx, "com.example.app")
	if err != nil {
		t.Fatal(err)
	}
	res, err := alice.SendApp(ctx, "bob", "com.example.app", map[string]int{"n": 2})
	if err != nil || res.State != "delivered" {
		t.Fatalf("SendApp: %+v, %v", res, err)
	}
	select {
	case m := <-msgs:
		if m.ID != res.ID || m.DeviceID != alice.ID().String() || string(m.Data) != `{"n":2}` {
			t.Fatalf("message %+v (%s)", m, m.Data)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("no message")
	}

	// Invalid topic filters are refused like on the socket and HTTP paths: a
	// typed "invalid" error, no channel, nothing listens.
	for _, bad := range [][]string{{"Foo"}, {"a.*.*"}, {"com.example.app", ""}, strings.Split(strings.Repeat("a,", 65), ",")[:65]} {
		ch, err := bob.AppMessages(ctx, bad...)
		if ch != nil || lapis.ReasonOf(err) != "invalid" {
			t.Fatalf("filters %q: channel %v, error %v (reason %q)", bad, ch, err, lapis.ReasonOf(err))
		}
	}

	// Cancelling the subscription's context ends the receiver.
	stop()
	deadline := time.Now().Add(10 * time.Second)
	for {
		_, err = alice.SendApp(ctx, "bob", "com.example.app", 3)
		if lapis.ReasonOf(err) == "no-receiver" {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("still deliverable after cancel: %v", err)
		}
		time.Sleep(25 * time.Millisecond)
	}

	if err := bob.RemoveAppTopic(ctx, "com.example.app"); err != nil {
		t.Fatal(err)
	}
	_, err = alice.SendApp(ctx, "bob", "com.example.app", 4)
	if lapis.ReasonOf(err) != "topic-not-available" {
		t.Fatalf("after removal: %v", err)
	}
	if err := bob.RemoveAppTopic(ctx, "com.example.app"); lapis.ReasonOf(err) != "not-found" {
		t.Fatalf("second removal: %v", err)
	}

	// An offline peer with no connect wait fails at once.
	if err := alice.RemovePeer(ctx, bob.ID()); err != nil {
		t.Fatal(err)
	}
	if _, err := alice.AddPeer(ctx, lapis.PeerSpec{ID: bob.ID(), Name: "bob", Addresses: []string{"quic://127.0.0.1:1"}}); err != nil {
		t.Fatal(err)
	}
	bob.Close()
	deadline = time.Now().Add(15 * time.Second)
	for {
		start := time.Now()
		_, err = alice.SendApp(ctx, "bob", "com.example.app", 5, lapis.AppConnectTimeout(0))
		if lapis.ReasonOf(err) == "peer-not-connected" {
			if time.Since(start) > time.Second {
				t.Fatal("AppConnectTimeout(0) waited")
			}
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("offline send: %v", err)
		}
		time.Sleep(25 * time.Millisecond)
	}
}
