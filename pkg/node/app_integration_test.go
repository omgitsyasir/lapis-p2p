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
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/omgitsyasir/lapis-p2p/pkg/config"
	"github.com/omgitsyasir/lapis-p2p/pkg/control"
	"github.com/omgitsyasir/lapis-p2p/pkg/events"
	"github.com/omgitsyasir/lapis-p2p/pkg/identity"
)

// appPair starts alice and bob, each trusting the other (alice dials bob's
// QUIC address), and waits until they are connected.
func appPair(t *testing.T, aliceOpts, bobOpts daemonOpts) (*daemon, *daemon) {
	t.Helper()
	alice, bob := pairTransfers(t, aliceOpts, bobOpts, false)
	connected(t, alice, bob)
	return alice, bob
}

// setTopic accepts topic on d from the listed peers.
func (d *daemon) setTopic(t *testing.T, topic string, allow ...*daemon) {
	t.Helper()
	ids := []identity.DeviceID{}
	for _, o := range allow {
		ids = append(ids, o.id())
	}
	if err := d.c.Call(t.Context(), "v1.app.topics.set", AppTopicSetParams{Topic: topic, Allow: ids}, nil); err != nil {
		t.Fatalf("v1.app.topics.set %s: %v", topic, err)
	}
}

func (d *daemon) appSend(peer, topic, data string, timeout *int) (AppSendResult, error) {
	var res AppSendResult
	p := AppSendParams{Peer: peer, Topic: topic, Data: json.RawMessage(data), ConnectTimeoutSeconds: timeout}
	err := d.c.Call(context.Background(), "v1.app.send", p, &res)
	return res, err
}

func intp(i int) *int { return &i }

func appReasonOf(err error) string { return control.ReasonOf(err) }

// wantReason fails unless err is an RPC error with the given reason and its catalogued code.
func wantAppReason(t *testing.T, err error, reason string) *control.Error {
	t.Helper()
	var re *control.Error
	if !errors.As(err, &re) || re.Reason() != reason {
		t.Fatalf("got %v, want reason %q", err, reason)
	}
	if code, _ := control.ReasonCode(reason); re.Code != code {
		t.Fatalf("reason %q came with code %d, want %d", reason, re.Code, code)
	}
	return re
}

// listen subscribes a second control connection to app messages on topics.
// While it is open it is a receiver.
func listen(t *testing.T, d *daemon, topics ...string) (<-chan events.Event, func()) {
	t.Helper()
	c, err := control.Dial(t.Context(), d.n.paths.ControlAddress)
	if err != nil {
		t.Fatal(err)
	}
	ch, err := c.Subscribe(t.Context(), control.SubscribeParams{Types: []string{"app.message"}, Topics: topics})
	if err != nil {
		t.Fatal(err)
	}
	return ch, func() { c.Close() }
}

// TestAppMessageDelivery: a message sent by alice on a topic bob allows
// arrives as an app.message event with the sender taken from the connection,
// compact data and a UTC timestamp, for socket and in-process subscribers.
func TestAppMessageDelivery(t *testing.T) {
	alice, bob := appPair(t, daemonOpts{}, daemonOpts{})
	bob.setTopic(t, "t.sync", alice)
	ch, stop := listen(t, bob, "t.sync")
	defer stop()

	res, err := alice.appSend("bob", "t.sync", "{ \"seq\":  7 }", nil)
	if err != nil {
		t.Fatal(err)
	}
	if res.State != "delivered" || res.ID == "" {
		t.Fatalf("result %+v", res)
	}
	select {
	case ev := <-ch:
		m := ev.Data.(map[string]any)
		if ev.Type != events.AppMessage || m["id"] != res.ID || m["deviceId"] != alice.id().String() || m["topic"] != "t.sync" {
			t.Fatalf("event %+v", ev)
		}
		if d, _ := m["data"].(map[string]any); d["seq"] != float64(7) {
			t.Fatalf("data %v", m["data"])
		}
		at, err := time.Parse(time.RFC3339Nano, m["receivedAt"].(string))
		if err != nil || at.Location() != time.UTC || time.Since(at) > 10*time.Second || time.Until(at) > 10*time.Second {
			t.Fatalf("receivedAt %v (%v)", m["receivedAt"], err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("no app.message on the socket subscription")
	}
	ev := bob.waitEvent(t, events.AppMessage, func(e events.Event) bool { return e.Data.(events.AppMessageData).ID == res.ID })
	if got := ev.Data.(events.AppMessageData); string(got.Data) != `{"seq":7}` || got.DeviceID != alice.id().String() {
		t.Fatalf("in-process event %+v (%s)", got, got.Data)
	}

	for _, data := range []string{`null`, `"text"`, `[1, 2]`} {
		res, err := alice.appSend("bob", "t.sync", data, nil)
		if err != nil {
			t.Fatalf("data %s: %v", data, err)
		}
		bob.waitEvent(t, events.AppMessage, func(e events.Event) bool { return e.Data.(events.AppMessageData).ID == res.ID })
	}
}

// TestAppMessageNoReceiver: an allowed topic nobody listens on is refused at
// once with no-receiver; a listener makes the same send succeed, and it stops
// being a receiver when its connection ends.
func TestAppMessageNoReceiver(t *testing.T) {
	alice, bob := appPair(t, daemonOpts{}, daemonOpts{})
	bob.sub.Close() // the harness's unfiltered subscription is a receiver too
	bob.setTopic(t, "t.sync", alice)

	start := time.Now()
	_, err := alice.appSend("bob", "t.sync", `1`, nil)
	wantAppReason(t, err, control.ReasonNoReceiver)
	if d := time.Since(start); d > 3*time.Second {
		t.Fatalf("no-receiver took %v; it must not wait for the ack timeout", d)
	}

	_, stopOther := listen(t, bob, "t.other")
	if _, err := alice.appSend("bob", "t.sync", `1`, nil); appReasonOf(err) != control.ReasonNoReceiver {
		t.Fatalf("a listener on another topic made it deliverable: %v", err)
	}
	stopOther()

	_, stop := listen(t, bob, "t.*")
	if _, err := alice.appSend("bob", "t.sync", `1`, nil); err != nil {
		t.Fatalf("with a listener: %v", err)
	}
	stop()
	eventually(t, "no-receiver again after the listener left", 10*time.Second, func() bool {
		_, err := alice.appSend("bob", "t.sync", `1`, nil)
		return appReasonOf(err) == control.ReasonNoReceiver
	})
}

// TestAppMessageDenied: unknown topics and topics that do not allow the
// sender are indistinguishable to the sender, are reported once each on the
// receiver as app.denied, and never produce an app.message.
func TestAppMessageDenied(t *testing.T) {
	alice, bob := appPair(t, daemonOpts{}, daemonOpts{})
	bob.setTopic(t, "t.nope", &daemon{n: bob.n}) // allows only bob himself: not alice
	bob.setTopic(t, "t.ok", alice)

	start := time.Now()
	_, e1 := alice.appSend("bob", "t.unknown", `1`, nil)
	_, e2 := alice.appSend("bob", "t.nope", `1`, nil)
	re1, re2 := wantAppReason(t, e1, control.ReasonTopicNotAvailable), wantAppReason(t, e2, control.ReasonTopicNotAvailable)
	if re1.Message != re2.Message {
		t.Fatalf("messages differ: %q vs %q", re1.Message, re2.Message)
	}
	if time.Since(start) > 5*time.Second {
		t.Fatal("denial waited for the ack timeout")
	}

	if _, err := alice.appSend("bob", "t.ok", `1`, nil); err != nil {
		t.Fatalf("an allowed topic after the denials: %v", err)
	}
	var denied []string
	for {
		ev := bob.waitEvent(t, events.AppDenied, nil)
		d := ev.Data.(events.AppDeniedData)
		if d.DeviceID != alice.id().String() {
			t.Fatalf("denied %+v", d)
		}
		denied = append(denied, d.Topic)
		if len(denied) == 2 {
			break
		}
	}
	slices.Sort(denied)
	if !slices.Equal(denied, []string{"t.nope", "t.unknown"}) {
		t.Fatalf("app.denied topics %v", denied)
	}
	// The first app.message bob saw is the allowed one.
	ev := bob.waitEvent(t, events.AppMessage, nil)
	if got := ev.Data.(events.AppMessageData).Topic; got != "t.ok" {
		t.Fatalf("app.message on %s", got)
	}
}

// TestAppTopicRoles: role lists follow the peer's current role, admin is its
// own role, peers paired later are covered, and an unpaired device never is.
func TestAppTopicRoles(t *testing.T) {
	alice, bob := appPair(t, daemonOpts{}, daemonOpts{})
	carol := startDaemonWith(t, "carol", daemonOpts{})
	carol.addPeerNamed(t, bob, "bob", bob.addr("quic"))

	set := func(topic string, roles ...string) {
		t.Helper()
		if err := bob.c.Call(t.Context(), "v1.app.topics.set", AppTopicSetParams{Topic: topic, Roles: roles}, nil); err != nil {
			t.Fatal(err)
		}
	}
	set("com.example.friends", "restricted", "full", "admin")
	set("com.example.friends.own", "full", "admin")
	set("com.example.only-full", "full")

	ok := func(d *daemon, topic string) {
		t.Helper()
		if _, err := d.appSend("bob", topic, `1`, nil); err != nil {
			t.Fatalf("%s on %s: %v", d.n.Config().Device.Name, topic, err)
		}
	}
	refused := func(d *daemon, topic string) {
		t.Helper()
		_, err := d.appSend("bob", topic, `1`, nil)
		wantAppReason(t, err, control.ReasonTopicNotAvailable)
	}

	ok(alice, "com.example.friends")
	refused(alice, "com.example.friends.own")
	refused(alice, "com.example.only-full")

	bob.setRole(t, alice, config.RoleFull) // no edit of the topics
	ok(alice, "com.example.friends.own")
	ok(alice, "com.example.only-full")

	bob.setRole(t, alice, config.RoleAdmin)
	ok(alice, "com.example.friends")
	ok(alice, "com.example.friends.own")
	refused(alice, "com.example.only-full") // roles ['full'] does not include admin

	// Carol is paired after the topics exist.
	bob.addPeerNamed(t, carol, "carol")
	connected(t, carol, bob)
	ok(carol, "com.example.friends")
	refused(carol, "com.example.friends.own")

	// Removed, she is admitted by no role list.
	if err := bob.c.Call(t.Context(), "v1.peers.remove", PeerParams{DeviceID: carol.id()}, nil); err != nil {
		t.Fatal(err)
	}
	for _, topic := range []string{"com.example.friends", "com.example.friends.own", "com.example.only-full"} {
		if bob.n.Config().AppTopicAllows(topic, carol.id()) {
			t.Fatalf("removed peer admitted on %s", topic)
		}
	}
	eventually(t, "carol cannot send any more", 15*time.Second, func() bool {
		_, err := carol.appSend("bob", "com.example.friends", `1`, intp(0))
		return err != nil
	})
}

// TestAppMessageRateLimited: a burst beyond the receiver's per-peer limit is
// answered with rate-limited, publishes nothing extra, and the daemon stays
// responsive.
func TestAppMessageRateLimited(t *testing.T) {
	alice, bob := appPair(t, daemonOpts{}, daemonOpts{mod: func(c *config.Config) { c.App.RateLimitPerPeer = 2 }})
	bob.setTopic(t, "t.sync", alice)

	var (
		mu                 sync.Mutex
		delivered, limited int
		other              []error
		wg                 sync.WaitGroup
	)
	for range 12 {
		wg.Go(func() {
			_, err := alice.appSend("bob", "t.sync", `1`, nil)
			mu.Lock()
			defer mu.Unlock()
			switch {
			case err == nil:
				delivered++
			case appReasonOf(err) == control.ReasonRateLimited:
				limited++
			default:
				other = append(other, err)
			}
		})
	}
	if err := bob.c.Call(t.Context(), "v1.status", nil, &Status{}); err != nil {
		t.Fatalf("status during the burst: %v", err)
	}
	wg.Wait()
	if len(other) > 0 || delivered < 2 || limited < 1 || delivered+limited != 12 {
		t.Fatalf("delivered %d, limited %d, other %v", delivered, limited, other)
	}
	got := 0
	for len(bob.sub.C()) > 0 {
		if ev := <-bob.sub.C(); ev.Type == events.AppMessage {
			got++
		}
	}
	if got != delivered {
		t.Fatalf("bob published %d app.message events for %d delivered sends", got, delivered)
	}
	if st := bob.n.snap.Load().App.RateLimitPerPeer; st != 2 {
		t.Fatalf("rate limit %d", st)
	}
	eventually(t, "the limit to refill", 15*time.Second, func() bool {
		_, err := alice.appSend("bob", "t.sync", `1`, nil)
		return err == nil
	})
}

// TestAppMessageLimits: the 64 KiB rule applies to the compact encoding, and
// bad input is rejected before anything is sent.
func TestAppMessageLimits(t *testing.T) {
	alice, bob := appPair(t, daemonOpts{}, daemonOpts{})
	bob.setTopic(t, "t.sync", alice)

	exact := `"` + strings.Repeat("x", 65534) + `"`
	if len(exact) != 65536 {
		t.Fatal("bad test data")
	}
	if _, err := alice.appSend("bob", "t.sync", exact, nil); err != nil {
		t.Fatalf("65536 compact bytes: %v", err)
	}
	if _, err := alice.appSend("bob", "t.sync", `"`+strings.Repeat("x", 65535)+`"`, nil); appReasonOf(err) != control.ReasonInvalid {
		t.Fatalf("65537 compact bytes: %v", err)
	}
	padded := `{"a":` + strings.Repeat(" ", 70000) + `1}`
	if _, err := alice.appSend("bob", "t.sync", padded, nil); err != nil {
		t.Fatalf("whitespace-padded data: %v", err)
	}
	// A body that HTML-escapes to more than 64 KiB on the wire is still within the limit.
	if _, err := alice.appSend("bob", "t.sync", `"`+strings.Repeat("<", 65534)+`"`, nil); err != nil {
		t.Fatalf("65536 bytes of '<': %v", err)
	}

	check := func(what string, params any, reason string) {
		t.Helper()
		err := alice.c.Call(t.Context(), "v1.app.send", params, nil)
		re := wantAppReason(t, err, reason)
		if re.Code != control.CodeInvalidParams && reason == control.ReasonInvalid {
			t.Fatalf("%s: code %d", what, re.Code)
		}
	}
	check("missing data", map[string]any{"peer": "bob", "topic": "t.sync"}, control.ReasonInvalid)
	check("bad topic", AppSendParams{Peer: "bob", Topic: "Bad Topic", Data: json.RawMessage(`1`)}, control.ReasonInvalid)
	check("long topic", AppSendParams{Peer: "bob", Topic: strings.Repeat("a", 65), Data: json.RawMessage(`1`)}, control.ReasonInvalid)
	check("unknown peer", AppSendParams{Peer: "nobody", Topic: "t.sync", Data: json.RawMessage(`1`)}, control.ReasonUnknownPeer)
	check("timeout -1", AppSendParams{Peer: "bob", Topic: "t.sync", Data: json.RawMessage(`1`), ConnectTimeoutSeconds: intp(-1)}, control.ReasonInvalid)
	check("timeout 3601", AppSendParams{Peer: "bob", Topic: "t.sync", Data: json.RawMessage(`1`), ConnectTimeoutSeconds: intp(3601)}, control.ReasonInvalid)
	check("ifVersion (A6)", map[string]any{"peer": "bob", "topic": "t.sync", "data": 1, "ifVersion": 3}, control.ReasonInvalid)
}

// TestAppMessagePeerUnsupported: a connected peer without the feature fails
// at once; others keep working.
func TestAppMessagePeerUnsupported(t *testing.T) {
	alice := startDaemonWith(t, "alice", daemonOpts{})
	bob := startDaemonWith(t, "bob", daemonOpts{dropFeatures: []string{"app.messages"}})
	carol := startDaemonWith(t, "carol", daemonOpts{})
	alice.addPeerNamed(t, bob, "bob", bob.addr("quic"))
	alice.addPeerNamed(t, carol, "carol", carol.addr("quic"))
	for _, d := range []*daemon{bob, carol} {
		d.addPeerNamed(t, alice, "alice")
		d.setTopic(t, "t.sync", alice)
	}
	connected(t, alice, bob)
	connected(t, alice, carol)

	if slices.Contains(alice.peer(t, bob).Features, "app.messages") {
		t.Fatalf("bob announced app.messages: %v", alice.peer(t, bob).Features)
	}
	start := time.Now()
	_, err := alice.appSend("bob", "t.sync", `1`, nil)
	re := wantAppReason(t, err, control.ReasonPeerUnsupported)
	if f, _ := re.Detail("feature"); f != "app.messages" {
		t.Fatalf("data.feature = %v", f)
	}
	if time.Since(start) > 2*time.Second {
		t.Fatal("peer-unsupported was not immediate")
	}
	if _, err := alice.appSend("carol", "t.sync", `1`, nil); err != nil {
		t.Fatalf("carol: %v", err)
	}

	bob.stop()
	eventually(t, "bob's absence", 15*time.Second, func() bool {
		_, err := alice.appSend("bob", "t.sync", `1`, intp(0))
		return appReasonOf(err) == control.ReasonPeerNotConnected
	})
}

// TestAppMessageNotConnected: without a connection a send fails at once with
// timeout 0, waits (and dials) with a positive timeout, and succeeds when the
// peer comes up in time.
func TestAppMessageNotConnected(t *testing.T) {
	alice := startDaemonWith(t, "alice", daemonOpts{})
	port := freeUDPPorts(t, 1)
	addr := fmt.Sprintf("quic://127.0.0.1:%d", port)
	bobPaths, bobID := initProfile(t, "bob", func(c *config.Config) {
		c.Listen.Addresses = []string{addr}
		c.Peers = []config.PeerConfig{{DeviceID: alice.id(), Name: "alice", Addresses: []string{"dynamic"}}}
		c.App.Topics = []config.AppTopicConfig{{Topic: "t.sync", Allow: []identity.DeviceID{alice.id()}}}
	})
	if err := alice.c.Call(t.Context(), "v1.peers.add", PeerAddParams{DeviceID: bobID, Name: "bob", Addresses: []string{addr}}, nil); err != nil {
		t.Fatal(err)
	}

	start := time.Now()
	_, err := alice.appSend("bob", "t.sync", `1`, intp(0))
	wantAppReason(t, err, control.ReasonPeerNotConnected)
	if time.Since(start) > time.Second {
		t.Fatal("timeout 0 waited")
	}

	start = time.Now()
	_, err = alice.appSend("bob", "t.sync", `1`, intp(1))
	wantAppReason(t, err, control.ReasonPeerNotConnected)
	if d := time.Since(start); d < 800*time.Millisecond || d > 8*time.Second {
		t.Fatalf("timeout 1 took %v", d)
	}

	// Bob comes up while a send is waiting for him.
	type result struct {
		res AppSendResult
		err error
	}
	done := make(chan result, 1)
	go func() {
		res, err := alice.appSend("bob", "t.sync", `1`, intp(30))
		done <- result{res, err}
	}()
	time.Sleep(300 * time.Millisecond)
	bob := startDaemonWith(t, "bob", daemonOpts{paths: bobPaths})
	_ = bob
	select {
	case r := <-done:
		if r.err != nil {
			t.Fatalf("send while bob came up: %v", r.err)
		}
	case <-time.After(40 * time.Second):
		t.Fatal("send did not return")
	}
}

// TestAppMessageNoAck: a peer that never answers gives no-ack after the ack
// timeout and leaves nothing pending.
func TestAppMessageNoAck(t *testing.T) {
	alice, bob := appPair(t, daemonOpts{appAckTimeout: 300 * time.Millisecond}, daemonOpts{appMute: true})
	bob.setTopic(t, "t.sync", alice)

	start := time.Now()
	_, err := alice.appSend("bob", "t.sync", `1`, nil)
	wantAppReason(t, err, control.ReasonNoAck)
	if d := time.Since(start); d < 200*time.Millisecond || d > 8*time.Second {
		t.Fatalf("no-ack after %v", d)
	}
	if n := alice.n.AppMessages().PendingAcks(); n != 0 {
		t.Fatalf("%d pending acks leaked", n)
	}
	// The daemon is fine afterwards.
	if _, err := alice.appSend("bob", "t.sync", `2`, nil); appReasonOf(err) != control.ReasonNoAck {
		t.Fatalf("second send: %v", err)
	}
}

// TestAppMessageDuplicateID: a repeated ID is acknowledged but delivered
// once, per sending peer, and an ID answered "no receiver" is not remembered.
func TestAppMessageDuplicateID(t *testing.T) {
	alice, bob := appPair(t, daemonOpts{}, daemonOpts{})
	carol := startDaemonWith(t, "carol", daemonOpts{})
	carol.addPeerNamed(t, bob, "bob", bob.addr("quic"))
	bob.addPeerNamed(t, carol, "carol")
	connected(t, carol, bob)
	bob.setTopic(t, "t.sync", alice, carol)

	raw := func(d *daemon, id, data string) {
		t.Helper()
		c := d.n.Peers().Conn(bob.id())
		if c == nil {
			t.Fatal("no connection")
		}
		msg := map[string]any{"id": id, "topic": "t.sync", "data": json.RawMessage(data)}
		if err := c.Control().SendData("app.message", 0, msg); err != nil {
			t.Fatal(err)
		}
	}
	// flush returns once everything alice and carol sent before has been
	// processed: control messages of one connection are handled in order.
	flush := func(d *daemon) {
		t.Helper()
		if _, err := d.appSend("bob", "t.sync", `"flush"`, nil); err != nil {
			t.Fatal(err)
		}
	}
	rx := bob.n.Events().Subscribe(256, "app.message")
	// Collect events over time rather than draining once.
	var mu sync.Mutex
	seen := map[string]int{}
	go func() {
		for ev := range rx.C() {
			mu.Lock()
			seen[ev.Data.(events.AppMessageData).ID+"@"+ev.Data.(events.AppMessageData).DeviceID[:7]]++
			mu.Unlock()
		}
	}()
	seenCount := func(id string, d *daemon) int {
		mu.Lock()
		defer mu.Unlock()
		return seen[id+"@"+d.id().String()[:7]]
	}

	raw(alice, "dup1", `{"a":1}`)
	raw(alice, "dup1", `{"a":1}`)
	raw(alice, "other", `{"a":1}`) // same data, new ID
	raw(carol, "dup1", `{"a":1}`)  // same ID, another peer
	flush(alice)
	flush(carol)
	eventually(t, "events to be counted", 5*time.Second, func() bool { return seenCount("other", alice) == 1 && seenCount("dup1", carol) == 1 })
	if n := seenCount("dup1", alice); n != 1 {
		t.Fatalf("duplicate ID published %d times", n)
	}

	// "no receiver" is not remembered.
	bob.sub.Close()
	rx.Close()
	raw(alice, "retry1", `1`)
	// Control messages of one connection are handled in order: once this
	// answer says no-receiver, "retry1" before it has been answered the same.
	if _, err := alice.appSend("bob", "t.sync", `1`, nil); appReasonOf(err) != control.ReasonNoReceiver {
		t.Fatalf("flush send: %v", err)
	}
	rx2 := bob.n.Events().Subscribe(16, "app.message")
	defer rx2.Close()
	raw(alice, "retry1", `1`)
	select {
	case ev := <-rx2.C():
		if ev.Data.(events.AppMessageData).ID != "retry1" {
			t.Fatalf("got %+v", ev.Data)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("the retry of an ID that was answered 'no receiver' was suppressed")
	}
}

// TestAppTopicsRPC: set replaces, validation, remove, list, on-disk state,
// live application, concurrent edits and remote admin.
func TestAppTopicsRPC(t *testing.T) {
	alice, bob := appPair(t, daemonOpts{}, daemonOpts{})
	ctx := t.Context()
	topics := func() []config.AppTopicConfig {
		var out []config.AppTopicConfig
		if err := bob.c.Call(ctx, "v1.app.topics.list", nil, &out); err != nil {
			t.Fatal(err)
		}
		return out
	}
	onDisk := func() []config.AppTopicConfig {
		cfg, err := config.Load(bob.n.paths.ConfigFile)
		if err != nil {
			t.Fatal(err)
		}
		return cfg.App.Topics
	}
	if len(topics()) != 0 {
		t.Fatal("topics not empty by default")
	}

	var stored config.AppTopicConfig
	if err := bob.c.Call(ctx, "v1.app.topics.set", AppTopicSetParams{Topic: "t.sync", Allow: []identity.DeviceID{alice.id()}}, &stored); err != nil {
		t.Fatal(err)
	}
	if stored.Topic != "t.sync" || len(stored.Allow) != 1 {
		t.Fatalf("stored %+v", stored)
	}
	if _, err := alice.appSend("bob", "t.sync", `1`, nil); err != nil {
		t.Fatalf("send right after set: %v", err)
	}
	if got := onDisk(); len(got) != 1 || got[0].Topic != "t.sync" {
		t.Fatalf("on disk %+v", got)
	}

	// Replace, with roles only.
	if err := bob.c.Call(ctx, "v1.app.topics.set", AppTopicSetParams{Topic: "t.sync", Roles: []string{"full"}}, nil); err != nil {
		t.Fatal(err)
	}
	if got := topics(); len(got) != 1 || len(got[0].Allow) != 0 || !slices.Equal(got[0].Roles, []string{"full"}) {
		t.Fatalf("after replace %+v", got)
	}
	_, err := alice.appSend("bob", "t.sync", `1`, nil)
	wantAppReason(t, err, control.ReasonTopicNotAvailable)

	for name, p := range map[string]AppTopicSetParams{
		"nobody allowed": {Topic: "t.x"},
		"bad role":       {Topic: "t.x", Roles: []string{"root"}},
		"bad topic":      {Topic: "Bad Topic", AllowAllTrusted: true},
		"duplicate role": {Topic: "t.x", Roles: []string{"full", "full"}},
	} {
		wantAppReason(t, bob.c.Call(ctx, "v1.app.topics.set", p, nil), control.ReasonInvalid)
		_ = name
	}
	wantAppReason(t, bob.c.Call(ctx, "v1.app.topics.remove", AppTopicParams{Topic: "nope"}, nil), control.ReasonNotFound)

	if err := bob.c.Call(ctx, "v1.app.topics.set", AppTopicSetParams{Topic: "t.sync", AllowAllTrusted: true}, nil); err != nil {
		t.Fatal(err)
	}
	if _, err := alice.appSend("bob", "t.sync", `1`, nil); err != nil {
		t.Fatal(err)
	}
	if err := bob.c.Call(ctx, "v1.app.topics.remove", AppTopicParams{Topic: "t.sync"}, nil); err != nil {
		t.Fatal(err)
	}
	_, err = alice.appSend("bob", "t.sync", `1`, nil)
	wantAppReason(t, err, control.ReasonTopicNotAvailable)
	if len(topics()) != 0 || len(onDisk()) != 0 {
		t.Fatal("topic not removed")
	}

	// Concurrent edits of different topics all survive.
	var wg sync.WaitGroup
	for i := range 8 {
		wg.Go(func() {
			err := bob.c.Call(ctx, "v1.app.topics.set", AppTopicSetParams{Topic: fmt.Sprintf("t.c%d", i), AllowAllTrusted: true}, nil)
			if err != nil {
				t.Errorf("concurrent set %d: %v", i, err)
			}
		})
	}
	wg.Wait()
	if len(topics()) != 8 || len(onDisk()) != 8 {
		t.Fatalf("lost updates: %d in memory, %d on disk", len(topics()), len(onDisk()))
	}

	// A remote admin can edit topics like any other config through v1.peer.call.
	bob.setRole(t, alice, config.RoleAdmin)
	var remote config.AppTopicConfig
	if err := alice.remote(t, bob, "v1.app.topics.set", AppTopicSetParams{Topic: "t.remote", AllowAllTrusted: true}, &remote); err != nil {
		t.Fatalf("remote admin set: %v", err)
	}
	if !slices.ContainsFunc(topics(), func(c config.AppTopicConfig) bool { return c.Topic == "t.remote" }) {
		t.Fatal("remote set not applied")
	}
}

// TestAppSubscriptionCleanup: a subscription stops being a receiver when its
// connection dies or its context ends, without any unsubscribe.
func TestAppSubscriptionCleanup(t *testing.T) {
	alice, bob := appPair(t, daemonOpts{}, daemonOpts{})
	bob.sub.Close()
	bob.setTopic(t, "t.sync", alice)
	base := bob.n.Events().Subscribers()

	c, err := control.Dial(t.Context(), bob.n.paths.ControlAddress)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := c.Subscribe(t.Context(), control.SubscribeParams{Topics: []string{"t.sync"}}); err != nil {
		t.Fatal(err)
	}
	if _, err := alice.appSend("bob", "t.sync", `1`, nil); err != nil {
		t.Fatal(err)
	}
	c.Close() // gone without unsubscribing
	eventually(t, "the dead subscription to be removed", 10*time.Second, func() bool { return bob.n.Events().Subscribers() == base })
	_, err = alice.appSend("bob", "t.sync", `1`, nil)
	wantAppReason(t, err, control.ReasonNoReceiver)

	sub := bob.n.Events().SubscribeWith(events.SubscribeOptions{Buffer: 8, Types: []string{"app.message"}, Topics: []string{"t.sync"}})
	if _, err := alice.appSend("bob", "t.sync", `1`, nil); err != nil {
		t.Fatal(err)
	}
	sub.Close()
	_, err = alice.appSend("bob", "t.sync", `1`, nil)
	wantAppReason(t, err, control.ReasonNoReceiver)
}

// TestAppRPCSchema: the app methods, reasons, events and config keys are in
// the generated schemas, with descriptions.
func TestAppRPCSchema(t *testing.T) {
	methods := RPCSchema()["x-methods"].(map[string]any)
	for _, name := range []string{"v1.app.send", "v1.app.pending", "v1.app.cancel", "v1.app.topics.set", "v1.app.topics.remove", "v1.app.topics.list"} {
		m, ok := methods[name].(map[string]any)
		if !ok {
			t.Fatalf("schema lacks %s", name)
		}
		if m["description"] == "" {
			t.Errorf("%s has no description", name)
		}
	}
	b, _ := json.Marshal(methods["v1.app.send"])
	for _, p := range []string{"peer", "topic", "data", "connectTimeoutSeconds", "queue", "ttlSeconds"} {
		var props map[string]any
		var doc struct {
			Params struct {
				Properties map[string]map[string]any `json:"properties"`
			} `json:"params"`
		}
		_ = props
		if err := json.Unmarshal(b, &doc); err != nil {
			t.Fatal(err)
		}
		if doc.Params.Properties[p]["description"] == nil {
			t.Errorf("v1.app.send param %s has no description (%s)", p, b)
		}
	}
	reasons, _ := json.Marshal(RPCSchema()["x-errorReasons"])
	for _, r := range []string{"no-ack", "no-receiver", "topic-not-available", "rate-limited", "queue-full"} {
		if !strings.Contains(string(reasons), `"`+r+`"`) {
			t.Errorf("x-errorReasons lacks %s", r)
		}
	}
	ev, _ := json.Marshal(events.JSONSchema())
	for _, s := range []string{`"app.message"`, `"app.denied"`, `"app.delivered"`, `"app.expired"`} {
		if !strings.Contains(string(ev), s) {
			t.Errorf("events schema lacks %s", s)
		}
	}
	cfg, _ := json.Marshal(config.JSONSchema())
	for _, s := range []string{`"topics"`, `"rateLimitPerPeer"`, `"maxMessagesPerPeer"`, `"maxBytesPerPeer"`, `"allowAllTrusted"`} {
		if !strings.Contains(string(cfg), s) {
			t.Errorf("config schema lacks %s", s)
		}
	}
}
