// Copyright (C) 2026 The lapis-p2p Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package node

import (
	"context"
	"encoding/json"
	"fmt"
	mrand "math/rand/v2"
	"net"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/omgitsyasir/lapis-p2p/pkg/appmsg"
	"github.com/omgitsyasir/lapis-p2p/pkg/config"
	"github.com/omgitsyasir/lapis-p2p/pkg/control"
	"github.com/omgitsyasir/lapis-p2p/pkg/events"
	"github.com/omgitsyasir/lapis-p2p/pkg/identity"
	"github.com/omgitsyasir/lapis-p2p/pkg/peers"
)

// queueSend sends with queue:true. A nil timeout means the default, so tests
// with an absent peer pass one.
func (d *daemon) queueSend(peer, topic, data string, timeout *int, ttl int) (AppSendResult, error) {
	var res AppSendResult
	p := AppSendParams{Peer: peer, Topic: topic, Data: json.RawMessage(data), ConnectTimeoutSeconds: timeout, Queue: true, TTLSeconds: ttl}
	err := d.c.Call(context.Background(), "v1.app.send", p, &res)
	return res, err
}

func (d *daemon) mustQueue(t *testing.T, peer, topic, data string) string {
	t.Helper()
	res, err := d.queueSend(peer, topic, data, intp(0), 0)
	if err != nil || res.State != appmsg.StateQueued || res.ID == "" {
		t.Fatalf("queue %s to %s: %+v, %v", topic, peer, res, err)
	}
	return res.ID
}

func (d *daemon) pending(t *testing.T, peer string) []AppPendingMessage {
	t.Helper()
	var list []AppPendingMessage
	if err := d.c.Call(t.Context(), "v1.app.pending", AppPendingParams{Peer: peer}, &list); err != nil {
		t.Fatalf("v1.app.pending: %v", err)
	}
	return list
}

func pendingIDs(list []AppPendingMessage) []string {
	ids := []string{}
	for _, m := range list {
		ids = append(ids, m.ID)
	}
	return ids
}

func (d *daemon) cancelApp(id string) error {
	return d.c.Call(context.Background(), "v1.app.cancel", AppCancelParams{ID: id}, nil)
}

func (d *daemon) queueFile(peer identity.DeviceID) string {
	return filepath.Join(d.n.paths.StateDir, "app-queue", peer.String()+".json")
}

func (d *daemon) waitDelivered(t *testing.T, id string) events.AppDeliveredData {
	t.Helper()
	return d.waitEvent(t, events.AppDelivered, func(e events.Event) bool { return e.Data.(events.AppDeliveredData).ID == id }).Data.(events.AppDeliveredData)
}

func (d *daemon) waitExpired(t *testing.T, id string) events.AppExpiredData {
	t.Helper()
	return d.waitEvent(t, events.AppExpired, func(e events.Event) bool { return e.Data.(events.AppExpiredData).ID == id }).Data.(events.AppExpiredData)
}

func (d *daemon) waitMessage(t *testing.T, id string) {
	t.Helper()
	d.waitEvent(t, events.AppMessage, func(e events.Event) bool { return e.Data.(events.AppMessageData).ID == id })
}

// drain returns the events of type typ already buffered on the harness
// subscription.
func (d *daemon) drain(typ events.Type) []events.Event {
	var out []events.Event
	for len(d.sub.C()) > 0 {
		if ev := <-d.sub.C(); ev.Type == typ {
			out = append(out, ev)
		}
	}
	return out
}

// received reads n app messages from a socket subscription and returns their
// IDs in arrival order.
func received(t *testing.T, ch <-chan events.Event, n int) []string {
	t.Helper()
	var ids []string
	deadline := time.After(30 * time.Second)
	for len(ids) < n {
		select {
		case ev := <-ch:
			ids = append(ids, ev.Data.(map[string]any)["id"].(string))
		case <-deadline:
			t.Fatalf("got %d of %d app messages", len(ids), n)
		}
	}
	return ids
}

// absentPeer adds a peer to d that never runs.
func absentPeer(t *testing.T, d *daemon, name string) identity.DeviceID {
	t.Helper()
	_, id := initProfile(t, name, nil)
	if err := d.c.Call(t.Context(), "v1.peers.add", PeerAddParams{DeviceID: id, Name: name}, nil); err != nil {
		t.Fatal(err)
	}
	return id
}

// laterPeer is a peer "bob" with a fixed address that alice already knows but
// that is not running yet.
type laterPeer struct {
	paths   *config.Paths
	id      identity.DeviceID
	release func()
}

func newLaterPeer(t *testing.T, alice *daemon, mod func(*config.Config)) laterPeer {
	t.Helper()
	port, release := reserveUDPPorts(t, 1)
	t.Cleanup(release)
	addr := fmt.Sprintf("quic://127.0.0.1:%d", port)
	paths, id := initProfile(t, "bob", func(c *config.Config) {
		c.Listen.Addresses = []string{addr}
		if mod != nil {
			mod(c)
		}
	})
	if err := alice.c.Call(t.Context(), "v1.peers.add", PeerAddParams{DeviceID: id, Name: "bob", Addresses: []string{addr}}, nil); err != nil {
		t.Fatal(err)
	}
	return laterPeer{paths, id, release}
}

// start runs the peer. It trusts alice and dials her, so the test does not
// depend on how far her dial backoff has grown.
func (p laterPeer) start(t *testing.T, alice *daemon) *daemon {
	t.Helper()
	cfg, err := config.Load(p.paths.ConfigFile)
	if err != nil {
		t.Fatal(err)
	}
	cfg.Peers = []config.PeerConfig{{DeviceID: alice.id(), Name: "alice", Addresses: []string{alice.addr("quic")}}}
	if err := config.Save(p.paths.ConfigFile, cfg); err != nil {
		t.Fatal(err)
	}
	p.release()
	return startDaemonWith(t, "bob", daemonOpts{paths: p.paths})
}

func allowTopic(topic string, from identity.DeviceID) func(*config.Config) {
	return func(c *config.Config) {
		c.App.Topics = []config.AppTopicConfig{{Topic: topic, Allow: []identity.DeviceID{from}}}
	}
}

// TestAppQueueDeliversOnConnect: a queued message to an offline peer is listed
// as pending and delivered when the peer comes up.
func TestAppQueueDeliversOnConnect(t *testing.T) {
	alice := startDaemonWith(t, "alice", daemonOpts{})
	later := newLaterPeer(t, alice, allowTopic("t.sync", alice.id()))

	res, err := alice.queueSend("bob", "t.sync", `{ "a": 1 }`, intp(1), 0)
	if err != nil || res.State != "queued" || res.ID == "" {
		t.Fatalf("send: %+v, %v", res, err)
	}
	list := alice.pending(t, "")
	if len(list) != 1 {
		t.Fatalf("pending: %+v", list)
	}
	m := list[0]
	if m.ID != res.ID || m.Peer != later.id || m.Topic != "t.sync" || m.Bytes != len(`{"a":1}`)+len("t.sync") {
		t.Fatalf("pending entry: %+v", m)
	}
	if m.CreatedAt.IsZero() || !m.ExpiresAt.Equal(m.CreatedAt.Add(24*time.Hour)) {
		t.Fatalf("times: %+v", m)
	}

	bob := later.start(t, alice)
	bob.waitMessage(t, res.ID)
	if d := alice.waitDelivered(t, res.ID); d.DeviceID != later.id.String() || d.Topic != "t.sync" {
		t.Fatalf("app.delivered: %+v", d)
	}
	if list := alice.pending(t, ""); len(list) != 0 {
		t.Fatalf("still pending: %+v", list)
	}
	if _, err := os.Stat(alice.queueFile(later.id)); !os.IsNotExist(err) {
		t.Fatalf("queue file left behind: %v", err)
	}
}

// TestAppQueuePersistsAcrossRestart: the queue survives a restart of the
// sender, in order.
func TestAppQueuePersistsAcrossRestart(t *testing.T) {
	paths, aliceID := initProfile(t, "alice", nil)
	alice := startDaemonWith(t, "alice", daemonOpts{paths: paths})
	later := newLaterPeer(t, alice, allowTopic("t.sync", aliceID))

	ids := []string{alice.mustQueue(t, "bob", "t.sync", `1`), alice.mustQueue(t, "bob", "t.sync", `2`)}
	if _, err := os.Stat(alice.queueFile(later.id)); err != nil {
		t.Fatalf("no queue file while queued: %v", err)
	}
	alice.stop()

	alice = startDaemonWith(t, "alice", daemonOpts{paths: paths})
	if got := pendingIDs(alice.pending(t, "")); !slices.Equal(got, ids) {
		t.Fatalf("pending after restart: %v, want %v", got, ids)
	}
	bob := later.start(t, alice)
	var order []string
	for range ids {
		ev := bob.waitEvent(t, events.AppMessage, nil)
		order = append(order, ev.Data.(events.AppMessageData).ID)
	}
	if !slices.Equal(order, ids) {
		t.Fatalf("arrival order %v, want %v", order, ids)
	}
	eventually(t, "the queue to empty", 15*time.Second, func() bool { return len(alice.pending(t, "")) == 0 })
}

// TestAppQueueRetryNoReceiver: a connected peer with nothing listening keeps
// the message queued, and the retry timer delivers it once something listens.
func TestAppQueueRetryNoReceiver(t *testing.T) {
	alice, bob := appPair(t, daemonOpts{appRetry: 200 * time.Millisecond}, daemonOpts{})
	bob.sub.Close()
	bob.setTopic(t, "t.sync", alice)
	bob.setTopic(t, "t.never", alice)

	res, err := alice.queueSend("bob", "t.sync", `1`, nil, 0)
	if err != nil || res.State != "queued" {
		t.Fatalf("send without a receiver: %+v, %v", res, err)
	}
	never := alice.mustQueueConnected(t, "bob", "t.never")
	if got := len(alice.pending(t, "")); got != 2 {
		t.Fatalf("%d pending", got)
	}

	ch, stop := listen(t, bob, "t.sync")
	defer stop()
	if got := received(t, ch, 1); got[0] != res.ID {
		t.Fatalf("received %v, want %s", got, res.ID)
	}
	alice.waitDelivered(t, res.ID)
	time.Sleep(700 * time.Millisecond) // several retry ticks
	if got := pendingIDs(alice.pending(t, "")); !slices.Equal(got, []string{never}) {
		t.Fatalf("pending: %v, want only %s", got, never)
	}
}

// mustQueueConnected queues to a connected peer that cannot take the message
// now.
func (d *daemon) mustQueueConnected(t *testing.T, peer, topic string) string {
	t.Helper()
	res, err := d.queueSend(peer, topic, `1`, nil, 0)
	if err != nil || res.State != appmsg.StateQueued {
		t.Fatalf("queue %s to %s: %+v, %v", topic, peer, res, err)
	}
	return res.ID
}

// TestAppQueueFlushOnConnect: a new connection flushes the queue without
// waiting for the retry timer.
func TestAppQueueFlushOnConnect(t *testing.T) {
	alice, bob := appPair(t, daemonOpts{appRetry: time.Hour}, daemonOpts{})
	bob.sub.Close()
	bob.setTopic(t, "t.sync", alice)
	id := alice.mustQueueConnected(t, "bob", "t.sync")
	time.Sleep(500 * time.Millisecond) // the flush after queueing finds no receiver

	ch, stop := listen(t, bob, "t.sync")
	defer stop()
	select {
	case ev := <-ch:
		t.Fatalf("delivered without a reconnect: %+v", ev)
	case <-time.After(500 * time.Millisecond):
	}
	c := bob.n.Peers().Conn(alice.id())
	if c == nil {
		t.Fatal("bob has no connection to alice")
	}
	c.Close("test")
	if got := received(t, ch, 1); got[0] != id {
		t.Fatalf("received %v, want %s", got, id)
	}
	alice.waitDelivered(t, id)
}

// TestAppQueueRateLimitedStaysQueued: messages over the receiver's rate limit
// are queued, not lost, and arrive once each in order.
func TestAppQueueRateLimitedStaysQueued(t *testing.T) {
	alice, bob := appPair(t, daemonOpts{appRetry: 200 * time.Millisecond},
		daemonOpts{mod: func(c *config.Config) { c.App.RateLimitPerPeer = 1 }})
	bob.setTopic(t, "t.sync", alice)

	var sent []string
	queuedSome := false
	for i := range 6 {
		res, err := alice.queueSend("bob", "t.sync", strconv.Itoa(i), nil, 0)
		if err != nil {
			t.Fatalf("send %d: %v", i, err)
		}
		queuedSome = queuedSome || res.State == "queued"
		sent = append(sent, res.ID)
	}
	if !queuedSome {
		t.Fatal("nothing was queued; the rate limit did not apply")
	}
	var got []string
	eventually(t, "all messages", 30*time.Second, func() bool {
		for _, ev := range bob.drain(events.AppMessage) {
			got = append(got, ev.Data.(events.AppMessageData).ID)
		}
		return len(got) >= len(sent) && len(alice.pending(t, "")) == 0
	})
	time.Sleep(500 * time.Millisecond)
	for _, ev := range bob.drain(events.AppMessage) {
		got = append(got, ev.Data.(events.AppMessageData).ID)
	}
	if !slices.Equal(got, sent) {
		t.Fatalf("received %v, sent %v", got, sent)
	}
}

// TestAppQueueTopicNotAvailableExpires: a queued message for a refused topic
// is dropped with app.expired and not retried.
func TestAppQueueTopicNotAvailableExpires(t *testing.T) {
	alice := startDaemonWith(t, "alice", daemonOpts{appRetry: 200 * time.Millisecond})
	later := newLaterPeer(t, alice, allowTopic("t.other", alice.id()))
	id := alice.mustQueue(t, "bob", "t.gone", `1`)

	bob := later.start(t, alice)
	if d := alice.waitExpired(t, id); d.Reason != "topic not available" || d.Topic != "t.gone" || d.DeviceID != later.id.String() {
		t.Fatalf("app.expired: %+v", d)
	}
	if list := alice.pending(t, ""); len(list) != 0 {
		t.Fatalf("still pending: %+v", list)
	}
	time.Sleep(700 * time.Millisecond) // several retry ticks
	if denied := bob.drain(events.AppDenied); len(denied) != 1 {
		t.Fatalf("app.denied %d times", len(denied))
	}
	eventually(t, "a connection", 15*time.Second, func() bool { return alice.n.Peers().Conn(later.id) != nil })
	_, err := alice.appSend("bob", "t.gone", `1`, nil)
	wantAppReason(t, err, control.ReasonTopicNotAvailable)
}

// TestAppQueueTTLExpiry: a message past its TTL is dropped and never sent.
func TestAppQueueTTLExpiry(t *testing.T) {
	alice := startDaemonWith(t, "alice", daemonOpts{})
	later := newLaterPeer(t, alice, allowTopic("t.sync", alice.id()))

	res, err := alice.queueSend("bob", "t.sync", `1`, intp(0), 1)
	if err != nil || res.State != "queued" {
		t.Fatalf("send: %+v, %v", res, err)
	}
	if d := alice.waitExpired(t, res.ID); d.Reason != "expired" {
		t.Fatalf("app.expired: %+v", d)
	}
	if list := alice.pending(t, ""); len(list) != 0 {
		t.Fatalf("still pending: %+v", list)
	}

	for _, ttl := range []int{-1, 604801, 1 << 62} {
		_, err := alice.queueSend("bob", "t.sync", `1`, intp(0), ttl)
		wantAppReason(t, err, control.ReasonInvalid)
	}
	def := alice.mustQueue(t, "bob", "t.sync", `2`) // ttlSeconds 0
	list := alice.pending(t, "")
	if len(list) != 1 || !list[0].ExpiresAt.Equal(list[0].CreatedAt.Add(24*time.Hour)) {
		t.Fatalf("default ttl: %+v", list)
	}

	bob := later.start(t, alice)
	alice.waitDelivered(t, def)
	got := bob.drain(events.AppMessage)
	if len(got) != 1 || got[0].Data.(events.AppMessageData).ID != def {
		t.Fatalf("bob received %+v, want only %s", got, def)
	}
}

// TestAppQueueFull: app.queue bounds the queue of each peer.
func TestAppQueueFull(t *testing.T) {
	alice := startDaemonWith(t, "alice", daemonOpts{mod: func(c *config.Config) { c.App.Queue.MaxMessagesPerPeer = 2 }})
	absentPeer(t, alice, "bob")
	absentPeer(t, alice, "carol")

	first := alice.mustQueue(t, "bob", "t.sync", `1`)
	alice.mustQueue(t, "bob", "t.sync", `2`)
	_, err := alice.queueSend("bob", "t.sync", `3`, intp(0), 0)
	wantAppReason(t, err, control.ReasonQueueFull)
	if got := len(alice.pending(t, "bob")); got != 2 {
		t.Fatalf("%d pending for bob", got)
	}
	alice.mustQueue(t, "carol", "t.sync", `1`)
	if err := alice.cancelApp(first); err != nil {
		t.Fatal(err)
	}
	alice.mustQueue(t, "bob", "t.sync", `3`)

	small := startDaemonWith(t, "alice2", daemonOpts{mod: func(c *config.Config) { c.App.Queue.MaxBytesPerPeer = 70000 }})
	absentPeer(t, small, "bob")
	big := `"` + strings.Repeat("x", 40000) + `"`
	small.mustQueue(t, "bob", "t.sync", big)
	_, err = small.queueSend("bob", "t.sync", big, intp(0), 0)
	wantAppReason(t, err, control.ReasonQueueFull)
	if got := len(small.pending(t, "")); got != 1 {
		t.Fatalf("%d pending", got)
	}
}

// TestAppQueueOrderPerTopic: a topic without a receiver does not block other
// topics, and keeps its own order.
func TestAppQueueOrderPerTopic(t *testing.T) {
	alice := startDaemonWith(t, "alice", daemonOpts{appRetry: 200 * time.Millisecond})
	bob := startDaemonWith(t, "bob", daemonOpts{})
	bob.sub.Close()
	bob.setTopic(t, "t.a", alice)
	bob.setTopic(t, "t.b", alice)
	// Bob does not trust alice yet, so everything is queued.
	alice.addPeerNamed(t, bob, "bob", bob.addr("quic"))
	a1 := alice.mustQueue(t, "bob", "t.a", `1`)
	b1 := alice.mustQueue(t, "bob", "t.b", `1`)
	a2 := alice.mustQueue(t, "bob", "t.a", `2`)
	b2 := alice.mustQueue(t, "bob", "t.b", `2`)

	chB, stopB := listen(t, bob, "t.b")
	defer stopB()
	bob.addPeerNamed(t, alice, "alice", alice.addr("quic"))
	if got := received(t, chB, 2); !slices.Equal(got, []string{b1, b2}) {
		t.Fatalf("t.b arrived as %v", got)
	}
	eventually(t, "only t.a pending", 15*time.Second, func() bool {
		return slices.Equal(pendingIDs(alice.pending(t, "")), []string{a1, a2})
	})

	a3 := alice.mustQueueConnected(t, "bob", "t.a")
	chA, stopA := listen(t, bob, "t.a")
	defer stopA()
	if got := received(t, chA, 3); !slices.Equal(got, []string{a1, a2, a3}) {
		t.Fatalf("t.a arrived as %v, want %v", got, []string{a1, a2, a3})
	}
}

// failingTCPListener holds a port in [20000, 32000) and closes every
// connection at once, so dials to it fail fast and the dialer's backoff grows.
func failingTCPListener(t *testing.T) (port int, release func()) {
	t.Helper()
	for range 200 {
		port := 20000 + mrand.IntN(12000)
		l, err := net.Listen("tcp", "127.0.0.1:"+strconv.Itoa(port))
		if err != nil {
			continue
		}
		done := make(chan struct{})
		go func() {
			defer close(done)
			for {
				c, err := l.Accept()
				if err != nil {
					return
				}
				c.Close()
			}
		}()
		release := func() { l.Close(); <-done }
		t.Cleanup(release)
		return port, release
	}
	t.Fatal("no free TCP port")
	return 0, nil
}

// TestAppQueueZeroTimeoutWakesDialer: queue:true with timeout 0 returns at
// once and resets the peer's dial backoff; a send without queue does not.
func TestAppQueueZeroTimeoutWakesDialer(t *testing.T) {
	alice := startDaemonWith(t, "alice", daemonOpts{})
	port, release := failingTCPListener(t)
	addr := fmt.Sprintf("tcp://127.0.0.1:%d", port)
	paths, bobID := initProfile(t, "bob", func(c *config.Config) {
		c.Listen.Addresses = []string{addr}
		c.Peers = []config.PeerConfig{{DeviceID: alice.id(), Name: "alice", Addresses: []string{"dynamic"}}}
		c.App.Topics = []config.AppTopicConfig{{Topic: "t.sync", Allow: []identity.DeviceID{alice.id()}}}
	})
	if err := alice.c.Call(t.Context(), "v1.peers.add", PeerAddParams{DeviceID: bobID, Name: "bob", Addresses: []string{addr}}, nil); err != nil {
		t.Fatal(err)
	}
	nextDial := func() *time.Time {
		var list []peers.Status
		if err := alice.c.Call(t.Context(), "v1.peers.list", nil, &list); err != nil {
			t.Fatal(err)
		}
		for _, s := range list {
			if s.DeviceID == bobID.String() {
				return s.NextDialAt
			}
		}
		return nil
	}
	var before time.Time
	eventually(t, "a long dial backoff", 30*time.Second, func() bool {
		at := nextDial()
		if at == nil || time.Until(*at) < 5*time.Second {
			return false
		}
		before = *at
		return true
	})

	_, err := alice.appSend("bob", "t.sync", `1`, intp(0))
	wantAppReason(t, err, control.ReasonPeerNotConnected)
	if at := nextDial(); at == nil || !at.Equal(before) {
		t.Fatalf("a send without queue moved the next dial from %v to %v", before, at)
	}

	start := time.Now()
	id := alice.mustQueue(t, "bob", "t.sync", `2`)
	if d := time.Since(start); d > time.Second {
		t.Fatalf("queueing took %v", d)
	}
	eventually(t, "the dial backoff to reset", 4*time.Second, func() bool {
		at := nextDial()
		return at == nil || at.Before(before.Add(-time.Second))
	})

	release()
	bob := startDaemonWith(t, "bob", daemonOpts{paths: paths})
	bob.waitMessage(t, id)
	alice.waitDelivered(t, id)
}

// TestAppQueueCancelAndPending: pending filters by peer; cancel removes a
// queued message only.
func TestAppQueueCancelAndPending(t *testing.T) {
	alice, bob := appPair(t, daemonOpts{}, daemonOpts{})
	bob.setTopic(t, "t.sync", alice)
	carol := absentPeer(t, alice, "carol")
	absentPeer(t, alice, "dave")

	toCarol := alice.mustQueue(t, "carol", "t.sync", `1`)
	toDave := alice.mustQueue(t, "dave", "t.sync", `1`)
	if got := pendingIDs(alice.pending(t, "")); !slices.Equal(got, []string{toCarol, toDave}) {
		t.Fatalf("pending: %v", got)
	}
	if list := alice.pending(t, "carol"); len(list) != 1 || list[0].ID != toCarol || list[0].Peer != carol {
		t.Fatalf("pending for carol: %+v", list)
	}
	var list []AppPendingMessage
	err := alice.c.Call(t.Context(), "v1.app.pending", AppPendingParams{Peer: "nobody"}, &list)
	wantAppReason(t, err, control.ReasonUnknownPeer)

	if err := alice.cancelApp(toCarol); err != nil {
		t.Fatal(err)
	}
	if d := alice.waitExpired(t, toCarol); d.Reason != "cancelled" || d.DeviceID != carol.String() {
		t.Fatalf("app.expired: %+v", d)
	}
	if got := pendingIDs(alice.pending(t, "")); !slices.Equal(got, []string{toDave}) {
		t.Fatalf("pending after cancel: %v", got)
	}
	wantAppReason(t, alice.cancelApp(toCarol), control.ReasonNotFound)
	wantAppReason(t, alice.cancelApp("nope"), control.ReasonNotFound)

	res, err := alice.queueSend("bob", "t.sync", `1`, nil, 0)
	if err != nil || res.State != "delivered" {
		t.Fatalf("send to a listening peer: %+v, %v", res, err)
	}
	wantAppReason(t, alice.cancelApp(res.ID), control.ReasonNotFound)
}

// TestAppQueuePeerUnsupported: nothing is queued for a connected peer without
// the feature; a message queued while the peer was away stays queued when it
// turns out not to have it.
func TestAppQueuePeerUnsupported(t *testing.T) {
	alice := startDaemonWith(t, "alice", daemonOpts{appRetry: 200 * time.Millisecond})
	old := daemonOpts{dropFeatures: []string{"app.messages"}}
	bob := startDaemonWith(t, "bob", old)
	carol := startDaemonWith(t, "carol", old)
	alice.addPeerNamed(t, bob, "bob", bob.addr("quic"))
	bob.addPeerNamed(t, alice, "alice")
	connected(t, alice, bob)

	_, err := alice.queueSend("bob", "t.sync", `1`, nil, 0)
	re := wantAppReason(t, err, control.ReasonPeerUnsupported)
	if f, _ := re.Detail("feature"); f != "app.messages" {
		t.Fatalf("data.feature = %v", f)
	}
	if list := alice.pending(t, ""); len(list) != 0 {
		t.Fatalf("queued anyway: %+v", list)
	}

	alice.addPeerNamed(t, carol, "carol", carol.addr("quic"))
	id := alice.mustQueue(t, "carol", "t.sync", `1`) // carol does not trust alice yet
	carol.addPeerNamed(t, alice, "alice", alice.addr("quic"))
	connected(t, alice, carol)
	time.Sleep(600 * time.Millisecond) // more than two retry ticks
	if got := pendingIDs(alice.pending(t, "")); !slices.Equal(got, []string{id}) {
		t.Fatalf("pending: %v", got)
	}
	if got := alice.drain(events.AppExpired); len(got) != 0 {
		t.Fatalf("app.expired: %+v", got)
	}
}

// TestAppQueueShutdownClean: stopping the daemon releases a flush that waits
// for an ack, and keeps the message on disk.
func TestAppQueueShutdownClean(t *testing.T) {
	alice := startDaemonWith(t, "alice", daemonOpts{appAckTimeout: 30 * time.Second})
	bob := startDaemonWith(t, "bob", daemonOpts{appMute: true})
	bob.setTopic(t, "t.sync", alice)
	alice.addPeerNamed(t, bob, "bob", bob.addr("quic"))
	id := alice.mustQueue(t, "bob", "t.sync", `1`)
	bob.addPeerNamed(t, alice, "alice", alice.addr("quic"))

	m := alice.n.AppMessages()
	eventually(t, "a flush waiting for an ack", 15*time.Second, func() bool { return m.PendingAcks() == 1 })
	file := alice.queueFile(bob.id())
	start := time.Now()
	alice.stop()
	if d := time.Since(start); d > 5*time.Second {
		t.Fatalf("stop took %v", d)
	}
	// Run returned, so the manager's flushers have ended.
	if n := m.PendingAcks(); n != 0 {
		t.Fatalf("%d sends still waiting", n)
	}
	b, err := os.ReadFile(file)
	if err != nil || !strings.Contains(string(b), id) {
		t.Fatalf("queue file: %v %s", err, b)
	}
}

// TestAppSendDeliveredEvent: a direct send publishes app.delivered, subject to
// topic filters.
func TestAppSendDeliveredEvent(t *testing.T) {
	alice, bob := appPair(t, daemonOpts{}, daemonOpts{})
	bob.setTopic(t, "t.sync", alice)
	bob.setTopic(t, "t.other", alice)
	subscribe := func(topic string) <-chan events.Event {
		c, err := control.Dial(t.Context(), alice.n.paths.ControlAddress)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { c.Close() })
		ch, err := c.Subscribe(t.Context(), control.SubscribeParams{Types: []string{"app.delivered"}, Topics: []string{topic}})
		if err != nil {
			t.Fatal(err)
		}
		return ch
	}
	chSync, chOther := subscribe("t.sync"), subscribe("t.other")

	res, err := alice.appSend("bob", "t.sync", `1`, nil)
	if err != nil {
		t.Fatal(err)
	}
	if d := alice.waitDelivered(t, res.ID); d.DeviceID != bob.id().String() || d.Topic != "t.sync" {
		t.Fatalf("app.delivered: %+v", d)
	}
	if got := received(t, chSync, 1); got[0] != res.ID {
		t.Fatalf("filtered subscriber got %v", got)
	}
	res2, err := alice.appSend("bob", "t.other", `1`, nil)
	if err != nil {
		t.Fatal(err)
	}
	// Events keep their order, so the t.sync one would have come first.
	if got := received(t, chOther, 1); got[0] != res2.ID {
		t.Fatalf("subscriber on t.other got %v, want %s", got, res2.ID)
	}
}
