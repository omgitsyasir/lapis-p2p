// Copyright (C) 2026 The lapis-p2p Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package appmsg

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/omgitsyasir/lapis-p2p/pkg/events"
	"github.com/omgitsyasir/lapis-p2p/pkg/identity"
	"github.com/omgitsyasir/lapis-p2p/pkg/peers"
)

// atomicClock is a settable clock that flushers may read concurrently.
type atomicClock struct{ ns atomic.Int64 }

func newAtomicClock() *atomicClock {
	c := &atomicClock{}
	c.ns.Store(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC).UnixNano())
	return c
}

func (c *atomicClock) now() time.Time          { return time.Unix(0, c.ns.Load()) }
func (c *atomicClock) advance(d time.Duration) { c.ns.Add(int64(d)) }

// queueManager returns a manager with a queue in opts.StateDir and no
// connections.
func queueManager(t *testing.T, opts Options) *Manager {
	t.Helper()
	if opts.Peers == nil {
		opts.Peers = &fakePeers{}
	}
	if opts.Bus == nil {
		opts.Bus = events.NewBus()
	}
	m := New(opts)
	t.Cleanup(m.stop)
	return m
}

// sendQueued queues one message for an offline peer.
func sendQueued(t *testing.T, m *Manager, peer identity.DeviceID, topic, data string, ttl time.Duration) (string, error) {
	t.Helper()
	res, err := m.Send(t.Context(), peer, SendRequest{Topic: topic, Data: json.RawMessage(data), Queue: true, TTL: ttl})
	if err == nil && res.State != StateQueued {
		t.Fatalf("state %q, want queued", res.State)
	}
	return res.ID, err
}

func mustQueue(t *testing.T, m *Manager, peer identity.DeviceID, topic, data string, ttl time.Duration) string {
	t.Helper()
	id, err := sendQueued(t, m, peer, topic, data, ttl)
	if err != nil {
		t.Fatal(err)
	}
	return id
}

func pendingIDs(m *Manager, peer identity.DeviceID) []string {
	var out []string
	for _, p := range m.Pending(peer) {
		out = append(out, p.ID)
	}
	return out
}

// drain returns the events buffered on sub.
func drain(sub *events.Subscription) []events.Event {
	var out []events.Event
	for {
		select {
		case e := <-sub.C():
			out = append(out, e)
		default:
			return out
		}
	}
}

func TestQueueLimits(t *testing.T) {
	var limits atomic.Value
	limits.Store(QueueLimits{Messages: 2, Bytes: 1 << 20})
	clk := newAtomicClock()
	fp := &fakePeers{}
	m := queueManager(t, Options{
		Peers: fp, StateDir: t.TempDir(), Now: clk.now,
		Config: func() QueueLimits { return limits.Load().(QueueLimits) },
	})
	a, b, c := testID(t), testID(t), testID(t)

	mustQueue(t, m, a, "t.a", `1`, 0)
	mustQueue(t, m, a, "t.a", `2`, 0)
	if _, err := sendQueued(t, m, a, "t.a", `3`, 0); !errors.Is(err, ErrQueueFull) {
		t.Fatalf("third message: %v", err)
	}
	if n := len(m.Pending(a)); n != 2 {
		t.Fatalf("%d pending after queue-full", n)
	}
	if fp.wakes != 2 || fp.waits != 0 {
		t.Fatalf("%d wakes, %d waits: want one wake per queued message and no wait", fp.wakes, fp.waits)
	}
	mustQueue(t, m, b, "t.a", `1`, 0) // limits are per peer
	limits.Store(QueueLimits{Messages: 3, Bytes: 1 << 20})
	mustQueue(t, m, a, "t.a", `3`, 0) // re-read live

	// Bytes count data plus topic: "xxxxxxxx" quoted (10) and "t.a" (3).
	limits.Store(QueueLimits{Messages: 100, Bytes: 26})
	mustQueue(t, m, c, "t.a", `"xxxxxxxx"`, time.Minute)
	mustQueue(t, m, c, "t.a", `"xxxxxxxx"`, time.Minute)
	if _, err := sendQueued(t, m, c, "t", `1`, 0); !errors.Is(err, ErrQueueFull) {
		t.Fatalf("over the byte limit: %v", err)
	}
	if p := m.Pending(c); len(p) != 2 || p[0].Bytes != 13 {
		t.Fatalf("pending: %+v", p)
	}
	clk.advance(2 * time.Minute) // expired messages no longer count
	mustQueue(t, m, c, "t.a", `"xxxxxxxx"`, time.Minute)

	for _, ttl := range []time.Duration{-time.Second, MaxTTL + time.Second} {
		if _, err := sendQueued(t, m, a, "t.a", `1`, ttl); !errors.Is(err, ErrInvalid) {
			t.Errorf("ttl %s: %v", ttl, err)
		}
	}
	noDir := queueManager(t, Options{})
	if _, err := sendQueued(t, noDir, a, "t.a", `1`, 0); !errors.Is(err, ErrInvalid) {
		t.Errorf("no queue directory: %v", err)
	}
	m.stop()
	if _, err := sendQueued(t, m, a, "t.a", `1`, 0); !errors.Is(err, ErrNotRunning) {
		t.Errorf("after stop: %v", err)
	}
}

func TestQueueSaveLoad(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "app-queue")
	clk := newAtomicClock()
	m := queueManager(t, Options{StateDir: dir, Now: clk.now})
	a, b := testID(t), testID(t)
	payload := `{"h":"<a>&` + " " + `","e":"\\u003c"}`
	mustQueue(t, m, a, "t.a", payload, 0)
	clk.advance(time.Second)
	mustQueue(t, m, b, "t.b", `null`, time.Hour)
	clk.advance(time.Second)
	mustQueue(t, m, a, "t.c", `[1,2]`, 0)
	before := m.Pending(identity.EmptyDeviceID)
	if len(before) != 3 || before[0].ExpiresAt.Sub(before[0].CreatedAt) != DefaultTTL {
		t.Fatalf("pending: %+v", before)
	}

	m2 := queueManager(t, Options{StateDir: dir, Now: clk.now})
	after := m2.Pending(identity.EmptyDeviceID)
	same := func(x, y PendingMessage) bool {
		return x.ID == y.ID && x.Peer == y.Peer && x.Topic == y.Topic && x.Bytes == y.Bytes &&
			x.CreatedAt.Equal(y.CreatedAt) && x.ExpiresAt.Equal(y.ExpiresAt)
	}
	if !slices.EqualFunc(before, after, same) {
		t.Fatalf("after reload: %+v, want %+v", after, before)
	}
	if got := string(m2.queue[a][0].Data); got != payload {
		t.Errorf("data after reload: %s, want %s", got, payload)
	}
	raw, err := os.ReadFile(filepath.Join(dir, a.String()+".json"))
	if err != nil {
		t.Fatal(err)
	}
	var f queueFile
	if err := json.Unmarshal(raw, &f); err != nil || f.V != 1 || f.Peer != a.String() || len(f.Messages) != 2 {
		t.Fatalf("file: %s, %v", raw, err)
	}

	if err := m2.Cancel(before[1].ID); err != nil { // the only message for b
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(dir, b.String()+".json")); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("emptied queue left its file: %v", err)
	}
}

func TestQueueExpiry(t *testing.T) {
	dir := t.TempDir()
	clk := newAtomicClock()
	bus := events.NewBus()
	sub := bus.Subscribe(16)
	m := queueManager(t, Options{StateDir: dir, Now: clk.now, Bus: bus})
	peer := testID(t)
	short := mustQueue(t, m, peer, "t.a", `1`, 10*time.Second)
	long := mustQueue(t, m, peer, "t.b", `2`, time.Hour)

	clk.advance(9 * time.Second)
	m.sweep()
	if got := drain(sub); len(got) != 0 {
		t.Fatalf("expired early: %+v", got)
	}
	clk.advance(2 * time.Second)
	m.sweep()
	m.sweep()
	got := drain(sub)
	want := events.AppExpiredData{ID: short, DeviceID: peer.String(), Topic: "t.a", Reason: ExpiredTTL}
	if len(got) != 1 || got[0].Type != events.AppExpired || got[0].Data != want {
		t.Fatalf("events: %+v", got)
	}
	if ids := pendingIDs(m, peer); !slices.Equal(ids, []string{long}) {
		t.Fatalf("pending: %v", ids)
	}

	// Expired while the daemon was down: kept by load, reported by the sweep.
	clk.advance(2 * time.Hour)
	m2 := queueManager(t, Options{StateDir: dir, Now: clk.now, Bus: bus})
	if got := drain(sub); len(got) != 0 {
		t.Fatalf("reported at load: %+v", got)
	}
	if len(m2.queue[peer]) != 1 || len(m2.Pending(peer)) != 0 {
		t.Fatalf("loaded %d, pending %d", len(m2.queue[peer]), len(m2.Pending(peer)))
	}
	if err := m2.Cancel(long); !errors.Is(err, ErrNotFound) {
		t.Errorf("cancel of an expired message: %v", err)
	}
	m2.sweep()
	if got := drain(sub); len(got) != 1 || got[0].Data.(events.AppExpiredData).ID != long {
		t.Fatalf("events: %+v", got)
	}
	if _, err := os.Stat(filepath.Join(dir, peer.String()+".json")); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("emptied queue left its file: %v", err)
	}
}

func TestQueueCorruptFileIgnored(t *testing.T) {
	dir := t.TempDir()
	good, garbage, version, other := testID(t), testID(t), testID(t), testID(t)
	m := queueManager(t, Options{StateDir: dir})
	id := mustQueue(t, m, good, "t.a", `1`, 0)

	files := map[string]string{
		garbage.String() + ".json": `{"v":1,`,
		version.String() + ".json": `{"v":2,"peer":"` + version.String() + `","messages":[]}`,
		other.String() + ".json":   `{"v":1,"peer":"` + good.String() + `","messages":[]}`,
		"not-a-device.json":        `junk`,
	}
	for name, content := range files {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	m2 := queueManager(t, Options{StateDir: dir})
	if ids := pendingIDs(m2, identity.EmptyDeviceID); !slices.Equal(ids, []string{id}) {
		t.Fatalf("pending: %v", ids)
	}
	for _, p := range []identity.DeviceID{garbage, version, other} {
		path := filepath.Join(dir, p.String()+".json")
		if _, err := os.Stat(path); !errors.Is(err, os.ErrNotExist) {
			t.Errorf("unreadable file still in place: %v", err)
		}
		if got, err := os.ReadFile(path + ".corrupt"); err != nil || string(got) != files[filepath.Base(path)] {
			t.Errorf("not set aside: %q, %v", got, err)
		}
	}
	if _, err := os.Stat(filepath.Join(dir, "not-a-device.json")); err != nil {
		t.Errorf("a foreign file was touched: %v", err)
	}
}

// ackLink answers every message at once with what answer returns for its
// topic, and records the IDs in send order.
type ackLink struct {
	*fakeLink
	m      *Manager
	answer func(topic string) *reply // nil: no answer

	mu   sync.Mutex
	sent []string
}

func (l *ackLink) SendMessage(_ string, data any) error {
	w := data.(wireMessage)
	l.mu.Lock()
	l.sent = append(l.sent, w.ID)
	l.mu.Unlock()
	if r := l.answer(w.Topic); r != nil {
		l.m.resolve(l.id, w.ID, *r)
	}
	return nil
}

func (l *ackLink) ids() []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return slices.Clone(l.sent)
}

// connectable installs l as the peer's connection once the returned flag is
// set. It must be called before the manager starts any goroutine.
func connectable(m *Manager, l *ackLink) *atomic.Bool {
	online := &atomic.Bool{}
	m.liveFn = func(id identity.DeviceID) link {
		if online.Load() && id == l.id {
			return l
		}
		return nil
	}
	return online
}

func TestQueuePendingOrderAndCancel(t *testing.T) {
	dir := t.TempDir()
	clk := newAtomicClock()
	bus := events.NewBus()
	sub := bus.Subscribe(256)
	m := queueManager(t, Options{StateDir: dir, Now: clk.now, Bus: bus, SendPace: time.Millisecond})
	a, b := testID(t), testID(t)
	l := &ackLink{fakeLink: newFakeLink(a), m: m, answer: func(string) *reply { return &reply{ack: true} }}
	online := connectable(m, l)

	var ids []string
	for i, p := range []identity.DeviceID{a, b, a} {
		clk.advance(time.Second)
		ids = append(ids, mustQueue(t, m, p, "t.a", string(rune('1'+i)), 0))
	}
	if got := pendingIDs(m, identity.EmptyDeviceID); !slices.Equal(got, ids) {
		t.Fatalf("pending %v, want %v", got, ids)
	}
	if got := pendingIDs(m, a); !slices.Equal(got, []string{ids[0], ids[2]}) {
		t.Fatalf("pending for a: %v", got)
	}
	if err := m.Cancel(ids[0]); err != nil {
		t.Fatal(err)
	}
	got := drain(sub)
	want := events.AppExpiredData{ID: ids[0], DeviceID: a.String(), Topic: "t.a", Reason: ExpiredCancelled}
	if len(got) != 1 || got[0].Data != want {
		t.Fatalf("events: %+v", got)
	}
	for _, id := range []string{ids[0], "unknown"} {
		if err := m.Cancel(id); !errors.Is(err, ErrNotFound) {
			t.Errorf("Cancel(%s) = %v", id, err)
		}
	}
	m2 := queueManager(t, Options{StateDir: dir, Now: clk.now})
	if got := pendingIDs(m2, a); !slices.Equal(got, []string{ids[2]}) {
		t.Fatalf("file after cancel: %v", got)
	}

	// Cancel racing a flush: every message ends exactly once.
	queuedIDs := []string{ids[2]}
	for range 40 {
		queuedIDs = append(queuedIDs, mustQueue(t, m, a, "t.a", `0`, 0))
	}
	online.Store(true)
	m.kick(a)
	for _, id := range slices.Backward(queuedIDs) {
		if err := m.Cancel(id); err != nil && !errors.Is(err, ErrNotFound) {
			t.Errorf("Cancel: %v", err)
		}
	}
	m.wg.Wait() // the flusher ends once the queue is empty
	ended := map[string]int{}
	for _, e := range drain(sub) {
		switch d := e.Data.(type) {
		case events.AppDeliveredData:
			ended[d.ID]++
		case events.AppExpiredData:
			ended[d.ID]++
		}
	}
	for _, id := range queuedIDs {
		if ended[id] != 1 {
			t.Errorf("message %s ended %d times", id, ended[id])
		}
	}
	if got := pendingIDs(m, a); len(got) != 0 {
		t.Errorf("still pending: %v", got)
	}
	if _, err := os.Stat(filepath.Join(dir, a.String()+".json")); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("emptied queue left its file: %v", err)
	}
	if m.PendingAcks() != 0 {
		t.Error("pending ack leaked")
	}
}

// TestQueueFlushAndShutdown pins what each answer does to a flush pass, the
// per-topic order, and that stopping releases a pass waiting for an ack.
func TestQueueFlushAndShutdown(t *testing.T) {
	bus := events.NewBus()
	sub := bus.Subscribe(64)
	dir := t.TempDir()
	m := New(Options{Peers: &fakePeers{}, Bus: bus, StateDir: dir, SendPace: time.Millisecond,
		AckTimeout: time.Minute, RetryInterval: 10 * time.Millisecond})
	peer := testID(t)
	var mute atomic.Bool
	l := &ackLink{fakeLink: newFakeLink(peer), m: m, answer: func(topic string) *reply {
		switch {
		case mute.Load():
			return nil
		case topic == "t.none":
			return &reply{reason: NackNoReceiver}
		case topic == "t.gone":
			return &reply{reason: NackTopicNotAvailable}
		case topic == "t.slow":
			return &reply{reason: NackRateLimited}
		}
		return &reply{ack: true}
	}}
	online := connectable(m, l)
	var ids []string
	for _, topic := range []string{"t.none", "t.none", "t.gone", "t.ok", "t.slow", "t.ok"} {
		ids = append(ids, mustQueue(t, m, peer, topic, `1`, 0))
	}
	m.wg.Wait() // the flushers that found no connection
	online.Store(true)
	m.kick(peer)
	m.wg.Wait()
	// The blocked topic's second message is skipped; rate limiting ends the pass.
	if got, want := l.ids(), []string{ids[0], ids[2], ids[3], ids[4]}; !slices.Equal(got, want) {
		t.Fatalf("sent %v, want %v", got, want)
	}
	if got, want := pendingIDs(m, peer), []string{ids[0], ids[1], ids[4], ids[5]}; !slices.Equal(got, want) {
		t.Fatalf("pending %v, want %v", got, want)
	}
	var log []string
	for _, e := range drain(sub) {
		switch d := e.Data.(type) {
		case events.AppExpiredData:
			log = append(log, d.ID+" "+d.Reason)
		case events.AppDeliveredData:
			log = append(log, d.ID+" delivered")
		}
	}
	if want := []string{ids[2] + " " + NackTopicNotAvailable, ids[3] + " delivered"}; !slices.Equal(log, want) {
		t.Fatalf("events %v, want %v", log, want)
	}

	// The retry timer starts a pass; stop releases it while it waits.
	mute.Store(true)
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- m.Run(ctx) }()
	for deadline := time.Now().Add(15 * time.Second); m.PendingAcks() == 0; time.Sleep(time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("the retry timer started no pass")
		}
	}
	cancel()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("Run did not return with a pass in flight")
	}
	if m.PendingAcks() != 0 {
		t.Error("a flusher survived Run")
	}
	m.kick(peer)
	if len(m.flushing) != 0 {
		t.Error("a flusher was started after stop")
	}
	raw, err := os.ReadFile(filepath.Join(dir, peer.String()+".json"))
	if err != nil || !strings.Contains(string(raw), ids[5]) {
		t.Fatalf("queue file after stop: %s, %v", raw, err)
	}
}

// expiredBy returns the reason of each app.expired on sub by message ID and
// fails on a second event for one ID or on any app.delivered.
func expiredBy(t *testing.T, sub *events.Subscription) map[string]string {
	t.Helper()
	out := map[string]string{}
	for _, e := range drain(sub) {
		switch d := e.Data.(type) {
		case events.AppExpiredData:
			if _, dup := out[d.ID]; dup {
				t.Errorf("second app.expired for %s", d.ID)
			}
			out[d.ID] = d.Reason
		case events.AppDeliveredData:
			t.Errorf("app.delivered for %s", d.ID)
		}
	}
	return out
}

func noQueueFile(t *testing.T, dir string, peer identity.DeviceID) {
	t.Helper()
	if _, err := os.Stat(filepath.Join(dir, peer.String()+".json")); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("queue file of a removed peer: %v", err)
	}
}

func TestQueueDropPeers(t *testing.T) {
	dir := t.TempDir()
	bus := events.NewBus()
	sub := bus.Subscribe(64)
	fp := &fakePeers{}
	m := queueManager(t, Options{Peers: fp, StateDir: dir, Bus: bus, SendPace: time.Millisecond})
	a, b := testID(t), testID(t)
	l := &ackLink{fakeLink: newFakeLink(a), m: m}
	online := connectable(m, l)
	a1 := mustQueue(t, m, a, "t.a", `1`, 0)
	b1 := mustQueue(t, m, b, "t.a", `2`, 0)
	a2 := mustQueue(t, m, a, "t.b", `3`, 0)

	// The first message of a is in flight when a is removed, and is then
	// acknowledged.
	var publish func()
	l.answer = func(string) *reply {
		fp.setTrusted(a, false)
		publish = m.DropPeers([]identity.DeviceID{a})
		return &reply{ack: true}
	}
	m.wg.Wait() // the flushers started by queueing found no connection
	online.Store(true)
	m.kick(a)
	m.wg.Wait()

	if got := l.ids(); !slices.Equal(got, []string{a1}) {
		t.Fatalf("sent %v, want only the in-flight one", got)
	}
	if got := pendingIDs(m, identity.EmptyDeviceID); !slices.Equal(got, []string{b1}) {
		t.Fatalf("pending %v, want %v", got, b1)
	}
	noQueueFile(t, dir, a)
	if got := expiredBy(t, sub); len(got) != 0 {
		t.Fatalf("events before publish: %v", got)
	}
	publish()
	got := expiredBy(t, sub)
	if len(got) != 2 || got[a1] != ExpiredPeerRemoved || got[a2] != "peer removed" {
		t.Fatalf("app.expired: %v", got)
	}
	m.DropPeers(nil)()
	m.DropPeers([]identity.DeviceID{a})()
	if got := expiredBy(t, sub); len(got) != 0 {
		t.Fatalf("events for an empty queue: %v", got)
	}
}

func TestQueueSendRacingRemoval(t *testing.T) {
	type setup struct {
		m    *Manager
		fp   *fakePeers
		peer identity.DeviceID
		dir  string
	}
	start := func(t *testing.T) setup {
		s := setup{fp: &fakePeers{}, peer: testID(t), dir: t.TempDir()}
		s.m = queueManager(t, Options{Peers: s.fp, StateDir: s.dir, AckTimeout: 20 * time.Millisecond})
		return s
	}
	remove := func(s setup) {
		s.fp.setTrusted(s.peer, false)
		s.m.DropPeers([]identity.DeviceID{s.peer})()
	}
	check := func(t *testing.T, s setup, err error) {
		t.Helper()
		if !errors.Is(err, peers.ErrNotTrusted) {
			t.Fatalf("send across a removal: %v", err)
		}
		if p := s.m.Pending(s.peer); len(p) != 0 {
			t.Fatalf("pending: %+v", p)
		}
		noQueueFile(t, s.dir, s.peer)
	}
	req := SendRequest{Topic: "t.a", Data: json.RawMessage(`1`), Queue: true}

	for _, readd := range []bool{false, true} {
		name := "removed while waiting"
		if readd {
			name = "removed and added again while waiting"
		}
		t.Run(name, func(t *testing.T) {
			s := start(t)
			s.fp.wait = func() {
				remove(s)
				s.fp.setTrusted(s.peer, readd)
			}
			r := req
			r.ConnectTimeout = 20 * time.Millisecond
			_, err := s.m.Send(t.Context(), s.peer, r)
			check(t, s, err)
			if readd {
				mustQueue(t, s.m, s.peer, "t.a", `2`, 0)
			}
		})
	}
	t.Run("removed during transmit", func(t *testing.T) {
		s := start(t)
		l := &ackLink{fakeLink: newFakeLink(s.peer), m: s.m}
		l.answer = func(string) *reply { remove(s); return nil }
		// transmit is reached through the queued path of a topic that is
		// not blocked, so drive the same steps as Send.
		since := s.m.removalCount(s.peer)
		if err := s.m.transmit(t.Context(), l, "ID1", "t.a", json.RawMessage(`1`)); !errors.Is(err, ErrNoAck) {
			t.Fatalf("transmit: %v", err)
		}
		s.fp.setTrusted(s.peer, true) // the count alone must refuse it
		check(t, s, s.m.enqueue(s.peer, since, "ID1", "t.a", json.RawMessage(`1`), time.Hour))
	})
	t.Run("concurrent", func(t *testing.T) {
		s := start(t)
		done := make(chan struct{})
		first := make(chan struct{})
		var once sync.Once
		var wg sync.WaitGroup
		for range 4 {
			wg.Go(func() {
				for {
					select {
					case <-done:
						return
					default:
					}
					_, err := s.m.Send(t.Context(), s.peer, req)
					switch {
					case err == nil:
						once.Do(func() { close(first) })
					case errors.Is(err, peers.ErrNotTrusted):
					case !errors.Is(err, ErrQueueFull):
						t.Errorf("send: %v", err)
						return
					}
				}
			})
		}
		<-first
		remove(s)
		close(done)
		wg.Wait()
		check(t, s, peers.ErrNotTrusted)
	})
}

func TestQueueLoadDropsUnconfiguredPeer(t *testing.T) {
	dir := t.TempDir()
	keep, gone := testID(t), testID(t)
	seed := queueManager(t, Options{StateDir: dir})
	kept := mustQueue(t, seed, keep, "t.a", `1`, 0)
	lost := mustQueue(t, seed, gone, "t.a", `2`, 0)

	bus := events.NewBus()
	sub := bus.Subscribe(16)
	fp := &fakePeers{}
	fp.setTrusted(gone, false)
	m := queueManager(t, Options{Peers: fp, StateDir: dir, Bus: bus})
	if got := pendingIDs(m, identity.EmptyDeviceID); !slices.Equal(got, []string{kept}) {
		t.Fatalf("pending %v, want %v", got, kept)
	}
	noQueueFile(t, dir, gone)
	m.sweep()
	if got := expiredBy(t, sub); len(got) != 1 || got[lost] != ExpiredPeerRemoved {
		t.Fatalf("app.expired: %v", got)
	}
	m.sweep()
	if got := expiredBy(t, sub); len(got) != 0 {
		t.Fatalf("reported twice: %v", got)
	}
}

// A removed peer's messages must stay gone when its file cannot be deleted,
// even if the peer is added again and the daemon restarts.
func TestQueueDropPeersDeleteFailure(t *testing.T) {
	fail := errors.New("injected failure")
	for _, tc := range []struct {
		name             string
		rename, truncate bool // whether these work
	}{
		{"set aside", true, true},
		{"emptied", false, true},
		{"retried", false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			peer := identity.DeviceID{1}
			m := queueManager(t, Options{StateDir: dir})
			mustQueue(t, m, peer, "a.b", `1`, time.Hour)
			m.removeFile = func(string) error { return fail }
			if !tc.rename {
				m.renameFile = func(string, string) error { return fail }
			}
			if !tc.truncate {
				m.truncateFile = func(string, int64) error { return fail }
			}
			m.DropPeers([]identity.DeviceID{peer})()
			if !tc.truncate {
				m.sweep() // still failing: the file stays marked
				if !m.stale[peer] {
					t.Fatal("failed delete forgotten")
				}
				m.removeFile = os.Remove
				m.sweep()
			}
			if len(m.stale) != 0 {
				t.Fatalf("stale %v", m.stale)
			}
			// A restart with the peer configured again.
			m2 := queueManager(t, Options{StateDir: dir})
			if got := pendingIDs(m2, peer); len(got) != 0 {
				t.Fatalf("revived %v", got)
			}
		})
	}
}
