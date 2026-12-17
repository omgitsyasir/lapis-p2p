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
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/omgitsyasir/lapis-p2p/pkg/events"
	"github.com/omgitsyasir/lapis-p2p/pkg/identity"
	"github.com/omgitsyasir/lapis-p2p/pkg/peers"
	"github.com/omgitsyasir/lapis-p2p/pkg/transport"
)

type fakeClock struct{ t time.Time }

func (c *fakeClock) now() time.Time { return c.t }

func testID(t *testing.T) identity.DeviceID {
	t.Helper()
	id, err := identity.Generate()
	if err != nil {
		t.Fatal(err)
	}
	return id.DeviceID()
}

func TestTokenBucket(t *testing.T) {
	clk := &fakeClock{t: time.Unix(1000, 0)}
	l := newLimiter(clk.now)
	a, b := testID(t), testID(t)
	for i := 0; i < 5; i++ {
		if !l.allow(a, 5) {
			t.Fatalf("burst message %d refused", i)
		}
	}
	if l.allow(a, 5) {
		t.Fatal("message beyond the burst accepted")
	}
	if !l.allow(b, 5) {
		t.Fatal("another peer shares the bucket")
	}
	clk.t = clk.t.Add(400 * time.Millisecond) // 2 tokens at 5/s
	if !l.allow(a, 5) || !l.allow(a, 5) {
		t.Fatal("bucket did not refill")
	}
	if l.allow(a, 5) {
		t.Fatal("bucket refilled too much")
	}
	// A new rate applies to the next call.
	clk.t = clk.t.Add(time.Second)
	n := 0
	for l.allow(a, 2) {
		n++
	}
	if n != 2 {
		t.Fatalf("after lowering the rate to 2, %d accepted", n)
	}
}

func TestSeenSetBoundsAndAge(t *testing.T) {
	now := time.Unix(5000, 0)
	s := newSeenSet()
	for i := 0; i < SeenIDs+1; i++ {
		s.add(fmt.Sprintf("id%d", i), now)
	}
	if s.has("id0", now) {
		t.Error("oldest id survived 1025 inserts")
	}
	if !s.has("id1", now) || !s.has(fmt.Sprintf("id%d", SeenIDs), now) {
		t.Error("recent ids were forgotten")
	}
	s.add("id5", now) // idempotent
	if len(s.order) != SeenIDs {
		t.Errorf("re-adding changed the set size to %d", len(s.order))
	}
	later := now.Add(SeenAge + time.Second)
	if s.has("id1", later) {
		t.Error("an id older than the window was remembered")
	}
	// Per-peer isolation lives in the Manager's map: two sets do not share ids.
	o := newSeenSet()
	o.add("x", now)
	if s.has("x", now) {
		t.Error("sets are not independent")
	}
}

func TestValidateWire(t *testing.T) {
	for _, in := range []string{`null`, `{"a": 1,  "b": [1, 2]}`, `"text"`, `0`, `true`} {
		out, err := Validate("t.a", json.RawMessage(in))
		if err != nil {
			t.Errorf("Validate(%s): %v", in, err)
			continue
		}
		if strings.ContainsAny(string(out), " \n\t") && in != `"text"` {
			t.Errorf("Validate(%s) = %s, not compact", in, out)
		}
	}
	if out, _ := Validate("t", json.RawMessage(`{"seq": 7}`)); string(out) != `{"seq":7}` {
		t.Errorf("compacted to %s", out)
	}

	exact := `"` + strings.Repeat("x", MaxDataBytes-2) + `"`
	if _, err := Validate("t", json.RawMessage(exact)); err != nil {
		t.Errorf("65536 compact bytes rejected: %v", err)
	}
	over := `"` + strings.Repeat("x", MaxDataBytes-1) + `"`
	if _, err := Validate("t", json.RawMessage(over)); !errors.Is(err, ErrInvalid) {
		t.Errorf("65537 compact bytes: %v", err)
	}
	// Raw input over the limit that compacts under it.
	padded := `{"a":` + strings.Repeat(" ", MaxDataBytes) + `1}`
	if len(padded) <= MaxDataBytes {
		t.Fatal("test input too small")
	}
	if _, err := Validate("t", json.RawMessage(padded)); err != nil {
		t.Errorf("padded input rejected: %v", err)
	}

	for _, tc := range []struct{ topic, data string }{
		{"t", ``}, {"t", `   `}, {"t", `{`}, {"t", `1 2`}, {"Bad Topic", `1`}, {"", `1`}, {strings.Repeat("a", 65), `1`},
	} {
		if _, err := Validate(tc.topic, json.RawMessage(tc.data)); !errors.Is(err, ErrInvalid) {
			t.Errorf("Validate(%q, %q) = %v, want ErrInvalid", tc.topic, tc.data, err)
		}
	}

	for _, id := range []string{"a", "ABCdef_-09", strings.Repeat("a", 64)} {
		if !ValidID(id) {
			t.Errorf("ValidID(%q) = false", id)
		}
	}
	for _, id := range []string{"", strings.Repeat("a", 65), "a b", "a.b", "a/b"} {
		if ValidID(id) {
			t.Errorf("ValidID(%q) = true", id)
		}
	}
}

func TestUnescapeHTML(t *testing.T) {
	// What encoding/json produces when it frames a raw message, and back.
	raw := json.RawMessage(`{"a":"<b>&</b>` + "\u2028" + `","c":"\\u003c","d":"\n"}`)
	framed, err := json.Marshal(struct {
		D json.RawMessage `json:"d"`
	}{raw})
	if err != nil {
		t.Fatal(err)
	}
	var back struct {
		D json.RawMessage `json:"d"`
	}
	if err := json.Unmarshal(framed, &back); err != nil {
		t.Fatal(err)
	}
	if string(back.D) == string(raw) {
		t.Fatal("test input was not escaped by the encoder")
	}
	var want, got strings.Builder
	want.Write(raw)
	got.Write(unescapeHTML(back.D))
	if got.String() != want.String() {
		t.Errorf("unescapeHTML = %s, want %s", got.String(), want.String())
	}
	// An escaped backslash before u003c is data, not an escape.
	in := []byte(`"\\u003c"`)
	if string(unescapeHTML(in)) != string(in) {
		t.Errorf("escaped backslash was altered: %s", unescapeHTML(in))
	}
}

// fakePeers has no connections: it records WaitConn calls.
type fakePeers struct {
	mu           sync.Mutex
	waits, wakes int
	untrusted    map[identity.DeviceID]bool // everyone else is a peer
	// wait, if set, runs inside WaitConn before it blocks.
	wait func()
}

func (f *fakePeers) IsTrusted(id identity.DeviceID) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	return !f.untrusted[id]
}

func (f *fakePeers) setTrusted(id identity.DeviceID, ok bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.untrusted == nil {
		f.untrusted = map[identity.DeviceID]bool{}
	}
	f.untrusted[id] = !ok
}

func (f *fakePeers) Conn(identity.DeviceID) *transport.Conn { return nil }
func (f *fakePeers) WaitConn(ctx context.Context, id identity.DeviceID) (*transport.Conn, error) {
	f.waits++
	if f.wait != nil {
		f.wait()
	}
	<-ctx.Done()
	return nil, ctx.Err()
}
func (f *fakePeers) HandleControl(string, peers.ControlHandler) {}
func (f *fakePeers) Wake(identity.DeviceID) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.wakes++
}

func TestSendConnectWait(t *testing.T) {
	fp := &fakePeers{}
	m := New(Options{Peers: fp, Bus: events.NewBus()})
	id := testID(t)
	req := SendRequest{Topic: "t", Data: json.RawMessage(`1`)}

	// Zero means: fail at once, never ask the peer manager (which would wake the dialer).
	if _, err := m.Send(t.Context(), id, req); !errors.Is(err, peers.ErrNotConnected) || fp.waits != 0 {
		t.Fatalf("zero timeout: %v, %d waits", err, fp.waits)
	}
	// A positive timeout waits through WaitConn and then reports not connected.
	req.ConnectTimeout = 50 * time.Millisecond
	if _, err := m.Send(t.Context(), id, req); !errors.Is(err, peers.ErrNotConnected) || fp.waits != 1 {
		t.Fatalf("timeout: %v, %d waits", err, fp.waits)
	}
	// The caller's context ends the wait with its own error.
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	req.ConnectTimeout = time.Minute
	if _, err := m.Send(ctx, id, req); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled: %v", err)
	}
	// Invalid input never reaches the network.
	if _, err := m.Send(t.Context(), id, SendRequest{Topic: "Bad", Data: json.RawMessage(`1`)}); !errors.Is(err, ErrInvalid) {
		t.Fatalf("invalid topic: %v", err)
	}
	// After the manager stopped, sends fail.
	m.cancel()
	if _, err := m.Send(t.Context(), id, req); !errors.Is(err, ErrNotRunning) {
		t.Fatalf("stopped: %v", err)
	}
	if m.PendingAcks() != 0 {
		t.Fatal("pending acks leaked")
	}
}

// fakeLink is a connection that records what is sent on it.
type fakeLink struct {
	id   identity.DeviceID
	done chan struct{}
	sent chan sentMsg
}

type sentMsg struct {
	typ  string
	data any
}

func newFakeLink(id identity.DeviceID) *fakeLink {
	return &fakeLink{id: id, done: make(chan struct{}), sent: make(chan sentMsg, 16)}
}

func (f *fakeLink) RemoteID() identity.DeviceID { return f.id }
func (f *fakeLink) HasFeature(string) bool      { return true }
func (f *fakeLink) Done() <-chan struct{}       { return f.done }
func (f *fakeLink) SendMessage(typ string, data any) error {
	f.sent <- sentMsg{typ, data}
	return nil
}

// TestTransmitResendsOnReplacedConn pins the resend: the first connection
// closes unanswered (a losing duplicate the receiver never reads), the peer
// has another live connection, and the same id goes out there.
func TestTransmitResendsOnReplacedConn(t *testing.T) {
	peer := testID(t)
	first, second := newFakeLink(peer), newFakeLink(peer)
	m := New(Options{Peers: &fakePeers{}, Bus: events.NewBus(), AckTimeout: 30 * time.Second})
	m.liveFn = func(identity.DeviceID) link { return second }

	errc := make(chan error, 1)
	go func() { errc <- m.transmit(t.Context(), first, "id1", "t.a", json.RawMessage(`1`)) }()

	got := <-first.sent
	if got.typ != msgMessage || got.data.(wireMessage).ID != "id1" {
		t.Fatalf("first send: %+v", got)
	}
	close(first.done) // the connection is retired before any answer
	resent := <-second.sent
	if w, ok := resent.data.(wireMessage); resent.typ != msgMessage || !ok || w.ID != "id1" || w.Topic != "t.a" {
		t.Fatalf("resend: %+v", resent)
	}
	m.resolve(peer, "id1", reply{ack: true})
	if err := <-errc; err != nil {
		t.Fatalf("send failed after the resend: %v", err)
	}
	if m.PendingAcks() != 0 {
		t.Fatal("pending ack leaked")
	}

	// With no other live connection the loss is reported, not retried forever.
	m.liveFn = func(identity.DeviceID) link { return nil }
	third := newFakeLink(peer)
	go func() { errc <- m.transmit(t.Context(), third, "id2", "t.a", json.RawMessage(`1`)) }()
	<-third.sent
	close(third.done)
	if err := <-errc; !errors.Is(err, ErrNoAck) {
		t.Fatalf("no replacement: %v", err)
	}
}

// TestTransmitResendCapAndSingleDeadline pins the two bounds of the resend:
// at most maxResends resends of the same id, and one AckTimeout deadline for
// the whole send (a resend does not restart the timer).
func TestTransmitResendCapAndSingleDeadline(t *testing.T) {
	peer := testID(t)

	// Every connection closes unanswered and a fresh live one always exists:
	// the send is attempted 1+maxResends times, then reported lost.
	m := New(Options{Peers: &fakePeers{}, Bus: events.NewBus(), AckTimeout: time.Minute})
	linkc := make(chan *fakeLink, 2*maxResends+4)
	m.liveFn = func(identity.DeviceID) link {
		l := newFakeLink(peer)
		linkc <- l
		return l
	}
	cur := newFakeLink(peer)
	errc := make(chan error, 1)
	go func() { errc <- m.transmit(t.Context(), cur, "cap1", "t.a", json.RawMessage(`1`)) }()
	for i := 0; i <= maxResends; i++ {
		got := <-cur.sent
		if w, ok := got.data.(wireMessage); got.typ != msgMessage || !ok || w.ID != "cap1" {
			t.Fatalf("send %d: %+v", i, got)
		}
		close(cur.done)
		if i < maxResends {
			cur = <-linkc // the connection transmit just moved to
		}
	}
	err := <-errc
	if !errors.Is(err, ErrNoAck) || !strings.Contains(err.Error(), "connection lost") {
		t.Fatalf("after the cap: %v", err)
	}
	// The last replacement was looked up but never used.
	if last := <-linkc; len(last.sent) != 0 {
		t.Fatal("a resend went out beyond the cap")
	}
	if len(linkc) != 0 {
		t.Fatalf("%d more lookups than sends", len(linkc))
	}
	if m.PendingAcks() != 0 {
		t.Fatal("pending ack leaked")
	}

	// One deadline: the first connection closes well inside AckTimeout, the
	// replacement never answers. The send ends at AckTimeout after its start
	// with a plain no-ack, not at AckTimeout after the resend.
	const timeout = time.Second
	m = New(Options{Peers: &fakePeers{}, Bus: events.NewBus(), AckTimeout: timeout})
	first, second := newFakeLink(peer), newFakeLink(peer)
	m.liveFn = func(identity.DeviceID) link { return second }
	start := time.Now()
	go func() { errc <- m.transmit(t.Context(), first, "dl1", "t.a", json.RawMessage(`1`)) }()
	<-first.sent
	time.Sleep(800 * time.Millisecond)
	close(first.done)
	if w := (<-second.sent).data.(wireMessage); w.ID != "dl1" {
		t.Fatalf("resend id %q", w.ID)
	}
	err = <-errc
	elapsed := time.Since(start)
	if err != ErrNoAck {
		t.Fatalf("want the plain deadline error, got %v", err)
	}
	if elapsed < timeout {
		t.Fatalf("ended after %s, before the %s deadline", elapsed, timeout)
	}
	if elapsed >= 1600*time.Millisecond { // a restarted timer would end at ~1.8s; 600ms of slack for slow runners
		t.Fatalf("ended after %s: the resend restarted the deadline", elapsed)
	}
	if len(second.sent) != 0 {
		t.Fatal("more than one resend")
	}
}

// TestReceiverFloodAndInvalidID: invalid messages consume rate tokens, and an
// id that failed validation is never echoed.
func TestReceiverFloodAndInvalidID(t *testing.T) {
	peer := testID(t)
	clk := &fakeClock{t: time.Unix(1000, 0)}
	m := New(Options{
		Peers: &fakePeers{}, Bus: events.NewBus(), Now: clk.now,
		RateLimit: func() int { return 3 },
		Allowed:   func(identity.DeviceID, string) bool { return true },
	})
	l := newFakeLink(peer)
	huge := strings.Repeat("<", 100<<10)
	bad := []byte(`{"id":"` + huge + `","topic":"t","data":1}`)

	for i := 0; i < 3; i++ { // within the burst: invalid, answered with an empty id
		m.receive(l, bad)
		n := (<-l.sent).data.(wireNack)
		if n.ID != "" || n.Reason != NackInvalid {
			t.Fatalf("invalid message %d: %+v", i, n)
		}
	}
	for i := 0; i < 50; i++ { // beyond it: dropped, since the id is invalid
		m.receive(l, bad)
	}
	m.receive(l, []byte(`not json`))
	if len(l.sent) != 0 {
		t.Fatalf("%d answers to a flood of invalid messages over the rate", len(l.sent))
	}
	// A valid id over the rate gets one short nack carrying that id.
	m.receive(l, []byte(`{"id":"abc","topic":"t","data":1}`))
	if n := (<-l.sent).data.(wireNack); n.ID != "abc" || n.Reason != NackRateLimited {
		t.Fatalf("limited: %+v", n)
	}
	if len(l.sent) != 0 {
		t.Fatal("more than one answer")
	}
}
