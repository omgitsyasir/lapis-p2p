// Copyright (C) 2026 The lapis-p2p Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package transfer

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/omgitsyasir/lapis-p2p/pkg/config"
	"github.com/omgitsyasir/lapis-p2p/pkg/identity"
	"github.com/omgitsyasir/lapis-p2p/pkg/transport"
)

// switchPeers is noPeers with a current connection the test can replace.
type switchPeers struct {
	noPeers
	mu  sync.Mutex
	cur *transport.Conn
}

func (p *switchPeers) set(c *transport.Conn) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.cur = c
}

func (p *switchPeers) Conn(identity.DeviceID) *transport.Conn {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.cur
}

func (p *switchPeers) WaitConn(_ context.Context, id identity.DeviceID) (*transport.Conn, error) {
	if c := p.Conn(id); c != nil {
		return c, nil
	}
	return nil, errors.New("offline")
}

// end is one connection between a device and its peer, as seen by both.
type end struct {
	local  *transport.Conn // the device under test
	remote *transport.Conn // the peer
	msgs   chan transport.Message
}

// expect returns the next control message the peer receives, of type typ.
func (e *end) expect(t *testing.T, typ string) transport.Message {
	t.Helper()
	select {
	case msg := <-e.msgs:
		if msg.Type != typ {
			t.Fatalf("peer got %s %s, want %s", msg.Type, msg.Data, typ)
		}
		return msg
	case <-time.After(10 * time.Second):
		t.Fatalf("peer got no %s", typ)
	}
	panic("unreachable")
}

// dialer returns a function making new loopback connections between the
// device under test and one peer.
func dialer(t *testing.T) func() *end {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	var wg sync.WaitGroup
	t.Cleanup(func() { cancel(); wg.Wait() })
	accepted := make(chan *transport.Conn, 1)
	newTransport := func(listen ...string) (*transport.Transport, identity.DeviceID) {
		id, err := identity.Generate()
		if err != nil {
			t.Fatal(err)
		}
		tr, err := transport.New(transport.Options{
			Identity: id, Listen: listen, Strict: true,
			Authorize: func(identity.DeviceID, bool) error { return nil },
		})
		if err != nil {
			t.Fatal(err)
		}
		return tr, id.DeviceID()
	}
	local, localID := newTransport("tcp://127.0.0.1:0")
	remote, _ := newTransport()
	wg.Go(func() { local.Serve(ctx, func(c *transport.Conn) { accepted <- c }) })
	wg.Go(func() { remote.Serve(ctx, func(*transport.Conn) {}) })
	return func() *end {
		t.Helper()
		out, err := remote.Dial(t.Context(), local.ListenAddrs()[0], localID)
		if err != nil {
			t.Fatal(err)
		}
		e := &end{remote: out, msgs: make(chan transport.Message, 8)}
		select {
		case e.local = <-accepted:
		case <-time.After(10 * time.Second):
			t.Fatal("connection not accepted")
		}
		t.Cleanup(func() { e.remote.Close(""); e.local.Close("") })
		go func() {
			for {
				msg, err := out.Control().Receive()
				if err != nil {
					return
				}
				e.msgs <- msg
			}
		}()
		return e
	}
}

// newTestManager is a manager whose goroutines are stopped at cleanup.
func newTestManager(t *testing.T, opts Options) *Manager {
	t.Helper()
	opts.StateDir = t.TempDir()
	m, err := New(opts)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		m.Run(ctx)
	})
	return m
}

func controlMsg(t *testing.T, typ string, v any) transport.Message {
	t.Helper()
	b, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	return transport.Message{Type: typ, Data: b}
}

// gate is a log handler that blocks the first record with message at, which
// opens a window at a known step of a handler.
type gate struct {
	slog.Handler
	at               string
	once             *sync.Once
	entered, release chan struct{}
}

func newGate(at string) gate {
	return gate{Handler: slog.DiscardHandler, at: at, once: &sync.Once{}, entered: make(chan struct{}), release: make(chan struct{})}
}

func (g gate) Enabled(context.Context, slog.Level) bool { return true }

func (g gate) Handle(_ context.Context, r slog.Record) error {
	if r.Message == g.at {
		g.once.Do(func() {
			close(g.entered)
			<-g.release
		})
	}
	return nil
}

func shares(path string) func() []config.ShareConfig {
	return func() []config.ShareConfig {
		return []config.ShareConfig{{Name: "s", Path: path, AllowAllTrusted: true}}
	}
}

// TestPullAnswerFollowsConnection: the answer to a pull is not lost with the
// connection that carried the pull.
func TestPullAnswerFollowsConnection(t *testing.T) {
	file := filepath.Join(t.TempDir(), "f")
	if err := os.WriteFile(file, []byte("data"), 0o600); err != nil {
		t.Fatal(err)
	}
	const id = "pull000001"
	for _, tc := range []struct {
		name, path, at, want string
	}{
		{"dropped while preparing the offer", file, "sending pulled share", msgOffer},
		{"dropped while preparing a refusal", file + "-missing", "refused pull", msgReject},
		{"dropped after the offer was sent", file, "", msgOffer},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dial := dialer(t)
			first, second := dial(), dial()
			peers := &switchPeers{}
			peers.set(first.local)
			g := newGate(tc.at)
			m := newTestManager(t, Options{Peers: peers, Shares: shares(tc.path), Logger: slog.New(g)})
			pull := controlMsg(t, msgPull, pullMsg{ID: id, Share: "s"})

			m.handlePull(first.local, pull)
			if tc.at == "" {
				first.expect(t, tc.want)
			} else {
				select {
				case <-g.entered:
				case <-time.After(10 * time.Second):
					t.Fatal("the pull was not prepared")
				}
			}
			first.remote.Close("dropped")
			first.local.Close("dropped")
			peers.set(second.local)
			m.handlePull(second.local, pull) // the puller asks again
			close(g.release)
			second.expect(t, tc.want)

			// Answered exactly once on the new connection.
			m.wg.Wait()
			if err := second.local.Control().SendData("marker", 0, nil); err != nil {
				t.Fatal(err)
			}
			second.expect(t, "marker")
		})
	}
}

// TestPullConcurrentDuplicates: the same pull on two connections at once is
// prepared once, and an ID is registered once.
func TestPullConcurrentDuplicates(t *testing.T) {
	file := filepath.Join(t.TempDir(), "f")
	if err := os.WriteFile(file, []byte("data"), 0o600); err != nil {
		t.Fatal(err)
	}
	dial := dialer(t)
	first, second := dial(), dial()
	peers := &switchPeers{}
	peers.set(second.local)
	entered, release := make(chan struct{}, 2), make(chan struct{})
	m := newTestManager(t, Options{Peers: peers, Shares: func() []config.ShareConfig {
		entered <- struct{}{}
		<-release
		return shares(file)()
	}})
	pull := controlMsg(t, msgPull, pullMsg{ID: "pull000002", Share: "s"})
	var wg sync.WaitGroup
	wg.Go(func() { m.handlePull(first.local, pull) })
	<-entered // between the duplicate check and the answer
	done := make(chan struct{})
	wg.Go(func() { m.handlePull(second.local, pull); close(done) })
	select {
	case <-done:
	case <-entered:
		close(release)
		t.Fatal("both copies of the pull passed the duplicate check")
	}
	close(release)
	wg.Wait()
	second.expect(t, msgOffer)

	man, base, err := Build(file)
	if err != nil {
		t.Fatal(err)
	}
	const id = "same000001"
	errs := make(chan error, 8)
	for range cap(errs) {
		wg.Go(func() {
			_, _, err := m.newOutgoing(id, first.local.RemoteID(), man, base, file, "", "")
			errs <- err
		})
	}
	wg.Wait()
	registered := 0
	for range cap(errs) {
		if <-errs == nil {
			registered++
		}
	}
	if _, onDiskManifest := onDisk(m, id); registered != 1 || !onDiskManifest {
		t.Fatalf("registered %d times, manifest on disk: %v", registered, onDiskManifest)
	}
}

// TestSweepKeepsUntoldOutcomes: maxFinished does not forget a rejected or
// cancelled incoming transfer before its sender knows, so the next offer of it
// is still refused.
func TestSweepKeepsUntoldOutcomes(t *testing.T) {
	dial := dialer(t)
	peers := &switchPeers{}
	m := newTestManager(t, Options{Peers: peers, MaxFinished: func() int { return 1 }})
	conn := dial()
	offer := func(id string) transport.Message {
		return controlMsg(t, msgOffer, offerMsg{ID: id, Name: "f", Files: 1, Bytes: 4})
	}
	// Ended while the sender is away.
	for _, id := range []string{"rejected01", "cancelled1"} {
		m.handleOffer(conn.local, offer(id))
	}
	if _, err := m.Reject("rejected01"); err != nil {
		t.Fatal(err)
	}
	if _, err := m.Cancel("cancelled1"); err != nil {
		t.Fatal(err)
	}
	// Told at once, or ended by the sender itself: these count to the maximum.
	peers.set(conn.local)
	for _, id := range []string{"toldnow001", "bysender01"} {
		m.handleOffer(conn.local, offer(id))
	}
	if _, err := m.Reject("toldnow001"); err != nil {
		t.Fatal(err)
	}
	conn.expect(t, msgReject)
	m.handleCancel(conn.local, controlMsg(t, msgCancel, idMsg{ID: "bysender01"}))
	m.wg.Wait()

	m.sweep(time.Now())
	if got := m.List(); len(got) != 3 || got[0].ID != "rejected01" || got[1].ID != "cancelled1" {
		t.Fatalf("after the sweep: %v", ids(got))
	}
	for _, id := range []string{"rejected01", "cancelled1"} {
		m.handleOffer(conn.local, offer(id)) // the sender is back
		conn.expect(t, msgCancel)
	}
	m.sweep(time.Now())
	if got := m.List(); len(got) != 1 {
		t.Fatalf("told outcomes not trimmed: %v", ids(got))
	}
}
