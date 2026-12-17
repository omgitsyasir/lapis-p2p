// Copyright (C) 2026 The lapis-p2p Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package pairing

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/omgitsyasir/lapis-p2p/pkg/config"
	"github.com/omgitsyasir/lapis-p2p/pkg/events"
	"github.com/omgitsyasir/lapis-p2p/pkg/identity"
	"github.com/omgitsyasir/lapis-p2p/pkg/transport"
)

// lan is an in-memory stand-in for LAN discovery's pair tags.
type lan struct {
	mu   sync.Mutex
	tags map[identity.DeviceID]Candidate
	tag  map[identity.DeviceID]string
}

type node struct {
	id     identity.DeviceID
	tr     *transport.Transport
	m      *Manager
	sub    *events.Subscription
	mu     sync.Mutex
	trust  []identity.DeviceID
	paired []config.PeerConfig
	failOn bool // Paired returns an error
}

func (n *node) trusted(id identity.DeviceID) bool {
	n.mu.Lock()
	defer n.mu.Unlock()
	return slices.Contains(n.trust, id)
}

func newNode(t *testing.T, name string, l *lan, listen ...string) *node {
	t.Helper()
	ident, err := identity.Generate()
	if err != nil {
		t.Fatal(err)
	}
	if len(listen) == 0 {
		listen = []string{"quic://127.0.0.1:0", "tcp://127.0.0.1:0"}
	}
	bus := events.NewBus()
	n := &node{id: ident.DeviceID(), sub: bus.Subscribe(64, "pair.*")}
	n.m = New(Options{
		Self: n.id, Bus: bus, Dial: func(ctx context.Context, a string, id identity.DeviceID) (*transport.Conn, error) {
			return n.tr.Dial(ctx, a, id)
		},
		Advertise: func(tag string) {
			l.mu.Lock()
			defer l.mu.Unlock()
			l.tag[n.id] = tag
			l.tags[n.id] = Candidate{DeviceID: n.id, Addresses: n.tr.ListenAddrs()}
		},
		FindLAN: func(tag string) []Candidate {
			l.mu.Lock()
			defer l.mu.Unlock()
			var out []Candidate
			for id, tg := range l.tag {
				if tg == tag {
					out = append(out, l.tags[id])
				}
			}
			return out
		},
		Addresses: func() []string { return n.tr.ListenAddrs() },
		Name:      func() string { return name },
		Paired: func(p config.PeerConfig, c *transport.Conn) error {
			n.mu.Lock()
			defer n.mu.Unlock()
			if n.failOn {
				return errors.New("disk full")
			}
			n.trust = append(n.trust, p.DeviceID)
			n.paired = append(n.paired, p)
			return nil
		},
		HandshakeTimeout: 5 * time.Second, FindTimeout: time.Second,
	})
	n.tr, err = transport.New(transport.Options{
		Identity: ident, Listen: listen,
		Authorize: func(id identity.DeviceID, inbound bool) error {
			if n.trusted(id) || (inbound && n.m.AllowInbound()) || (!inbound && n.m.AllowDial(id)) {
				return nil
			}
			return errors.New("untrusted")
		},
		Hello: func() transport.Hello { return transport.Hello{DeviceName: name} },
	})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		n.tr.Serve(ctx, func(c *transport.Conn) {
			if n.trusted(c.RemoteID()) {
				return // the "peer manager" would take it
			}
			n.m.HandleInbound(c)
		})
		close(done)
	}()
	t.Cleanup(func() { cancel(); <-done })
	return n
}

func newLAN() *lan {
	return &lan{tags: map[identity.DeviceID]Candidate{}, tag: map[identity.DeviceID]string{}}
}

func (n *node) pairedWith() []config.PeerConfig {
	n.mu.Lock()
	defer n.mu.Unlock()
	return slices.Clone(n.paired)
}

func waitPairEvent(t *testing.T, n *node, typ events.Type) events.Event {
	t.Helper()
	timeout := time.After(10 * time.Second)
	for {
		select {
		case ev := <-n.sub.C():
			if ev.Type == typ {
				return ev
			}
		case <-timeout:
			t.Fatalf("no %s", typ)
		}
	}
}

func TestCodeFormat(t *testing.T) {
	for range 100 {
		c := NewCode()
		got, err := ParseCode(strings.ToLower(strings.ReplaceAll(c.String(), "-", " ")))
		if err != nil || got != c {
			t.Fatalf("%s → %v %v", c, got, err)
		}
	}
	if c, err := ParseCode("1234-oil0-abcd"); err != nil || c.Secret != "0110ABCD" {
		t.Fatalf("Crockford substitutions: %v %v", c, err)
	}
	for _, bad := range []string{"", "1234", "ABCD-EFGH-JKMN", "1234-ABCD-EFG", "1234-ABCD-EFGU"} {
		if _, err := ParseCode(bad); err == nil {
			t.Errorf("%q accepted", bad)
		}
	}
	if NewCode().RoomTag() == "" || (Code{Room: "0001"}).RoomTag() == (Code{Room: "0002"}).RoomTag() {
		t.Fatal("room tags")
	}
}

func TestInviteURI(t *testing.T) {
	id, _ := identity.Generate()
	inv := Invite{DeviceID: id.DeviceID(), SessionID: "S1", Secret: randomToken(inviteSecret), Name: "Deck & PC", Addresses: []string{"quic://1.2.3.4:5", "relay://r:1/?id=X"}}
	got, err := ParseInvite(inv.URI())
	if err != nil || got.DeviceID != inv.DeviceID || got.Secret != inv.Secret || got.Name != inv.Name || !slices.Equal(got.Addresses, inv.Addresses) {
		t.Fatalf("%s → %+v %v", inv.URI(), got, err)
	}
	for _, bad := range []string{"https://pair?v=1", "lapis://pair?v=2", strings.Replace(inv.URI(), "s="+inv.Secret, "s=short", 1)} {
		if _, err := ParseInvite(bad); err == nil {
			t.Errorf("%q accepted", bad)
		}
	}
}

func TestLANCodePairing(t *testing.T) {
	l := newLAN()
	host, acc := newNode(t, "host", l), newNode(t, "acceptor", l)
	info, err := host.m.Start(ModeCode, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	waitPairEvent(t, host, events.PairStarted)
	peer, err := acc.m.Accept(t.Context(), info.Code, "")
	if err != nil {
		t.Fatal(err)
	}
	if peer.DeviceID != host.id || peer.Name != "host" || peer.Addresses[0] != "dynamic" {
		t.Fatalf("acceptor stored %+v", peer)
	}
	ev := waitPairEvent(t, host, events.PairSucceeded)
	if d := ev.Data.(events.PairSucceededData); d.DeviceID != acc.id.String() || d.Role != "host" || d.Name != "acceptor" {
		t.Fatalf("host event %+v", d)
	}
	if p := host.pairedWith(); len(p) != 1 || p[0].DeviceID != acc.id {
		t.Fatalf("host stored %+v", p)
	}
	if len(host.m.Sessions()) != 0 || l.tag[host.id] != "" {
		t.Fatal("code session not single-use or still advertised")
	}
}

func TestWrongCodeRejectedAndSessionLimited(t *testing.T) {
	l := newLAN()
	host, acc := newNode(t, "host", l), newNode(t, "acceptor", l)
	info, err := host.m.Start(ModeCode, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	// Same room (so the host is found), different secret.
	good, _ := ParseCode(info.Code)
	wrong := Code{Room: good.Room, Secret: "00000000"}
	if wrong.Secret == good.Secret {
		wrong.Secret = "11111111"
	}
	for i := range 3 {
		_, err := acc.m.Accept(t.Context(), wrong.String(), "")
		if !errors.Is(err, ErrWrongCode) {
			t.Fatalf("attempt %d: %v", i, err)
		}
	}
	if len(host.pairedWith()) != 0 || len(acc.pairedWith()) != 0 {
		t.Fatal("wrong code persisted a peer")
	}
	deadline := time.Now().Add(5 * time.Second)
	for len(host.m.Sessions()) != 0 {
		if time.Now().After(deadline) {
			t.Fatal("session survived MaxFailures wrong attempts")
		}
		time.Sleep(10 * time.Millisecond)
	}
	// Even the right code no longer works.
	if _, err := acc.m.Accept(t.Context(), info.Code, ""); err == nil {
		t.Fatal("closed session accepted the right code")
	}
}

func TestInvitePairingSingleUse(t *testing.T) {
	for _, scheme := range []string{"quic", "tcp"} {
		t.Run(scheme, func(t *testing.T) {
			host := newNode(t, "host", newLAN(), scheme+"://127.0.0.1:0")
			acc, other := newNode(t, "acceptor", newLAN()), newNode(t, "other", newLAN())
			info, err := host.m.Start(ModeInvite, time.Minute)
			if err != nil {
				t.Fatal(err)
			}
			peer, err := acc.m.Accept(t.Context(), info.URI, "my host")
			if err != nil {
				t.Fatal(err)
			}
			if peer.Name != "my host" || !slices.Contains(peer.Addresses, host.tr.ListenAddrs()[0]) {
				t.Fatalf("stored %+v", peer)
			}
			waitPairEvent(t, host, events.PairSucceeded)
			if _, err := other.m.Accept(t.Context(), info.URI, ""); err == nil {
				t.Fatal("invite reused")
			}
			if len(host.pairedWith()) != 1 {
				t.Fatal("reuse added a peer")
			}
		})
	}
}

func TestInviteTamperedSecret(t *testing.T) {
	host, acc := newNode(t, "host", newLAN()), newNode(t, "acceptor", newLAN())
	info, _ := host.m.Start(ModeInvite, time.Minute)
	inv, _ := ParseInvite(info.URI)
	inv.Secret = randomToken(inviteSecret)
	if _, err := acc.m.Accept(t.Context(), inv.URI(), ""); !errors.Is(err, ErrWrongCode) {
		t.Fatalf("tampered secret: %v", err)
	}
	if len(host.pairedWith())+len(acc.pairedWith()) != 0 {
		t.Fatal("persisted")
	}
	// A failed attempt does not burn the invite before MaxFailures.
	if _, err := acc.m.Accept(t.Context(), info.URI, ""); err != nil {
		t.Fatalf("genuine invite after one failure: %v", err)
	}
}

func TestUntrustedConnectionsOnlyDuringSessions(t *testing.T) {
	host, acc := newNode(t, "host", newLAN()), newNode(t, "acceptor", newLAN())
	acc.m.mu.Lock()
	acc.m.dialing[host.id] = 1 // acceptor side allows; host has no session
	acc.m.mu.Unlock()
	_, err := acc.tr.Dial(t.Context(), host.tr.ListenAddrs()[0], host.id)
	if err == nil {
		t.Fatal("untrusted device connected without an open session")
	}
}

func TestPairedFailureNotReportedAsSuccess(t *testing.T) {
	host, acc := newNode(t, "host", newLAN()), newNode(t, "acceptor", newLAN())
	acc.mu.Lock()
	acc.failOn = true
	acc.mu.Unlock()
	info, _ := host.m.Start(ModeInvite, time.Minute)
	if _, err := acc.m.Accept(t.Context(), info.URI, ""); err == nil || !strings.Contains(err.Error(), "disk full") {
		t.Fatalf("got %v", err)
	}
}

func TestSessionExpires(t *testing.T) {
	host := newNode(t, "host", newLAN())
	if _, err := host.m.Start(ModeInvite, 50*time.Millisecond); err != nil {
		t.Fatal(err)
	}
	ev := waitPairEvent(t, host, events.PairFailed)
	if ev.Data.(events.PairFailedData).Reason != "expired" || host.m.AllowInbound() {
		t.Fatalf("%+v", ev)
	}
}

func TestChannelBindingDiffersPerConnection(t *testing.T) {
	host, acc := newNode(t, "host", newLAN()), newNode(t, "acceptor", newLAN())
	host.mu.Lock()
	host.trust = []identity.DeviceID{acc.id}
	host.mu.Unlock()
	acc.mu.Lock()
	acc.trust = []identity.DeviceID{host.id}
	acc.mu.Unlock()
	var trs [][]byte
	for range 2 {
		c, err := acc.tr.Dial(t.Context(), host.tr.ListenAddrs()[0], host.id)
		if err != nil {
			t.Fatal(err)
		}
		tr, err := transcript(c, ModeCode, "x", acc.id, host.id)
		if err != nil {
			t.Fatal(err)
		}
		trs = append(trs, tr)
		c.Close("")
	}
	if slices.Equal(trs[0], trs[1]) {
		t.Fatal("transcripts of two TLS sessions are equal: no channel binding")
	}
	key := []byte("k")
	if slices.Equal(confirmMAC(key, "host", trs[0]), confirmMAC(key, "acceptor", trs[0])) {
		t.Fatal("role not bound")
	}
}

func TestStartAndAcceptErrorSentinels(t *testing.T) {
	host, acc := newNode(t, "host", newLAN()), newNode(t, "acceptor", newLAN())

	_, err := host.m.Start("bogus", time.Minute)
	if !errors.Is(err, ErrInvalidMode) || err.Error() != `pairing: unknown mode "bogus"` {
		t.Fatalf("bogus mode: %v", err)
	}

	if _, err := host.m.Start(ModeCode, time.Minute); err != nil {
		t.Fatal(err)
	}
	_, err = host.m.Start(ModeCode, time.Minute)
	if !errors.Is(err, ErrSessionOpen) || err.Error() != "pairing: a code session is already open; cancel it first" {
		t.Fatalf("second code session: %v", err)
	}

	info, err := host.m.Start(ModeInvite, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	inv, _ := ParseInvite(info.URI)
	inv.Secret = randomToken(inviteSecret)
	if _, err := acc.m.Accept(t.Context(), inv.URI(), ""); !errors.Is(err, ErrWrongCode) {
		t.Fatalf("tampered secret: %v", err)
	}

	inv, _ = ParseInvite(info.URI)
	inv.Addresses = []string{"tcp://127.0.0.1:1"}
	_, err = acc.m.Accept(t.Context(), inv.URI(), "")
	if !errors.Is(err, ErrUnreachable) || !strings.Contains(err.Error(), "pairing: could not reach ") {
		t.Fatalf("unreachable host: %v", err)
	}
}

func TestFitInvite(t *testing.T) {
	id, err := identity.Generate()
	if err != nil {
		t.Fatal(err)
	}
	inv := Invite{DeviceID: id.DeviceID(), SessionID: randomToken(10), Secret: randomToken(inviteSecret), Name: "alice"}
	// One address of every class, worst first, so that order and priority differ.
	perClass := []string{
		"relay://relay.example:22067/?id=X",
		"quic://8.8.8.8:1", "quic://192.168.1.2:1", "quic://[2001:4860::1]:1",
		"tcp://8.8.8.8:1", "tcp://10.0.0.2:1", "tcp://[2001:4860::1]:1",
		"quic://[fd00::1]:1", "tcp://100.64.0.1:1",
	}
	for c, a := range perClass {
		if got := addressClass(a); got != c {
			t.Errorf("addressClass(%s) = %d, want %d", a, got, c)
		}
	}
	for _, a := range []string{"quic://127.0.0.1:1", "quic://[fe80::1]:1", "quic://host.example:1", "quic://100.127.0.1:1"} {
		if got := addressClass(a); got != 7 {
			t.Errorf("addressClass(%s) = %d, want 7", a, got)
		}
	}
	reversed := slices.Clone(perClass)
	slices.Reverse(reversed)
	inv.Addresses = slices.Clone(reversed)
	for i := range 91 {
		inv.Addresses = append(inv.Addresses, fmt.Sprintf("tcp://[fd00::%x]:40000", i+2))
	}
	size := func(name string, addrs ...string) int {
		s := inv
		s.Name, s.Addresses = name, addrs
		return len(s.URI())
	}
	fit := func(t *testing.T, in Invite, limit int) Invite {
		t.Helper()
		out, err := fitInvite(in, limit)
		if err != nil {
			t.Fatalf("limit %d: %v", limit, err)
		}
		uri := out.URI()
		if limit > 0 && len(uri) > limit {
			t.Fatalf("limit %d: %d bytes", limit, len(uri))
		}
		back, err := ParseInvite(uri)
		if err != nil || back.DeviceID != in.DeviceID || back.SessionID != in.SessionID || back.Secret != in.Secret {
			t.Fatalf("limit %d: %v", limit, err)
		}
		i := 0 // the kept addresses are a subsequence of the input
		for _, a := range out.Addresses {
			for i < len(in.Addresses) && in.Addresses[i] != a {
				i++
			}
			if i == len(in.Addresses) {
				t.Fatalf("limit %d: order changed: %v", limit, out.Addresses)
			}
			i++
		}
		return out
	}

	for _, limit := range []int{0, len(inv.URI()), 1 << 20} {
		if got := fit(t, inv, limit).URI(); got != inv.URI() {
			t.Errorf("limit %d changed the invite", limit)
		}
	}
	out := fit(t, inv, 2048)
	if out.Name != "alice" || len(out.Addresses) >= len(inv.Addresses) {
		t.Fatalf("2048: %q, %d addresses", out.Name, len(out.Addresses))
	}
	for _, a := range perClass {
		if !slices.Contains(out.Addresses, a) {
			t.Errorf("2048 dropped %s", a)
		}
	}
	// Room for exactly the two best keeps those two.
	if got := fit(t, inv, size("alice", perClass[0], perClass[1])).Addresses; !slices.Equal(got, []string{perClass[1], perClass[0]}) {
		t.Errorf("two best: %v", got)
	}

	long := inv
	long.Name, long.Addresses = strings.Repeat("n", 200), []string{"quic://192.168.100.100:40000", "quic://8.8.8.8:1"}
	withName := len(long.URI()) - 10 // one address short of everything
	if got := fit(t, long, withName); got.Name != long.Name || len(got.Addresses) != 1 {
		t.Errorf("name dropped although an address fits with it: %+v", got)
	}
	if got := fit(t, long, size("", long.Addresses...)); got.Name != "" || len(got.Addresses) != 2 {
		t.Errorf("name not dropped: %+v", got)
	}

	_, err = fitInvite(long, 10)
	var tooLarge *InviteTooLargeError
	if !errors.Is(err, ErrInviteTooLarge) || !errors.As(err, &tooLarge) || tooLarge.MaxBytes != 10 ||
		tooLarge.MinBytes != size("", "quic://8.8.8.8:1") {
		t.Fatalf("impossible limit: %v", err)
	}
	fit(t, long, tooLarge.MinBytes)
	if _, err := fitInvite(long, tooLarge.MinBytes-1); !errors.Is(err, ErrInviteTooLarge) {
		t.Fatalf("MinBytes-1: %v", err)
	}
}

func TestStartInviteTooLarge(t *testing.T) {
	a := newNode(t, "alice", newLAN())
	if _, err := a.m.StartLimited(ModeInvite, time.Minute, 10); !errors.Is(err, ErrInviteTooLarge) {
		t.Fatalf("StartLimited: %v", err)
	}
	if l := a.m.Sessions(); len(l) != 0 {
		t.Fatalf("sessions: %+v", l)
	}
	select {
	case e := <-a.sub.C():
		t.Fatalf("event %s", e.Type)
	default:
	}
	info, err := a.m.StartLimited(ModeCode, time.Minute, 10)
	if err != nil || info.Code == "" {
		t.Fatalf("code mode: %+v, %v", info, err)
	}
}
