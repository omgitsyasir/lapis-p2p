// Copyright (C) 2026 The lapis-p2p Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package relay_test

import (
	"bytes"
	"context"
	"crypto/tls"
	"errors"
	"io"
	"net"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/omgitsyasir/lapis-p2p/pkg/events"
	"github.com/omgitsyasir/lapis-p2p/pkg/identity"
	"github.com/omgitsyasir/lapis-p2p/pkg/relay"
	"github.com/omgitsyasir/lapis-p2p/pkg/relay/relaytest"
)

func TestMessageRoundTrip(t *testing.T) {
	for _, m := range []any{
		relay.Ping{}, relay.Pong{}, relay.RelayFull{},
		relay.JoinRelayRequest{Token: "tok"},
		relay.JoinSessionRequest{Key: []byte("0123456789abcdef")},
		relay.Response{Code: 1, Message: "not found"},
		relay.ConnectRequest{ID: bytes.Repeat([]byte{7}, 32)},
		relay.SessionInvitation{From: bytes.Repeat([]byte{1}, 32), Key: []byte("k"), Address: []byte{10, 0, 0, 1}, Port: 22067, ServerSocket: true},
	} {
		var buf bytes.Buffer
		if err := relay.WriteMessage(&buf, m); err != nil {
			t.Fatal(err)
		}
		got, err := relay.ReadMessage(&buf)
		if err != nil || !reflect.DeepEqual(got, m) {
			t.Fatalf("%T: got %#v %v", m, got, err)
		}
	}
}

// TestSessionInvitationWireFormat pins the XDR layout strelaysrv expects:
// header (magic, type 6, length), then From, Key, Address as
// length-prefixed opaques padded to 4 bytes, the port in a 32-bit word and
// the bool as a 32-bit word.
func TestSessionInvitationWireFormat(t *testing.T) {
	var buf bytes.Buffer
	relay.WriteMessage(&buf, relay.SessionInvitation{From: []byte{0xAA}, Key: []byte{1, 2, 3, 4, 5}, Address: []byte{127, 0, 0, 1}, Port: 0x1234, ServerSocket: true})
	want := []byte{
		0x9E, 0x79, 0xBC, 0x40, 0, 0, 0, 6, 0, 0, 0, 36,
		0, 0, 0, 1, 0xAA, 0, 0, 0,
		0, 0, 0, 5, 1, 2, 3, 4, 5, 0, 0, 0,
		0, 0, 0, 4, 127, 0, 0, 1,
		0, 0, 0x12, 0x34,
		0, 0, 0, 1,
	}
	if !bytes.Equal(buf.Bytes(), want) {
		t.Fatalf("got  % x\nwant % x", buf.Bytes(), want)
	}
	// An empty JoinRelayRequest body (old clients) is accepted.
	got, err := relay.ReadMessage(bytes.NewReader([]byte{0x9E, 0x79, 0xBC, 0x40, 0, 0, 0, 2, 0, 0, 0, 0}))
	if err != nil || got != (relay.JoinRelayRequest{}) {
		t.Fatalf("empty join: %#v %v", got, err)
	}
}

func TestMalformedMessages(t *testing.T) {
	for name, b := range map[string][]byte{
		"bad magic":    {0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0},
		"too long":     {0x9E, 0x79, 0xBC, 0x40, 0, 0, 0, 0, 0, 0, 0x10, 0},
		"unknown type": {0x9E, 0x79, 0xBC, 0x40, 0, 0, 0, 99, 0, 0, 0, 0},
		"oversize key": append([]byte{0x9E, 0x79, 0xBC, 0x40, 0, 0, 0, 3, 0, 0, 0, 40, 0, 0, 0, 36}, make([]byte, 36)...),
		"truncated":    {0x9E, 0x79, 0xBC, 0x40, 0, 0, 0, 4, 0, 0, 0, 8, 0, 0, 0, 0},
	} {
		if _, err := relay.ReadMessage(bytes.NewReader(b)); err == nil {
			t.Errorf("%s accepted", name)
		}
	}
	if err := relay.WriteMessage(io.Discard, relay.ConnectRequest{ID: make([]byte, 33)}); err == nil {
		t.Error("oversize ID written")
	}
}

func cert(t *testing.T) (tls.Certificate, identity.DeviceID) {
	t.Helper()
	id, err := identity.Generate()
	if err != nil {
		t.Fatal(err)
	}
	return id.TLSCertificate(), id.DeviceID()
}

func TestJoinInviteAndSession(t *testing.T) {
	srv := relaytest.New(t)
	u, err := relay.ParseURL(srv.URL())
	if err != nil {
		t.Fatal(err)
	}
	aCert, aID := cert(t)
	bCert, _ := cert(t)

	// Not joined yet: not found.
	_, err = relay.RequestInvitation(t.Context(), u, bCert, aID)
	var re *relay.ResponseError
	if !errors.As(err, &re) || re.Code != relay.ResponseNotFound.Code {
		t.Fatalf("expected not found, got %v", err)
	}

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	invites := make(chan relay.SessionInvitation, 1)
	joined := make(chan struct{})
	go relay.Join(ctx, u, aCert, func() { close(joined) }, func(inv relay.SessionInvitation) { invites <- inv })
	<-joined

	// b dials a through the relay; a accepts its invitation.
	got := make(chan net.Conn, 1)
	go func() {
		inv := <-invites
		if !inv.ServerSocket || len(inv.Address) == 0 {
			t.Errorf("joined side got %v", inv)
		}
		c, err := relay.JoinSession(ctx, inv)
		if err != nil {
			t.Error(err)
		}
		got <- c
	}()
	bc, err := relay.Dial(t.Context(), srv.URL(), bCert, aID)
	if err != nil {
		t.Fatal(err)
	}
	defer bc.Close()
	ac := <-got
	if ac == nil {
		t.FailNow()
	}
	defer ac.Close()
	io.WriteString(bc, "hello a")
	buf := make([]byte, 7)
	ac.SetDeadline(time.Now().Add(5 * time.Second))
	if _, err := io.ReadFull(ac, buf); err != nil || string(buf) != "hello a" {
		t.Fatalf("relayed bytes: %q %v", buf, err)
	}
	if srv.Sessions.Load() != 1 {
		t.Fatal("session not counted")
	}
}

func TestRelayIDPinned(t *testing.T) {
	srv := relaytest.New(t)
	_, other := cert(t)
	bad := strings.Replace(srv.URL(), srv.ID.String(), other.String(), 1)
	u, _ := relay.ParseURL(bad)
	c, _ := cert(t)
	err := relay.Join(t.Context(), u, c, nil, func(relay.SessionInvitation) {})
	if err == nil || !strings.Contains(err.Error(), "id mismatch") {
		t.Fatalf("expected id mismatch, got %v", err)
	}
}

func TestServiceJoinsAndAccepts(t *testing.T) {
	srv := relaytest.New(t)
	aCert, aID := cert(t)
	bCert, _ := cert(t)
	bus := events.NewBus()
	sub := bus.Subscribe(8, "relay.*")
	accepted := make(chan net.Conn, 1)
	svc := relay.NewService(relay.Options{
		// A dead relay first: the service must fail over to the next one.
		Relays: []string{"relay://127.0.0.1:1/", srv.URL() + "&token=secret"},
		Cert:   aCert, Bus: bus,
		Accept: func(_ context.Context, raw net.Conn) { accepted <- raw },
	})
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() { svc.Run(ctx); close(done) }()

	ev := <-sub.C()
	if ev.Type != events.RelayJoined || ev.Data.(events.RelayJoinedData).URL != "relay://"+srv.Addr+"/?id="+srv.ID.String() {
		t.Fatalf("event %+v", ev)
	}
	if strings.Contains(svc.URL(), "token") {
		t.Fatal("token leaked into the public URL")
	}
	bc, err := relay.Dial(t.Context(), svc.URL(), bCert, aID)
	if err != nil {
		t.Fatal(err)
	}
	bc.Close()
	select {
	case c := <-accepted:
		c.Close()
	case <-time.After(5 * time.Second):
		t.Fatal("session not accepted")
	}
	cancel()
	<-done
	if svc.URL() != "" {
		t.Fatal("still reports a joined relay after stopping")
	}
}
