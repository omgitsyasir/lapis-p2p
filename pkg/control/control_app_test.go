// Copyright (C) 2026 The lapis-p2p Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package control

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/omgitsyasir/lapis-p2p/pkg/events"
)

func eventually(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func TestSubscribeTopicsOverSocket(t *testing.T) {
	path, bus := startSocket(t)
	c, err := Dial(t.Context(), path)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	evs, err := c.Subscribe(t.Context(), SubscribeParams{Types: []string{"app.message"}, Topics: []string{"t.*"}})
	if err != nil {
		t.Fatal(err)
	}
	for _, topic := range []string{"u.a", "t.a", "t", "t.b.c"} {
		bus.Publish(events.AppMessage, events.AppMessageData{ID: "i", Topic: topic})
	}
	for _, want := range []string{"t.a", "t.b.c"} {
		select {
		case ev := <-evs:
			if got := ev.Data.(map[string]any)["topic"]; got != want {
				t.Fatalf("got topic %v, want %s", got, want)
			}
		case <-time.After(5 * time.Second):
			t.Fatalf("no event for %s", want)
		}
	}
	select {
	case ev := <-evs:
		t.Fatalf("unexpected event %+v", ev)
	case <-time.After(100 * time.Millisecond):
	}

	bad := []SubscribeParams{{Topics: []string{"Bad Topic"}}, {Topics: []string{"*"}}, {Topics: make([]string, 65)}}
	for i := range bad[2].Topics {
		bad[2].Topics[i] = "t"
	}
	for _, p := range bad {
		c2, err := Dial(t.Context(), path)
		if err != nil {
			t.Fatal(err)
		}
		_, err = c2.Subscribe(t.Context(), p)
		var re *Error
		if !errors.As(err, &re) || re.Code != CodeInvalidParams || re.Reason() != ReasonInvalid {
			t.Errorf("Subscribe(%d topics, first %q) = %v, want invalid", len(p.Topics), p.Topics[0], err)
		}
		c2.Close()
	}
}

func TestSubscriptionRemovedOnClientDeath(t *testing.T) {
	path, bus := startSocket(t)
	base := bus.Subscribers()

	// A client that disappears without unsubscribing.
	conn, err := dialRaw(t.Context(), path)
	if err != nil {
		t.Fatal(err)
	}
	fmt.Fprintln(conn, `{"jsonrpc":"2.0","id":1,"method":"v1.events.subscribe","params":{"topics":["t.a"]}}`)
	if _, err := bufio.NewReader(conn).ReadBytes('\n'); err != nil {
		t.Fatal(err)
	}
	if bus.Subscribers() != base+1 {
		t.Fatalf("subscribers = %d, want %d", bus.Subscribers(), base+1)
	}
	conn.Close()
	eventually(t, "the dead client's subscription to be removed", func() bool { return bus.Subscribers() == base })

	// A client that subscribed and stopped reading, then went away.
	c, err := Dial(t.Context(), path)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := c.Subscribe(t.Context(), SubscribeParams{Topics: []string{"t.a"}, Buffer: 1}); err != nil {
		t.Fatal(err)
	}
	for range 20 {
		bus.Publish(events.AppDenied, events.AppDeniedData{Topic: "t.a"})
	}
	c.Close()
	eventually(t, "the non-reading client's subscription to be removed", func() bool { return bus.Subscribers() == base })
}

func TestHTTPEventsTopicsAndCleanup(t *testing.T) {
	srv, bus := newTestServer()
	token, err := LoadOrCreateToken(filepath.Join(t.TempDir(), "api-token"))
	if err != nil {
		t.Fatal(err)
	}
	ts := httptest.NewServer(nil)
	ts.Config.Handler = HTTPHandler(srv, token, ts.Listener.Addr().String())
	defer ts.Close()

	get := func(ctx context.Context, query string) (*http.Response, error) {
		req, _ := http.NewRequestWithContext(ctx, "GET", ts.URL+"/v1/events?"+query, nil)
		req.Header.Set("Authorization", "Bearer "+token)
		return ts.Client().Do(req)
	}
	resp, err := get(t.Context(), "topics=Bad%20Topic")
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("invalid topics: status %d", resp.StatusCode)
	}

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	resp, err = get(ctx, "types=app.message&topics=t.a")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status %d", resp.StatusCode)
	}
	if bus.Subscribers() != 1 {
		t.Fatalf("subscribers = %d", bus.Subscribers())
	}
	bus.Publish(events.AppMessage, events.AppMessageData{ID: "1", Topic: "t.b"})
	bus.Publish(events.AppMessage, events.AppMessageData{ID: "2", Topic: "t.a"})
	line, err := bufio.NewReader(resp.Body).ReadString('\n')
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(line, `"topic":"t.a"`) || strings.Contains(line, `"topic":"t.b"`) {
		t.Fatalf("streamed %s", line)
	}
	cancel()
	eventually(t, "the HTTP subscription to be removed", func() bool { return bus.Subscribers() == 0 })
}

func TestAppReasonCodes(t *testing.T) {
	for reason, want := range map[string]int{
		ReasonNoAck:             CodeUnavailable,
		ReasonNoReceiver:        CodeUnavailable,
		ReasonTopicNotAvailable: CodeForbidden,
		ReasonRateLimited:       CodeConflict,
		ReasonQueueFull:         CodeConflict,
	} {
		if got, ok := ReasonCode(reason); !ok || got != want {
			t.Errorf("ReasonCode(%s) = %d, %v; want %d", reason, got, ok, want)
		}
		if CodeUnavailable != -32003 || CodeForbidden != -32005 || CodeConflict != -32002 {
			t.Fatal("code constants moved")
		}
		found := false
		for _, r := range Reasons() {
			if r.Reason == reason {
				found = r.Description != ""
			}
		}
		if !found {
			t.Errorf("Reasons() lacks %s or its description", reason)
		}
	}
}
