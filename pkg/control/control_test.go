// Copyright (C) 2026 The lapis-p2p Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package control

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/omgitsyasir/lapis-p2p/pkg/capabilities"
	"github.com/omgitsyasir/lapis-p2p/pkg/events"
)

type echoParams struct {
	Text string `json:"text"`
}

func newTestServer() (*Server, *events.Bus) {
	bus := events.NewBus()
	mux := NewMux()
	mux.Register(
		Typed("v1.test.echo", "echo", func(_ context.Context, p echoParams) (echoParams, error) { return p, nil }),
		Typed("v1.test.missing", "not compiled", func(context.Context, struct{}) (any, error) {
			return nil, fmt.Errorf("wrap: %w", capabilities.ErrNotCompiled)
		}),
	)
	return NewServer(mux, bus, nil), bus
}

func socketPath(t *testing.T) string {
	if runtime.GOOS == "windows" {
		return `\\.\pipe\lapis-p2p-test-` + strings.ReplaceAll(t.Name(), "/", "-")
	}
	// Keep it short: sun_path is limited to ~104 bytes.
	dir, err := os.MkdirTemp("", "lp2p")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(dir) })
	return filepath.Join(dir, "s", "c.sock")
}

func startSocket(t *testing.T) (string, *events.Bus) {
	t.Helper()
	srv, bus := newTestServer()
	path := socketPath(t)
	ln, err := Listen(path)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { srv.Serve(ctx, ln); close(done) }()
	t.Cleanup(func() { cancel(); <-done })
	return path, bus
}

func TestSocketRoundTrip(t *testing.T) {
	path, _ := startSocket(t)
	c, err := Dial(t.Context(), path)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()

	var out echoParams
	if err := c.Call(t.Context(), "v1.test.echo", echoParams{Text: "hi"}, &out); err != nil || out.Text != "hi" {
		t.Fatalf("echo: %+v, %v", out, err)
	}

	var rerr *Error
	err = c.Call(t.Context(), "v1.nope", nil, nil)
	if !errors.As(err, &rerr) || rerr.Code != CodeMethodNotFound {
		t.Fatalf("unknown method: %v", err)
	}
	err = c.Call(t.Context(), "v1.test.echo", map[string]any{"bogus": 1}, nil)
	if !errors.As(err, &rerr) || rerr.Code != CodeInvalidParams {
		t.Fatalf("unknown param field: %v", err)
	}
	err = c.Call(t.Context(), "v1.test.missing", nil, nil)
	if !errors.As(err, &rerr) || rerr.Code != CodeNotCompiled {
		t.Fatalf("not compiled: %v", err)
	}

	var methods []MethodInfo
	if err := c.Call(t.Context(), "v1.methods", nil, &methods); err != nil || len(methods) < 4 {
		t.Fatalf("v1.methods: %v %v", methods, err)
	}
}

func TestSocketEvents(t *testing.T) {
	path, bus := startSocket(t)
	c, err := Dial(t.Context(), path)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	evs, err := c.Subscribe(t.Context(), SubscribeParams{Types: []string{"daemon.*"}})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := c.Subscribe(t.Context(), SubscribeParams{}); err == nil {
		t.Fatal("second subscription accepted")
	}
	bus.Publish(events.ConfigChanged, nil) // filtered out
	bus.Publish(events.DaemonStopping, events.DaemonStoppingData{Reason: "rpc"})
	select {
	case ev := <-evs:
		if ev.Type != events.DaemonStopping {
			t.Fatalf("got %s", ev.Type)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("no event received")
	}
}

func TestRawProtocolErrors(t *testing.T) {
	path, _ := startSocket(t)
	conn, err := dialRaw(t.Context(), path)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	conn.SetDeadline(time.Now().Add(5 * time.Second))
	r := bufio.NewReader(conn)
	for _, tc := range []struct {
		line string
		code int
	}{
		{"not json", CodeParseError},
		{`[{"jsonrpc":"2.0","id":1,"method":"v1.methods"}]`, CodeInvalidRequest},
		{`{"jsonrpc":"1.0","id":1,"method":"v1.methods"}`, CodeInvalidRequest},
	} {
		fmt.Fprintln(conn, tc.line)
		line, err := r.ReadBytes('\n')
		if err != nil {
			t.Fatal(err)
		}
		var resp Response
		json.Unmarshal(line, &resp)
		if resp.Error == nil || resp.Error.Code != tc.code {
			t.Errorf("%q: got %s", tc.line, line)
		}
	}
	// Notifications (no id) get no response; the next request still works.
	fmt.Fprintln(conn, `{"jsonrpc":"2.0","method":"v1.methods"}`)
	fmt.Fprintln(conn, `{"jsonrpc":"2.0","id":"x","method":"v1.test.echo","params":{"text":"ok"}}`)
	line, _ := r.ReadBytes('\n')
	if !strings.Contains(string(line), `"id":"x"`) {
		t.Fatalf("expected response to id x, got %s", line)
	}
}

func TestSecondListenerRefused(t *testing.T) {
	path, _ := startSocket(t)
	if _, err := Listen(path); !errors.Is(err, ErrAlreadyRunning) {
		t.Fatalf("got %v, want ErrAlreadyRunning", err)
	}
}

func TestStaleSocketReplaced(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("named pipes vanish with their process")
	}
	path := socketPath(t)
	os.MkdirAll(filepath.Dir(path), 0o700)
	// A socket file with no listener behind it, as left by a crash.
	ln, err := net.Listen("unix", path)
	if err != nil {
		t.Fatal(err)
	}
	ln.(*net.UnixListener).SetUnlinkOnClose(false)
	ln.Close()
	ln2, err := Listen(path)
	if err != nil {
		t.Fatalf("stale socket not replaced: %v", err)
	}
	ln2.Close()
}

func TestHTTPAPI(t *testing.T) {
	srv, _ := newTestServer()
	tokenFile := filepath.Join(t.TempDir(), "api-token")
	token, err := LoadOrCreateToken(tokenFile)
	if err != nil {
		t.Fatal(err)
	}
	if again, _ := LoadOrCreateToken(tokenFile); again != token {
		t.Fatal("token not persisted")
	}

	ts := httptest.NewServer(nil)
	ts.Config.Handler = HTTPHandler(srv, token, ts.Listener.Addr().String())
	defer ts.Close()

	body := `{"jsonrpc":"2.0","id":1,"method":"v1.test.echo","params":{"text":"hi"}}`
	do := func(mutate func(*http.Request)) (int, string) {
		req, _ := http.NewRequest("POST", ts.URL+"/v1/rpc", strings.NewReader(body))
		req.Header.Set("Authorization", "Bearer "+token)
		if mutate != nil {
			mutate(req)
		}
		resp, err := ts.Client().Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		b, _ := io.ReadAll(resp.Body)
		return resp.StatusCode, string(b)
	}

	if code, b := do(nil); code != 200 || !strings.Contains(b, `"text":"hi"`) {
		t.Fatalf("authorized call: %d %s", code, b)
	}
	if code, _ := do(func(r *http.Request) { r.Header.Set("Authorization", "Bearer wrong") }); code != 401 {
		t.Fatalf("bad token: %d", code)
	}
	if code, _ := do(func(r *http.Request) { r.Header.Del("Authorization") }); code != 401 {
		t.Fatalf("no token: %d", code)
	}
	if code, _ := do(func(r *http.Request) { r.Header.Set("Origin", "https://evil.example") }); code != 403 {
		t.Fatalf("browser origin: %d", code)
	}
	if code, _ := do(func(r *http.Request) { r.Host = "evil.example:80" }); code != 403 {
		t.Fatalf("rebinding host: %d", code)
	}
	if code, b := do(func(r *http.Request) {
		r.Body = io.NopCloser(strings.NewReader(`{"jsonrpc":"2.0","id":2,"method":"v1.events.subscribe"}`))
		r.ContentLength = -1
	}); code != 200 || !strings.Contains(b, fmt.Sprint(CodeUnavailable)) {
		t.Fatalf("subscribe over HTTP should be unavailable: %d %s", code, b)
	}
}

func TestListenHTTPRefusesNonLoopback(t *testing.T) {
	if _, err := ListenHTTP("0.0.0.0:0"); err == nil {
		t.Fatal("wildcard address accepted")
	}
	ln, err := ListenHTTP("127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ln.Close()
}

func TestMuxSchema(t *testing.T) {
	srv, _ := newTestServer()
	s := srv.mux.JSONSchema()
	m := s["x-methods"].(map[string]any)
	for _, name := range []string{"v1.test.echo", "v1.methods", "v1.events.subscribe"} {
		if _, ok := m[name]; !ok {
			t.Errorf("schema missing %s", name)
		}
	}
	if _, err := json.Marshal(s); err != nil {
		t.Fatal(err)
	}
}
