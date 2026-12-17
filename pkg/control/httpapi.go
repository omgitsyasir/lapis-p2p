// Copyright (C) 2026 The lapis-p2p Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package control

import (
	"context"
	"crypto/rand"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/omgitsyasir/lapis-p2p/pkg/events"
)

// The loopback HTTP API exposes the same methods as the socket:
//
//	POST /v1/rpc      one JSON-RPC request in the body, one response back
//	GET  /v1/events   NDJSON event stream; ?types=a,b.* and ?topics=t,p.* filter
//
// Every request must carry "Authorization: Bearer <token>" (the profile's
// api-token file). Requests with an Origin header are refused, and the Host
// header must name the loopback address actually bound, which together defeat
// cross-site requests and DNS rebinding from browsers.

// LoadOrCreateToken returns the token stored at path, creating a random one
// (mode 0600) if the file does not exist.
func LoadOrCreateToken(path string) (string, error) {
	b, err := os.ReadFile(path)
	if err == nil {
		tok := strings.TrimSpace(string(b))
		if len(tok) < 32 {
			return "", fmt.Errorf("control: token in %s is too short", path)
		}
		return tok, nil
	}
	if !errors.Is(err, fs.ErrNotExist) {
		return "", err
	}
	tok := rand.Text() + rand.Text() // 2×26 base32 chars ≈ 260 bits
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		return "", err
	}
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return "", err
	}
	if _, err := f.WriteString(tok + "\n"); err != nil {
		f.Close()
		return "", err
	}
	return tok, f.Close()
}

// HTTPHandler returns the HTTP API for s. boundAddr is the listener's actual
// address (host:port), used to validate the Host header.
func HTTPHandler(s *Server, token string, boundAddr string) http.Handler {
	_, port, _ := net.SplitHostPort(boundAddr)
	allowedHosts := map[string]bool{
		boundAddr:                           true,
		net.JoinHostPort("localhost", port): true,
		net.JoinHostPort("127.0.0.1", port): true,
		net.JoinHostPort("::1", port):       true,
	}
	mux := http.NewServeMux()
	mux.HandleFunc("POST /v1/rpc", func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(io.LimitReader(r.Body, MaxMessageSize+1))
		if err != nil || len(body) > MaxMessageSize {
			http.Error(w, "request too large", http.StatusRequestEntityTooLarge)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		req, rerr := parseRequest(body)
		if rerr != nil {
			json.NewEncoder(w).Encode(Response{JSONRPC: JSONRPCVersion, ID: json.RawMessage("null"), Error: rerr})
			return
		}
		resp := s.Handle(r.Context(), req)
		if resp == nil {
			w.WriteHeader(http.StatusNoContent)
			return
		}
		json.NewEncoder(w).Encode(resp)
	})
	mux.HandleFunc("GET /v1/events", func(w http.ResponseWriter, r *http.Request) {
		if s.bus == nil {
			http.Error(w, "events unavailable", http.StatusServiceUnavailable)
			return
		}
		var filters []string
		if t := r.URL.Query().Get("types"); t != "" {
			filters = strings.Split(t, ",")
		}
		var topics []string
		if t := r.URL.Query().Get("topics"); t != "" {
			topics = strings.Split(t, ",")
		}
		if err := ValidateTopics(topics); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		sub := s.bus.SubscribeWith(events.SubscribeOptions{Buffer: defaultSubscriptionBuffer, Types: filters, Topics: topics})
		defer sub.Close()
		w.Header().Set("Content-Type", "application/x-ndjson")
		w.Header().Set("Cache-Control", "no-store")
		w.WriteHeader(http.StatusOK)
		rc := http.NewResponseController(w)
		rc.Flush()
		enc := json.NewEncoder(w)
		for {
			select {
			case ev, ok := <-sub.C():
				if !ok {
					return
				}
				if enc.Encode(ev) != nil || rc.Flush() != nil {
					return
				}
			case <-r.Context().Done():
				return
			}
		}
	})

	want := []byte("Bearer " + token)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("X-Content-Type-Options", "nosniff")
		switch {
		case r.Header.Get("Origin") != "":
			http.Error(w, "browser requests are not allowed", http.StatusForbidden)
		case !allowedHosts[r.Host]:
			http.Error(w, "invalid Host header", http.StatusForbidden)
		case subtle.ConstantTimeCompare([]byte(r.Header.Get("Authorization")), want) != 1:
			w.Header().Set("WWW-Authenticate", `Bearer realm="lapis-p2p"`)
			http.Error(w, "unauthorized", http.StatusUnauthorized)
		default:
			mux.ServeHTTP(w, r)
		}
	})
}

// ListenHTTP binds the loopback HTTP API listener. It refuses non-loopback
// addresses.
func ListenHTTP(addr string) (net.Listener, error) {
	host, _, err := net.SplitHostPort(addr)
	if err != nil {
		return nil, err
	}
	if host != "localhost" {
		ip := net.ParseIP(host)
		if ip == nil || !ip.IsLoopback() {
			return nil, fmt.Errorf("control: HTTP API must bind a loopback address, got %q", host)
		}
	}
	return net.Listen("tcp", addr)
}

// ServeHTTP serves the HTTP API on ln until ctx is done.
func ServeHTTP(ctx context.Context, ln net.Listener, s *Server, token string) error {
	srv := &http.Server{
		Handler:           HTTPHandler(s, token, ln.Addr().String()),
		ReadHeaderTimeout: 10 * time.Second,
		BaseContext:       func(net.Listener) context.Context { return ctx },
	}
	go func() {
		<-ctx.Done()
		sctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		srv.Shutdown(sctx)
		srv.Close()
	}()
	err := srv.Serve(ln)
	if errors.Is(err, http.ErrServerClosed) {
		return nil
	}
	return err
}
