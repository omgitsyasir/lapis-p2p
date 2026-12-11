// Copyright (C) 2026 The lapis-p2p Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

// Package discotest is an in-process stand-in for stdiscosrv following its
// API: POST / announces (the device is identified by its TLS client
// certificate; unspecified hosts are replaced by the request's source IP and
// loopback addresses dropped), GET /?device=<id> looks up, 404 + Retry-After
// for unknown devices, Reannounce-After on success.
package discotest

import (
	"crypto/tls"
	"encoding/json"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/omgitsyasir/lapis-p2p/pkg/identity"
)

// Server is a mock global discovery server.
type Server struct {
	ID  identity.DeviceID
	srv *httptest.Server

	// KeepLoopback keeps loopback announcements (stdiscosrv drops them),
	// so in-process tests on 127.0.0.1 can find each other.
	KeepLoopback bool
	// AnnounceStatus, if set, is returned for announcements with
	// Retry-After: RetryAfter (to test backoff).
	AnnounceStatus atomic.Int32
	RetryAfter     int

	Announces atomic.Int64
	Lookups   atomic.Int64

	mu  sync.Mutex
	db  map[identity.DeviceID][]string
	ips map[identity.DeviceID]string
}

// New starts a server closed with the test.
func New(t testing.TB) *Server {
	t.Helper()
	id, err := identity.Generate()
	if err != nil {
		t.Fatal(err)
	}
	s := &Server{ID: id.DeviceID(), db: map[identity.DeviceID][]string{}, ips: map[identity.DeviceID]string{}, RetryAfter: 60}
	s.srv = httptest.NewUnstartedServer(http.HandlerFunc(s.handle))
	s.srv.TLS = &tls.Config{
		Certificates: []tls.Certificate{id.TLSCertificate()},
		ClientAuth:   tls.RequestClientCert,
	}
	s.srv.StartTLS()
	t.Cleanup(s.srv.Close)
	return s
}

// URL returns the server URL with its id pinned.
func (s *Server) URL() string { return s.srv.URL + "/?id=" + s.ID.String() }

// Addresses returns what is stored for id.
func (s *Server) Addresses(id identity.DeviceID) []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.db[id]
}

// Set stores addresses for id directly.
func (s *Server) Set(id identity.DeviceID, addrs []string) {
	s.mu.Lock()
	s.db[id] = addrs
	s.mu.Unlock()
}

func (s *Server) handle(w http.ResponseWriter, r *http.Request) {
	switch r.Method {
	case http.MethodPost:
		s.Announces.Add(1)
		if code := s.AnnounceStatus.Load(); code != 0 {
			w.Header().Set("Retry-After", itoa(s.RetryAfter))
			w.WriteHeader(int(code))
			return
		}
		if r.TLS == nil || len(r.TLS.PeerCertificates) == 0 {
			http.Error(w, "no certificate", http.StatusForbidden)
			return
		}
		id := identity.NewDeviceID(r.TLS.PeerCertificates[0].Raw)
		var ann struct {
			Addresses []string `json:"addresses"`
		}
		if err := json.NewDecoder(r.Body).Decode(&ann); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		host, _, _ := net.SplitHostPort(r.RemoteAddr)
		s.mu.Lock()
		s.db[id] = s.fixup(host, ann.Addresses)
		s.mu.Unlock()
		w.Header().Set("Reannounce-After", "1800")
		w.WriteHeader(http.StatusNoContent)
	case http.MethodGet:
		s.Lookups.Add(1)
		id, err := identity.ParseDeviceID(r.URL.Query().Get("device"))
		if err != nil {
			http.Error(w, "bad device", http.StatusBadRequest)
			return
		}
		s.mu.Lock()
		addrs, ok := s.db[id]
		s.mu.Unlock()
		if !ok {
			w.Header().Set("Retry-After", itoa(s.RetryAfter))
			http.Error(w, "not found", http.StatusNotFound)
			return
		}
		json.NewEncoder(w).Encode(map[string]any{"seen": time.Now().UTC(), "addresses": addrs})
	default:
		http.Error(w, "method", http.StatusMethodNotAllowed)
	}
}

func (s *Server) fixup(remote string, addrs []string) []string {
	rip := net.ParseIP(remote)
	var out []string
	for _, a := range addrs {
		u, err := url.Parse(a)
		if err != nil {
			continue
		}
		host, port, err := net.SplitHostPort(u.Host)
		if err != nil {
			continue
		}
		ip := net.ParseIP(host)
		if (ip.IsLoopback() && !s.KeepLoopback) || ip.IsMulticast() {
			continue
		}
		if host == "" || ip.IsUnspecified() {
			if rip == nil || (rip.IsLoopback() && !s.KeepLoopback) {
				continue
			}
			host = rip.String()
		}
		u.Host = net.JoinHostPort(host, port)
		out = append(out, u.String())
	}
	return out
}

func itoa(i int) string {
	b, _ := json.Marshal(i)
	return string(b)
}
