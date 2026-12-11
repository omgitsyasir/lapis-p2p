// Copyright (C) 2026 The lapis-p2p Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package discovery

import (
	"context"
	"net/http"
	"net/netip"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/omgitsyasir/lapis-p2p/pkg/discovery/discotest"
	"github.com/omgitsyasir/lapis-p2p/pkg/events"
	"github.com/omgitsyasir/lapis-p2p/pkg/identity"
)

func runGlobal(t *testing.T, opts GlobalOptions) (*Global, identity.DeviceID) {
	t.Helper()
	id, err := identity.Generate()
	if err != nil {
		t.Fatal(err)
	}
	opts.Cert = id.TLSCertificate()
	opts.pollInterval = 50 * time.Millisecond
	g, err := NewGlobal(opts)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { g.Run(ctx); close(done) }()
	t.Cleanup(func() { cancel(); <-done })
	return g, id.DeviceID()
}

func eventuallyTrue(t *testing.T, what string, f func() bool) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for !f() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out: %s", what)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func TestGlobalAnnounceAndLookup(t *testing.T) {
	srv := discotest.New(t)
	srv.KeepLoopback = true
	_, aID := runGlobal(t, GlobalOptions{
		Servers: []string{srv.URL()}, AllowLoopback: true,
		Addresses: func() []string {
			return []string{"quic://127.0.0.1:1111", "tcp://0.0.0.0:2222", "relay://198.51.100.1:22067/?id=X", "quic://192.168.1.5:1111"}
		},
	})
	eventuallyTrue(t, "a announced", func() bool { return len(srv.Addresses(aID)) > 0 })
	stored := srv.Addresses(aID)
	if slices.Contains(stored, "quic://192.168.1.5:1111") {
		t.Fatalf("private LAN address announced globally: %v", stored)
	}
	if !slices.Contains(stored, "tcp://127.0.0.1:2222") {
		t.Fatalf("unspecified host not substituted by the server: %v", stored)
	}

	bus := events.NewBus()
	sub := bus.Subscribe(8, string(events.PeerDiscovered))
	found := make(chan []string, 1)
	b, _ := runGlobal(t, GlobalOptions{
		Servers: []string{srv.URL()}, AllowLoopback: true, Bus: bus,
		OnDiscovered: func(id identity.DeviceID, addrs []string) {
			if id == aID {
				found <- addrs
			}
		},
	})
	if got := b.Lookup(aID); got != nil {
		t.Fatalf("first lookup must not block or answer: %v", got)
	}
	var addrs []string
	select {
	case addrs = <-found:
	case <-time.After(10 * time.Second):
		t.Fatal("no OnDiscovered")
	}
	if !slices.Contains(addrs, "quic://127.0.0.1:1111") || !slices.Contains(addrs, "relay://198.51.100.1:22067/?id=X") {
		t.Fatalf("looked up %v", addrs)
	}
	if ev := <-sub.C(); ev.Data.(events.PeerDiscoveredData).Source != "global" {
		t.Fatalf("event %+v", ev)
	}
	if !slices.Equal(b.Lookup(aID), addrs) {
		t.Fatal("result not cached")
	}
	n := srv.Lookups.Load()
	for range 10 {
		b.Lookup(aID)
	}
	if srv.Lookups.Load() != n {
		t.Fatal("fresh cache entry triggered more lookups")
	}
	if st := b.Status(); len(st) != 1 || st[0].Error != "" {
		t.Fatalf("status %+v", st)
	}
}

func TestGlobalServerIDPinnedBeforeSending(t *testing.T) {
	srv := discotest.New(t)
	other, _ := identity.Generate()
	wrong := strings.Replace(srv.URL(), srv.ID.String(), other.DeviceID().String(), 1)
	g, _ := runGlobal(t, GlobalOptions{Servers: []string{wrong}, Addresses: func() []string { return []string{"quic://0.0.0.0:1"} }})
	eventuallyTrue(t, "announce error recorded", func() bool { return strings.Contains(g.Status()[0].Error, "id mismatch") })
	if n := srv.Announces.Load(); n != 0 {
		t.Fatalf("an impostor server received %d announcements", n)
	}
}

func TestGlobalRetryAfter(t *testing.T) {
	srv := discotest.New(t)
	srv.RetryAfter = 3600
	missing, _ := identity.Generate()
	g, _ := runGlobal(t, GlobalOptions{Servers: []string{srv.URL() + "&noannounce"}})
	g.Lookup(missing.DeviceID())
	eventuallyTrue(t, "lookup done", func() bool { return srv.Lookups.Load() == 1 })
	time.Sleep(100 * time.Millisecond)
	for range 20 {
		g.Lookup(missing.DeviceID())
	}
	time.Sleep(100 * time.Millisecond)
	if n := srv.Lookups.Load(); n != 1 {
		t.Fatalf("404 Retry-After ignored: %d lookups", n)
	}

	// Announcements honour Retry-After on errors too.
	srv2 := discotest.New(t)
	srv2.RetryAfter = 3600
	srv2.AnnounceStatus.Store(http.StatusTooManyRequests)
	runGlobal(t, GlobalOptions{Servers: []string{srv2.URL()}, Addresses: func() []string { return []string{"quic://0.0.0.0:1"} }})
	eventuallyTrue(t, "first announce", func() bool { return srv2.Announces.Load() == 1 })
	time.Sleep(500 * time.Millisecond) // ten poll intervals
	if n := srv2.Announces.Load(); n != 1 {
		t.Fatalf("announced %d times despite Retry-After", n)
	}
}

func TestAnnounceable(t *testing.T) {
	tunnel := netip.MustParseAddr("203.0.113.50")
	for addr, want := range map[string]bool{
		"quic://0.0.0.0:1":             true,
		"tcp://[::]:1":                 true,
		"quic://198.51.100.7:1":        true,
		"quic://[2001:db8::7]:1":       true,
		"relay://relay.example:22067/": true,
		"quic://127.0.0.1:1":           false,
		"quic://[::1]:1":               false,
		"quic://192.168.0.10:1":        false,
		"quic://10.1.2.3:1":            false,
		"quic://169.254.1.1:1":         false,
		"quic://[fe80::1]:1":           false,
		"quic://100.120.177.110:1":     false, // CGNAT / Tailscale IPv4
		"quic://[fd7a:115c:a1e0::1]:1": false, // Tailscale ULA
		"quic://[fd9d:fdd:6c0::1]:1":   false, // our own mesh ULA
		"quic://203.0.113.50:1":        false, // on a tunnel interface
		"quic://example.com:1":         false,
		"quic://198.51.100.7:0":        false,
	} {
		if got := announceable(addr, []netip.Addr{tunnel}); got != want {
			t.Errorf("%s: got %v, want %v", addr, got, want)
		}
	}
}

func TestGlobalWithoutServers(t *testing.T) {
	g, _ := runGlobal(t, GlobalOptions{})
	id, _ := identity.Generate()
	if g.Lookup(id.DeviceID()) != nil || len(g.Status()) != 0 {
		t.Fatal("global discovery without servers should be inert")
	}
	if _, err := NewGlobal(GlobalOptions{Servers: []string{"http://plain.example/"}}); err == nil {
		t.Fatal("plain http accepted")
	}
}
