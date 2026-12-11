// Copyright (C) 2026 The lapis-p2p Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

//go:build mesh && proxy

package node

import (
	"bufio"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"strconv"
	"strings"
	"testing"
	"time"

	xproxy "golang.org/x/net/proxy"

	"github.com/omgitsyasir/lapis-p2p/pkg/config"
	"github.com/omgitsyasir/lapis-p2p/pkg/mesh"
)

// TestProxyIntoMesh: bob's SOCKS5/HTTP proxy reaches an HTTP server that
// listens on alice's gVisor netstack, by name, mesh IPv6 and mesh IPv4,
// and reaches alice's exposed services by <service>.<peer>.lapis. Anything
// outside the mesh is refused.
func TestProxyIntoMesh(t *testing.T) {
	meshOn := func(proxy bool) func(*config.Config) {
		return func(c *config.Config) {
			c.Mesh.Enabled = true
			c.Proxy.Enabled = proxy
			c.Proxy.Address = "127.0.0.1:0"
		}
	}
	alice := startDaemonWith(t, "alice", daemonOpts{mod: meshOn(false)})
	bob := startDaemonWith(t, "bob", daemonOpts{mod: meshOn(true)})
	alice.addPeerNamed(t, bob, "bob")
	bob.addPeerNamed(t, alice, "Alice's Deck", alice.addr("quic"))

	var st Status
	if err := bob.c.Call(t.Context(), "v1.status", nil, &st); err != nil || !st.MeshRunning || st.ProxyAddress == "" {
		t.Fatalf("status: %+v %v", st, err)
	}

	// An HTTP server on alice's netstack only (not reachable from the OS).
	ln, err := alice.n.MeshStack().ListenTCP(8080)
	if err != nil {
		t.Fatal(err)
	}
	srv := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprintf(w, "mesh hello %s", r.URL.Path)
	})}
	go srv.Serve(ln)
	defer srv.Close()

	// An exposed (OS-level) service on alice.
	port := echoTargets(t)
	if err := alice.c.Call(t.Context(), "v1.services.expose", ExposeParams{Name: "echo", Target: "127.0.0.1:" + strconv.Itoa(port), AllowAllTrusted: true}, nil); err != nil {
		t.Fatal(err)
	}

	cfg := alice.n.Config()
	prefix := netip.MustParsePrefix(cfg.Mesh.IPv6Prefix)
	cidr := netip.MustParsePrefix(cfg.Mesh.IPv4CIDR)
	addrs := mesh.Addresses(prefix, cidr, alice.id())
	v6, v4 := addrs[0], addrs[1]

	socks, err := xproxy.SOCKS5("tcp", st.ProxyAddress, nil, xproxy.Direct)
	if err != nil {
		t.Fatal(err)
	}
	get := func(c net.Conn, host, path string) string {
		t.Helper()
		defer c.Close()
		c.SetDeadline(time.Now().Add(20 * time.Second))
		fmt.Fprintf(c, "GET %s HTTP/1.0\r\nHost: %s\r\n\r\n", path, host)
		resp, err := http.ReadResponse(bufio.NewReader(c), nil)
		if err != nil {
			t.Fatalf("%s: %v", host, err)
		}
		b, _ := io.ReadAll(resp.Body)
		return string(b)
	}

	// SOCKS5 by name (the peer is not connected yet: on-demand), IPv6, IPv4.
	for _, target := range []string{"alices-deck.lapis:8080", alice.id().Short().String() + ".lapis:8080", net.JoinHostPort(v6.String(), "8080"), net.JoinHostPort(v4.String(), "8080")} {
		c, err := socks.Dial("tcp", target)
		if err != nil {
			t.Fatalf("socks5 %s: %v", target, err)
		}
		if body := get(c, target, "/socks"); body != "mesh hello /socks" {
			t.Fatalf("socks5 %s: %q", target, body)
		}
	}

	// HTTP CONNECT.
	c, err := net.Dial("tcp", st.ProxyAddress)
	if err != nil {
		t.Fatal(err)
	}
	fmt.Fprintf(c, "CONNECT alices-deck.lapis:8080 HTTP/1.1\r\nHost: alices-deck.lapis:8080\r\n\r\n")
	br := bufio.NewReader(c)
	resp, err := http.ReadResponse(br, &http.Request{Method: http.MethodConnect})
	if err != nil || resp.StatusCode != 200 {
		t.Fatalf("CONNECT: %v %v", resp, err)
	}
	fmt.Fprintf(c, "GET /connect HTTP/1.0\r\nHost: x\r\n\r\n")
	resp, err = http.ReadResponse(br, nil)
	if err != nil {
		t.Fatal(err)
	}
	b, _ := io.ReadAll(resp.Body)
	c.Close()
	if string(b) != "mesh hello /connect" {
		t.Fatalf("CONNECT body %q", b)
	}

	// Plain HTTP proxying (absolute-form), to the mesh and to a service.
	pu, _ := url.Parse("http://" + st.ProxyAddress)
	hc := http.Client{Transport: &http.Transport{Proxy: http.ProxyURL(pu)}, Timeout: 20 * time.Second}
	for target, want := range map[string]string{
		"http://alices-deck.lapis:8080/plain":                       "mesh hello /plain",
		"http://echo.alices-deck.lapis:" + strconv.Itoa(port) + "/": "",
	} {
		resp, err := hc.Get(target)
		if err != nil {
			t.Fatalf("GET %s: %v", target, err)
		}
		b, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		if resp.StatusCode != 200 || string(b) != want {
			t.Fatalf("GET %s: %d %q", target, resp.StatusCode, b)
		}
	}

	// Not an open proxy: non-mesh destinations are refused.
	if _, err := socks.Dial("tcp", "example.com:80"); err == nil || !strings.Contains(err.Error(), "not allowed") {
		t.Fatalf("socks5 to the internet: %v", err)
	}
	if _, err := socks.Dial("tcp", "127.0.0.1:"+strconv.Itoa(port)); err == nil {
		t.Fatal("socks5 to a local port was allowed")
	}
	c, err = net.Dial("tcp", st.ProxyAddress)
	if err != nil {
		t.Fatal(err)
	}
	fmt.Fprintf(c, "CONNECT 1.1.1.1:443 HTTP/1.1\r\nHost: 1.1.1.1:443\r\n\r\n")
	resp, err = http.ReadResponse(bufio.NewReader(c), &http.Request{Method: http.MethodConnect})
	c.Close()
	if err != nil || resp.StatusCode != http.StatusForbidden {
		t.Fatalf("CONNECT to the internet: %v %v", resp, err)
	}
	if resp, err := hc.Get("http://unknown-peer.lapis/"); err == nil && resp.StatusCode == 200 {
		t.Fatal("unknown peer answered")
	}
}
