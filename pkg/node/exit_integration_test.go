// Copyright (C) 2026 The lapis-p2p Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

//go:build proxy

package node

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"net/url"
	"strings"
	"sync"
	"testing"
	"time"

	xproxy "golang.org/x/net/proxy"

	"github.com/omgitsyasir/lapis-p2p/pkg/config"
	"github.com/omgitsyasir/lapis-p2p/pkg/events"
)

// TestExitNode: the client's proxy sends destinations outside the mesh to
// the exit peer, which resolves the name itself (the client cannot), and
// refuses loopback and private destinations unless the client has allowLAN.
func TestExitNode(t *testing.T) {
	const name = "only-the-exit-knows.test"
	var mu sync.Mutex
	var resolved []string
	resolver := func(_ context.Context, host string) ([]netip.Addr, error) {
		mu.Lock()
		resolved = append(resolved, host)
		mu.Unlock()
		switch host {
		case name:
			return []netip.Addr{netip.MustParseAddr("127.0.0.1")}, nil
		case "intranet.test":
			return []netip.Addr{netip.MustParseAddr("10.1.2.3"), netip.MustParseAddr("192.168.7.7")}, nil
		}
		return nil, errors.New("no such host")
	}
	exit := startDaemonWith(t, "exit", daemonOpts{resolver: resolver, mod: func(c *config.Config) { c.ExitNode.Enabled = true }})
	client := startDaemonWith(t, "client", daemonOpts{mod: func(c *config.Config) {
		c.Proxy.Enabled = true
		c.Proxy.Address = "127.0.0.1:0"
	}})
	exit.addPeerNamed(t, client, "client")
	client.addPeerNamed(t, exit, "exit", exit.addr("quic"))
	connected(t, exit, client)

	// Plain HTTP and HTTPS servers on the exit host's loopback.
	web := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { fmt.Fprintf(w, "plain %s", r.Host) }))
	defer web.Close()
	tlsWeb := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { fmt.Fprint(w, "secret") }))
	defer tlsWeb.Close()
	_, webPort, _ := net.SplitHostPort(web.Listener.Addr().String())
	_, tlsPort, _ := net.SplitHostPort(tlsWeb.Listener.Addr().String())

	var st Status
	if err := client.c.Call(t.Context(), "v1.status", nil, &st); err != nil || st.ProxyAddress == "" {
		t.Fatalf("status: %+v %v", st, err)
	}
	proxyURL, _ := url.Parse("http://" + st.ProxyAddress)
	httpc := &http.Client{Timeout: 20 * time.Second, Transport: &http.Transport{
		Proxy:           http.ProxyURL(proxyURL),
		TLSClientConfig: &tls.Config{InsecureSkipVerify: true}, // httptest certificate; the name is ours
	}}
	get := func(u string) (int, string) {
		t.Helper()
		resp, err := httpc.Get(u)
		if err != nil {
			return 0, err.Error()
		}
		defer resp.Body.Close()
		b, _ := io.ReadAll(resp.Body)
		return resp.StatusCode, string(b)
	}
	socks, _ := xproxy.SOCKS5("tcp", st.ProxyAddress, nil, xproxy.Direct)
	plainURL := "http://" + name + ":" + webPort + "/"

	// No exit selected: refused, as before.
	if code, _ := get(plainURL); code != http.StatusForbidden {
		t.Fatalf("without exit: %d", code)
	}

	// Exit selected, but the client is restricted on the exit (no canExit).
	var es ExitStatus
	if err := client.c.Call(t.Context(), "v1.exit.use", ExitUseParams{Peer: "exit"}, &es); err != nil || es.Peer != exit.id().String() || es.Offered {
		t.Fatalf("exit use: %+v %v", es, err)
	}
	if code, _ := get(plainURL); code != http.StatusForbidden {
		t.Fatalf("restricted client through exit: %d", code)
	}
	exit.waitEvent(t, events.HostDenied, func(ev events.Event) bool { return ev.Data.(events.HostDeniedData).Module == "exit" })

	// Full: canExit, but allowLAN is off: loopback and RFC 1918 are refused,
	// whether named (resolved remotely) or literal.
	exit.setRole(t, client, config.RoleFull)
	eventually(t, "exit offered", 10*time.Second, func() bool {
		client.c.Call(t.Context(), "v1.exit.status", nil, &es)
		return es.Offered && len(es.Available) == 1
	})
	for _, u := range []string{plainURL, "http://127.0.0.1:" + webPort + "/", "http://intranet.test/", "http://10.0.0.1/", "http://172.16.5.4/", "http://192.168.1.1/", "http://[::1]:" + webPort + "/"} {
		if code, body := get(u); code != http.StatusForbidden {
			t.Errorf("allowLAN=false %s: %d %s", u, code, body)
		}
	}
	if _, err := socks.Dial("tcp", net.JoinHostPort(name, webPort)); err == nil {
		t.Error("SOCKS5 to loopback through exit without allowLAN")
	}
	exit.waitEvent(t, events.HostDenied, func(ev events.Event) bool {
		d := ev.Data.(events.HostDeniedData)
		return d.Module == "exit" && strings.HasPrefix(d.Target, name)
	})

	// allowLAN: HTTP (absolute form), HTTPS (CONNECT) and SOCKS5 with a
	// domain name all work, and the name was resolved on the exit node.
	if err := exit.c.Call(t.Context(), "v1.peer.set", PeerSetParams{Peer: "client", Overrides: map[string]*bool{"allowLAN": new(true)}}, nil); err != nil {
		t.Fatal(err)
	}
	if code, body := get(plainURL); code != http.StatusOK || body != "plain "+name+":"+webPort {
		t.Fatalf("http via exit: %d %q", code, body)
	}
	if code, body := get("https://" + name + ":" + tlsPort + "/"); code != http.StatusOK || body != "secret" {
		t.Fatalf("https via exit: %d %q", code, body)
	}
	c, err := socks.Dial("tcp", net.JoinHostPort(name, webPort))
	if err != nil {
		t.Fatalf("socks5 via exit: %v", err)
	}
	fmt.Fprintf(c, "GET / HTTP/1.0\r\nHost: x\r\n\r\n")
	b, _ := io.ReadAll(c)
	c.Close()
	if !strings.Contains(string(b), "plain x") {
		t.Fatalf("socks5 response: %q", b)
	}
	mu.Lock()
	n := 0
	for _, h := range resolved {
		if h == name {
			n++
		}
	}
	mu.Unlock()
	if n == 0 {
		t.Fatal("the exit node never resolved the name")
	}
	if _, err := net.DefaultResolver.LookupHost(t.Context(), name); err == nil {
		t.Log("the test name resolves locally too; remote resolution is shown by the exit's resolver only")
	}

	// .lapis names never go to the exit.
	if code, _ := get("http://nobody.lapis/"); code == http.StatusOK {
		t.Fatal(".lapis name left the mesh")
	}
	// Turning the exit off refuses again.
	es = ExitStatus{}
	client.c.Call(t.Context(), "v1.exit.use", ExitUseParams{Peer: "off"}, &es)
	if code, _ := get(plainURL); code != http.StatusForbidden || es.Peer != "" {
		t.Fatalf("after exit off: %d %+v", code, es)
	}
}
