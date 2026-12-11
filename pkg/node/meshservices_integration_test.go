// Copyright (C) 2026 The lapis-p2p Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

//go:build mesh && proxy

package node

import (
	"bufio"
	"context"
	"fmt"
	"io"
	"net"
	"net/netip"
	"os"
	"path/filepath"
	"strconv"
	"testing"
	"time"

	xproxy "golang.org/x/net/proxy"

	"github.com/omgitsyasir/lapis-p2p/pkg/config"
	"github.com/omgitsyasir/lapis-p2p/pkg/events"
	"github.com/omgitsyasir/lapis-p2p/pkg/identity"
	"github.com/omgitsyasir/lapis-p2p/pkg/mesh"
)

// lineServer answers every line with "svc:<line>".
func lineServer(t *testing.T) int {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { ln.Close() })
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			go func() {
				defer c.Close()
				sc := bufio.NewScanner(c)
				for sc.Scan() {
					fmt.Fprintf(c, "svc:%s\n", sc.Text())
				}
			}()
		}
	}()
	return ln.Addr().(*net.TCPAddr).Port
}

func meshProxyOn(c *config.Config) {
	c.Mesh.Enabled = true
	c.Proxy.Enabled = true
	c.Proxy.Address = "127.0.0.1:0"
}

func (d *daemon) proxyAddr(t *testing.T) string {
	t.Helper()
	var st Status
	if err := d.c.Call(t.Context(), "v1.status", nil, &st); err != nil || !st.MeshRunning || st.ProxyAddress == "" {
		t.Fatalf("status: %+v %v", st, err)
	}
	return st.ProxyAddress
}

// TestServicesOnMesh: alice's exposed services are also accepted on her
// mesh addresses. bob (allowed) reaches the TCP service through his proxy at
// alice's mesh IPv6 and IPv4 addresses and <peer>.lapis, and the UDP service
// over his own netstack. mallory (trusted, not allowed) is cut off on the
// mesh just as on service streams, and alice reports service.denied.
func TestServicesOnMesh(t *testing.T) {
	webPort := lineServer(t)
	gamePort := echoTargets(t)
	alice := startDaemonWith(t, "alice", daemonOpts{mod: func(c *config.Config) { c.Mesh.Enabled = true }})
	bob := startDaemonWith(t, "bob", daemonOpts{mod: meshProxyOn})
	mallory := startDaemonWith(t, "mallory", daemonOpts{mod: meshProxyOn})
	for _, d := range []*daemon{bob, mallory} {
		alice.addPeerNamed(t, d, d.n.Config().Device.Name)
		d.addPeerNamed(t, alice, "alice", alice.addr("quic"))
	}
	for _, s := range []ExposeParams{
		{Name: "web", Target: "127.0.0.1:" + strconv.Itoa(webPort), Allow: []identity.DeviceID{bob.id()}},
		{Name: "game", Target: "127.0.0.1:" + strconv.Itoa(gamePort), Protocols: []string{"udp"}, Allow: []identity.DeviceID{bob.id()}},
	} {
		if err := alice.c.Call(t.Context(), "v1.services.expose", s, nil); err != nil {
			t.Fatal(err)
		}
	}
	eventually(t, "services bound on alice's mesh", 5*time.Second, func() bool {
		return len(alice.n.Services().MeshPorts()) == 2
	})

	var ast Status
	alice.c.Call(t.Context(), "v1.status", nil, &ast)
	v6 := netip.MustParseAddr(ast.Mesh.IPv6)
	v4 := netip.MustParseAddr(ast.Mesh.IPv4)

	ask := func(c net.Conn, line string) (string, error) {
		defer c.Close()
		c.SetDeadline(time.Now().Add(15 * time.Second))
		fmt.Fprintf(c, "%s\n", line)
		return bufio.NewReader(c).ReadString('\n')
	}
	socks := func(d *daemon) xproxy.Dialer {
		s, err := xproxy.SOCKS5("tcp", d.proxyAddr(t), nil, xproxy.Direct)
		if err != nil {
			t.Fatal(err)
		}
		return s
	}

	bs := socks(bob)
	for _, target := range []string{
		net.JoinHostPort(v6.String(), strconv.Itoa(webPort)),
		net.JoinHostPort(v4.String(), strconv.Itoa(webPort)),
		"alice.lapis:" + strconv.Itoa(webPort),
	} {
		c, err := bs.Dial("tcp", target)
		if err != nil {
			t.Fatalf("bob → %s: %v", target, err)
		}
		if got, err := ask(c, "hi "+target); err != nil || got != "svc:hi "+target+"\n" {
			t.Fatalf("bob → %s: %q %v", target, got, err)
		}
	}

	// UDP on bob's own netstack to alice's mesh address.
	uc, err := bob.n.MeshStack().DialUDP(netip.AddrPortFrom(v6, uint16(gamePort)))
	if err != nil {
		t.Fatal(err)
	}
	defer uc.Close()
	got := ""
	buf := make([]byte, 256)
	for i := 0; i < 40 && got == ""; i++ {
		uc.Write([]byte("ping"))
		uc.SetReadDeadline(time.Now().Add(250 * time.Millisecond))
		if n, err := uc.Read(buf); err == nil {
			got = string(buf[:n])
		}
	}
	if got != "echo:ping" {
		t.Fatalf("udp over the mesh: %q", got)
	}

	// mallory: the mesh TCP connection is accepted and closed at once.
	ms := socks(mallory)
	c, err := ms.Dial("tcp", net.JoinHostPort(v6.String(), strconv.Itoa(webPort)))
	if err == nil {
		if got, err := ask(c, "let me in"); err == nil {
			t.Fatalf("mallory got %q", got)
		}
	}
	alice.waitEvent(t, events.ServiceDenied, func(e events.Event) bool {
		d := e.Data.(events.ServiceDeniedData)
		return d.Mesh && d.DeviceID == mallory.id().String() && d.Service == "web"
	})
	mu, err := mallory.n.MeshStack().DialUDP(netip.AddrPortFrom(v6, uint16(gamePort)))
	if err != nil {
		t.Fatal(err)
	}
	defer mu.Close()
	for range 5 {
		mu.Write([]byte("ping"))
		mu.SetReadDeadline(time.Now().Add(200 * time.Millisecond))
		if _, err := mu.Read(buf); err == nil {
			t.Fatal("mallory got a UDP reply")
		}
	}
	alice.waitEvent(t, events.ServiceDenied, func(e events.Event) bool {
		d := e.Data.(events.ServiceDeniedData)
		return d.Mesh && d.DeviceID == mallory.id().String() && d.Service == "game"
	})

	// Unexposing unbinds the mesh ports.
	if err := alice.c.Call(t.Context(), "v1.services.unexpose", ServiceNameParams{Name: "web"}, nil); err != nil {
		t.Fatal(err)
	}
	if p := alice.n.Services().MeshPorts(); len(p) != 1 || p[0] != "udp/"+strconv.Itoa(gamePort) {
		t.Fatalf("mesh ports after unexpose: %v", p)
	}
}

// TestMeshIPv4Collision: two devices whose first IPv4 candidates collide
// end up with distinct addresses. The one with the larger DeviceID moves,
// status reports the address in use, and IPv4 works both ways.
func TestMeshIPv4Collision(t *testing.T) {
	// A /24 (the smallest range allowed) makes a colliding identity quick to find.
	meshOn := func(c *config.Config) { c.Mesh.Enabled = true; c.Mesh.IPv4CIDR = "100.112.7.0/24" }
	pa, aid := initProfile(t, "alice", meshOn)
	cfg, _ := config.Load(pa.ConfigFile)
	cidr := netip.MustParsePrefix(cfg.Mesh.IPv4CIDR)
	want, _ := mesh.IPv4Candidate(cidr, aid, 0)

	// Find an identity for bob whose first candidate is alice's.
	pb := testPaths(t)
	var bid identity.DeviceID
	for i := 0; ; i++ {
		id, err := identity.Generate()
		if err != nil {
			t.Fatal(err)
		}
		if a, _ := mesh.IPv4Candidate(cidr, id.DeviceID(), 0); a == want {
			if err := os.MkdirAll(filepath.Dir(pb.CertFile), 0o700); err != nil {
				t.Fatal(err)
			}
			if err := id.Save(pb.CertFile, pb.KeyFile); err != nil {
				t.Fatal(err)
			}
			bid = id.DeviceID()
			break
		}
		if i > 20000 {
			t.Fatal("no colliding identity found")
		}
	}
	initTestProfile(t, pb, "bob", false, 0)
	cb, _ := config.Load(pb.ConfigFile)
	meshOn(cb)
	config.Save(pb.ConfigFile, cb)

	alice := startDaemonWith(t, "alice", daemonOpts{paths: pa})
	bob := startDaemonWith(t, "bob", daemonOpts{paths: pb})
	if bob.id() != bid {
		t.Fatal("bob did not keep the prepared identity")
	}
	alice.addPeer(t, bob)
	bob.addPeer(t, alice, alice.addr("quic"))

	larger, smaller := alice, bob
	if aid.Compare(bid) < 0 {
		larger, smaller = bob, alice
	}
	ev := larger.waitEvent(t, events.MeshIPv4Changed, nil).Data.(events.MeshIPv4ChangedData)
	if ev.Previous != want.String() || ev.Address == want.String() {
		t.Fatalf("move: %+v (collided on %s)", ev, want)
	}
	status := func(d *daemon) MeshAddress {
		var st Status
		d.c.Call(t.Context(), "v1.status", nil, &st)
		return st.Mesh
	}
	if s := status(smaller); s.IPv4 != want.String() {
		t.Fatalf("smaller DeviceID moved: %+v", s)
	}
	if s := status(larger); s.IPv4 != ev.Address || s.IPv4Candidate != want.String() {
		t.Fatalf("larger status: %+v", s)
	}

	// IPv4 across the mesh in both directions, to the negotiated addresses.
	for _, pair := range [][2]*daemon{{smaller, larger}, {larger, smaller}} {
		srv, cli := pair[0], pair[1]
		addr := netip.MustParseAddr(status(srv).IPv4)
		eventually(t, "both routers know the new address", 10*time.Second, func() bool {
			id, ok := cli.n.network().router.PeerFor(addr)
			return ok && id == srv.id()
		})
		ln, err := srv.n.MeshStack().ListenTCP(7100)
		if err != nil {
			t.Fatal(err)
		}
		go func() {
			c, err := ln.Accept()
			if err == nil {
				io.Copy(c, c)
				c.Close()
			}
		}()
		ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
		c, err := cli.n.MeshStack().DialTCP(ctx, netip.AddrPortFrom(addr, 7100))
		cancel()
		if err != nil {
			t.Fatalf("dial %s: %v", addr, err)
		}
		c.SetDeadline(time.Now().Add(10 * time.Second))
		c.Write([]byte("v4"))
		b := make([]byte, 2)
		if _, err := io.ReadFull(c, b); err != nil || string(b) != "v4" {
			t.Fatalf("echo via %s: %q %v", addr, b, err)
		}
		c.Close()
		ln.Close()
	}
}
