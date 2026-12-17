// Copyright (C) 2026 The lapis-p2p Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package node

import (
	"bytes"
	"crypto/rand"
	"errors"
	"fmt"
	"io"
	mrand "math/rand/v2"
	"net"
	"net/http"
	"slices"
	"strconv"
	"testing"
	"time"

	"golang.org/x/net/ipv4"

	"github.com/omgitsyasir/lapis-p2p/pkg/config"
	"github.com/omgitsyasir/lapis-p2p/pkg/control"
	"github.com/omgitsyasir/lapis-p2p/pkg/events"
	"github.com/omgitsyasir/lapis-p2p/pkg/identity"
	"github.com/omgitsyasir/lapis-p2p/pkg/peers"
	"github.com/omgitsyasir/lapis-p2p/pkg/services"
)

// echoTargets starts an HTTP echo server (TCP) and a UDP echo server on the
// same loopback port and returns that port. It picks random ports like
// reserveUDPPorts: an OS-assigned TCP port is not good enough, because Windows
// hands them out in sequence and a whole run of them can be reserved for UDP.
func echoTargets(t *testing.T) int {
	t.Helper()
	for range 200 {
		if port, ok := echoAt(t, 20000+mrand.IntN(12000)); ok {
			return port
		}
	}
	t.Fatal("no port free for both tcp and udp")
	return 0
}

// echoAt starts the echo servers on port and reports success.
func echoAt(t *testing.T, port int) (int, bool) {
	t.Helper()
	{
		ln, err := net.Listen("tcp", "127.0.0.1:"+strconv.Itoa(port))
		if err != nil {
			return 0, false
		}
		port := ln.Addr().(*net.TCPAddr).Port
		pc, err := net.ListenPacket("udp", "127.0.0.1:"+strconv.Itoa(port))
		if err != nil {
			ln.Close()
			return 0, false
		}
		srv := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			io.Copy(w, r.Body) // streams: the response starts before the body ends
		})}
		go srv.Serve(ln)
		go func() {
			buf := make([]byte, 65535)
			for {
				n, from, err := pc.ReadFrom(buf)
				if err != nil {
					return
				}
				pc.WriteTo(append([]byte("echo:"), buf[:n]...), from)
			}
		}()
		t.Cleanup(func() { srv.Close(); pc.Close() })
		return port, true
	}
}

func (d *daemon) addPeerNamed(t *testing.T, other *daemon, name string, addrs ...string) {
	t.Helper()
	if err := d.c.Call(t.Context(), "v1.peers.add", PeerAddParams{DeviceID: other.id(), Name: name, Addresses: addrs}, nil); err != nil {
		t.Fatal(err)
	}
}

func (d *daemon) connect(t *testing.T, p ConnectParams) services.ForwardStatus {
	t.Helper()
	var st services.ForwardStatus
	if err := d.c.Call(t.Context(), "v1.services.connect", p, &st); err != nil {
		t.Fatalf("v1.services.connect %+v: %v", p, err)
	}
	return st
}

func udpRoundTrip(t *testing.T, addr string, msg string) (string, error) {
	t.Helper()
	c, err := net.Dial("udp", addr)
	if err != nil {
		return "", err
	}
	defer c.Close()
	buf := make([]byte, 2048)
	for range 20 { // datagrams sent while the session connects may be dropped
		c.Write([]byte(msg))
		c.SetReadDeadline(time.Now().Add(500 * time.Millisecond))
		if n, err := c.Read(buf); err == nil {
			return string(buf[:n]), nil
		}
	}
	return "", errors.New("no UDP reply")
}

// TestExposeConnect: alice exposes an HTTP+UDP echo to bob only; bob
// forwards loopback ports to it; mallory (trusted by alice, not allowed)
// is refused; unexpose cuts bob off.
func TestExposeConnect(t *testing.T) {
	port := echoTargets(t)
	alice := startDaemon(t, "alice", false, 0)
	bob := startDaemon(t, "bob", false, 0)
	mallory := startDaemon(t, "mallory", false, 0)
	for _, d := range []*daemon{bob, mallory} {
		alice.addPeer(t, d)
		d.addPeerNamed(t, alice, "alice", alice.addr("quic"))
	}
	if err := alice.c.Call(t.Context(), "v1.services.expose", ExposeParams{
		Name: "echo", Target: "127.0.0.1:" + strconv.Itoa(port), Protocols: []string{"tcp", "udp"}, Allow: []identity.DeviceID{bob.id()},
	}, nil); err != nil {
		t.Fatal(err)
	}

	// Manifests: bob sees echo, mallory sees nothing.
	eventually(t, "bob received alice's manifest", 15*time.Second, func() bool {
		var l ServicesList
		bob.c.Call(t.Context(), "v1.services.list", nil, &l)
		return len(l.Available) == 1 && len(l.Available[0].Services) == 1 && l.Available[0].Services[0].Name == "echo"
	})
	eventually(t, "mallory connected", 15*time.Second, func() bool { return mallory.peer(t, alice).ConnectedAt != nil })
	if s, ok := mallory.n.Services().Remote(alice.id()); ok && len(s) != 0 {
		t.Fatalf("mallory was offered %+v", s)
	}

	// Default listen = the service's own port on 127.0.0.1 (taken here by
	// the echo itself), so ask for an ephemeral one.
	fw := bob.connect(t, ConnectParams{Peer: "alice", Service: "echo", Listen: "127.0.0.1:0"})
	if !slices.Equal(fw.Protocols, []string{"tcp", "udp"}) {
		t.Fatalf("protocols from manifest: %+v", fw)
	}

	// TCP: an HTTP request with a 2 MiB body, echoed back while streaming.
	body := make([]byte, 2<<20)
	rand.Read(body)
	resp, err := http.Post("http://"+fw.Listen+"/", "application/octet-stream", bytes.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	got, err := io.ReadAll(resp.Body)
	resp.Body.Close()
	if err != nil || !bytes.Equal(got, body) {
		t.Fatalf("HTTP echo through the forward: %d bytes, %v", len(got), err)
	}

	// UDP.
	if reply, err := udpRoundTrip(t, fw.Listen, "hello"); err != nil || reply != "echo:hello" {
		t.Fatalf("UDP echo: %q %v", reply, err)
	}

	// Mallory asks for the same service: refused, and alice reports it.
	mf := mallory.connect(t, ConnectParams{Peer: alice.id().String(), Service: "echo", Protocols: []string{"tcp"}, Listen: "127.0.0.1:0"})
	c, err := net.Dial("tcp", mf.Listen)
	if err != nil {
		t.Fatal(err)
	}
	c.SetReadDeadline(time.Now().Add(10 * time.Second))
	if n, err := c.Read(make([]byte, 1)); err == nil || n != 0 {
		t.Fatal("unauthorized forward was not closed")
	}
	c.Close()
	alice.waitEvent(t, events.ServiceDenied, func(ev events.Event) bool {
		d := ev.Data.(events.ServiceDeniedData)
		return d.DeviceID == mallory.id().String() && d.Service == "echo"
	})
	ev := mallory.waitEvent(t, events.ForwardFailed, nil)
	if d := ev.Data.(events.ForwardFailedData); d.Reason == "" {
		t.Fatalf("%+v", d)
	}
	// A service that does not exist looks exactly the same.
	if _, err := mallory.n.Services().Open(t.Context(), alice.id(), "nope", "tcp", 0); !errors.Is(err, services.ErrUnavailable) {
		t.Fatalf("unknown service: %v", err)
	}

	// Unexposing closes bob's open connection and refuses new ones.
	open, err := net.Dial("tcp", fw.Listen)
	if err != nil {
		t.Fatal(err)
	}
	defer open.Close()
	fmt.Fprintf(open, "POST / HTTP/1.1\r\nHost: x\r\nContent-Length: 100\r\n\r\npartial")
	time.Sleep(200 * time.Millisecond)
	if err := alice.c.Call(t.Context(), "v1.services.unexpose", ServiceNameParams{Name: "echo"}, nil); err != nil {
		t.Fatal(err)
	}
	open.SetReadDeadline(time.Now().Add(10 * time.Second))
	if _, err := io.ReadAll(open); err != nil {
		t.Fatalf("connection not closed cleanly after unexpose: %v", err)
	}
	if _, err := bob.n.Services().Open(t.Context(), alice.id(), "echo", "tcp", 0); !errors.Is(err, services.ErrUnavailable) {
		t.Fatalf("after unexpose: %v", err)
	}

	// Disconnect removes the forward.
	if err := bob.c.Call(t.Context(), "v1.services.disconnect", DisconnectParams{ID: fw.ID}, nil); err != nil {
		t.Fatal(err)
	}
	if _, err := net.DialTimeout("tcp", fw.Listen, time.Second); err == nil {
		t.Fatal("forward still listening after disconnect")
	}
}

// TestPersistedForwardAndPortRange: a persisted forward over a port range
// is stored in config.json and bound again after a restart-equivalent
// (config reload), and port i maps to port i.
func TestPersistedForwardAndPortRange(t *testing.T) {
	var ports []int
	for range 50 {
		first, release := reserveUDPPorts(t, 2)
		release() // echoAt binds them itself and reports a lost race
		_, ok1 := echoAt(t, first)
		_, ok2 := echoAt(t, first+1)
		if ok1 && ok2 {
			ports = []int{first, first + 1}
			break
		}
	}
	if ports == nil {
		t.Fatal("could not start echo servers on two consecutive ports")
	}
	alice := startDaemon(t, "alice", false, 0)
	bob := startDaemon(t, "bob", false, 0)
	alice.addPeer(t, bob)
	bob.addPeerNamed(t, alice, "alice", alice.addr("quic"))
	if err := alice.c.Call(t.Context(), "v1.services.expose", ExposeParams{
		Name: "game", Target: fmt.Sprintf("127.0.0.1:%d-%d", ports[0], ports[1]), Protocols: []string{"udp"}, AllowAllTrusted: true,
	}, nil); err != nil {
		t.Fatal(err)
	}
	local, release := reserveUDPPorts(t, 2) // both held until the forward binds
	release()
	fw := bob.connect(t, ConnectParams{Peer: "alice", Service: "game", Protocols: []string{"udp"}, Listen: fmt.Sprintf("127.0.0.1:%d-%d", local, local+1), Persist: true})
	if !fw.Persisted {
		t.Fatalf("%+v", fw)
	}
	if cfg := readConfig(t, bob); len(cfg.Forwards) != 1 || cfg.Forwards[0].Service != "game" {
		t.Fatalf("not persisted: %+v", cfg.Forwards)
	}
	for i := range 2 {
		if r, err := udpRoundTrip(t, fmt.Sprintf("127.0.0.1:%d", local+i), "p"+strconv.Itoa(i)); err != nil || r != "echo:p"+strconv.Itoa(i) {
			t.Fatalf("port %d: %q %v", i, r, err)
		}
	}
	if err := bob.c.Call(t.Context(), "v1.services.disconnect", DisconnectParams{ID: fw.ID}, nil); err != nil {
		t.Fatal(err)
	}
	if cfg := readConfig(t, bob); len(cfg.Forwards) != 0 {
		t.Fatalf("still persisted: %+v", cfg.Forwards)
	}
}

// reserveUDPPorts finds n adjacent UDP ports on 127.0.0.1 and holds them
// all bound at once; release closes them. Call release right before the
// code under test binds them.
//
// Ports come from [20000, 32000), below the default ephemeral ranges of
// Linux (32768+) and Windows (49152+): an ephemeral port picked with :0 is
// handed out again to the next auto-bound socket in the system (on Windows
// in particular), so "port+1 of an ephemeral port" is routinely taken by
// the time a test binds it (docs/agents/reference.md §12).
func reserveUDPPorts(t *testing.T, n int) (first int, release func()) {
	t.Helper()
	const lo, hi = 20000, 32000
	for range 200 {
		first := lo + mrand.IntN(hi-lo-n)
		held := make([]net.PacketConn, 0, n)
		for i := range n {
			c, err := net.ListenPacket("udp", "127.0.0.1:"+strconv.Itoa(first+i))
			if err != nil {
				break
			}
			held = append(held, c)
		}
		release := func() {
			for _, c := range held {
				c.Close()
			}
		}
		if len(held) == n {
			return first, release
		}
		release()
	}
	t.Fatalf("no %d adjacent free UDP ports", n)
	return 0, nil
}

// freeUDPPorts is reserveUDPPorts with an immediate release, for callers
// that bind the ports themselves (and retry or fail loudly if they lost them).
func freeUDPPorts(t *testing.T, n int) int {
	t.Helper()
	first, release := reserveUDPPorts(t, n)
	release()
	return first
}

// TestForwardDialsOnDemand: bob's forward exists before alice is even
// running; bob has backed off dialing her. A local connection wakes the
// dialer and is held until the session is up.
func TestForwardDialsOnDemand(t *testing.T) {
	port := echoTargets(t)
	quicPort := freeUDPPorts(t, 1)
	alicePaths, aliceID := initProfile(t, "alice", func(c *config.Config) {
		c.Listen.Addresses = []string{fmt.Sprintf("quic://127.0.0.1:%d", quicPort)}
		c.Services = []config.ServiceConfig{{Name: "web", Protocols: []string{"tcp"}, Target: "127.0.0.1:" + strconv.Itoa(port), AllowAllTrusted: true, Allow: []identity.DeviceID{}}}
	})
	bob := startDaemon(t, "bob", false, 0)
	if err := bob.c.Call(t.Context(), "v1.peers.add", PeerAddParams{DeviceID: aliceID, Name: "alice", Addresses: []string{fmt.Sprintf("quic://127.0.0.1:%d", quicPort)}}, nil); err != nil {
		t.Fatal(err)
	}
	fw := bob.connect(t, ConnectParams{Peer: "alice", Service: "web", Protocols: []string{"tcp"}, Listen: "127.0.0.1:0", ConnectTimeoutSeconds: 20})

	// Let bob fail a few dials so his backoff grows past the test timeout below.
	time.Sleep(3 * time.Second)
	alice := startDaemonWith(t, "alice", daemonOpts{paths: alicePaths})
	alice.addPeer(t, bob) // alice cannot dial bob ("dynamic", no discovery): bob must dial
	if s := bob.peer(t, alice); s.ConnectedAt != nil {
		t.Fatalf("connected before the on-demand request: %+v", s)
	}

	start := time.Now()
	client := http.Client{Timeout: 15 * time.Second}
	resp, err := client.Post("http://"+fw.Listen+"/", "text/plain", bytes.NewReader([]byte("wake up")))
	if err != nil {
		t.Fatalf("on-demand request: %v (bob's view of alice: %+v)", err, bob.peer(t, alice))
	}
	b, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if string(b) != "wake up" {
		t.Fatalf("got %q", b)
	}
	t.Logf("on-demand connect + request took %v", time.Since(start))
	if s := bob.peer(t, alice); s.State != peers.StateConnectedLAN {
		t.Fatalf("bob's view after: %+v", s)
	}
}

// TestBridgeBroadcast: an app on alice's side multicasts a discovery
// beacon to the bridged port; an app on bob's side receives it (from bob's
// injector) and answers by unicast, and the answer reaches alice's app.
// The two sides use different ports so both daemons can share this host.
func TestBridgeBroadcast(t *testing.T) {
	if !multicastAvailable() {
		t.Skip("no multicast-capable interface")
	}
	group := fmt.Sprintf("239.255.%d.%d", 1+randomGroupPort()%200, 1+randomGroupPort()%200)
	pa, pb := freeUDPPorts(t, 1), freeUDPPorts(t, 1)
	if pa == pb {
		pb = freeUDPPorts(t, 1)
	}
	withBridge := func(port int) func(*config.Config) {
		return func(c *config.Config) {
			c.Bridges = []config.BridgeConfig{{Name: "lan-game", Port: port, Group: group, Peers: []identity.DeviceID{}}}
		}
	}
	alice := startDaemonWith(t, "alice", daemonOpts{mod: withBridge(pa)})
	bob := startDaemonWith(t, "bob", daemonOpts{mod: withBridge(pb)})
	alice.addPeer(t, bob)
	bob.addPeer(t, alice, alice.addr("quic"))
	eventually(t, "connected", 15*time.Second, func() bool { return alice.peer(t, bob).ConnectedAt != nil })
	var bs []struct {
		Active bool   `json:"active"`
		Error  string `json:"error"`
	}
	if err := alice.c.Call(t.Context(), "v1.bridges.list", nil, &bs); err != nil || len(bs) != 1 || !bs[0].Active {
		t.Fatalf("bridge status %+v %v", bs, err)
	}

	// Bob's app joins the group on its port (sharing it with bob's capture socket).
	gaddr := &net.UDPAddr{IP: net.ParseIP(group), Port: pb}
	appB, err := net.ListenMulticastUDP("udp4", nil, gaddr)
	if err != nil {
		t.Fatal(err)
	}
	defer appB.Close()
	ipv4.NewPacketConn(appB).SetMulticastLoopback(true) // receive-side on Windows (docs/agents/reference.md §12)

	appA, err := net.ListenUDP("udp4", &net.UDPAddr{})
	if err != nil {
		t.Fatal(err)
	}
	defer appA.Close()
	ipv4.NewPacketConn(appA).SetMulticastLoopback(true)

	buf := make([]byte, 2048)
	var from *net.UDPAddr
	for i := 0; ; i++ {
		if i == 30 {
			t.Fatal("beacon not bridged to bob's side")
		}
		appA.WriteToUDP([]byte("LOBBY?"), &net.UDPAddr{IP: net.ParseIP(group), Port: pa})
		appB.SetReadDeadline(time.Now().Add(300 * time.Millisecond))
		n, f, err := appB.ReadFromUDP(buf)
		if err == nil && string(buf[:n]) == "LOBBY?" {
			from = f
			break
		}
	}
	// The unicast reply goes back to the injector and on to alice's app.
	for i := 0; ; i++ {
		if i == 30 {
			t.Fatal("reply not bridged back")
		}
		appB.WriteToUDP([]byte("LOBBY:game1"), from)
		appA.SetReadDeadline(time.Now().Add(300 * time.Millisecond))
		n, _, err := appA.ReadFromUDP(buf)
		if err == nil && string(buf[:n]) == "LOBBY:game1" {
			break
		}
	}
}

// TestServicesRPCValidation pins input checking of the new RPCs.
func TestServicesRPCValidation(t *testing.T) {
	d := startDaemon(t, "alice", false, 0)
	var rerr *control.Error
	for name, p := range map[string]ExposeParams{
		"bad name":      {Name: "Bad_Name", Target: "127.0.0.1:80"},
		"bad target":    {Name: "x", Target: "127.0.0.1"},
		"bad protocol":  {Name: "x", Target: "127.0.0.1:80", Protocols: []string{"sctp"}},
		"huge range":    {Name: "x", Target: "127.0.0.1:1000-2000"},
		"port 0 target": {Name: "x", Target: "127.0.0.1:0"},
	} {
		if err := d.c.Call(t.Context(), "v1.services.expose", p, nil); !errors.As(err, &rerr) || rerr.Code != control.CodeInvalidParams {
			t.Errorf("%s: %v", name, err)
		}
	}
	other, _ := identity.Generate()
	d.addPeerNamed(t, &daemon{n: &Node{id: other}}, "bob")
	for name, p := range map[string]ConnectParams{
		"unknown peer":      {Peer: "carol", Service: "x", Listen: "127.0.0.1:0"},
		"non-loopback":      {Peer: "bob", Service: "x", Listen: "0.0.0.0:8080"},
		"no manifest":       {Peer: "bob", Service: "x"},
		"persist ephemeral": {Peer: "bob", Service: "x", Listen: "127.0.0.1:0", Persist: true},
	} {
		if err := d.c.Call(t.Context(), "v1.services.connect", p, nil); !errors.As(err, &rerr) || rerr.Code != control.CodeInvalidParams {
			t.Errorf("%s: %v", name, err)
		}
	}
}
