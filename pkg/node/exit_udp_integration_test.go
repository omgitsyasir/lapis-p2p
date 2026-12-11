// Copyright (C) 2026 The lapis-p2p Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

//go:build proxy

package node

import (
	"context"
	"encoding/binary"
	"errors"
	"io"
	"net"
	"net/netip"
	"strings"
	"testing"
	"time"

	"github.com/omgitsyasir/lapis-p2p/pkg/config"
	"github.com/omgitsyasir/lapis-p2p/pkg/events"
)

// socksUDP opens a SOCKS5 UDP association and returns the control
// connection, the relay address and the reply code.
func socksUDP(t *testing.T, proxyAddr string) (net.Conn, netip.AddrPort, byte) {
	t.Helper()
	c, err := net.Dial("tcp", proxyAddr)
	if err != nil {
		t.Fatal(err)
	}
	c.SetDeadline(time.Now().Add(20 * time.Second))
	c.Write([]byte{5, 1, 0})
	var m [2]byte
	if _, err := io.ReadFull(c, m[:]); err != nil || m[1] != 0 {
		t.Fatalf("socks5 method: %v %v", m, err)
	}
	c.Write([]byte{5, 3, 0, 1, 0, 0, 0, 0, 0, 0}) // UDP ASSOCIATE 0.0.0.0:0
	var r [4]byte
	if _, err := io.ReadFull(c, r[:]); err != nil {
		t.Fatalf("socks5 reply: %v", err)
	}
	var addr netip.Addr
	switch r[3] {
	case 1:
		var a [4]byte
		io.ReadFull(c, a[:])
		addr = netip.AddrFrom4(a)
	case 4:
		var a [16]byte
		io.ReadFull(c, a[:])
		addr = netip.AddrFrom16(a)
	}
	var p [2]byte
	io.ReadFull(c, p[:])
	c.SetDeadline(time.Time{})
	return c, netip.AddrPortFrom(addr, binary.BigEndian.Uint16(p[:])), r[1]
}

// socksDatagram builds a SOCKS5 UDP request for host:port.
func socksDatagram(host string, port uint16, payload string) []byte {
	b := []byte{0, 0, 0}
	if ip, err := netip.ParseAddr(host); err == nil && ip.Is4() {
		a := ip.As4()
		b = append(append(b, 1), a[:]...)
	} else if err == nil {
		a := ip.As16()
		b = append(append(b, 4), a[:]...)
	} else {
		b = append(append(b, 3, byte(len(host))), host...)
	}
	b = binary.BigEndian.AppendUint16(b, port)
	return append(b, payload...)
}

// TestExitNodeUDP: SOCKS5 UDP ASSOCIATE goes through the exit node with
// the same rules as TCP: names are resolved there, loopback and private
// destinations (also as IPv4-mapped or NAT64 literals) need allowLAN, only
// the client's own socket may use the relay, and losing allowLAN ends the
// association.
func TestExitNodeUDP(t *testing.T) {
	const name = "udp-only-the-exit-knows.test"
	resolver := func(_ context.Context, host string) ([]netip.Addr, error) {
		if host == name {
			return []netip.Addr{netip.MustParseAddr("127.0.0.1")}, nil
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

	// A UDP echo server on the exit host's loopback.
	echo, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	defer echo.Close()
	go func() {
		buf := make([]byte, 2048)
		for {
			n, from, err := echo.ReadFromUDPAddrPort(buf)
			if err != nil {
				return
			}
			echo.WriteToUDPAddrPort(append([]byte("echo:"), buf[:n]...), from)
		}
	}()
	echoPort := uint16(echo.LocalAddr().(*net.UDPAddr).Port)

	var st Status
	if err := client.c.Call(t.Context(), "v1.status", nil, &st); err != nil {
		t.Fatal(err)
	}

	// No exit selected: refused.
	if c, _, code := socksUDP(t, st.ProxyAddress); code != socksNotAllowedCode {
		t.Fatalf("UDP associate without exit: reply %d", code)
	} else {
		c.Close()
	}

	if err := client.c.Call(t.Context(), "v1.exit.use", ExitUseParams{Peer: "exit"}, nil); err != nil {
		t.Fatal(err)
	}
	exit.setRole(t, client, config.RoleFull)
	eventually(t, "exit offered", 10*time.Second, func() bool {
		var es ExitStatus
		client.c.Call(t.Context(), "v1.exit.status", nil, &es)
		return es.Offered
	})

	app, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	defer app.Close()
	roundTrip := func(relay netip.AddrPort, host, payload string, wait time.Duration) (string, netip.AddrPort, bool) {
		t.Helper()
		app.WriteToUDPAddrPort(socksDatagram(host, echoPort, payload), relay)
		app.SetReadDeadline(time.Now().Add(wait))
		buf := make([]byte, 2048)
		n, _, err := app.ReadFromUDPAddrPort(buf)
		if err != nil {
			return "", netip.AddrPort{}, false
		}
		b := buf[:n]
		if len(b) < 10 || b[3] != 1 {
			t.Fatalf("bad SOCKS5 UDP reply %x", b)
		}
		from := netip.AddrPortFrom(netip.AddrFrom4([4]byte(b[4:8])), binary.BigEndian.Uint16(b[8:10]))
		return string(b[10:]), from, true
	}

	// canExit without allowLAN: loopback is unreachable, by name or literal.
	ctl, relay, code := socksUDP(t, st.ProxyAddress)
	if code != 0 {
		t.Fatalf("UDP associate: reply %d", code)
	}
	for _, host := range []string{name, "127.0.0.1", "::ffff:127.0.0.1", "64:ff9b::7f00:1"} {
		if got, _, ok := roundTrip(relay, host, "x", 500*time.Millisecond); ok {
			t.Errorf("without allowLAN, %s answered %q", host, got)
		}
	}
	exit.waitEvent(t, events.HostDenied, func(ev events.Event) bool {
		d := ev.Data.(events.HostDeniedData)
		return d.Module == "exit" && strings.HasPrefix(d.Target, name)
	})
	ctl.Close()

	// allowLAN: the name resolves on the exit and the echo comes back with
	// its source address.
	if err := exit.c.Call(t.Context(), "v1.peer.set", PeerSetParams{Peer: "client", Overrides: map[string]*bool{"allowLAN": new(true)}}, nil); err != nil {
		t.Fatal(err)
	}
	eventually(t, "allowLAN applied", 10*time.Second, func() bool { return exit.n.perms(client.id()).AllowLAN })
	ctl, relay, code = socksUDP(t, st.ProxyAddress)
	if code != 0 {
		t.Fatalf("UDP associate: reply %d", code)
	}
	got, from, ok := roundTrip(relay, name, "hello", 10*time.Second)
	if !ok || got != "echo:hello" || from != netip.AddrPortFrom(netip.MustParseAddr("127.0.0.1"), echoPort) {
		t.Fatalf("UDP via exit: %q from %v (%v)", got, from, ok)
	}
	if got, _, ok := roundTrip(relay, "127.0.0.1", "literal", 10*time.Second); !ok || got != "echo:literal" {
		t.Fatalf("UDP via exit to a literal: %q %v", got, ok)
	}

	// Another local socket may not use this client's relay.
	intruder, _ := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	defer intruder.Close()
	intruder.WriteToUDPAddrPort(socksDatagram("127.0.0.1", echoPort, "intrude"), relay)
	intruder.SetReadDeadline(time.Now().Add(500 * time.Millisecond))
	if _, _, err := intruder.ReadFromUDPAddrPort(make([]byte, 100)); err == nil {
		t.Fatal("a second socket used the association")
	}

	// Losing allowLAN ends the association: the proxy closes the control connection.
	if err := exit.c.Call(t.Context(), "v1.peer.set", PeerSetParams{Peer: "client", Overrides: map[string]*bool{"allowLAN": nil}}, nil); err != nil {
		t.Fatal(err)
	}
	ctl.SetReadDeadline(time.Now().Add(10 * time.Second))
	if _, err := ctl.Read(make([]byte, 1)); err == nil || errors.Is(err, context.DeadlineExceeded) || strings.Contains(err.Error(), "timeout") {
		t.Fatalf("association survived losing allowLAN: %v", err)
	}
	eventually(t, "exit sessions closed", 10*time.Second, func() bool {
		h := exit.n.network().host
		h.mu.Lock()
		defer h.mu.Unlock()
		return len(h.exits) == 0
	})
}

const socksNotAllowedCode = 0x02
