// Copyright (C) 2026 The lapis-p2p Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package transport

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"net"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/omgitsyasir/lapis-p2p/internal/netutil"
	"github.com/omgitsyasir/lapis-p2p/internal/netutil/nettest"
	"github.com/omgitsyasir/lapis-p2p/pkg/events"
	"github.com/omgitsyasir/lapis-p2p/pkg/identity"
)

// reserveDualPort finds a port that is free on udp4, udp6, tcp4 and tcp6
// wildcard sockets and holds all four until release is called.
func reserveDualPort(t *testing.T) (port int, release func()) {
	t.Helper()
	for range 200 {
		p := 20000 + rand.IntN(12000)
		var held []io.Closer
		ok := true
		for _, nw := range []string{"udp4", "udp6"} {
			c, err := net.ListenPacket(nw, ":"+strconv.Itoa(p))
			if err != nil {
				ok = false
				break
			}
			held = append(held, c)
		}
		if ok {
			for _, nw := range []string{"tcp4", "tcp6"} {
				l, err := net.Listen(nw, ":"+strconv.Itoa(p))
				if err != nil {
					ok = false
					break
				}
				held = append(held, l)
			}
		}
		rel := func() {
			for _, c := range held {
				c.Close()
			}
		}
		if ok {
			return p, rel
		}
		rel()
	}
	t.Fatal("no port free on udp4, udp6, tcp4 and tcp6")
	return 0, nil
}

func hasIPv6Loopback() bool {
	c, err := net.ListenPacket("udp6", "[::1]:0")
	if err != nil {
		return false
	}
	c.Close()
	l, err := net.Listen("tcp6", "[::1]:0")
	if err != nil {
		return false
	}
	l.Close()
	return true
}

func portOf(t *testing.T, addr string) int {
	t.Helper()
	a, err := ParseAddr(addr)
	if err != nil {
		t.Fatal(err)
	}
	return a.Port
}

func TestDualStackListenersCoexist(t *testing.T) {
	if !hasIPv6Loopback() {
		t.Skip("host has no IPv6 loopback")
	}
	p, release := reserveDualPort(t)
	listen := []string{
		fmt.Sprintf("quic://0.0.0.0:%d", p), fmt.Sprintf("quic://[::]:%d", p),
		fmt.Sprintf("tcp://0.0.0.0:%d", p), fmt.Sprintf("tcp://[::]:%d", p),
	}
	release()
	a := newNodeMod(t, "alice", nil, nil, listen...)
	b := newNode(t, "bob", loopback()...)
	if got := a.tr.ListenAddrs(); !slices.Equal(got, listen) {
		t.Fatalf("ListenAddrs = %v, want %v", got, listen)
	}
	if errs := a.tr.ListenErrors(); len(errs) != 0 {
		t.Fatalf("unexpected listen errors: %+v", errs)
	}
	if got := a.tr.QUICFamilies(); !slices.Equal(got, []string{"4", "6"}) {
		t.Fatalf("QUICFamilies = %v", got)
	}
	a.trust(b.id.DeviceID())
	b.trust(a.id.DeviceID())
	for _, u := range []string{
		fmt.Sprintf("quic://127.0.0.1:%d", p), fmt.Sprintf("quic://[::1]:%d", p),
		fmt.Sprintf("tcp://127.0.0.1:%d", p), fmt.Sprintf("tcp://[::1]:%d", p),
	} {
		c, err := b.tr.Dial(t.Context(), u, a.id.DeviceID())
		if err != nil {
			t.Fatalf("dial %s: %v", u, err)
		}
		select {
		case in := <-a.accepted:
			t.Cleanup(func() { in.Close("done") })
		case <-time.After(5 * time.Second):
			t.Fatalf("%s: not accepted", u)
		}
		c.Close("done")
	}
}

func TestListenReasonClassification(t *testing.T) {
	v6, _ := ParseAddr("quic://[::]:1")
	v4, _ := ParseAddr("quic://127.0.0.1:1")
	// A real EADDRINUSE.
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	_, realInUse := net.Listen("tcp", l.Addr().String())
	tests := []struct {
		name string
		err  error
		addr Addr
		want string
	}{
		{"in use", nettest.AddrInUse(), v4, events.ListenReasonAddrInUse},
		{"real in use", realInUse, v4, events.ListenReasonAddrInUse},
		{"wrapped in use", fmt.Errorf("x: %w", nettest.AddrInUse()), v4, events.ListenReasonAddrInUse},
		{"permission", nettest.PermissionDenied(), v4, events.ListenReasonPermissionDenied},
		{"family", nettest.FamilyUnsupported(), v6, events.ListenReasonFamilyUnsupported},
		{"family on v4 host", nettest.FamilyUnsupported(), v4, events.ListenReasonFamilyUnsupported},
		{"not available on v6", nettest.AddrNotAvailable(), v6, events.ListenReasonFamilyUnsupported},
		{"not available on v4", nettest.AddrNotAvailable(), v4, events.ListenReasonOther},
		{"unknown", errors.New("boom"), v4, events.ListenReasonOther},
	}
	for _, tc := range tests {
		if got := listenReason(tc.err, tc.addr); got != tc.want {
			t.Errorf("%s: reason = %q, want %q", tc.name, got, tc.want)
		}
	}
}

func TestBusyPortFallsBackAndReports(t *testing.T) {
	tcpBusy, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer tcpBusy.Close()
	tcpPort := tcpBusy.Addr().(*net.TCPAddr).Port
	udpBusy, err := net.ListenPacket("udp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer udpBusy.Close()
	udpPort := udpBusy.LocalAddr().(*net.UDPAddr).Port
	// Does a second UDP bind fail on this OS? If not, the QUIC half cannot be tested.
	quicBusy := true
	if probe, err := net.ListenPacket("udp", udpBusy.LocalAddr().String()); err == nil {
		probe.Close()
		quicBusy = false
		t.Log("second UDP bind succeeds on this OS; QUIC half skipped")
	}
	cfgTCP := fmt.Sprintf("tcp://127.0.0.1:%d", tcpPort)
	cfgQUIC := fmt.Sprintf("quic://127.0.0.1:%d", udpPort)
	listen := []string{cfgTCP}
	if quicBusy {
		listen = append(listen, cfgQUIC)
	}
	for _, strict := range []bool{false, true} {
		t.Run(fmt.Sprintf("strict=%v", strict), func(t *testing.T) {
			a := newNodeMod(t, "alice", nil, func(o *Options) { o.Strict = strict }, listen...)
			errs := a.tr.ListenErrors()
			if len(errs) != len(listen) {
				t.Fatalf("ListenErrors = %+v, want %d entries", errs, len(listen))
			}
			for _, e := range errs {
				if e.Reason != events.ListenReasonAddrInUse || e.Message == "" {
					t.Fatalf("bad entry: %+v", e)
				}
				if !slices.Contains(listen, e.Address) {
					t.Fatalf("address %q not as configured", e.Address)
				}
				if !slices.Contains(a.tr.ListenAddrs(), e.Fallback) || e.Fallback == e.Address || portOf(t, e.Fallback) == 0 {
					t.Fatalf("fallback %q not listening (addrs %v)", e.Fallback, a.tr.ListenAddrs())
				}
			}
			b := newNode(t, "bob", loopback()...)
			a.trust(b.id.DeviceID())
			b.trust(a.id.DeviceID())
			for _, e := range errs {
				c, err := b.tr.Dial(t.Context(), e.Fallback, a.id.DeviceID())
				if err != nil {
					t.Fatalf("dial fallback %s: %v", e.Fallback, err)
				}
				<-a.accepted
				c.Close("done")
			}
		})
	}
}

func TestSkippedListenerDoesNotStopTransport(t *testing.T) {
	var calls atomic.Int32
	hook := func(network, hostPort string) error {
		if strings.HasSuffix(network, "6") {
			calls.Add(1)
			return nettest.FamilyUnsupported()
		}
		return nil
	}
	cfg6 := []string{"quic://[::1]:0", "tcp://[::1]:0", "quic://[::1]:40123", "tcp://[::1]:40124"}
	listen := append([]string{"quic://127.0.0.1:0", "tcp://127.0.0.1:0"}, cfg6...)
	a := newNodeMod(t, "alice", nil, func(o *Options) { o.BindHook = hook }, listen...)
	if got := a.tr.ListenAddrs(); len(got) != 2 || !strings.HasPrefix(got[0], "quic://127.0.0.1:") || !strings.HasPrefix(got[1], "tcp://127.0.0.1:") {
		t.Fatalf("ListenAddrs = %v", got)
	}
	if n := calls.Load(); n != int32(len(cfg6)) {
		t.Fatalf("hook called %d times for %d v6 listeners (family errors must not retry)", n, len(cfg6))
	}
	errs := a.tr.ListenErrors()
	if len(errs) != len(cfg6) {
		t.Fatalf("ListenErrors = %+v", errs)
	}
	for i, e := range errs {
		if e.Reason != events.ListenReasonFamilyUnsupported || e.Fallback != "" || e.Address != cfg6[i] || e.Message == "" {
			t.Fatalf("entry %d = %+v", i, e)
		}
	}
	if got := a.tr.QUICFamilies(); !slices.Equal(got, []string{"4"}) {
		t.Fatalf("QUICFamilies = %v", got)
	}
	if a.tr.PacketConn("6") != nil {
		t.Fatal("PacketConn(6) should be nil")
	}
	b := newNode(t, "bob", loopback()...)
	for _, s := range []string{SchemeQUIC, SchemeTCP} {
		connect(t, b, a, s)
	}
}

func TestNoListenersTransportIsOutboundOnly(t *testing.T) {
	hook := func(string, string) error { return nettest.PermissionDenied() }
	listen := []string{"quic://127.0.0.1:0", "tcp://127.0.0.1:0", "quic://[::1]:0"}
	a := newNodeMod(t, "alice", nil, func(o *Options) { o.BindHook = hook }, listen...)
	if got := a.tr.ListenAddrs(); got == nil || len(got) != 0 {
		t.Fatalf("ListenAddrs = %#v, want non-nil empty", got)
	}
	if got := a.tr.QUICFamilies(); len(got) != 0 {
		t.Fatalf("QUICFamilies = %v", got)
	}
	if errs := a.tr.ListenErrors(); len(errs) != len(listen) {
		t.Fatalf("ListenErrors = %+v", errs)
	}
	b := newNode(t, "bob", loopback()...)
	for _, s := range []string{SchemeQUIC, SchemeTCP} {
		out, in := connect(t, a, b, s)
		_ = out
		_ = in
	}
	// Serve with no listeners returns promptly on cancel.
	ctx, cancel := context.WithCancel(context.Background())
	c, err := New(Options{Identity: a.id, Authorize: func(_ identity.DeviceID, _ bool) error { return nil }, BindHook: hook, Listen: listen})
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan struct{})
	go func() { c.Serve(ctx, func(*Conn) {}); close(done) }()
	cancel()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("Serve did not return")
	}
}

func TestStrictListenFailureIsFatal(t *testing.T) {
	id := newNode(t, "x").id
	p, release := reserveDualPort(t)
	release()
	var tcpCalls atomic.Int32
	hook := func(network, hostPort string) error {
		if network == "tcp4" && strings.HasSuffix(hostPort, ":"+strconv.Itoa(p+1)) {
			tcpCalls.Add(1)
			return nettest.AddrInUse()
		}
		if network == "tcp4" && strings.HasSuffix(hostPort, ":0") && tcpCalls.Load() > 0 {
			tcpCalls.Add(1)
			return nettest.AddrInUse()
		}
		return nil
	}
	_, err := New(Options{
		Identity: id, Strict: true, BindHook: hook,
		Authorize: func(_ identity.DeviceID, _ bool) error { return nil },
		Listen:    []string{fmt.Sprintf("quic://127.0.0.1:%d", p), fmt.Sprintf("tcp://127.0.0.1:%d", p+1)},
	})
	if err == nil {
		t.Fatal("strict New succeeded")
	}
	if !netutil.IsAddrInUse(err) || !strings.Contains(err.Error(), fmt.Sprintf("tcp://127.0.0.1:%d", p+1)) {
		t.Fatalf("error = %v", err)
	}
	if tcpCalls.Load() != 2 {
		t.Fatalf("tcp binds attempted %d times, want 2 (configured + fallback)", tcpCalls.Load())
	}
	// The QUIC socket that did bind must be released.
	c, err := net.ListenPacket("udp", fmt.Sprintf("127.0.0.1:%d", p))
	if err != nil {
		t.Fatalf("port leaked after strict failure: %v", err)
	}
	c.Close()

	// A busy port that the fallback cures is not fatal, even in strict mode.
	busy, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer busy.Close()
	a := newNodeMod(t, "alice", nil, func(o *Options) { o.Strict = true }, "tcp://"+busy.Addr().String())
	if errs := a.tr.ListenErrors(); len(errs) != 1 || errs[0].Fallback == "" {
		t.Fatalf("ListenErrors = %+v", errs)
	}
}

func TestCloseReleasesSockets(t *testing.T) {
	id := newNode(t, "x").id
	p, release := reserveDualPort(t)
	release()
	listen := []string{fmt.Sprintf("quic://127.0.0.1:%d", p), fmt.Sprintf("tcp://127.0.0.1:%d", p)}
	tr, err := New(Options{Identity: id, Listen: listen, Authorize: func(_ identity.DeviceID, _ bool) error { return nil }})
	if err != nil {
		t.Fatal(err)
	}
	// Also open a dial-only socket, so Close has one to release (that it is
	// released is not observable here; the listener ports are checked below).
	if _, err := tr.transportFor(&net.UDPAddr{IP: net.ParseIP("::1")}); err != nil && hasIPv6Loopback() {
		t.Fatal(err)
	}
	tr.Close()
	u, err := net.ListenPacket("udp", fmt.Sprintf("127.0.0.1:%d", p))
	if err != nil {
		t.Fatalf("UDP port still bound after Close: %v", err)
	}
	u.Close()
	l, err := net.Listen("tcp", fmt.Sprintf("127.0.0.1:%d", p))
	if err != nil {
		t.Fatalf("TCP port still bound after Close: %v", err)
	}
	l.Close()
}
