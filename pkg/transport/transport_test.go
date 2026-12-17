// Copyright (C) 2026 The lapis-p2p Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package transport

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/quic-go/quic-go"

	"github.com/omgitsyasir/lapis-p2p/pkg/identity"
)

type node struct {
	id       *identity.Identity
	tr       *Transport
	accepted chan *Conn
	mu       sync.Mutex
	trusted  map[identity.DeviceID]bool
	rejected chan identity.DeviceID
}

func newNode(t *testing.T, name string, listen ...string) *node {
	t.Helper()
	return newNodeFeatures(t, name, nil, listen...)
}

func newNodeFeatures(t *testing.T, name string, features []string, listen ...string) *node {
	t.Helper()
	return newNodeMod(t, name, features, nil, listen...)
}

// newNodeMod is newNodeFeatures with a hook to change the transport Options.
func newNodeMod(t *testing.T, name string, features []string, mod func(*Options), listen ...string) *node {
	t.Helper()
	id, err := identity.Generate()
	if err != nil {
		t.Fatal(err)
	}
	n := &node{id: id, accepted: make(chan *Conn, 8), trusted: map[identity.DeviceID]bool{}, rejected: make(chan identity.DeviceID, 8)}
	opts := Options{
		Identity: id,
		Listen:   listen,
		Authorize: func(peer identity.DeviceID, _ bool) error {
			n.mu.Lock()
			defer n.mu.Unlock()
			if !n.trusted[peer] {
				return errors.New("not trusted")
			}
			return nil
		},
		OnReject:         func(peer identity.DeviceID, inbound bool, _ string) { n.rejected <- peer },
		Hello:            func() Hello { return Hello{DeviceName: name, Version: "test", Features: features} },
		HandshakeTimeout: 5 * time.Second,
	}
	if mod != nil {
		mod(&opts)
	}
	n.tr, err = New(opts)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { n.tr.Serve(ctx, func(c *Conn) { n.accepted <- c }); close(done) }()
	t.Cleanup(func() { cancel(); <-done })
	return n
}

func (n *node) trust(ids ...identity.DeviceID) {
	n.mu.Lock()
	defer n.mu.Unlock()
	for _, id := range ids {
		n.trusted[id] = true
	}
}

func (n *node) addr(scheme string) string {
	for _, a := range n.tr.ListenAddrs() {
		if strings.HasPrefix(a, scheme+"://") {
			return a
		}
	}
	panic("no " + scheme + " listener")
}

func loopback() []string { return []string{"quic://127.0.0.1:0", "tcp://127.0.0.1:0"} }

// connect dials b from a over scheme and returns both ends.
func connect(t *testing.T, a, b *node, scheme string) (out, in *Conn) {
	t.Helper()
	a.trust(b.id.DeviceID())
	b.trust(a.id.DeviceID())
	out, err := a.tr.Dial(t.Context(), b.addr(scheme), b.id.DeviceID())
	if err != nil {
		t.Fatalf("dial %s: %v", scheme, err)
	}
	select {
	case in = <-b.accepted:
	case <-time.After(5 * time.Second):
		t.Fatal("connection not accepted")
	}
	t.Cleanup(func() { out.Close("test done"); in.Close("test done") })
	return out, in
}

func TestPinnedConnection(t *testing.T) {
	for _, scheme := range []string{SchemeQUIC, SchemeTCP} {
		t.Run(scheme, func(t *testing.T) {
			a, b := newNode(t, "alice", loopback()...), newNode(t, "bob", loopback()...)
			out, in := connect(t, a, b, scheme)
			if out.RemoteID() != b.id.DeviceID() || in.RemoteID() != a.id.DeviceID() {
				t.Fatal("remote IDs wrong")
			}
			if out.Hello().DeviceName != "bob" || in.Hello().DeviceName != "alice" {
				t.Fatalf("hello: %+v / %+v", out.Hello(), in.Hello())
			}
			if out.Transport() != scheme || in.Transport() != scheme || !out.Outbound() || in.Outbound() {
				t.Fatal("transport metadata wrong")
			}
			if got := out.SupportsDatagrams(); got != (scheme == SchemeQUIC) {
				t.Fatalf("SupportsDatagrams = %v", got)
			}
		})
	}
}

func TestUntrustedRejected(t *testing.T) {
	for _, scheme := range []string{SchemeQUIC, SchemeTCP} {
		t.Run(scheme, func(t *testing.T) {
			a, b := newNode(t, "alice", loopback()...), newNode(t, "mallory", loopback()...)
			b.trust(a.id.DeviceID()) // mallory trusts alice, alice does not trust mallory
			c, err := b.tr.Dial(t.Context(), a.addr(scheme), a.id.DeviceID())
			if err == nil {
				c.Close("")
				t.Fatal("untrusted device connected")
			}
			select {
			case id := <-a.rejected:
				if id != b.id.DeviceID() {
					t.Fatalf("rejected %s, want mallory", id.Short())
				}
			case <-time.After(5 * time.Second):
				t.Fatal("OnReject not called")
			}
			select {
			case <-a.accepted:
				t.Fatal("rejected connection was handed to the application")
			default:
			}
		})
	}
}

func TestWrongDeviceID(t *testing.T) {
	a, b := newNode(t, "alice", loopback()...), newNode(t, "bob", loopback()...)
	other, _ := identity.Generate()
	a.trust(b.id.DeviceID(), other.DeviceID())
	b.trust(a.id.DeviceID())
	for _, scheme := range []string{SchemeQUIC, SchemeTCP} {
		_, err := a.tr.Dial(t.Context(), b.addr(scheme), other.DeviceID())
		if !errors.Is(err, ErrWrongDevice) && !strings.Contains(fmt.Sprint(err), "different device ID") {
			t.Fatalf("%s: got %v, want ErrWrongDevice", scheme, err)
		}
	}
}

func TestForeignALPNRejected(t *testing.T) {
	a := newNode(t, "alice", loopback()...)
	other, _ := identity.Generate()
	a.trust(other.DeviceID())
	cfg := &tls.Config{
		Certificates:       []tls.Certificate{other.TLSCertificate()},
		InsecureSkipVerify: true,
		NextProtos:         []string{"bep/1.0"}, // what Syncthing would offer
		MinVersion:         tls.VersionTLS13,
	}
	tcpHost := strings.TrimPrefix(a.addr(SchemeTCP), "tcp://")
	tc, err := tls.Dial("tcp", tcpHost, cfg)
	if err == nil {
		// TLS 1.3 clients may finish before the server's alert arrives.
		tc.SetReadDeadline(time.Now().Add(3 * time.Second))
		_, err = tc.Read(make([]byte, 1))
		tc.Close()
	}
	if err == nil {
		t.Fatal("TCP handshake with foreign ALPN succeeded")
	}

	quicHost := strings.TrimPrefix(a.addr(SchemeQUIC), "quic://")
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	if qc, err := quic.DialAddr(ctx, quicHost, cfg, nil); err == nil {
		qc.CloseWithError(0, "")
		t.Fatal("QUIC handshake with foreign ALPN succeeded")
	}
}

func TestControlMessages(t *testing.T) {
	for _, scheme := range []string{SchemeQUIC, SchemeTCP} {
		t.Run(scheme, func(t *testing.T) {
			a, b := newNode(t, "alice", loopback()...), newNode(t, "bob", loopback()...)
			out, in := connect(t, a, b, scheme)
			if err := out.Control().SendData("ping", 7, map[string]string{"hi": "there"}); err != nil {
				t.Fatal(err)
			}
			m, err := in.Control().Receive()
			if err != nil || m.Type != "ping" || m.ID != 7 || !bytes.Contains(m.Data, []byte("there")) {
				t.Fatalf("got %+v, %v", m, err)
			}
			if err := in.Control().SendData("pong", 7, nil); err != nil {
				t.Fatal(err)
			}
			if m, err := out.Control().Receive(); err != nil || m.Type != "pong" {
				t.Fatalf("got %+v, %v", m, err)
			}
		})
	}
}

func TestPackets(t *testing.T) {
	for _, scheme := range []string{SchemeQUIC, SchemeTCP} {
		t.Run(scheme, func(t *testing.T) {
			a, b := newNode(t, "alice", loopback()...), newNode(t, "bob", loopback()...)
			out, in := connect(t, a, b, scheme)
			// 100 bytes fits a datagram; 4000 exceeds any QUIC datagram and must
			// take the framed stream path; 65535 is the maximum.
			for _, size := range []int{100, 4000, MaxPacketSize} {
				p := bytes.Repeat([]byte{byte(size)}, size)
				if err := out.SendPacket(p); err != nil {
					t.Fatalf("send %d: %v", size, err)
				}
				ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
				got, err := in.ReceivePacket(ctx)
				cancel()
				if err != nil || !bytes.Equal(got, p) {
					t.Fatalf("receive %d: len=%d err=%v", size, len(got), err)
				}
			}
			if err := out.SendPacket(make([]byte, MaxPacketSize+1)); err == nil {
				t.Fatal("oversized packet accepted")
			}
		})
	}
}

func TestBulkStreamDoesNotBlockControl(t *testing.T) {
	for _, scheme := range []string{SchemeQUIC, SchemeTCP} {
		t.Run(scheme, func(t *testing.T) {
			a, b := newNode(t, "alice", loopback()...), newNode(t, "bob", loopback()...)
			out, in := connect(t, a, b, scheme)
			const size = 8 << 20
			go func() {
				st, err := out.OpenBulk(t.Context())
				if err != nil {
					return
				}
				defer st.Close()
				st.Write(bytes.Repeat([]byte{0xAB}, size))
			}()
			st, err := in.AcceptBulk(t.Context())
			if err != nil {
				t.Fatal(err)
			}
			// While the bulk stream is mid-transfer and unread, control
			// messages must still get through.
			if err := out.Control().SendData("ping", 1, nil); err != nil {
				t.Fatal(err)
			}
			if m, err := in.Control().Receive(); err != nil || m.Type != "ping" {
				t.Fatalf("control blocked behind bulk: %+v %v", m, err)
			}
			n, err := io.Copy(io.Discard, st)
			if err != nil || n != size {
				t.Fatalf("bulk: %d bytes, %v", n, err)
			}
		})
	}
}

func TestCloseNotifiesPeer(t *testing.T) {
	a, b := newNode(t, "alice", loopback()...), newNode(t, "bob", loopback()...)
	out, in := connect(t, a, b, SchemeQUIC)
	out.Close("bye")
	select {
	case <-in.Done():
	case <-time.After(5 * time.Second):
		t.Fatal("peer did not notice close")
	}
	if out.Err() == nil || in.Err() == nil {
		t.Fatal("Err() nil after close")
	}
}

// TestNonQUICPacketsShareSocket proves STUN can use the QUIC listener socket:
// a non-QUIC datagram sent to the QUIC port is readable via PacketConn, and
// replies leave from that same port.
func TestNonQUICPacketsShareSocket(t *testing.T) {
	a := newNode(t, "alice", "quic://127.0.0.1:0")
	pc := a.tr.PacketConn("4")
	if pc == nil {
		t.Fatal("no IPv4 packet conn")
	}
	if pc.Close() == nil {
		t.Fatal("closing the shared packet conn must be refused")
	}
	qaddr, _ := net.ResolveUDPAddr("udp", strings.TrimPrefix(a.addr(SchemeQUIC), "quic://"))
	client, err := net.DialUDP("udp", nil, qaddr)
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	stunLike := []byte{0x00, 0x01, 0x00, 0x00, 0x21, 0x12, 0xA4, 0x42} // binding request header start
	// quic-go drops non-QUIC packets that arrive before anyone reads, so start
	// reading first (as a STUN client does) and resend until one lands.
	type result struct {
		b    []byte
		from net.Addr
		err  error
	}
	got := make(chan result, 1)
	go func() {
		pc.SetReadDeadline(time.Now().Add(5 * time.Second))
		buf := make([]byte, 64)
		n, from, err := pc.ReadFrom(buf)
		got <- result{buf[:n], from, err}
	}()
	var r result
	for r.err == nil && r.b == nil {
		client.Write(stunLike)
		select {
		case r = <-got:
		case <-time.After(100 * time.Millisecond):
		}
	}
	if r.err != nil || !bytes.Equal(r.b, stunLike) {
		t.Fatalf("ReadFrom: %x %v", r.b, r.err)
	}
	from := r.from
	buf := make([]byte, 64)
	if _, err := pc.WriteTo([]byte{0x01, 0x01}, from); err != nil {
		t.Fatal(err)
	}
	client.SetReadDeadline(time.Now().Add(5 * time.Second))
	n, src, err := client.ReadFromUDP(buf)
	if err != nil || n != 2 {
		t.Fatalf("reply: %v", err)
	}
	if src.Port != qaddr.Port {
		t.Fatalf("reply came from port %d, want the QUIC port %d", src.Port, qaddr.Port)
	}
}

// TestDialReusesListenerSocket: outbound QUIC must leave from our listening
// port so the NAT mapping found by STUN is the one peers see.
func TestDialReusesListenerSocket(t *testing.T) {
	a, b := newNode(t, "alice", "quic://127.0.0.1:0"), newNode(t, "bob", loopback()...)
	out, in := connect(t, a, b, SchemeQUIC)
	_ = out
	listen, _ := ParseAddr(a.addr(SchemeQUIC))
	if got := in.RemoteAddr().(*net.UDPAddr).Port; got != listen.Port {
		t.Fatalf("dial came from port %d, want listen port %d", got, listen.Port)
	}
}

func TestBusyPortFallsBack(t *testing.T) {
	busy, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer busy.Close()
	port := busy.Addr().(*net.TCPAddr).Port
	n := newNode(t, "alice", fmt.Sprintf("tcp://127.0.0.1:%d", port))
	got, _ := ParseAddr(n.addr(SchemeTCP))
	if got.Port == port || got.Port == 0 {
		t.Fatalf("expected fallback to a different ephemeral port, got %d", got.Port)
	}
}

func TestParseAddr(t *testing.T) {
	for _, bad := range []string{"udp://1.2.3.4:1", "quic://1.2.3.4", "quic://1.2.3.4:99999", "tcp//x"} {
		if _, err := ParseAddr(bad); err == nil {
			t.Errorf("ParseAddr(%q) accepted", bad)
		}
	}
	a, err := ParseAddr("quic://[::1]:22")
	if err != nil || a.family() != "6" || a.network() != "udp6" {
		t.Fatalf("%+v %v", a, err)
	}
}

func TestExportKeyingMaterialMatches(t *testing.T) {
	for _, scheme := range []string{"quic", "tcp"} {
		t.Run(scheme, func(t *testing.T) {
			out, in := connect(t, newNode(t, "a", loopback()...), newNode(t, "b", loopback()...), scheme)
			x, err1 := out.ExportKeyingMaterial("lapis-p2p test", nil, 32)
			y, err2 := in.ExportKeyingMaterial("lapis-p2p test", nil, 32)
			if err1 != nil || err2 != nil || !bytes.Equal(x, y) || len(x) != 32 {
				t.Fatalf("exporter mismatch: %x %v / %x %v", x, err1, y, err2)
			}
			z, _ := out.ExportKeyingMaterial("other label", nil, 32)
			if bytes.Equal(x, z) {
				t.Fatal("label not bound")
			}
		})
	}
}

// TestRelayedStream runs the relay code path over an in-memory pipe, which is
// what a relay session looks like to each end: an opaque byte stream.
func TestRelayedStream(t *testing.T) {
	a, b := newNode(t, "a", loopback()...), newNode(t, "b", loopback()...)
	a.trust(b.id.DeviceID())
	b.trust(a.id.DeviceID())
	ra, rb := net.Pipe()
	inc := make(chan *Conn, 1)
	go func() {
		c, err := b.tr.AcceptRelayed(t.Context(), rb)
		if err != nil {
			t.Error(err)
		}
		inc <- c
	}()
	out, err := a.tr.DialRelayed(t.Context(), ra, b.id.DeviceID())
	if err != nil {
		t.Fatal(err)
	}
	in := <-inc
	if in == nil {
		t.FailNow()
	}
	defer out.Close("done")
	defer in.Close("done")
	if out.Transport() != SchemeRelay || in.Transport() != SchemeRelay || out.SupportsDatagrams() {
		t.Fatalf("kinds %s/%s datagrams=%v", out.Transport(), in.Transport(), out.SupportsDatagrams())
	}
	// Mesh packets over a relay always take the framed stream.
	if err := out.SendPacket(bytes.Repeat([]byte{7}, 1400)); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	if p, err := in.ReceivePacket(ctx); err != nil || len(p) != 1400 {
		t.Fatalf("packet over relay: %d %v", len(p), err)
	}

	// Pinning still applies: expecting the wrong device fails.
	ra2, rb2 := net.Pipe()
	go b.tr.AcceptRelayed(t.Context(), rb2)
	if _, err := a.tr.DialRelayed(t.Context(), ra2, a.id.DeviceID()); err == nil {
		t.Fatal("relayed dial accepted the wrong device")
	}
}

func TestHelloFeatures(t *testing.T) {
	for _, scheme := range []string{SchemeQUIC, SchemeTCP} {
		t.Run(scheme, func(t *testing.T) {
			// Raw, unsorted, duplicated and partly invalid: the receiver sanitizes.
			a := newNodeFeatures(t, "alice", []string{"transfer", "app.messages", "transfer", "Bad Name"}, loopback()...)
			b := newNode(t, "bob", loopback()...)
			out, in := connect(t, a, b, scheme)
			// in is bob's end and sees alice's hello; out is alice's end and sees bob's.
			want := []string{"app.messages", "transfer"}
			if got := in.Features(); !slices.Equal(got, want) {
				t.Fatalf("features = %v, want %v", got, want)
			}
			if !in.HasFeature("transfer") || !in.HasFeature("app.messages") || in.HasFeature("nope") {
				t.Fatal("HasFeature wrong")
			}
			got := in.Features()
			got[0] = "zzz"
			if !in.HasFeature("app.messages") || in.HasFeature("zzz") {
				t.Fatal("Features did not return a clone")
			}
			if out.Features() != nil || out.HasFeature("transfer") {
				t.Fatalf("peer without features reports %v", out.Features())
			}
		})
	}
}

func TestHelloWithoutFeaturesIsNone(t *testing.T) {
	var old Hello
	if err := json.Unmarshal([]byte(`{"deviceName":"old","version":"v0.1.0","tier":"core"}`), &old); err != nil {
		t.Fatal(err)
	}
	if old.Features != nil {
		t.Fatalf("features = %v", old.Features)
	}
	var fwd Hello
	if err := json.Unmarshal([]byte(`{"deviceName":"new","version":"v0.2.0","features":["transfer"],"future":1}`), &fwd); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(fwd.Features, []string{"transfer"}) {
		t.Fatalf("features = %v", fwd.Features)
	}
	b, err := json.Marshal(Hello{DeviceName: "x"})
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(b), "features") {
		t.Fatalf("hello without features marshals %s", b)
	}
}

func TestCleanFeatures(t *testing.T) {
	many := make([]string, 0, 70)
	for i := range 70 {
		many = append(many, fmt.Sprintf("f%02d", i))
	}
	tests := []struct {
		name string
		in   []string
		want []string
	}{
		{"nil", nil, nil},
		{"empty", []string{}, nil},
		{"dupes and order", []string{"b", "a", "b", "a"}, []string{"a", "b"}},
		{"invalid dropped", []string{"", "Upper", "has space", ".lead", "-lead", strings.Repeat("a", 65), "caf\u00e9", "ctl\x01", "ok"}, []string{"ok"}},
		{"max length kept", []string{strings.Repeat("a", 64)}, []string{strings.Repeat("a", 64)}},
		{"valid examples", []string{"transfer.tag", "share.index", "pair.intent", "app.messages"}, []string{"app.messages", "pair.intent", "share.index", "transfer.tag"}},
		{"cap", many, many[:64]},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			orig := slices.Clone(tt.in)
			got := CleanFeatures(tt.in)
			if !reflect.DeepEqual(got, tt.want) {
				t.Fatalf("got %v, want %v", got, tt.want)
			}
			if !reflect.DeepEqual(tt.in, orig) {
				t.Fatal("input was modified")
			}
		})
	}
}
