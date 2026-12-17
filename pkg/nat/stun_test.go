// Copyright (C) 2026 The lapis-p2p Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package nat

import (
	"context"
	"net"
	"net/netip"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/omgitsyasir/lapis-p2p/internal/netutil/nettest"
	"github.com/omgitsyasir/lapis-p2p/pkg/events"
	"github.com/omgitsyasir/lapis-p2p/pkg/identity"
	"github.com/omgitsyasir/lapis-p2p/pkg/transport"
)

// RFC 5769 §2.2: sample IPv4 Binding response (mapped 192.0.2.1:32853).
var rfc5769IPv4Response = []byte{
	0x01, 0x01, 0x00, 0x3c, 0x21, 0x12, 0xa4, 0x42,
	0xb7, 0xe7, 0xa7, 0x01, 0xbc, 0x34, 0xd6, 0x86, 0xfa, 0x87, 0xdf, 0xae,
	0x80, 0x22, 0x00, 0x0b, 0x74, 0x65, 0x73, 0x74, 0x20, 0x76, 0x65, 0x63, 0x74, 0x6f, 0x72, 0x20,
	0x00, 0x20, 0x00, 0x08, 0x00, 0x01, 0xa1, 0x47, 0xe1, 0x12, 0xa6, 0x43,
	0x00, 0x08, 0x00, 0x14, 0x2b, 0x91, 0xf5, 0x99, 0xfd, 0x9e, 0x90, 0xc3,
	0x8c, 0x74, 0x89, 0xf9, 0x2a, 0xf9, 0xba, 0x53, 0xf0, 0x6b, 0xe7, 0xd7,
	0x80, 0x28, 0x00, 0x04, 0xc0, 0x7d, 0x4c, 0x96,
}

func TestParseRFC5769Vector(t *testing.T) {
	id, ap, err := parseBindingResponse(rfc5769IPv4Response)
	if err != nil {
		t.Fatal(err)
	}
	if ap != netip.MustParseAddrPort("192.0.2.1:32853") {
		t.Fatalf("mapped %v", ap)
	}
	if id != (txID{0xb7, 0xe7, 0xa7, 0x01, 0xbc, 0x34, 0xd6, 0x86, 0xfa, 0x87, 0xdf, 0xae}) {
		t.Fatalf("txid %x", id)
	}
}

func TestSTUNRoundTripAndRejects(t *testing.T) {
	for _, s := range []string{"198.51.100.9:4242", "[2001:db8::7]:65000"} {
		want := netip.MustParseAddrPort(s)
		id, _ := bindingRequest()
		gotID, got, err := parseBindingResponse(encodeBindingSuccess(id, want))
		if err != nil || got != want || gotID != id {
			t.Fatalf("%s: %v %v", s, got, err)
		}
	}
	_, req := bindingRequest()
	bad := map[string][]byte{
		"request, not response": req,
		"quic-like first byte":  append([]byte{0xC0}, rfc5769IPv4Response[1:]...),
		"short":                 rfc5769IPv4Response[:10],
		"length overflow":       append(append([]byte{}, rfc5769IPv4Response[:2]...), append([]byte{0x01, 0x00}, rfc5769IPv4Response[4:]...)...),
		"wrong cookie":          append(append([]byte{}, rfc5769IPv4Response[:4]...), append([]byte{1, 2, 3, 4}, rfc5769IPv4Response[8:]...)...),
	}
	for name, b := range bad {
		if _, _, err := parseBindingResponse(b); err == nil {
			t.Errorf("%s accepted", name)
		}
	}
}

// stunServer answers Binding requests with the source address it saw.
func stunServer(t *testing.T) string {
	t.Helper()
	addr, _ := countingSTUNServer(t)
	return addr
}

// countingSTUNServer is stunServer plus a counter of valid Binding requests.
func countingSTUNServer(t *testing.T) (string, *atomic.Int64) {
	t.Helper()
	hits := new(atomic.Int64)
	pc, err := net.ListenPacket("udp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { pc.Close() })
	go func() {
		buf := make([]byte, 1500)
		for {
			n, from, err := pc.ReadFrom(buf)
			if err != nil {
				return
			}
			if n < stunHeaderLen || buf[1] != 0x01 || buf[0] != 0 {
				continue
			}
			hits.Add(1)
			var id txID
			copy(id[:], buf[8:20])
			src := netip.MustParseAddrPort(from.String())
			pc.WriteTo(encodeBindingSuccess(id, src), from)
		}
	}()
	return pc.LocalAddr().String(), hits
}

// silentUDP is a UDP socket that never answers.
func silentUDP(t *testing.T) string {
	t.Helper()
	pc, err := net.ListenPacket("udp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { pc.Close() })
	return pc.LocalAddr().String()
}

func newTransport(t *testing.T) (*transport.Transport, identity.DeviceID) {
	t.Helper()
	id, err := identity.Generate()
	if err != nil {
		t.Fatal(err)
	}
	tr, err := transport.New(transport.Options{
		Identity: id, Listen: []string{"quic://127.0.0.1:0"},
		Authorize: func(identity.DeviceID, bool) error { return nil },
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { tr.Close() })
	return tr, id.DeviceID()
}

// TestSTUNOverSharedQUICSocket proves STUN goes out from the QUIC
// listener's port (what the server sees is that port) while QUIC traffic on
// the same socket keeps working.
func TestSTUNOverSharedQUICSocket(t *testing.T) {
	a, _ := newTransport(t)
	b, bID := newTransport(t)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	accepted := make(chan *transport.Conn, 4)
	go b.Serve(ctx, func(c *transport.Conn) { accepted <- c })
	go a.Serve(ctx, func(c *transport.Conn) { c.Close("unexpected") })

	bus := events.NewBus()
	sub := bus.Subscribe(16, string(events.NATChanged))
	// The first server never answers; the client must fall through to the next.
	dead := "127.0.0.1:1"
	svc := New(Options{Sockets: a, STUNServers: []string{dead, stunServer(t)}, Bus: bus, STUNInterval: time.Hour})
	done := make(chan struct{})
	go func() { svc.Run(ctx); close(done) }()

	var ev events.Event
	select {
	case ev = <-sub.C():
	case <-time.After(15 * time.Second):
		t.Fatal("no nat.changed event")
	}
	got := ev.Data.(events.NATChangedData).ExternalAddresses
	quicAddr := a.ListenAddrs()[0]
	if !slices.Equal(got, []string{quicAddr}) {
		t.Fatalf("STUN mapped %v, want the QUIC listener %s", got, quicAddr)
	}
	if pa := svc.PunchAddrs(); !slices.Equal(pa, []string{quicAddr}) {
		t.Fatalf("punch addrs %v", pa)
	}
	if m := svc.Mappings(); len(m) != 1 || m[0].Method != "stun" || m[0].Internal != strings.TrimPrefix(quicAddr, "quic://") {
		t.Fatalf("mappings %+v", m)
	}

	// QUIC dials on the same socket while the STUN reader is running.
	c, err := a.Dial(ctx, b.ListenAddrs()[0], bID)
	if err != nil {
		t.Fatalf("QUIC dial while STUN runs: %v", err)
	}
	c.Close("done")
	select {
	case <-accepted:
	case <-time.After(5 * time.Second):
		t.Fatal("no QUIC connection accepted")
	}
	cancel()
	<-done
}

// flakySockets claims an IPv6 QUIC family whose listener is already gone.
type flakySockets struct{ *transport.Transport }

func (f flakySockets) QUICFamilies() []string { return append(f.Transport.QUICFamilies(), "6") }

func TestSTUNWithSkippedFamilyListener(t *testing.T) {
	id, err := identity.Generate()
	if err != nil {
		t.Fatal(err)
	}
	tr, err := transport.New(transport.Options{
		Identity: id, Listen: []string{"quic://127.0.0.1:0", "quic://[::1]:0"},
		Authorize: func(identity.DeviceID, bool) error { return nil },
		BindHook: func(network, _ string) error {
			if strings.HasSuffix(network, "6") {
				return nettest.FamilyUnsupported()
			}
			return nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { tr.Close() })
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	go tr.Serve(ctx, func(c *transport.Conn) { c.Close("unexpected") })

	bus := events.NewBus()
	sub := bus.Subscribe(16, string(events.NATChanged))
	// QUICFamilies lists "6" but PacketConn("6") is nil: must not panic.
	svc := New(Options{Sockets: flakySockets{tr}, STUNServers: []string{stunServer(t)}, Bus: bus, STUNInterval: time.Hour})
	done := make(chan struct{})
	go func() { svc.Run(ctx); close(done) }()
	select {
	case <-sub.C():
	case <-time.After(15 * time.Second):
		t.Fatal("no nat.changed event")
	}
	quicAddr := tr.ListenAddrs()[0]
	if pa := svc.PunchAddrs(); !slices.Equal(pa, []string{quicAddr}) {
		t.Fatalf("punch addrs %v, want only %s", pa, quicAddr)
	}
	if m := svc.Mappings(); len(m) != 1 || m[0].Method != "stun" {
		t.Fatalf("mappings %+v", m)
	}
	cancel()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("Run did not stop")
	}
}

// liveRig runs a nat.Service over a fresh QUIC transport with a long STUN
// interval, so only list changes trigger queries.
type liveRig struct {
	svc    *Service
	quic   string
	sub    *events.Subscription
	cancel context.CancelFunc
	done   chan struct{}
}

func newLiveRig(t *testing.T, servers []string) *liveRig {
	t.Helper()
	tr, _ := newTransport(t)
	ctx, cancel := context.WithCancel(t.Context())
	go tr.Serve(ctx, func(c *transport.Conn) { c.Close("unexpected") })
	bus := events.NewBus()
	r := &liveRig{
		sub:    bus.Subscribe(16, string(events.NATChanged)),
		quic:   tr.ListenAddrs()[0],
		cancel: cancel,
		done:   make(chan struct{}),
	}
	r.svc = New(Options{Sockets: tr, STUNServers: servers, Bus: bus, STUNInterval: time.Hour})
	go func() { r.svc.Run(ctx); close(r.done) }()
	t.Cleanup(func() { cancel(); <-r.done })
	return r
}

func (r *liveRig) next(t *testing.T, within time.Duration) []string {
	t.Helper()
	select {
	case ev := <-r.sub.C():
		return ev.Data.(events.NATChangedData).ExternalAddresses
	case <-time.After(within):
		t.Fatal("no nat.changed event")
		return nil
	}
}

func (r *liveRig) expectQuiet(t *testing.T, d time.Duration) {
	t.Helper()
	select {
	case ev := <-r.sub.C():
		t.Fatalf("unexpected nat.changed %+v", ev.Data)
	case <-time.After(d):
	}
}

func TestSTUNServersLiveStartFromEmpty(t *testing.T) {
	r := newLiveRig(t, nil)
	r.expectQuiet(t, 300*time.Millisecond)
	if pa := r.svc.PunchAddrs(); len(pa) != 0 {
		t.Fatalf("punch addrs %v with no servers", pa)
	}
	addr, _ := countingSTUNServer(t)
	r.svc.SetSTUNServers([]string{addr})
	if got := r.next(t, 10*time.Second); !slices.Equal(got, []string{r.quic}) {
		t.Fatalf("mapped %v, want %s", got, r.quic)
	}
	if pa := r.svc.PunchAddrs(); !slices.Equal(pa, []string{r.quic}) {
		t.Fatalf("punch addrs %v", pa)
	}
	if m := r.svc.Mappings(); len(m) != 1 || m[0].Method != "stun" {
		t.Fatalf("mappings %+v", m)
	}
}

func TestSTUNServersLiveRequeriesOnChange(t *testing.T) {
	a, _ := countingSTUNServer(t)
	b, bHits := countingSTUNServer(t)
	r := newLiveRig(t, []string{a})
	r.next(t, 10*time.Second)

	r.svc.SetSTUNServers([]string{b})
	deadline := time.Now().Add(3 * time.Second)
	for bHits.Load() < 1 {
		if time.Now().After(deadline) {
			t.Fatal("the new server was not queried at once")
		}
		time.Sleep(10 * time.Millisecond)
	}
	if pa := r.svc.PunchAddrs(); !slices.Equal(pa, []string{r.quic}) {
		t.Fatalf("mapping lost across a list change: %v", pa)
	}
	time.Sleep(200 * time.Millisecond)
	before := bHits.Load()
	r.svc.SetSTUNServers([]string{b}) // identical: no-op
	time.Sleep(300 * time.Millisecond)
	if after := bHits.Load(); after != before {
		t.Fatalf("an identical list re-queried (%d -> %d)", before, after)
	}
}

func TestSTUNServersLiveEmptyDropsResults(t *testing.T) {
	a, hits := countingSTUNServer(t)
	r := newLiveRig(t, []string{a})
	r.next(t, 10*time.Second)

	r.svc.SetSTUNServers(nil)
	if ea := r.svc.ExternalAddresses(); len(ea) != 0 {
		t.Fatalf("external %v after emptying", ea)
	}
	if pa := r.svc.PunchAddrs(); len(pa) != 0 {
		t.Fatalf("punch %v after emptying", pa)
	}
	if m := r.svc.Mappings(); len(m) != 0 {
		t.Fatalf("mappings %+v after emptying", m)
	}
	if got := r.next(t, 3*time.Second); got == nil || len(got) != 0 {
		t.Fatalf("nat.changed addresses %#v, want empty non-nil", got)
	}
	time.Sleep(200 * time.Millisecond)
	before := hits.Load()
	time.Sleep(300 * time.Millisecond)
	if hits.Load() != before {
		t.Fatal("server still queried with an empty list")
	}

	r.svc.SetSTUNServers([]string{a}) // reader restarts
	if got := r.next(t, 10*time.Second); !slices.Equal(got, []string{r.quic}) {
		t.Fatalf("restored %v, want %s", got, r.quic)
	}
}

func TestSTUNServersLiveAbortsInFlightQuery(t *testing.T) {
	r := newLiveRig(t, []string{silentUDP(t)})
	time.Sleep(200 * time.Millisecond) // the query is in flight
	good, _ := countingSTUNServer(t)
	r.svc.SetSTUNServers([]string{good})
	if got := r.next(t, 3*time.Second); !slices.Equal(got, []string{r.quic}) {
		t.Fatalf("mapped %v, want %s", got, r.quic)
	}
	if pa := r.svc.PunchAddrs(); !slices.Equal(pa, []string{r.quic}) {
		t.Fatalf("punch addrs %v", pa)
	}
}

func TestSTUNServersLiveRunStopsCleanly(t *testing.T) {
	good, _ := countingSTUNServer(t)
	before := runtime.NumGoroutine()
	for _, initial := range [][]string{nil, {good}} {
		tr, _ := newTransport(t)
		ctx, cancel := context.WithCancel(t.Context())
		svc := New(Options{Sockets: tr, STUNServers: initial, STUNInterval: time.Hour})
		done := make(chan struct{})
		go func() { svc.Run(ctx); close(done) }()
		time.Sleep(100 * time.Millisecond)
		svc.SetSTUNServers([]string{good})
		svc.SetSTUNServers(nil)
		svc.SetSTUNServers([]string{silentUDP(t)})
		time.Sleep(100 * time.Millisecond)
		cancel()
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			t.Fatal("Run did not stop")
		}
		finished := make(chan struct{})
		go func() { svc.SetSTUNServers([]string{good}); svc.SetSTUNServers(nil); close(finished) }()
		select {
		case <-finished:
		case <-time.After(2 * time.Second):
			t.Fatal("SetSTUNServers blocked after Run returned")
		}
		tr.Close()
	}
	deadline := time.Now().Add(3 * time.Second)
	for runtime.NumGoroutine() > before+2 {
		if time.Now().After(deadline) {
			t.Fatalf("goroutines %d, was %d before", runtime.NumGoroutine(), before)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

// Concurrent changes must never leave the last nat.changed one step stale.
func TestNATChangedLastEventIsCurrent(t *testing.T) {
	bus := events.NewBus()
	sub := bus.Subscribe(64, string(events.NATChanged))
	defer sub.Close()
	svc := New(Options{Sockets: fakeSockets{}, Bus: bus})
	var last []string
	for round := range 500 {
		var wg sync.WaitGroup
		for i := range 8 {
			wg.Go(func() {
				ip := netip.AddrFrom4([4]byte{203, 0, 113, byte(i + 1)})
				svc.setMappings([]mapping{{method: "upnp", protocol: "udp", external: netip.AddrPortFrom(ip, uint16(round+1))}})
			})
		}
		wg.Wait()
		for drained := false; !drained; {
			select {
			case ev := <-sub.C():
				last = ev.Data.(events.NATChangedData).ExternalAddresses
			default:
				drained = true
			}
		}
		if want := svc.ExternalAddresses(); !slices.Equal(last, want) {
			t.Fatalf("round %d: last event %v, current %v", round, last, want)
		}
	}
}
