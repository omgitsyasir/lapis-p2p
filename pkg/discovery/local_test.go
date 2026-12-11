// Copyright (C) 2026 The lapis-p2p Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package discovery

import (
	"context"
	"encoding/binary"
	"fmt"
	"math/rand/v2"
	"net"
	"net/netip"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/omgitsyasir/lapis-p2p/pkg/events"
	"github.com/omgitsyasir/lapis-p2p/pkg/identity"
)

// hub is an in-memory multicast group. Like real multicast with loopback
// enabled, senders also receive their own packets.
type hub struct {
	mu      sync.Mutex
	members []*memBeacon
}

type memBeacon struct {
	h   *hub
	src *net.UDPAddr
	in  chan []byte
}

func (h *hub) join(ip string) *memBeacon {
	b := &memBeacon{h: h, src: &net.UDPAddr{IP: net.ParseIP(ip), Port: 40000}, in: make(chan []byte, 64)}
	h.mu.Lock()
	h.members = append(h.members, b)
	h.mu.Unlock()
	return b
}

func (b *memBeacon) Send(p []byte) error {
	b.h.mu.Lock()
	defer b.h.mu.Unlock()
	for _, m := range b.h.members {
		select {
		case m.in <- append([]byte(nil), p...):
		default:
		}
	}
	return nil
}

// Recv strips the sender stamp added by stampedBeacon.
func (b *memBeacon) Recv(ctx context.Context) ([]byte, net.Addr, error) {
	select {
	case p := <-b.in:
		return p[6:], decodeSrc(p), nil
	case <-ctx.Done():
		return nil, nil, ctx.Err()
	}
}

func (b *memBeacon) Close() error { return nil }

// The hub prefixes each packet with the sender's IPv4 address (4 bytes) and
// port (2 bytes) so Recv can report a source.
type stampedBeacon struct{ *memBeacon }

func (s stampedBeacon) Send(p []byte) error {
	hdr := make([]byte, 6, 6+len(p))
	copy(hdr, s.src.IP.To4())
	binary.BigEndian.PutUint16(hdr[4:], uint16(s.src.Port))
	return s.memBeacon.Send(append(hdr, p...))
}

func decodeSrc(p []byte) net.Addr {
	return &net.UDPAddr{IP: net.IP(p[:4]), Port: int(binary.BigEndian.Uint16(p[4:6]))}
}

type testPeer struct {
	id    identity.DeviceID
	local *Local
	bus   *events.Bus
	sub   *events.Subscription
}

func newID(t *testing.T) identity.DeviceID {
	t.Helper()
	id, err := identity.Generate()
	if err != nil {
		t.Fatal(err)
	}
	return id.DeviceID()
}

func startPeer(t *testing.T, h *hub, ip string, interval time.Duration, addrs ...string) (*testPeer, context.CancelFunc) {
	t.Helper()
	p := &testPeer{id: newID(t), bus: events.NewBus()}
	p.sub = p.bus.Subscribe(64)
	p.local = NewLocal(Options{
		Self:      p.id,
		Interval:  interval,
		Addresses: func() []string { return addrs },
		Bus:       p.bus,
		beacons:   []beacon{stampedBeacon{h.join(ip)}},
	})
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { p.local.Run(ctx); close(done) }()
	stop := func() { cancel(); <-done }
	t.Cleanup(stop)
	return p, stop
}

func waitEvent(t *testing.T, s *events.Subscription, typ events.Type, timeout time.Duration) events.Event {
	t.Helper()
	deadline := time.After(timeout)
	for {
		select {
		case ev := <-s.C():
			if ev.Type == typ {
				return ev
			}
		case <-deadline:
			t.Fatalf("no %s event within %v", typ, timeout)
		}
	}
}

func TestMutualDiscovery(t *testing.T) {
	h := &hub{}
	a, _ := startPeer(t, h, "192.0.2.1", time.Hour, "quic://0.0.0.0:1111", "tcp://0.0.0.0:1111")
	b, _ := startPeer(t, h, "192.0.2.2", time.Hour, "quic://0.0.0.0:2222")

	// With an hour-long interval, discovery within a second proves that a new
	// device triggers an immediate answering announcement.
	ev := waitEvent(t, a.sub, events.PeerDiscovered, time.Second)
	d := ev.Data.(events.PeerDiscoveredData)
	if d.DeviceID != b.id.String() || d.Source != "lan" {
		t.Fatalf("a discovered %+v", d)
	}
	waitEvent(t, b.sub, events.PeerDiscovered, time.Second)

	got := a.local.Lookup(b.id)
	if len(got) == 0 || got[0] != "quic://192.0.2.2:2222" {
		t.Fatalf("unspecified host not replaced by source address: %v", got)
	}
	if addrs := b.local.Lookup(a.id); !slices.Contains(addrs, "tcp://192.0.2.1:1111") {
		t.Fatalf("b's view of a: %v", addrs)
	}
	if a.local.Lookup(a.id) != nil {
		t.Fatal("a cached itself")
	}
}

func TestRestartAndLost(t *testing.T) {
	h := &hub{}
	a, _ := startPeer(t, h, "192.0.2.1", 50*time.Millisecond, "quic://0.0.0.0:1111")
	b, stopB := startPeer(t, h, "192.0.2.2", 50*time.Millisecond, "quic://0.0.0.0:2222")
	waitEvent(t, a.sub, events.PeerDiscovered, time.Second)

	// Same device, new instance (a daemon restart): discovered again at once.
	b2 := NewLocal(Options{Self: b.id, Interval: 50 * time.Millisecond,
		Addresses: func() []string { return []string{"quic://0.0.0.0:3333"} },
		beacons:   []beacon{stampedBeacon{h.join("192.0.2.2")}}})
	stopB()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { b2.Run(ctx); close(done) }()
	ev := waitEvent(t, a.sub, events.PeerDiscovered, time.Second)
	if addrs := ev.Data.(events.PeerDiscoveredData).Addresses; addrs[0] != "quic://192.0.2.2:3333" {
		t.Fatalf("restart not detected with new addresses: %v", addrs)
	}
	cancel()
	<-done

	// No more announcements: lost after 3 intervals.
	lost := waitEvent(t, a.sub, events.PeerLost, 2*time.Second)
	if lost.Data.(events.PeerLostData).DeviceID != b.id.String() {
		t.Fatal("wrong device lost")
	}
	if a.local.Lookup(b.id) != nil {
		t.Fatal("lost device still cached")
	}
}

func TestForeignPacketsIgnored(t *testing.T) {
	l := NewLocal(Options{Self: newID(t)})
	src := &net.UDPAddr{IP: net.ParseIP("192.0.2.9"), Port: 1}
	other := newID(t)
	body := fmt.Sprintf(`{"id":%q,"addresses":["quic://0.0.0.0:1"],"instance":1}`, other)
	packet := func(magic uint32, ver byte) []byte {
		p := make([]byte, 5)
		binary.BigEndian.PutUint32(p, magic)
		p[4] = ver
		return append(p, body...)
	}
	for name, pkt := range map[string][]byte{
		"syncthing magic": packet(0x2EA7D90B, 1),
		"future version":  packet(Magic, 2),
		"short":           {0x4C, 0x50},
		"garbage json":    append(packet(Magic, 1)[:5], "{nope"...),
	} {
		l.handle(pkt, src)
		if len(l.Entries()) != 0 {
			t.Fatalf("%s accepted", name)
		}
	}
	l.handle(packet(Magic, 1), src)
	if len(l.Entries()) != 1 {
		t.Fatal("valid packet rejected")
	}
}

func TestResolveAddresses(t *testing.T) {
	src := mustAddr("192.0.2.7")
	got := resolveAddresses([]string{
		"quic://0.0.0.0:1",      // → source
		"tcp://[::]:2",          // dual stack → source
		"quic://127.0.0.1:3",    // loopback from a remote host: dropped
		"quic://198.51.100.4:4", // verbatim
		"quic://example.com:5",  // hostnames not accepted from the LAN
		"udp://192.0.2.7:6",     // bad scheme
		"tcp://198.51.100.4:0",  // port 0
		"quic://198.51.100.4:4", // duplicate
	}, src)
	want := []string{"quic://192.0.2.7:1", "tcp://192.0.2.7:2", "quic://198.51.100.4:4"}
	if !slices.Equal(got, want) {
		t.Fatalf("got %v, want %v", got, want)
	}
	// From our own machine, loopback addresses are usable.
	if got := resolveAddresses([]string{"quic://127.0.0.1:3"}, mustAddr("127.0.0.1")); len(got) != 1 {
		t.Fatalf("own loopback dropped: %v", got)
	}
}

func TestPacketSizeBounded(t *testing.T) {
	var many []string
	for i := range 200 {
		many = append(many, fmt.Sprintf("quic://198.51.100.%d:%d", i%250, 10000+i))
	}
	l := NewLocal(Options{Self: newID(t), Addresses: func() []string { return many }})
	pkt, ok := l.packet()
	if !ok || len(pkt) > maxPacket {
		t.Fatalf("packet %d bytes (ok=%v)", len(pkt), ok)
	}
}

// TestLoopbackEnabled guards against net.ListenMulticastUDP's default
// (loopback off on the receive socket), which hides same-host senders on
// Windows. Checked on every OS because the default is applied everywhere.
func TestLoopbackEnabled(t *testing.T) {
	if len(multicastInterfaces()) == 0 {
		t.Skip("no multicast-capable interface")
	}
	for _, group := range []string{"239.192.152.149", "[ff12::4c50:3250]"} {
		b, err := newMulticast(fmt.Sprintf("%s:%d", group, 30000+rand.IntN(20000)))
		if err != nil {
			t.Logf("%s: %v", group, err)
			continue
		}
		for name, c := range map[string]net.PacketConn{"recv": b.recv, "send": b.send} {
			on, err := loopback(c, b.v6)
			if err != nil || !on {
				t.Errorf("%s %s socket: loopback=%v err=%v", group, name, on, err)
			}
		}
		b.Close()
	}
}

// TestRealMulticast sends over the OS multicast stack on a random port.
func TestRealMulticast(t *testing.T) {
	if len(multicastInterfaces()) == 0 {
		t.Skip("no multicast-capable interface")
	}
	for _, group := range []string{"239.192.152.149", "[ff12::4c50:3250]"} {
		t.Run(group, func(t *testing.T) {
			addr := fmt.Sprintf("%s:%d", group, 30000+rand.IntN(20000))
			rx, err := newMulticast(addr)
			if err != nil {
				t.Skipf("multicast unavailable: %v", err)
			}
			defer rx.Close()
			tx, err := newMulticast(addr)
			if err != nil {
				t.Fatal(err)
			}
			defer tx.Close()
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			got := make(chan []byte, 1)
			go func() {
				for {
					p, _, err := rx.Recv(ctx)
					if err != nil {
						return
					}
					if string(p) == "hello" {
						got <- p
						return
					}
				}
			}()
			for {
				if err := tx.Send([]byte("hello")); err != nil {
					t.Skipf("multicast send failed: %v", err)
				}
				select {
				case <-got:
					return
				case <-ctx.Done():
					// Not a skip: daemons on one host depend on loopback
					// (this is what caught the Windows receive-side bug).
					t.Fatal("multicast packet not delivered to a receiver on the same host")
				case <-time.After(200 * time.Millisecond):
				}
			}
		})
	}
}

func mustAddr(s string) netip.Addr { return netip.MustParseAddr(s) }

func TestPairTagAdvertised(t *testing.T) {
	h := &hub{}
	a, _ := startPeer(t, h, "192.0.2.1", time.Hour, "quic://0.0.0.0:1111")
	b, _ := startPeer(t, h, "192.0.2.2", time.Hour, "quic://0.0.0.0:2222")
	waitEvent(t, b.sub, events.PeerDiscovered, time.Second)
	a.local.SetPairTag("room-tag")
	deadline := time.Now().Add(5 * time.Second)
	for len(b.local.FindPair("room-tag")) == 0 {
		if time.Now().After(deadline) {
			t.Fatal("pair tag not seen")
		}
		time.Sleep(10 * time.Millisecond)
	}
	if e := b.local.FindPair("room-tag")[0]; e.DeviceID != a.id || e.Addresses[0] != "quic://192.0.2.1:1111" {
		t.Fatalf("entry %+v", e)
	}
	if len(b.local.FindPair("other")) != 0 || len(b.local.FindPair("")) != 0 {
		t.Fatal("matched the wrong tag")
	}
	a.local.SetPairTag("")
	for len(b.local.FindPair("room-tag")) != 0 {
		if time.Now().After(deadline.Add(5 * time.Second)) {
			t.Fatal("pair tag not cleared")
		}
		time.Sleep(10 * time.Millisecond)
	}
}
