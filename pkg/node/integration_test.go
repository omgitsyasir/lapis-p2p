// Copyright (C) 2026 The lapis-p2p Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package node

import (
	"context"
	"errors"
	"net"
	"net/netip"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/omgitsyasir/lapis-p2p/pkg/config"
	"github.com/omgitsyasir/lapis-p2p/pkg/control"
	"github.com/omgitsyasir/lapis-p2p/pkg/discovery"
	"github.com/omgitsyasir/lapis-p2p/pkg/events"
	"github.com/omgitsyasir/lapis-p2p/pkg/identity"
	"github.com/omgitsyasir/lapis-p2p/pkg/peers"
)

// daemon is an in-process node with an RPC client and an event subscription.
type daemon struct {
	n   *Node
	c   *control.Client
	sub *events.Subscription
	// stop shuts the daemon down (also run by the test's cleanup).
	stop func()
}

func startDaemon(t *testing.T, name string, lan bool, groupPort int) *daemon {
	t.Helper()
	return startDaemonWith(t, name, daemonOpts{lan: lan, group: groupPort})
}

type daemonOpts struct {
	lan      bool
	group    int
	loopback bool // allow loopback for hole punching and global discovery
	mod      func(*config.Config)
	paths    *config.Paths // already initialized (initProfile); skips init
	rate     int64         // transfer receive rate limit (bytes/s)
	// transferKeep and transferSweep shorten the retention of finished
	// transfers and the interval of its sweep.
	transferKeep, transferSweep time.Duration
	// dropFeatures are removed from this node's outgoing hello (emulates an older peer).
	dropFeatures []string
	// resolver replaces DNS for exit-node destinations.
	resolver func(ctx context.Context, host string) ([]netip.Addr, error)
	// listenHook is passed to transport.Options.BindHook.
	listenHook func(network, hostPort string) error
	// appAckTimeout shortens the sender's app message ack wait; appMute makes
	// the receiver answer nothing.
	appAckTimeout time.Duration
	appMute       bool
	appRetry      time.Duration // app queue retry interval
}

// initProfile initializes a profile without starting it, so a test can
// learn its DeviceID first.
func initProfile(t *testing.T, name string, mod func(*config.Config)) (*config.Paths, identity.DeviceID) {
	t.Helper()
	p := testPaths(t)
	initTestProfile(t, p, name, false, 0)
	if mod != nil {
		cfg, err := config.Load(p.ConfigFile)
		if err != nil {
			t.Fatal(err)
		}
		mod(cfg)
		if err := config.Save(p.ConfigFile, cfg); err != nil {
			t.Fatal(err)
		}
	}
	id, err := identity.Load(p.CertFile, p.KeyFile)
	if err != nil {
		t.Fatal(err)
	}
	return p, id.DeviceID()
}

func startDaemonWith(t *testing.T, name string, o daemonOpts) *daemon {
	t.Helper()
	p := o.paths
	if p == nil {
		p = testPaths(t)
		initTestProfile(t, p, name, o.lan, o.group)
	}
	if o.mod != nil && o.paths == nil {
		cfg, err := config.Load(p.ConfigFile)
		if err != nil {
			t.Fatal(err)
		}
		o.mod(cfg)
		if err := config.Save(p.ConfigFile, cfg); err != nil {
			t.Fatal(err)
		}
	}
	n, err := Open(Options{Paths: p})
	if err != nil {
		t.Fatal(err)
	}
	n.testLoopback = o.loopback
	n.testTransferRate = o.rate
	n.testTransferKeep, n.testTransferSweep = o.transferKeep, o.transferSweep
	n.testDropFeatures = o.dropFeatures
	n.testResolver = o.resolver
	n.testListenHook = o.listenHook
	n.testAppAckTimeout = o.appAckTimeout
	n.testAppMute = o.appMute
	n.testAppRetry = o.appRetry
	d := &daemon{n: n, sub: n.Events().Subscribe(1024)}
	started := n.Events().Subscribe(4, string(events.DaemonStarted))
	defer started.Close()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- n.Run(ctx) }()
	select {
	case <-started.C():
	case err := <-done:
		t.Fatalf("%s: Run: %v", name, err)
	case <-time.After(10 * time.Second):
		t.Fatalf("%s did not start", name)
	}
	d.c, err = control.Dial(t.Context(), p.ControlAddress)
	if err != nil {
		t.Fatal(err)
	}
	d.stop = sync.OnceFunc(func() { d.c.Close(); cancel(); <-done })
	t.Cleanup(d.stop)
	return d
}

func (d *daemon) id() identity.DeviceID { return d.n.DeviceID() }

func (d *daemon) addPeer(t *testing.T, other *daemon, addrs ...string) {
	t.Helper()
	err := d.c.Call(t.Context(), "v1.peers.add", PeerAddParams{DeviceID: other.id(), Name: "peer", Addresses: addrs}, nil)
	if err != nil {
		t.Fatalf("v1.peers.add: %v", err)
	}
}

func (d *daemon) peer(t *testing.T, other *daemon) peers.Status {
	t.Helper()
	var list []peers.Status
	if err := d.c.Call(t.Context(), "v1.peers.list", nil, &list); err != nil {
		t.Fatal(err)
	}
	for _, s := range list {
		if s.DeviceID == other.id().String() {
			return s
		}
	}
	return peers.Status{}
}

func (d *daemon) addr(scheme string) string {
	for _, a := range d.n.listenAddresses() {
		if strings.HasPrefix(a, scheme+"://") {
			return a
		}
	}
	return ""
}

func eventually(t *testing.T, what string, timeout time.Duration, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out after %v waiting for %s", timeout, what)
		}
		time.Sleep(25 * time.Millisecond)
	}
}

func (d *daemon) waitEvent(t *testing.T, typ events.Type, match func(events.Event) bool) events.Event {
	t.Helper()
	deadline := time.After(15 * time.Second)
	for {
		select {
		case ev := <-d.sub.C():
			if ev.Type == typ && (match == nil || match(ev)) {
				return ev
			}
		case <-deadline:
			t.Fatalf("no %s event", typ)
		}
	}
}

func multicastAvailable() bool {
	ifs, _ := net.Interfaces()
	for _, ifi := range ifs {
		f := ifi.Flags
		if f&net.FlagUp != 0 && f&net.FlagMulticast != 0 && f&net.FlagLoopback == 0 && f&net.FlagPointToPoint == 0 {
			return true
		}
	}
	return false
}

// TestLANDiscoveryAndPinning runs three daemons on one private multicast
// group. Alice and Bob trust each other ("dynamic" addresses only) and must
// find each other over real multicast and connect. Mallory trusts Alice, but
// Alice does not trust Mallory: Mallory is discovered, dials, and is refused
// during the TLS handshake.
func TestLANDiscoveryAndPinning(t *testing.T) {
	if !multicastAvailable() {
		t.Skip("no multicast-capable interface")
	}
	group := randomGroupPort()
	alice := startDaemon(t, "alice", true, group)
	bob := startDaemon(t, "bob", true, group)
	mallory := startDaemon(t, "mallory", true, group)

	alice.addPeer(t, bob) // default addresses: ["dynamic"]
	bob.addPeer(t, alice)
	mallory.addPeer(t, alice)

	// Discovery happens at startup and on every new announcement, and the
	// interval is 5s, so 15s allows for a lost first packet.
	if ev := alice.waitEvent(t, events.PeerDiscovered, func(ev events.Event) bool {
		return ev.Data.(events.PeerDiscoveredData).DeviceID == bob.id().String()
	}); len(ev.Data.(events.PeerDiscoveredData).Addresses) == 0 {
		t.Fatal("discovered bob without addresses")
	}
	// A transient QUIC failure may connect over TCP first; the upgrade loop
	// must then move the connection to QUIC (the Windows CI flake).
	eventually(t, "alice↔bob connected over LAN via QUIC", 30*time.Second, func() bool {
		a, b := alice.peer(t, bob), bob.peer(t, alice)
		return a.State == peers.StateConnectedLAN && b.State == peers.StateConnectedLAN && a.Transport == "quic" && b.Transport == "quic"
	})
	st := alice.peer(t, bob)
	if st.Transport != "quic" || st.RemoteName != "bob" || len(st.DiscoveredAddresses) == 0 {
		t.Fatalf("alice's view of bob: %+v", st)
	}

	// Control messages: ping over the control stream through the RPC API.
	var ping PingResult
	if err := alice.c.Call(t.Context(), "v1.peers.ping", PeerParams{DeviceID: bob.id()}, &ping); err != nil || ping.RTTMillis < 0 { // 0 is valid on coarse (Windows) clocks
		t.Fatalf("v1.peers.ping: %+v %v", ping, err)
	}

	// Mallory is refused by Alice during the handshake.
	alice.waitEvent(t, events.PeerRejected, func(ev events.Event) bool {
		d := ev.Data.(events.PeerRejectedData)
		return d.DeviceID == mallory.id().String() && d.Inbound
	})
	if s := mallory.peer(t, alice); s.ConnectedAt != nil {
		t.Fatalf("mallory connected to alice: %+v", s)
	}
	if alice.n.Peers().Conn(mallory.id()) != nil {
		t.Fatal("alice holds a connection to mallory")
	}

	// Alice lists both LAN devices; only Bob is trusted. Mallory's rejection
	// above comes from Mallory dialing Alice, not from Alice hearing Mallory's
	// beacon, so a lost first beacon delays Mallory's cache entry by up to one
	// interval (5s): poll instead of reading the cache once.
	var lan []discovery.Entry
	seen := func(d *daemon) bool {
		return slices.ContainsFunc(lan, func(e discovery.Entry) bool { return e.DeviceID == d.id() })
	}
	eventually(t, "alice's LAN cache lists bob and mallory", 15*time.Second, func() bool {
		lan = nil
		if err := alice.c.Call(t.Context(), "v1.discovery.lan", nil, &lan); err != nil {
			t.Fatal(err)
		}
		return seen(bob) && seen(mallory)
	})

	var status Status
	if err := alice.c.Call(t.Context(), "v1.status", nil, &status); err != nil {
		t.Fatal(err)
	}
	if status.PeersConnected != 1 || status.PeersTotal != 1 || !status.LANDiscovery || len(status.Listen) != 2 {
		t.Fatalf("status: %+v", status)
	}
}

// TestStaticPeerAndRemoval connects two daemons without discovery, using a
// static tcp:// address added over RPC, then removes the peer again.
func TestStaticPeerAndRemoval(t *testing.T) {
	alice := startDaemon(t, "alice", false, 0)
	bob := startDaemon(t, "bob", false, 0)
	bob.addPeer(t, alice) // bob accepts alice; no addresses to dial except "dynamic"
	alice.addPeer(t, bob, bob.addr("tcp"))

	eventually(t, "connected over tcp", 15*time.Second, func() bool {
		return alice.peer(t, bob).State == peers.StateConnectedLAN
	})
	if s := alice.peer(t, bob); s.Transport != "tcp" || s.Datagrams {
		t.Fatalf("expected tcp without datagrams: %+v", s)
	}

	// Adding self or a duplicate is refused.
	var rerr *control.Error
	err := alice.c.Call(t.Context(), "v1.peers.add", PeerAddParams{DeviceID: alice.id()}, nil)
	if !errors.As(err, &rerr) || rerr.Code != control.CodeInvalidParams {
		t.Fatalf("self add: %v", err)
	}
	if err := alice.c.Call(t.Context(), "v1.peers.add", PeerAddParams{DeviceID: bob.id()}, nil); err == nil {
		t.Fatal("duplicate add accepted")
	}

	if err := bob.c.Call(t.Context(), "v1.peers.remove", PeerParams{DeviceID: alice.id()}, nil); err != nil {
		t.Fatal(err)
	}
	alice.waitEvent(t, events.PeerDisconnected, nil)
	if cfg := bob.n.Config(); len(cfg.Peers) != 0 {
		t.Fatal("removal not persisted")
	}
	// Alice keeps retrying with backoff and Bob keeps refusing.
	bob.waitEvent(t, events.PeerRejected, nil)
	if err := alice.c.Call(t.Context(), "v1.peers.ping", PeerParams{DeviceID: bob.id()}, nil); !errors.As(err, &rerr) || rerr.Code != control.CodeUnavailable {
		t.Fatalf("ping to disconnected peer: %v", err)
	}
}
