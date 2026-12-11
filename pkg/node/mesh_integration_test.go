// Copyright (C) 2026 The lapis-p2p Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

//go:build mesh

package node

import (
	"bytes"
	"context"
	"crypto/rand"
	"io"
	"net/netip"
	"testing"
	"time"

	"github.com/omgitsyasir/lapis-p2p/pkg/config"
	"github.com/omgitsyasir/lapis-p2p/pkg/events"
	"github.com/omgitsyasir/lapis-p2p/pkg/mesh"
	"github.com/omgitsyasir/lapis-p2p/pkg/peers"
	"github.com/omgitsyasir/lapis-p2p/pkg/relay/relaytest"
)

// TestMeshOverPeerConnection connects two daemons, gives each a gVisor
// netstack, pumps raw IP packets over their authenticated peer connection and
// runs a TCP echo across the mesh. Over QUIC, small packets use datagrams and
// full-MTU segments exceed the datagram limit and take the framed stream;
// over TCP and through a (mock strelaysrv) relay everything takes the
// stream path.
func TestMeshOverPeerConnection(t *testing.T) {
	for _, scheme := range []string{"quic", "tcp", "relay"} {
		t.Run(scheme, func(t *testing.T) {
			alice := startDaemon(t, "alice", false, 0)
			want := peers.StateConnectedLAN
			var bob *daemon
			if scheme == "relay" {
				rs := relaytest.New(t)
				bob = startDaemonWith(t, "bob", daemonOpts{mod: func(c *config.Config) { c.Relays = []string{rs.URL()} }})
				bob.waitEvent(t, events.RelayJoined, nil)
				bob.addPeer(t, alice)
				alice.addPeer(t, bob, rs.URL())
				want = peers.StateRelayed
			} else {
				bob = startDaemon(t, "bob", false, 0)
				bob.addPeer(t, alice)
				alice.addPeer(t, bob, bob.addr(scheme))
			}
			eventually(t, "connected", 15*time.Second, func() bool {
				return alice.peer(t, bob).State == want && bob.peer(t, alice).State == want
			})

			stackFor := func(d *daemon) (*mesh.Stack, netip.Addr) {
				prefix := netip.MustParsePrefix(d.n.Config().Mesh.IPv6Prefix)
				v6, err := mesh.DeviceIPv6(prefix, d.id())
				if err != nil {
					t.Fatal(err)
				}
				st, err := mesh.NewStack(mesh.Options{IPv6: v6})
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() { st.Close() })
				return st, v6
			}
			aStack, _ := stackFor(alice)
			bStack, bAddr := stackFor(bob)

			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			aConn, bConn := alice.n.Peers().Conn(bob.id()), bob.n.Peers().Conn(alice.id())
			pumpErr := make(chan error, 2)
			go func() { pumpErr <- mesh.Pump(ctx, aStack, aConn) }()
			go func() { pumpErr <- mesh.Pump(ctx, bStack, bConn) }()

			ln, err := bStack.ListenTCP(9000)
			if err != nil {
				t.Fatal(err)
			}
			defer ln.Close()
			go func() {
				c, err := ln.Accept()
				if err != nil {
					return
				}
				defer c.Close()
				io.Copy(c, c)
			}()

			dctx, dcancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer dcancel()
			conn, err := aStack.DialTCP(dctx, netip.AddrPortFrom(bAddr, 9000))
			if err != nil {
				t.Fatalf("dial across mesh: %v", err)
			}
			defer conn.Close()
			conn.SetDeadline(time.Now().Add(20 * time.Second))

			payload := make([]byte, 512<<10)
			rand.Read(payload)
			go conn.Write(payload)
			got := make([]byte, len(payload))
			if _, err := io.ReadFull(conn, got); err != nil {
				var perr error
				select {
				case perr = <-pumpErr:
				default:
				}
				t.Fatalf("echo: %v (dropped: alice %d, bob %d; conn errs: %v / %v; replaced: %v; pump: %v)", err,
					aConn.PacketsDropped(), bConn.PacketsDropped(), aConn.Err(), bConn.Err(),
					alice.n.Peers().Conn(bob.id()) != aConn, perr)
			}
			t.Logf("packets dropped: alice %d, bob %d", aConn.PacketsDropped(), bConn.PacketsDropped())
			if !bytes.Equal(got, payload) {
				t.Fatal("echoed payload differs")
			}
		})
	}
}
