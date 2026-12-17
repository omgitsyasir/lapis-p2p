// Copyright (C) 2026 The lapis-p2p Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package lapis_test

import (
	"bytes"
	"context"
	"crypto/rand"
	"errors"
	"io"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/omgitsyasir/lapis-p2p/pkg/config"
	"github.com/omgitsyasir/lapis-p2p/pkg/control"
	"github.com/omgitsyasir/lapis-p2p/pkg/identity"
	"github.com/omgitsyasir/lapis-p2p/pkg/lapis"
	"github.com/omgitsyasir/lapis-p2p/pkg/node"
	"github.com/omgitsyasir/lapis-p2p/pkg/transfer"
)

// loopbackOnly keeps test nodes off the network: loopback listeners, no LAN
// discovery, no UPnP/NAT-PMP.
func loopbackOnly(c *lapis.Config) error {
	c.Listen.Addresses = []string{"quic://127.0.0.1:0", "tcp://127.0.0.1:0"}
	c.Discovery.Local.Enabled = false
	c.NAT.UPnP, c.NAT.NATPMP = false, false
	return nil
}

func open(t *testing.T, dir, name string) *lapis.Node {
	t.Helper()
	n, err := lapis.Open(filepath.Join(dir, name), lapis.WithDeviceName(name), lapis.WithConfig(loopbackOnly))
	if err != nil {
		t.Fatalf("Open %s: %v", name, err)
	}
	t.Cleanup(func() { n.Close() })
	return n
}

func quicAddr(t *testing.T, n *lapis.Node) string {
	t.Helper()
	st, err := n.Status(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	for _, a := range st.Listen {
		if strings.HasPrefix(a, "quic://") {
			return a
		}
	}
	t.Fatal("no quic listener")
	return ""
}

// TestEmbeddedLifecycleServiceAndTransfer drives two in-process nodes only
// through pkg/lapis: peering, a service tunnel, a transfer, events, Close
// and reopening the same profile.
func TestEmbeddedLifecycleServiceAndTransfer(t *testing.T) {
	dir := t.TempDir()
	alice := open(t, dir, "alice")
	bob := open(t, dir, "bob")
	if alice.ID() == bob.ID() || alice.ID().IsEmpty() {
		t.Fatal("bad device IDs")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	defer cancel()
	events := alice.Events(ctx, "peer.connected")

	if _, err := alice.AddPeer(ctx, lapis.PeerSpec{ID: bob.ID(), Name: "bob"}); err != nil {
		t.Fatal(err)
	}
	if _, err := bob.AddPeer(ctx, lapis.PeerSpec{ID: alice.ID(), Name: "alice", Addresses: []string{quicAddr(t, alice)}}); err != nil {
		t.Fatal(err)
	}
	if err := bob.WaitConnected(ctx, alice.ID()); err != nil {
		t.Fatal(err)
	}
	select {
	case ev := <-events:
		if ev.Type != "peer.connected" {
			t.Fatalf("event %s", ev.Type)
		}
	case <-ctx.Done():
		t.Fatal("no peer.connected event")
	}

	// A TCP echo service on alice, allowed for bob only, reached in-process.
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			go func() { io.Copy(c, c); c.Close() }()
		}
	}()
	port := ln.Addr().(*net.TCPAddr).Port
	if err := alice.Expose(ctx, lapis.Service{Name: "echo", Target: "127.0.0.1:" + strconv.Itoa(port), Protocols: []string{"tcp"}, Allow: []identity.DeviceID{bob.ID()}}); err != nil {
		t.Fatal(err)
	}
	conn, err := bob.DialService(ctx, alice.ID(), "echo", 0)
	if err != nil {
		t.Fatalf("DialService: %v", err)
	}
	conn.Write([]byte("hello tunnel"))
	conn.(interface{ CloseWrite() error }).CloseWrite()
	got, _ := io.ReadAll(conn)
	conn.Close()
	if string(got) != "hello tunnel" {
		t.Fatalf("echo: %q", got)
	}

	// A transfer: alice makes bob full, so bob's offer is accepted at once.
	if _, err := alice.SetRole(ctx, bob.ID().String(), lapis.RoleFull); err != nil {
		t.Fatal(err)
	}
	if p := alice.Permissions(bob.ID()); !p.AutoAcceptTransfers || p.Admin {
		t.Fatalf("permissions: %+v", p)
	}
	src := filepath.Join(t.TempDir(), "payload.bin")
	data := make([]byte, 3<<20)
	rand.Read(data)
	os.WriteFile(src, data, 0o600)
	tr, err := bob.Send(ctx, alice.ID().String(), src)
	if err != nil {
		t.Fatal(err)
	}
	done, err := bob.WaitTransfer(ctx, tr.ID)
	if err != nil {
		t.Fatalf("transfer: %v", err)
	}
	if done.BytesTotal != int64(len(data)) {
		t.Fatalf("transfer status: %+v", done)
	}
	var in lapis.Transfer
	list, _ := alice.Transfers(ctx)
	for _, x := range list {
		if x.ID == tr.ID {
			in = x
		}
	}
	recv, err := os.ReadFile(filepath.Join(in.Directory, "payload.bin"))
	if err != nil || !bytes.Equal(recv, data) {
		t.Fatalf("received file: %v (%d bytes)", err, len(recv))
	}

	// Any control method is reachable through Call.
	var caps struct {
		Tier string `json:"tier"`
	}
	if err := alice.Call(ctx, "v1.capabilities", nil, &caps); err != nil || caps.Tier == "" {
		t.Fatalf("Call: %+v %v", caps, err)
	}
	var rerr *lapis.RPCError
	if err := alice.Call(ctx, "v1.peer.role", node.PeerRoleParams{Peer: "nobody", Role: "full"}, nil); !errors.As(err, &rerr) {
		t.Fatalf("expected an RPC error: %v", err)
	}

	// Close releases the profile; it can be opened again with the same identity.
	id := alice.ID()
	if err := alice.Close(); err != nil {
		t.Fatal(err)
	}
	select {
	case <-alice.Done():
	default:
		t.Fatal("Done not closed after Close")
	}
	if err := alice.Call(ctx, "v1.status", nil, nil); !errors.Is(err, lapis.ErrClosed) {
		t.Fatalf("call after Close: %v", err)
	}
	again := open(t, dir, "alice")
	if again.ID() != id {
		t.Fatal("identity changed on reopen")
	}
	if p, ok := again.Config().Peer(bob.ID()); !ok || p.Role != config.RoleFull {
		t.Fatalf("peer not persisted: %+v", p)
	}
}

func TestOpenRejectsBadProfileName(t *testing.T) {
	if _, err := lapis.Open(filepath.Join(t.TempDir(), "Not Valid")); err == nil {
		t.Fatal("invalid profile directory name accepted")
	}
	if _, err := lapis.Open(filepath.Join(t.TempDir(), "missing"), lapis.WithCreate(false)); !errors.Is(err, node.ErrNotInitialized) {
		t.Fatalf("WithCreate(false): %v", err)
	}
}

func TestReasonOfInProcess(t *testing.T) {
	n := open(t, t.TempDir(), "solo")
	ctx := t.Context()

	err := n.CancelTransfer(ctx, "nope")
	var rpcErr *lapis.RPCError
	if lapis.ReasonOf(err) != "not-found" || !errors.As(err, &rpcErr) || rpcErr.Code != -32602 {
		t.Fatalf("CancelTransfer(nope) = %v (reason %q)", err, lapis.ReasonOf(err))
	}
	if !errors.Is(err, transfer.ErrNotFound) {
		t.Fatalf("original sentinel lost: %v", err)
	}

	err = n.Call(ctx, "v1.nope", nil, nil)
	if err == nil || lapis.ReasonOf(err) != "" {
		t.Fatalf("method not found must carry no reason: %v", err)
	}

	if _, err := n.ApproveTransfer(ctx, "x", "relative/dir"); lapis.ReasonOf(err) != "invalid" {
		t.Fatalf("relative directory: %v", err)
	}

	boom := errors.New("boom")
	n.Node().Mux().Register(control.Typed("v1.test.boom", "fails", func(context.Context, struct{}) (any, error) {
		return nil, boom
	}))
	err = n.Call(ctx, "v1.test.boom", nil, nil)
	if lapis.ReasonOf(err) != "internal" || !errors.Is(err, boom) {
		t.Fatalf("plain handler error: %v (reason %q)", err, lapis.ReasonOf(err))
	}
}

func TestLapisStatusExposesListenErrors(t *testing.T) {
	healthy := open(t, t.TempDir(), "healthy")
	st, err := healthy.Status(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if st.ListenErrors == nil || len(st.ListenErrors) != 0 {
		t.Fatalf("healthy ListenErrors = %#v", st.ListenErrors)
	}

	busy, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer busy.Close()
	cfgAddr := "tcp://" + busy.Addr().String()
	n, err := lapis.Open(filepath.Join(t.TempDir(), "busy"), lapis.WithDeviceName("busy"), lapis.WithConfig(func(c *lapis.Config) error {
		loopbackOnly(c)
		c.Listen.Addresses = []string{cfgAddr}
		return nil
	}))
	if err != nil {
		t.Fatalf("Open with a busy listen port: %v", err)
	}
	t.Cleanup(func() { n.Close() })
	st, err = n.Status(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if len(st.ListenErrors) != 1 {
		t.Fatalf("ListenErrors = %+v", st.ListenErrors)
	}
	e := st.ListenErrors[0]
	if e.Reason != "address-in-use" || e.Address != cfgAddr || e.Fallback == "" || len(st.Listen) != 1 || st.Listen[0] != e.Fallback {
		t.Fatalf("entry = %+v, listen = %v", e, st.Listen)
	}
}
