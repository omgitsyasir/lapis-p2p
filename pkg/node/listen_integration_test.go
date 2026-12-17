// Copyright (C) 2026 The lapis-p2p Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package node

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/omgitsyasir/lapis-p2p/internal/netutil"
	"github.com/omgitsyasir/lapis-p2p/internal/netutil/nettest"
	"github.com/omgitsyasir/lapis-p2p/pkg/config"
	"github.com/omgitsyasir/lapis-p2p/pkg/events"
	"github.com/omgitsyasir/lapis-p2p/pkg/pairing"
)

func (d *daemon) rawStatus(t *testing.T) map[string]json.RawMessage {
	t.Helper()
	var raw json.RawMessage
	if err := d.c.Call(t.Context(), "v1.status", nil, &raw); err != nil {
		t.Fatal(err)
	}
	var m map[string]json.RawMessage
	if err := json.Unmarshal(raw, &m); err != nil {
		t.Fatal(err)
	}
	return m
}

func (d *daemon) statusOf(t *testing.T) Status {
	t.Helper()
	var st Status
	if err := d.c.Call(t.Context(), "v1.status", nil, &st); err != nil {
		t.Fatal(err)
	}
	return st
}

func TestListenErrorsReportedInStatusAndStarted(t *testing.T) {
	v6 := []string{"quic://[::1]:0", "tcp://[::1]:0"}
	d := startDaemonWith(t, "alice", daemonOpts{
		mod: func(c *config.Config) {
			c.Listen.Addresses = append([]string{"quic://127.0.0.1:0", "tcp://127.0.0.1:0"}, v6...)
		},
		listenHook: func(network, _ string) error {
			if strings.HasSuffix(network, "6") {
				return nettest.FamilyUnsupported()
			}
			return nil
		},
	})
	st := d.statusOf(t)
	if len(st.Listen) != 2 {
		t.Fatalf("listen = %v", st.Listen)
	}
	if len(st.ListenErrors) != 2 {
		t.Fatalf("listenErrors = %+v", st.ListenErrors)
	}
	for i, e := range st.ListenErrors {
		if e.Reason != events.ListenReasonFamilyUnsupported || e.Fallback != "" || e.Address != v6[i] || e.Message == "" {
			t.Fatalf("entry %d = %+v", i, e)
		}
	}
	raw := d.rawStatus(t)
	if !strings.HasPrefix(string(raw["listenErrors"]), "[") {
		t.Fatalf("raw listenErrors = %s", raw["listenErrors"])
	}
	ev := d.waitEvent(t, events.DaemonStarted, nil)
	got := ev.Data.(events.DaemonStartedData).ListenErrors
	if fmt.Sprint(got) != fmt.Sprint(st.ListenErrors) {
		t.Fatalf("daemon.started listenErrors = %+v, status = %+v", got, st.ListenErrors)
	}

	// A healthy node: empty array in status, no key in daemon.started.
	h := startDaemonWith(t, "bob", daemonOpts{})
	if s := string(h.rawStatus(t)["listenErrors"]); s != "[]" {
		t.Fatalf("healthy listenErrors = %s", s)
	}
	if s := string(h.rawStatus(t)["listen"]); !strings.HasPrefix(s, "[\"") {
		t.Fatalf("healthy listen = %s", s)
	}
	hev := h.waitEvent(t, events.DaemonStarted, nil)
	b, _ := json.Marshal(hev.Data)
	if strings.Contains(string(b), "listenErrors") {
		t.Fatalf("daemon.started carries listenErrors on a healthy node: %s", b)
	}
}

func TestBusyPortFallbackReportedInStatus(t *testing.T) {
	port, release := reserveUDPPorts(t, 1)
	defer release()
	cfgQUIC := fmt.Sprintf("quic://127.0.0.1:%d", port)
	alice := startDaemonWith(t, "alice", daemonOpts{mod: func(c *config.Config) {
		c.Listen.Addresses = []string{cfgQUIC, "tcp://127.0.0.1:0"}
	}})
	st := alice.statusOf(t)
	if len(st.ListenErrors) != 1 || len(st.Listen) != 2 {
		t.Fatalf("status = listen %v errors %+v", st.Listen, st.ListenErrors)
	}
	e := st.ListenErrors[0]
	if e.Reason != events.ListenReasonAddrInUse || e.Address != cfgQUIC || e.Fallback == "" || e.Fallback == cfgQUIC {
		t.Fatalf("entry = %+v", e)
	}
	found := false
	for _, l := range st.Listen {
		found = found || l == e.Fallback
	}
	if !found {
		t.Fatalf("fallback %s not in listen %v", e.Fallback, st.Listen)
	}

	bob := startDaemonWith(t, "bob", daemonOpts{})
	alice.addPeer(t, bob)
	bob.addPeer(t, alice, e.Fallback)
	eventually(t, "bob connects to the fallback listener", 15*time.Second, func() bool {
		return strings.HasPrefix(string(bob.peer(t, alice).State), "connected")
	})
}

func TestDaemonRunsOutboundOnlyWithoutListeners(t *testing.T) {
	bob := startDaemonWith(t, "bob", daemonOpts{})
	alice := startDaemonWith(t, "alice", daemonOpts{
		lan: true,
		mod: func(c *config.Config) {
			c.Listen.Addresses = []string{"quic://127.0.0.1:0", "tcp://127.0.0.1:0"}
		},
		listenHook: func(network, _ string) error {
			if strings.HasPrefix(network, "tcp") {
				return nettest.PermissionDenied()
			}
			return errors.New("injected")
		},
	})
	raw := alice.rawStatus(t)
	if string(raw["listen"]) != "[]" {
		t.Fatalf("listen = %s", raw["listen"])
	}
	st := alice.statusOf(t)
	if len(st.ListenErrors) != 2 {
		t.Fatalf("listenErrors = %+v", st.ListenErrors)
	}
	reasons := map[string]string{}
	for _, e := range st.ListenErrors {
		reasons[e.Address[:4]] = e.Reason
	}
	if reasons["quic"] != events.ListenReasonOther || reasons["tcp:"] != events.ListenReasonPermissionDenied {
		t.Fatalf("reasons = %v", reasons)
	}
	alice.addPeer(t, bob, bob.addr("quic"))
	bob.addPeer(t, alice, "dynamic")
	eventually(t, "alice dials bob", 15*time.Second, func() bool {
		return strings.HasPrefix(string(alice.peer(t, bob).State), "connected") && strings.HasPrefix(string(bob.peer(t, alice).State), "connected")
	})
	err := alice.c.Call(t.Context(), "v1.pair.start", PairStartParams{Mode: "invite"}, nil)
	if err == nil || !strings.Contains(err.Error(), pairing.ErrNoAddresses.Error()) {
		t.Fatalf("invite on an outbound-only host: %v", err)
	}
	alice.stop()
}

func TestListenStrictExitsDaemon(t *testing.T) {
	run := func(p *config.Paths, strict bool, hook func(string, string) error) error {
		cfg, err := config.Load(p.ConfigFile)
		if err != nil {
			t.Fatal(err)
		}
		cfg.Listen.Strict = strict
		cfg.Listen.Addresses = []string{"tcp://127.0.0.1:0"}
		if err := config.Save(p.ConfigFile, cfg); err != nil {
			t.Fatal(err)
		}
		n, err := Open(Options{Paths: p})
		if err != nil {
			t.Fatal(err)
		}
		n.testListenHook = hook
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		// Subscribe before Run, so daemon.started cannot be published first.
		started := n.Events().Subscribe(4, string(events.DaemonStarted))
		defer started.Close()
		done := make(chan error, 1)
		go func() { done <- n.Run(ctx) }()
		select {
		case err := <-done:
			return err
		case <-started.C():
			cancel()
			<-done
			return nil
		case <-time.After(10 * time.Second):
			t.Fatal("neither started nor failed")
			return nil
		}
	}
	bind := func(string, string) error { return nettest.AddrInUse() }
	p, _ := initProfile(t, "alice", nil)
	err := run(p, true, bind)
	if err == nil || !strings.Contains(err.Error(), "listen") || !strings.Contains(err.Error(), "tcp://127.0.0.1:0") || !netutil.IsAddrInUse(err) {
		t.Fatalf("strict Run error = %v", err)
	}
	// The lock was released: the same profile starts without the hook.
	if err := run(p, true, nil); err != nil {
		t.Fatalf("second start: %v", err)
	}
	// Non-strict starts and reports instead.
	if err := run(p, false, bind); err != nil {
		t.Fatalf("non-strict start: %v", err)
	}
}
