// Copyright (C) 2026 The lapis-p2p Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package node

import (
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/omgitsyasir/lapis-p2p/pkg/config"
	"github.com/omgitsyasir/lapis-p2p/pkg/control"
	"github.com/omgitsyasir/lapis-p2p/pkg/events"
	"github.com/omgitsyasir/lapis-p2p/pkg/identity"
	"github.com/omgitsyasir/lapis-p2p/pkg/services"
	"github.com/omgitsyasir/lapis-p2p/pkg/transfer"
)

func (d *daemon) setRole(t *testing.T, other *daemon, role string) {
	t.Helper()
	if err := d.c.Call(t.Context(), "v1.peer.role", PeerRoleParams{Peer: other.id().String(), Role: role}, nil); err != nil {
		t.Fatalf("v1.peer.role %s: %v", role, err)
	}
}

// remote calls method on target through d's admin session (v1.peer.call).
func (d *daemon) remote(t *testing.T, target *daemon, method string, params, result any) error {
	t.Helper()
	p := PeerCallParams{Peer: target.id().String(), Method: method}
	if params != nil {
		b, err := json.Marshal(params)
		if err != nil {
			t.Fatal(err)
		}
		p.Params = b
	}
	var raw json.RawMessage
	if err := d.c.Call(t.Context(), "v1.peer.call", p, &raw); err != nil {
		return err
	}
	if result != nil {
		return json.Unmarshal(raw, result)
	}
	return nil
}

func rpcCode(err error) int {
	var re *control.Error
	if errors.As(err, &re) {
		return re.Code
	}
	return 0
}

func connected(t *testing.T, a, b *daemon) {
	t.Helper()
	eventually(t, "connected", 20*time.Second, func() bool {
		return a.peer(t, b).ConnectedAt != nil && b.peer(t, a).ConnectedAt != nil
	})
}

// TestRoleEnforcement: a restricted peer gets only what is allowed
// explicitly; full adds every exposed service, shares and auto-accepted
// transfers; admin adds remote management, which can never be used to grant
// or revoke admin (only the local socket can).
func TestRoleEnforcement(t *testing.T) {
	alice := startDaemon(t, "alice", false, 0)
	bob := startDaemon(t, "bob", false, 0)
	carol := startDaemon(t, "carol", false, 0)
	alice.addPeerNamed(t, bob, "bob")
	alice.addPeerNamed(t, carol, "carol")
	bob.addPeerNamed(t, alice, "alice", alice.addr("quic"))
	carol.addPeerNamed(t, alice, "alice", alice.addr("quic"))
	connected(t, alice, bob)
	connected(t, alice, carol)

	if s := alice.peer(t, bob); s.Role != config.RoleRestricted {
		t.Fatalf("new peer role = %q, want restricted", s.Role)
	}

	// A service that allows nobody explicitly.
	port := echoTargets(t)
	if err := alice.c.Call(t.Context(), "v1.services.expose", ExposeParams{Name: "web", Target: "127.0.0.1:" + strconv.Itoa(port), Allow: []identity.DeviceID{}}, nil); err != nil {
		t.Fatal(err)
	}
	openWeb := func(d *daemon) error {
		st, err := d.n.Services().Open(t.Context(), alice.id(), "web", "tcp", 0)
		if err != nil {
			return err
		}
		defer st.Close()
		c := services.StreamConn(st, alice.id(), "web")
		req, _ := http.NewRequest("POST", "http://web/", strings.NewReader("ping"))
		if err := req.Write(c); err != nil {
			return err
		}
		st.CloseWrite()
		b, err := io.ReadAll(c)
		if err != nil {
			return err
		}
		if !strings.Contains(string(b), "ping") {
			return errors.New("no echo")
		}
		return nil
	}
	if err := openWeb(bob); !errors.Is(err, services.ErrUnavailable) {
		t.Fatalf("restricted peer opened a service it is not allowed: %v", err)
	}
	alice.waitEvent(t, events.ServiceDenied, nil)

	// Restricted: transfers wait for approval.
	dir := t.TempDir()
	file := filepath.Join(dir, "a.txt")
	os.WriteFile(file, []byte("hello"), 0o600)
	st := bob.send(t, "alice", file)
	alice.waitEvent(t, events.TransferOffered, func(ev events.Event) bool {
		return !ev.Data.(events.TransferOfferedData).AutoAccept
	})
	bob.waitTransfer(t, st.ID, transfer.StateOffered, 15*time.Second)
	bob.c.Call(t.Context(), "v1.transfer.cancel", TransferIDParams{ID: st.ID}, nil)

	// Restricted peers cannot manage alice remotely.
	if err := bob.remote(t, alice, "v1.status", nil, nil); rpcCode(err) != control.CodeForbidden {
		t.Fatalf("restricted remote call: %v", err)
	}
	alice.waitEvent(t, events.HostDenied, func(ev events.Event) bool { return ev.Data.(events.HostDeniedData).Module == "admin" })

	// Full: every exposed service, auto-accepted transfers.
	alice.setRole(t, bob, config.RoleFull)
	eventually(t, "full peer opens the service", 10*time.Second, func() bool { return openWeb(bob) == nil })
	st = bob.send(t, "alice", file)
	alice.waitEvent(t, events.TransferOffered, func(ev events.Event) bool {
		return ev.Data.(events.TransferOfferedData).AutoAccept
	})
	bob.waitTransfer(t, st.ID, transfer.StateCompleted, 20*time.Second)
	if err := bob.remote(t, alice, "v1.status", nil, nil); rpcCode(err) != control.CodeForbidden {
		t.Fatalf("full peer managed alice remotely: %v", err)
	}
	var perms config.Permissions
	if err := alice.c.Call(t.Context(), "v1.peer.permissions", PeerRefParams{Peer: "bob"}, &perms); err != nil || !perms.AllServices || perms.Admin || perms.CanRelay || perms.AllowLAN {
		t.Fatalf("full permissions (no modules enabled): %+v %v", perms, err)
	}

	// Admin: remote management over the peer connection.
	alice.setRole(t, bob, config.RoleAdmin)
	var status Status
	if err := bob.remote(t, alice, "v1.status", nil, &status); err != nil || status.DeviceID != alice.id().String() {
		t.Fatalf("admin remote v1.status: %+v %v", status, err)
	}
	alice.waitEvent(t, events.AdminRequest, func(ev events.Event) bool {
		d := ev.Data.(events.AdminRequestData)
		return d.Method == "v1.status" && d.Allowed && d.DeviceID == bob.id().String()
	})
	// Ordinary changes work...
	if err := bob.remote(t, alice, "v1.peer.role", PeerRoleParams{Peer: carol.id().String(), Role: config.RoleFull}, nil); err != nil {
		t.Fatalf("admin sets carol full: %v", err)
	}
	if p, _ := alice.n.Config().Peer(carol.id()); p.Role != config.RoleFull {
		t.Fatalf("carol role = %q", p.Role)
	}
	// ...but admin can be neither granted nor revoked remotely, by any route.
	forbidden := []struct {
		name   string
		method string
		params any
	}{
		{"promote another", "v1.peer.role", PeerRoleParams{Peer: carol.id().String(), Role: config.RoleAdmin}},
		{"demote self", "v1.peer.role", PeerRoleParams{Peer: bob.id().String(), Role: config.RoleFull}},
		{"config.set role", "v1.config.set", ConfigSetParams{Path: "peers.1.role", Value: json.RawMessage(`"admin"`)}},
		{"config.set own role", "v1.config.set", ConfigSetParams{Path: "peers.0.role", Value: json.RawMessage(`"restricted"`)}},
		{"remove admin", "v1.peers.remove", PeerParams{DeviceID: bob.id()}},
		{"chain to another peer", "v1.peer.call", PeerCallParams{Peer: carol.id().String(), Method: "v1.status"}},
	}
	for _, f := range forbidden {
		if err := bob.remote(t, alice, f.method, f.params, nil); rpcCode(err) != control.CodeForbidden {
			t.Errorf("%s: got %v, want forbidden", f.name, err)
		}
	}
	cfg := alice.n.Config()
	var replace ConfigReplaceParams
	replace.Config = cfg
	for i := range replace.Config.Peers {
		replace.Config.Peers[i].Role = config.RoleAdmin
	}
	if err := bob.remote(t, alice, "v1.config.replace", replace, nil); rpcCode(err) != control.CodeForbidden {
		t.Errorf("config.replace granting admin: %v", err)
	}
	if admins := alice.n.Config().Admins(); len(admins) != 1 || admins[0] != bob.id() {
		t.Fatalf("admins changed remotely: %v", admins)
	}

	// Revoking locally ends remote access at once.
	alice.setRole(t, bob, config.RoleRestricted)
	if err := bob.remote(t, alice, "v1.status", nil, nil); rpcCode(err) != control.CodeForbidden {
		t.Fatalf("demoted admin still managed alice: %v", err)
	}
}

// TestIntroducer: bob marks alice as introducer; alice (discovery server on,
// bob full) shares her peer list and bob adds carol, as restricted.
func TestIntroducer(t *testing.T) {
	alice := startDaemonWith(t, "alice", daemonOpts{mod: func(c *config.Config) { c.DiscoveryServer.Enabled = true }})
	bob := startDaemon(t, "bob", false, 0)
	carol := startDaemon(t, "carol", false, 0)
	alice.addPeerNamed(t, carol, "carol", carol.addr("quic"))
	// Alice trusts carol as admin: introductions must never carry that over.
	alice.setRole(t, carol, config.RoleAdmin)
	alice.addPeerNamed(t, bob, "bob")
	bob.addPeerNamed(t, alice, "alice", alice.addr("quic"))
	connected(t, alice, bob)
	lifecycle := bob.n.Events().Subscribe(256, peerLifecycleTypes...)
	defer lifecycle.Close()

	// Not an introducer yet: nothing is added.
	time.Sleep(300 * time.Millisecond)
	if _, ok := bob.n.Config().Peer(carol.id()); ok {
		t.Fatal("carol added without an introducer")
	}
	// Introducer, but bob may not discover on alice (restricted): refused.
	if err := bob.c.Call(t.Context(), "v1.peer.set", PeerSetParams{Peer: "alice", Introducer: new(true)}, nil); err != nil {
		t.Fatal(err)
	}
	alice.waitEvent(t, events.HostDenied, func(ev events.Event) bool { return ev.Data.(events.HostDeniedData).Module == "discovery" })
	if _, ok := bob.n.Config().Peer(carol.id()); ok {
		t.Fatal("restricted peer received introductions")
	}

	// Full on alice: canDiscover, so bob learns alice's peers on the next connection.
	alice.setRole(t, bob, config.RoleFull)
	alice.n.Peers().Conn(bob.id()).Close("reconnect")
	ev := bob.waitEvent(t, events.PeerIntroduced, nil)
	if d := ev.Data.(events.PeerIntroducedData); d.DeviceID != carol.id().String() || d.Introducer != alice.id().String() {
		t.Fatalf("introduced: %+v", d)
	}
	p, ok := bob.n.Config().Peer(carol.id())
	if !ok || p.EffectiveRole() != config.RoleRestricted || p.Overrides != nil || p.Introducer || p.IntroducedBy != alice.id() {
		t.Fatalf("introduced peer: %+v", p)
	}
	if !strings.Contains(strings.Join(p.Addresses, " "), carol.addr("quic")) {
		t.Fatalf("introduced peer addresses: %v", p.Addresses)
	}
	if s := bob.peer(t, carol); s.IntroducedBy != alice.id().String() {
		t.Fatalf("status: %+v", s)
	}

	// Removal propagates: alice adds dave and erin (introduced to bob at
	// once), bob pins erin with a local edit, then alice removes carol, dave
	// and erin. Bob drops carol and dave but keeps the pinned erin.
	dave, _ := identity.Generate()
	erin, _ := identity.Generate()
	for _, id := range []identity.DeviceID{dave.DeviceID(), erin.DeviceID()} {
		if err := alice.c.Call(t.Context(), "v1.peers.add", PeerAddParams{DeviceID: id}, nil); err != nil {
			t.Fatal(err)
		}
	}
	eventually(t, "dave and erin introduced", 10*time.Second, func() bool {
		_, d := bob.n.Config().Peer(dave.DeviceID())
		_, e := bob.n.Config().Peer(erin.DeviceID())
		return d && e
	})
	// Lists are sent and handled concurrently, so an older list (here: the
	// first one, without dave and erin) may be processed last. It must be
	// ignored, not remove the peers a newer list added.
	bob.n.mu.Lock()
	bh := bob.n.net.host
	bob.n.mu.Unlock()
	bh.mu.Lock()
	seen := bh.introSeen[alice.id()]
	bh.mu.Unlock()
	if seen.seq < 2 {
		t.Fatalf("last list from alice has seq %d, want ≥ 2", seen.seq)
	}
	bh.applyIntroductions(seen.conn, introduceMsg{Peers: []introducedPeer{{DeviceID: carol.id()}}, Complete: true, Seq: 1})
	for _, id := range []identity.DeviceID{dave.DeviceID(), erin.DeviceID()} {
		if _, ok := bob.n.Config().Peer(id); !ok {
			t.Fatalf("stale introduction list removed %s", id)
		}
	}
	if err := bob.c.Call(t.Context(), "v1.peer.set", PeerSetParams{Peer: erin.DeviceID().String(), Name: new("erin")}, nil); err != nil {
		t.Fatal(err)
	}
	if p, _ := bob.n.Config().Peer(erin.DeviceID()); !p.IntroducedBy.IsEmpty() {
		t.Fatalf("edited peer not pinned: %+v", p)
	}
	for _, id := range []identity.DeviceID{carol.id(), dave.DeviceID(), erin.DeviceID()} {
		if err := alice.c.Call(t.Context(), "v1.peers.remove", PeerParams{DeviceID: id}, nil); err != nil {
			t.Fatal(err)
		}
	}
	eventually(t, "carol and dave removed on bob", 10*time.Second, func() bool {
		_, c := bob.n.Config().Peer(carol.id())
		_, d := bob.n.Config().Peer(dave.DeviceID())
		return !c && !d
	})
	ev = bob.waitEvent(t, events.PeerUnintroduced, nil)
	if d := ev.Data.(events.PeerIntroducedData); d.Introducer != alice.id().String() {
		t.Fatalf("unintroduced: %+v", d)
	}
	var carolAdded, carolRemoved []any
	for _, ev := range queued(lifecycle) {
		switch d := ev.Data.(type) {
		case events.PeerAddedData:
			if d.DeviceID == carol.id().String() {
				if d.Source != events.ConfigSourceIntroducer || d.Role != config.RoleRestricted {
					t.Fatalf("peer.added: %+v", d)
				}
				carolAdded = append(carolAdded, d)
			}
		case events.PeerRemovedData:
			if d.DeviceID == carol.id().String() {
				if d.Source != events.ConfigSourceIntroducer {
					t.Fatalf("peer.removed: %+v", d)
				}
				carolRemoved = append(carolRemoved, d)
			}
		}
	}
	if len(carolAdded) != 1 || len(carolRemoved) != 1 {
		t.Fatalf("carol: added %+v, removed %+v", carolAdded, carolRemoved)
	}
	time.Sleep(200 * time.Millisecond)
	if _, ok := bob.n.Config().Peer(erin.DeviceID()); !ok {
		t.Fatal("pinned peer removed by the introducer")
	}
	if _, ok := bob.n.Config().Peer(alice.id()); !ok {
		t.Fatal("the introducer itself was removed")
	}
}

// TestIntroducerHandover: a peer that two introducers list is not removed
// when one of them drops it; the other one becomes its introducer.
func TestIntroducerHandover(t *testing.T) {
	disc := func(c *config.Config) { c.DiscoveryServer.Enabled = true }
	alice := startDaemonWith(t, "alice", daemonOpts{mod: disc})
	frank := startDaemonWith(t, "frank", daemonOpts{mod: disc})
	bob := startDaemon(t, "bob", false, 0)
	carol, _ := identity.Generate()
	for _, intro := range []*daemon{alice, frank} {
		if err := intro.c.Call(t.Context(), "v1.peers.add", PeerAddParams{DeviceID: carol.DeviceID()}, nil); err != nil {
			t.Fatal(err)
		}
		intro.addPeerNamed(t, bob, "bob")
		intro.setRole(t, bob, config.RoleFull)
		bob.addPeerNamed(t, intro, "intro", intro.addr("quic"))
		if err := bob.c.Call(t.Context(), "v1.peer.set", PeerSetParams{Peer: intro.id().String(), Introducer: new(true)}, nil); err != nil {
			t.Fatal(err)
		}
		connected(t, intro, bob)
	}
	eventually(t, "carol introduced", 10*time.Second, func() bool {
		_, ok := bob.n.Config().Peer(carol.DeviceID())
		return ok
	})
	// Both lists must have reached bob before alice drops carol.
	eventually(t, "both lists known", 10*time.Second, func() bool {
		bob.n.mu.Lock()
		nw := bob.n.net
		bob.n.mu.Unlock()
		nw.host.mu.Lock()
		defer nw.host.mu.Unlock()
		return nw.host.introLists[alice.id()][carol.DeviceID()] && nw.host.introLists[frank.id()][carol.DeviceID()]
	})
	first, _ := bob.n.Config().Peer(carol.DeviceID())
	dropper, keeper := alice, frank
	if first.IntroducedBy == frank.id() {
		dropper, keeper = frank, alice
	}
	if err := dropper.c.Call(t.Context(), "v1.peers.remove", PeerParams{DeviceID: carol.DeviceID()}, nil); err != nil {
		t.Fatal(err)
	}
	eventually(t, "carol handed over", 10*time.Second, func() bool {
		p, ok := bob.n.Config().Peer(carol.DeviceID())
		if !ok {
			t.Fatal("peer still listed by another introducer was removed")
		}
		return p.IntroducedBy == keeper.id()
	})
}

// TestRemoteAdminConfigEdits: typed edits and ifVersion work over an admin
// session, the admin check still applies, and other roles get nothing.
func TestRemoteAdminConfigEdits(t *testing.T) {
	alice := startDaemon(t, "alice", false, 0)
	bob := startDaemon(t, "bob", false, 0)
	alice.addPeerNamed(t, bob, "bob")
	bob.addPeerNamed(t, alice, "alice", alice.addr("quic"))
	connected(t, alice, bob)
	dir := t.TempDir()
	add := ShareAddParams{Name: "a", Path: dir}

	for _, role := range []string{config.RoleRestricted, config.RoleFull} {
		alice.setRole(t, bob, role)
		before := alice.n.ConfigVersion()
		for method, params := range map[string]any{
			"v1.shares.list":    nil,
			"v1.shares.add":     add,
			"v1.shares.allow":   AllowEditParams{Name: "a", Add: []identity.DeviceID{bob.id()}},
			"v1.shares.remove":  ShareNameParams{Name: "a"},
			"v1.services.allow": AllowEditParams{Name: "a", Add: []identity.DeviceID{bob.id()}},
		} {
			err := bob.remote(t, alice, method, params, nil)
			if rpcCode(err) != control.CodeForbidden || control.ReasonOf(err) != control.ReasonNotAdmin {
				t.Fatalf("%s peer, %s: %v", role, method, err)
			}
		}
		if alice.n.ConfigVersion() != before || len(alice.n.Config().Shares) != 0 {
			t.Fatalf("a %s peer changed the config", role)
		}
	}

	alice.setRole(t, bob, config.RoleAdmin)
	lifecycle := alice.n.Events().Subscribe(16, peerLifecycleTypes...)
	defer lifecycle.Close()
	other := newDeviceID(t)
	if err := bob.remote(t, alice, "v1.peers.add", PeerAddParams{DeviceID: other}, nil); err != nil {
		t.Fatal(err)
	}
	wantAdded := events.PeerAddedData{DeviceID: other.String(), Role: config.RoleRestricted, Source: events.ConfigSourceRemotePrefix + bob.id().String()}
	if evs := queued(lifecycle); len(evs) != 1 || evs[0].Data != wantAdded {
		t.Fatalf("remote peers.add events: %+v", evs)
	}
	if err := bob.remote(t, alice, "v1.peers.remove", PeerRemoveParams{DeviceID: other}, nil); err != nil {
		t.Fatal(err)
	}
	var got versionedConfig
	if err := bob.remote(t, alice, "v1.config.get", ConfigGetParams{WithVersion: true}, &got); err != nil || got.Version != alice.n.ConfigVersion() {
		t.Fatalf("remote config.get: %q %v", got.Version, err)
	}
	add.IfVersion = got.Version
	var res ShareEditResult
	if err := bob.remote(t, alice, "v1.shares.add", add, &res); err != nil || res.ConfigVersion != alice.n.ConfigVersion() {
		t.Fatalf("remote shares.add: %+v %v", res, err)
	}
	source := events.ConfigSourceRemotePrefix + bob.id().String()
	alice.waitEvent(t, events.ConfigChanged, func(ev events.Event) bool {
		d := ev.Data.(events.ConfigChangedData)
		return d.Source == source && d.Version == res.ConfigVersion
	})

	err := bob.remote(t, alice, "v1.shares.remove", ShareNameParams{Name: "a", ConfigCAS: ConfigCAS{IfVersion: got.Version}}, nil)
	if rpcCode(err) != control.CodeConflict || control.ReasonOf(err) != control.ReasonVersionMismatch {
		t.Fatalf("stale remote edit: %v", err)
	}

	demoted := alice.n.Config()
	for i := range demoted.Peers {
		demoted.Peers[i].Role = config.RoleFull
	}
	err = bob.remote(t, alice, "v1.config.replace", ConfigReplaceParams{Config: demoted, ConfigCAS: ConfigCAS{IfVersion: res.ConfigVersion}}, nil)
	if rpcCode(err) != control.CodeForbidden || control.ReasonOf(err) != control.ReasonAdminChangeForbidden {
		t.Fatalf("remote demotion: %v", err)
	}
	if alice.n.ConfigVersion() != res.ConfigVersion || len(alice.n.Config().Admins()) != 1 || len(alice.n.Config().Shares) != 1 {
		t.Fatal("a rejected remote edit changed the config")
	}
}
