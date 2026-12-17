// Copyright (C) 2026 The lapis-p2p Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package config

import (
	"encoding/json"
	"errors"
	"strings"
	"testing"

	"github.com/omgitsyasir/lapis-p2p/pkg/identity"
)

func roleID(b byte) identity.DeviceID {
	var id identity.DeviceID
	id[0] = b
	return id
}

func TestPermissions(t *testing.T) {
	r, f, a, x := roleID(1), roleID(2), roleID(3), roleID(9)
	c := Default()
	c.Peers = []PeerConfig{
		{DeviceID: r, Addresses: []string{"dynamic"}},
		{DeviceID: f, Addresses: []string{"dynamic"}, Role: RoleFull},
		{DeviceID: a, Addresses: []string{"dynamic"}, Role: RoleAdmin},
	}
	if err := c.Validate(); err != nil {
		t.Fatal(err)
	}

	// Host modules off (the default): roles grant none of them.
	for _, id := range []identity.DeviceID{r, f, a} {
		if p := c.Permissions(id); p.CanDiscover || p.CanRelay || p.CanExit || p.AllowLAN {
			t.Errorf("%v with modules off: %+v", id, p)
		}
	}
	if p := c.Permissions(x); p.Trusted || p.AllServices || p.Admin {
		t.Errorf("untrusted: %+v", p)
	}

	c.DiscoveryServer.Enabled, c.RelayServer.Enabled, c.ExitNode.Enabled = true, true, true
	pr, pf, pa := c.Permissions(r), c.Permissions(f), c.Permissions(a)
	if pr.Role != RoleRestricted || pr.AllServices || pr.CanDiscover || pr.CanRelay || pr.CanExit || pr.AutoAcceptTransfers || pr.Admin {
		t.Errorf("restricted: %+v", pr)
	}
	if !pf.AllServices || !pf.CanDiscover || !pf.CanRelay || !pf.CanExit || !pf.AutoAcceptTransfers || pf.Admin || pf.AllowLAN {
		t.Errorf("full: %+v", pf)
	}
	if !pa.Admin || !pa.CanRelay || pa.AllowLAN {
		t.Errorf("admin: %+v", pa)
	}

	// Overrides work both ways; allowLAN is never implied by a role.
	yes, no := true, false
	c.Peers[0].Overrides = &PeerOverrides{CanRelay: &yes, AllowLAN: &yes}
	c.Peers[1].Overrides = &PeerOverrides{CanExit: &no, AutoAcceptTransfers: &no}
	if p := c.Permissions(r); !p.CanRelay || !p.AllowLAN || p.CanExit {
		t.Errorf("restricted with overrides: %+v", p)
	}
	if p := c.Permissions(f); p.CanExit || p.AutoAcceptTransfers || !p.CanRelay {
		t.Errorf("full with overrides: %+v", p)
	}
	// An override cannot enable a module that is off.
	c.RelayServer.Enabled = false
	if c.Permissions(r).CanRelay {
		t.Error("override enabled a disabled relay server")
	}
	// The legacy autoAccept flag still auto-accepts for restricted peers.
	c.Peers[0].AutoAccept = true
	if !c.Permissions(r).AutoAcceptTransfers {
		t.Error("autoAccept ignored")
	}
}

func TestRoleValidationAndAdmins(t *testing.T) {
	c := Default()
	c.Peers = []PeerConfig{{DeviceID: roleID(1), Addresses: []string{"dynamic"}, Role: "owner"}}
	if err := c.Validate(); err == nil || !strings.Contains(err.Error(), "peers[0].role") {
		t.Fatalf("bad role accepted: %v", err)
	}
	c.Peers[0].Role = RoleAdmin
	c.Proxy.Exit = roleID(7)
	c.RelayServer.MaxCircuitsPerPeer = 0
	err := c.Validate()
	if err == nil || !strings.Contains(err.Error(), "proxy.exit") || !strings.Contains(err.Error(), "maxCircuitsPerPeer") {
		t.Fatalf("validate: %v", err)
	}

	a := Default()
	a.Peers = []PeerConfig{{DeviceID: roleID(1), Addresses: []string{"dynamic"}, Role: RoleAdmin}, {DeviceID: roleID(2), Addresses: []string{"dynamic"}}}
	b, err := a.UpdatePeer(roleID(2), func(p *PeerConfig) error { p.Role = RoleFull; return nil })
	if err != nil || !SameAdmins(a, b) {
		t.Fatalf("non-admin change: %v", err)
	}
	b, _ = a.UpdatePeer(roleID(2), func(p *PeerConfig) error { p.Role = RoleAdmin; return nil })
	if SameAdmins(a, b) {
		t.Fatal("granting admin not detected")
	}
	b, _ = a.RemovePeer(roleID(1))
	if SameAdmins(a, b) {
		t.Fatal("removing an admin not detected")
	}
	// restricted is stored as absent, and an empty overrides block is dropped.
	b, _ = a.UpdatePeer(roleID(2), func(p *PeerConfig) error {
		p.Role, p.Overrides = RoleRestricted, &PeerOverrides{}
		return nil
	})
	j, _ := json.Marshal(b.Peers[1])
	if strings.Contains(string(j), "role") || strings.Contains(string(j), "overrides") || strings.Contains(string(j), "introducedBy") {
		t.Fatalf("stored peer: %s", j)
	}
}

func TestOldConfigGetsHostDefaults(t *testing.T) {
	c := Default()
	c.RelayServer = RelayServerConfig{}
	b, _ := json.Marshal(c)
	var raw map[string]any
	json.Unmarshal(b, &raw)
	delete(raw, "relayServer")
	delete(raw, "discoveryServer")
	delete(raw, "exitNode")
	b, _ = json.Marshal(raw)
	got, err := Parse(b)
	if err != nil {
		t.Fatal(err)
	}
	if got.RelayServer.MaxCircuitsPerPeer != DefaultMaxCircuitsPerPeer || got.RelayServer.Enabled || got.DiscoveryServer.Enabled || got.ExitNode.Enabled {
		t.Fatalf("defaults: %+v %+v %+v", got.RelayServer, got.DiscoveryServer, got.ExitNode)
	}
}

func TestRemovePeerIfRole(t *testing.T) {
	r, f := roleID(1), roleID(2)
	c := Default()
	c.Peers = []PeerConfig{
		{DeviceID: r, Addresses: []string{"dynamic"}},
		{DeviceID: f, Addresses: []string{"dynamic"}, Role: RoleFull},
	}
	c.Proxy.Exit = f
	for _, tc := range []struct {
		name string
		id   identity.DeviceID
		role string
	}{{"empty role", f, ""}, {"matching", f, RoleFull}, {"implicit restricted", r, RoleRestricted}} {
		out, err := c.RemovePeerIfRole(tc.id, tc.role)
		if err != nil || len(out.Peers) != 1 || out.Peers[0].DeviceID == tc.id {
			t.Fatalf("%s: %v", tc.name, err)
		}
		if tc.id == f && !out.Proxy.Exit.IsEmpty() {
			t.Errorf("%s: proxy.exit kept", tc.name)
		}
	}
	var mismatch *RoleMismatchError
	if out, err := c.RemovePeerIfRole(f, RoleAdmin); out != nil || !errors.As(err, &mismatch) || mismatch.Current != RoleFull {
		t.Fatalf("mismatch: %v", err)
	}
	if len(c.Peers) != 2 || c.Proxy.Exit != f {
		t.Fatalf("input changed: %+v", c.Peers)
	}
	if _, err := c.RemovePeerIfRole(roleID(9), RoleFull); !errors.Is(err, ErrPeerNotFound) {
		t.Fatalf("unknown peer: %v", err)
	}
	var field *FieldError
	if _, err := c.RemovePeerIfRole(f, "root"); !errors.As(err, &field) {
		t.Fatalf("bogus role: %v", err)
	}
}
