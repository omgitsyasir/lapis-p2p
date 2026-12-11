// Copyright (C) 2026 The lapis-p2p Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package config

import (
	"fmt"
	"slices"

	"github.com/omgitsyasir/lapis-p2p/pkg/identity"
)

// Peer roles. The empty role means RoleRestricted.
const (
	RoleRestricted = "restricted"
	RoleFull       = "full"
	RoleAdmin      = "admin"
)

// Roles lists the valid roles, least privileged first.
var Roles = []string{RoleRestricted, RoleFull, RoleAdmin}

// DefaultMaxCircuitsPerPeer bounds relay circuits a peer may take part in.
const DefaultMaxCircuitsPerPeer = 8

// PeerOverrides are per-capability exceptions to a role's defaults. A nil
// field follows the role.
type PeerOverrides struct {
	CanDiscover         *bool `json:"canDiscover,omitempty" desc:"May look up other peers through this device's discovery server and receive its introductions."`
	CanRelay            *bool `json:"canRelay,omitempty" desc:"May open (and receive) relay circuits through this device's relay server."`
	CanExit             *bool `json:"canExit,omitempty" desc:"May use this device as a proxy exit node."`
	AllowLAN            *bool `json:"allowLAN,omitempty" desc:"Exit traffic may reach loopback and private (RFC 1918, ULA, link-local, CGNAT) addresses of this device's network. Default false for every role."`
	AutoAcceptTransfers *bool `json:"autoAcceptTransfers,omitempty" desc:"Accept transfers from this peer without asking."`
}

// OverrideNames are the JSON names of PeerOverrides fields, for CLIs and RPC.
var OverrideNames = []string{"canDiscover", "canRelay", "canExit", "allowLAN", "autoAcceptTransfers"}

// Field returns a pointer to the override named name (see OverrideNames).
func (o *PeerOverrides) Field(name string) (**bool, error) {
	switch name {
	case "canDiscover":
		return &o.CanDiscover, nil
	case "canRelay":
		return &o.CanRelay, nil
	case "canExit":
		return &o.CanExit, nil
	case "allowLAN":
		return &o.AllowLAN, nil
	case "autoAcceptTransfers":
		return &o.AutoAcceptTransfers, nil
	}
	return nil, fmt.Errorf("unknown override %q (want one of %v)", name, OverrideNames)
}

func (o *PeerOverrides) empty() bool {
	return o == nil || (o.CanDiscover == nil && o.CanRelay == nil && o.CanExit == nil && o.AllowLAN == nil && o.AutoAcceptTransfers == nil)
}

// EffectiveRole returns the peer's role, with the empty value as restricted.
func (p PeerConfig) EffectiveRole() string {
	if p.Role == "" {
		return RoleRestricted
	}
	return p.Role
}

// DiscoveryServerConfig lets peers find each other through this device.
type DiscoveryServerConfig struct {
	Enabled bool `json:"enabled" desc:"Answer address lookups (and coordinate hole punches) for peers with canDiscover, and introduce this device's peers to them."`
}

// RelayServerConfig lets peers reach each other through this device.
type RelayServerConfig struct {
	Enabled            bool  `json:"enabled" desc:"Carry end-to-end encrypted circuits between peers that both have canRelay (blind: only TLS ciphertext passes through)."`
	MaxCircuitsPerPeer int   `json:"maxCircuitsPerPeer" desc:"Circuits a peer may take part in at once, as either end (1-1024, default 8)."`
	MaxBytesPerSec     int64 `json:"maxBytesPerSec,omitempty" desc:"Rate cap in bytes/s per requesting peer and direction, shared by all of that peer's circuits; 0 = unlimited."`
}

// ExitNodeConfig lets peers use this device as a proxy exit (proxy build tag).
type ExitNodeConfig struct {
	Enabled bool `json:"enabled" desc:"Open outbound TCP connections (resolving DNS here) for peers with canExit. Loopback and private addresses are refused unless the peer has allowLAN."`
}

// Permissions are what one peer may use on this device, after its role,
// overrides and the enabled modules are combined.
type Permissions struct {
	DeviceID            identity.DeviceID `json:"deviceId"`
	Trusted             bool              `json:"trusted"`
	Role                string            `json:"role" enum:"restricted,full,admin"`
	AllServices         bool              `json:"allServices" desc:"Every exposed service and share, beyond those that allow the peer explicitly (full and admin)."`
	CanDiscover         bool              `json:"canDiscover" desc:"Discovery server lookups and introductions (needs discoveryServer.enabled)."`
	CanRelay            bool              `json:"canRelay" desc:"Relay circuits (needs relayServer.enabled)."`
	CanExit             bool              `json:"canExit" desc:"Exit node (needs exitNode.enabled and the proxy build tag)."`
	AllowLAN            bool              `json:"allowLAN"`
	AutoAcceptTransfers bool              `json:"autoAcceptTransfers"`
	Admin               bool              `json:"admin" desc:"Remote management over the peer connection."`
}

// Permissions returns the effective permissions of id. Untrusted devices get none.
func (c *Config) Permissions(id identity.DeviceID) Permissions {
	p, ok := c.Peer(id)
	if !ok {
		return Permissions{DeviceID: id, Role: RoleRestricted}
	}
	role := p.EffectiveRole()
	privileged := role == RoleFull || role == RoleAdmin
	o := p.Overrides
	if o == nil {
		o = &PeerOverrides{}
	}
	pick := func(ov *bool, def bool) bool {
		if ov != nil {
			return *ov
		}
		return def
	}
	return Permissions{
		DeviceID:            id,
		Trusted:             true,
		Role:                role,
		AllServices:         privileged,
		CanDiscover:         c.DiscoveryServer.Enabled && pick(o.CanDiscover, privileged),
		CanRelay:            c.RelayServer.Enabled && pick(o.CanRelay, privileged),
		CanExit:             c.ExitNode.Enabled && pick(o.CanExit, privileged),
		AllowLAN:            pick(o.AllowLAN, false),
		AutoAcceptTransfers: pick(o.AutoAcceptTransfers, privileged || p.AutoAccept),
		Admin:               role == RoleAdmin,
	}
}

// Admins returns the DeviceIDs of admin peers, sorted.
func (c *Config) Admins() []identity.DeviceID {
	var out []identity.DeviceID
	for _, p := range c.Peers {
		if p.EffectiveRole() == RoleAdmin {
			out = append(out, p.DeviceID)
		}
	}
	slices.SortFunc(out, func(a, b identity.DeviceID) int { return a.Compare(b) })
	return out
}

// SameAdmins reports whether a and b grant admin to exactly the same peers.
func SameAdmins(a, b *Config) bool { return slices.Equal(a.Admins(), b.Admins()) }

// UpdatePeer returns a validated copy of c with the peer id changed by edit.
func (c *Config) UpdatePeer(id identity.DeviceID, edit func(*PeerConfig) error) (*Config, error) {
	out := c.Clone()
	i := slices.IndexFunc(out.Peers, func(p PeerConfig) bool { return p.DeviceID == id })
	if i < 0 {
		return nil, fmt.Errorf("%w: %s", ErrPeerNotFound, id)
	}
	if err := edit(&out.Peers[i]); err != nil {
		return nil, err
	}
	if out.Peers[i].Overrides.empty() {
		out.Peers[i].Overrides = nil
	}
	if out.Peers[i].Role == RoleRestricted {
		out.Peers[i].Role = "" // the default is stored as absent
	}
	out.normalize()
	if err := out.Validate(); err != nil {
		return nil, err
	}
	return out, nil
}
