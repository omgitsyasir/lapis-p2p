// Copyright (C) 2026 The lapis-p2p Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

// Package config defines the versioned per-profile configuration, its
// defaults, validation, on-disk storage and profile path layout.
package config

import (
	"cmp"
	"encoding/json"

	"github.com/omgitsyasir/lapis-p2p/pkg/identity"
)

// CurrentVersion is the config format version written by this build.
const CurrentVersion = 1

// Config is the complete configuration of one profile.
type Config struct {
	Version    int             `json:"version" desc:"Config format version; migrated automatically on load."`
	Device     DeviceConfig    `json:"device"`
	Listen     ListenConfig    `json:"listen"`
	Discovery  DiscoveryConfig `json:"discovery"`
	NAT        NATConfig       `json:"nat"`
	Relays     []string        `json:"relays" desc:"Relay endpoints (relay://host:port/?id=<DeviceID> or dynamic+https://pool/endpoint). Empty by default."`
	Rendezvous []string        `json:"rendezvous" desc:"Pairing rendezvous endpoints for internet short codes. Empty by default."`
	Control    ControlConfig   `json:"control"`
	Mesh       MeshConfig      `json:"mesh"`
	Peers      []PeerConfig    `json:"peers"`
	Services   []ServiceConfig `json:"services" desc:"Local endpoints exposed to peers (lapis-p2p expose)."`
	Forwards   []ForwardConfig `json:"forwards" desc:"Persisted local port forwards to peers' services (lapis-p2p connect --persist)."`
	Bridges    []BridgeConfig  `json:"bridges" desc:"UDP broadcast/multicast discovery bridges (LAN games)."`
	Proxy      ProxyConfig     `json:"proxy"`
	Shares     []ShareConfig   `json:"shares" desc:"Local files or directories peers may pull (lapis-p2p pull)."`
	Transfer   TransferConfig  `json:"transfer"`
	App        AppConfig       `json:"app" desc:"App messages: topics peers may send on, the per-peer rate limit and the outgoing queue limits."`
	// Peer-hosted modules this device offers to its peers (off by default;
	// who may use them follows each peer's role and overrides).
	DiscoveryServer DiscoveryServerConfig `json:"discoveryServer"`
	RelayServer     RelayServerConfig     `json:"relayServer"`
	ExitNode        ExitNodeConfig        `json:"exitNode"`
	// Extensions holds opaque data owned by embedding applications. Keys should
	// be reverse-DNS names (com.example.launcher). lapis-p2p never interprets it.
	Extensions map[string]json.RawMessage `json:"extensions,omitempty" desc:"Opaque data owned by embedding applications, keyed by reverse-DNS name."`
}

// DeviceConfig describes this node.
type DeviceConfig struct {
	Name string `json:"name" desc:"Human-readable device name shown to peers (max 64 characters)."`
}

// ListenConfig holds transport listen addresses.
type ListenConfig struct {
	Addresses []string `json:"addresses" desc:"quic:// and tcp:// listen URLs. 'lapis-p2p init' replaces port 0 with a persisted random port."`
	Strict    bool     `json:"strict" desc:"If true, the daemon exits when a listener cannot bind (v0.1.0 behaviour). Default false: the listener is skipped and reported in v1.status listenErrors."`
}

// DiscoveryConfig configures peer address discovery.
type DiscoveryConfig struct {
	Local  LocalDiscoveryConfig `json:"local"`
	Global []string             `json:"global" desc:"stdiscosrv-compatible discovery server URLs (https://host/?id=<DeviceID>). Empty by default."`
}

// LocalDiscoveryConfig configures LAN multicast announcements.
type LocalDiscoveryConfig struct {
	Enabled         bool   `json:"enabled"`
	IPv4Group       string `json:"ipv4Group" desc:"IPv4 multicast group host:port."`
	IPv6Group       string `json:"ipv6Group" desc:"IPv6 multicast group [addr]:port."`
	IntervalSeconds int    `json:"intervalSeconds" desc:"Announcement interval in seconds (5-3600)."`
}

// NATConfig configures NAT traversal helpers.
type NATConfig struct {
	UPnP        bool     `json:"upnp" desc:"Request port mappings via UPnP IGD."`
	NATPMP      bool     `json:"natpmp" desc:"Request port mappings via NAT-PMP/PCP."`
	STUNServers []string `json:"stunServers" desc:"STUN servers as host:port. Empty by default."`
}

// ControlConfig configures local control interfaces.
type ControlConfig struct {
	HTTP HTTPAPIConfig `json:"http"`
}

// HTTPAPIConfig configures the optional localhost HTTP API.
type HTTPAPIConfig struct {
	Enabled bool   `json:"enabled" desc:"Serve the JSON-RPC API over HTTP on a loopback address. Requires the bearer token from the profile's api-token file."`
	Address string `json:"address" desc:"Loopback listen address host:port; port 0 picks a free port, reported by v1.status."`
}

// MeshConfig configures the virtual network (requires the mesh build tag).
type MeshConfig struct {
	Enabled    bool   `json:"enabled"`
	IPv6Prefix string `json:"ipv6Prefix" desc:"ULA /48 from which device addresses are derived (primary mesh addressing)."`
	IPv4CIDR   string `json:"ipv4Cidr" desc:"IPv4 range for secondary addresses used by IPv4-only games (prefix length 8-24)."`
	MTU        int    `json:"mtu" desc:"Virtual link MTU (1280-9000). Packets larger than the QUIC datagram limit use the stream path."`
}

// PeerConfig is a trusted peer, pinned by DeviceID.
type PeerConfig struct {
	DeviceID   identity.DeviceID `json:"deviceId"`
	Name       string            `json:"name,omitempty"`
	Addresses  []string          `json:"addresses" desc:"\"dynamic\" (use discovery) and/or explicit quic://, tcp://, relay:// or circuit://<host DeviceID> URLs."`
	AutoAccept bool              `json:"autoAccept,omitempty" desc:"Accept transfers from this peer without asking (same as overrides.autoAcceptTransfers: true, which wins when set)."`
	Role       string            `json:"role,omitempty" enum:"restricted,full,admin" desc:"What the peer may use on this device: restricted (default: only services, shares and bridges that allow it explicitly, transfers need approval), full (every enabled host module and exposed service, auto-accepted transfers), admin (full plus remote management over the peer connection; only settable locally)."`
	Overrides  *PeerOverrides    `json:"overrides,omitempty" desc:"Per-capability exceptions to the role's defaults; absent fields follow the role."`
	Introducer bool              `json:"introducer,omitempty" desc:"Add the peers this device introduces (its own peer list) as restricted peers."`
	// IntroducedBy records which introducer added this peer.
	IntroducedBy identity.DeviceID `json:"introducedBy,omitzero" desc:"Introducer that added this peer automatically."`
}

// HasDynamic reports whether the peer's addresses include "dynamic".
func (p PeerConfig) HasDynamic() bool {
	for _, a := range p.Addresses {
		if a == "dynamic" {
			return true
		}
	}
	return false
}

// normalize replaces nil slices with empty ones so JSON output is stable.
func (c *Config) normalize() {
	for _, s := range []*[]string{&c.Relays, &c.Rendezvous, &c.Listen.Addresses, &c.Discovery.Global, &c.NAT.STUNServers} {
		if *s == nil {
			*s = []string{}
		}
	}
	if c.Peers == nil {
		c.Peers = []PeerConfig{}
	}
	if c.Services == nil {
		c.Services = []ServiceConfig{}
	}
	for i := range c.Services {
		if c.Services[i].Allow == nil {
			c.Services[i].Allow = []identity.DeviceID{}
		}
	}
	if c.Forwards == nil {
		c.Forwards = []ForwardConfig{}
	}
	if c.Bridges == nil {
		c.Bridges = []BridgeConfig{}
	}
	for i := range c.Bridges {
		if c.Bridges[i].Peers == nil {
			c.Bridges[i].Peers = []identity.DeviceID{}
		}
	}
	if c.RelayServer.MaxCircuitsPerPeer == 0 {
		c.RelayServer.MaxCircuitsPerPeer = DefaultMaxCircuitsPerPeer
	}
	if c.Proxy.Address == "" {
		c.Proxy.Address = DefaultProxyAddress
	}
	if c.Shares == nil {
		c.Shares = []ShareConfig{}
	}
	for i := range c.Shares {
		if c.Shares[i].Allow == nil {
			c.Shares[i].Allow = []identity.DeviceID{}
		}
	}
	c.normalizeApp()
	if c.Transfer.Routes == nil {
		c.Transfer.Routes = []TransferRouteConfig{}
	}
	for i := range c.Transfer.Routes {
		if c.Transfer.Routes[i].FromPeers == nil {
			c.Transfer.Routes[i].FromPeers = []identity.DeviceID{}
		}
	}
	c.Transfer.KeepFinishedHours = cmp.Or(c.Transfer.KeepFinishedHours, DefaultKeepFinishedHours)
	c.Transfer.MaxFinished = cmp.Or(c.Transfer.MaxFinished, DefaultMaxFinished)
	for i := range c.Peers {
		if c.Peers[i].Addresses == nil {
			c.Peers[i].Addresses = []string{}
		}
	}
}

// Clone returns a deep copy.
func (c *Config) Clone() *Config {
	b, err := json.Marshal(c)
	if err != nil {
		panic(err) // Config always marshals
	}
	var out Config
	if err := json.Unmarshal(b, &out); err != nil {
		panic(err)
	}
	return &out
}
