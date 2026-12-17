// Copyright (C) 2026 The lapis-p2p Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

// Package capabilities reports what this build of lapis-p2p contains: build
// tags, release tier, protocol versions and features. Embedders should check
// it (lapis-p2p capabilities --json, or v1.capabilities) rather than parse
// version strings.
package capabilities

import (
	"errors"
	"slices"

	"github.com/omgitsyasir/lapis-p2p/pkg/version"
)

// ErrNotCompiled is returned by features whose build tag was not set.
var ErrNotCompiled = errors.New("feature not compiled into this build")

// Feature status values.
const (
	StatusStable       = "stable"
	StatusExperimental = "experimental"
)

// Feature is one capability of this build.
type Feature struct {
	Name        string `json:"name"`
	Status      string `json:"status" enum:"stable,experimental"`
	Tag         string `json:"tag,omitempty" desc:"Build tag that enables this feature; empty for core features."`
	Description string `json:"description"`
}

// Protocols lists wire and contract versions.
type Protocols struct {
	ALPN          string `json:"alpn"`
	ControlAPI    string `json:"controlApi"`
	ControlFormat string `json:"controlFormat"`
	ConfigVersion int    `json:"configVersion"`
	EventsSchema  int    `json:"eventsSchema"`
}

// Report is the full capability description.
type Report struct {
	version.Info
	Tier      string    `json:"tier" enum:"core,standard,full,custom" desc:"Release tier implied by the build tags."`
	Tags      []string  `json:"tags"`
	Protocols Protocols `json:"protocols"`
	Features  []Feature `json:"features"`
}

// ConfigVersion is set by the config package's version; duplicated here as a
// constant to keep this package dependency-free. A test keeps them in sync.
const ConfigVersion = 1

var (
	tags     []string
	features = []Feature{
		{Name: "identity", Status: StatusStable, Description: "Ed25519 device certificates and DeviceIDs (SHA-256, Base32 + Luhn)."},
		{Name: "profiles", Status: StatusStable, Description: "Isolated --profile/--home instances with versioned JSON config."},
		{Name: "control", Status: StatusStable, Description: "JSON-RPC 2.0 over NDJSON on a Unix socket or Windows named pipe."},
		{Name: "control.http", Status: StatusExperimental, Description: "Optional loopback HTTP API with bearer-token and Host checks."},
		{Name: "events", Status: StatusStable, Description: "Typed event stream over the control socket and NDJSON stdout."},
		{Name: "transport", Status: StatusStable, Description: "QUIC and TLS-over-TCP (yamux) peer connections with DeviceID-pinned mTLS."},
		{Name: "discovery.lan", Status: StatusStable, Description: "LAN multicast announcements (IPv4 and IPv6)."},
		{Name: "discovery.global", Status: StatusExperimental, Description: "stdiscosrv-compatible global discovery client (no servers by default)."},
		{Name: "nat", Status: StatusExperimental, Description: "STUN on the shared QUIC socket, NAT-PMP and UPnP port mapping, hole punching."},
		{Name: "relay", Status: StatusExperimental, Description: "strelaysrv-compatible relay client with end-to-end TLS (no relays by default)."},
		{Name: "pairing", Status: StatusExperimental, Description: "LAN short codes and lapis://pair invites with PAKE and TLS channel binding."},
		{Name: "services", Status: StatusExperimental, Description: "Expose local TCP/UDP services to peers and forward loopback ports to them, with on-demand dialing."},
		{Name: "bridge", Status: StatusExperimental, Description: "UDP broadcast/multicast discovery bridge for LAN games."},
		{Name: "services.datagram", Status: StatusExperimental, Description: "UDP forwards over unreliable QUIC datagrams (no head-of-line blocking), with stream fallback."},
		{Name: "transfer", Status: StatusExperimental, Description: "Resumable file and directory transfers: FastCDC chunks, BLAKE3 verification, delta sync, shares and pull."},
		{Name: "transfer.multisource", Status: StatusExperimental, Description: "Fetch one transfer's chunks from several peers with identical content in parallel, with failover (v1.transfer.sources)."},
		{Name: "transfer.tag", Status: StatusExperimental, Description: "Transfer tags and receiver routes (transfer.routes, v1.transfer.routes.*), transfer.get and list filters."},
		{Name: "roles", Status: StatusExperimental, Description: "Per-peer roles (restricted, full, admin) with capability overrides; admin can only be granted locally."},
		{Name: "introducers", Status: StatusExperimental, Description: "Introducer peers whose peer lists are added as restricted peers; unpinned peers they drop are removed again."},
		{Name: "admin.remote", Status: StatusExperimental, Description: "JSON-RPC management by admin peers over the peer connection (v1.peer.call)."},
		{Name: "discoveryServer", Status: StatusExperimental, Description: "Peer-hosted rendezvous: address lookups and coordinated hole punching for paired peers (off by default)."},
		{Name: "relayServer", Status: StatusExperimental, Description: "Peer-hosted blind relay circuits for paired peers, with per-peer circuit limits and rate caps (off by default)."},
		{Name: "app.messages", Status: StatusExperimental, Description: "Small JSON messages between paired peers on topics the receiver allows (v1.app.*)."},
	}
)

// register is called from tag-gated files' init functions.
func register(tag string, f ...Feature) {
	tags = append(tags, tag)
	features = append(features, f...)
}

// Has reports whether a build tag was compiled in.
func Has(tag string) bool { return slices.Contains(tags, tag) }

// Get returns the capability report of this binary.
func Get() Report {
	t := slices.Clone(tags)
	slices.Sort(t)
	if t == nil {
		t = []string{}
	}
	return Report{
		Info: version.Get(),
		Tier: tier(t),
		Tags: t,
		Protocols: Protocols{
			ALPN:          version.ALPN,
			ControlAPI:    version.ControlAPI,
			ControlFormat: "jsonrpc-2.0+ndjson",
			ConfigVersion: ConfigVersion,
			EventsSchema:  version.EventsSchema,
		},
		Features: slices.Clone(features),
	}
}

func tier(sorted []string) string {
	switch {
	case len(sorted) == 0:
		return "core"
	case slices.Equal(sorted, []string{"mesh", "proxy"}):
		return "standard"
	case slices.Equal(sorted, []string{"mesh", "proxy", "webrtc"}):
		return "full"
	default:
		return "custom"
	}
}
