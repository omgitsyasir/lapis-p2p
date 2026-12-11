// Copyright (C) 2026 The lapis-p2p Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package config

// Network defaults. These are chosen to never collide with Syncthing
// (22000/tcp+udp, 21027/udp, ff12::8384) or Tailscale (fd7a:115c:a1e0::/48).
const (
	DefaultLocalIPv4Group  = "239.192.152.149:24827"
	DefaultLocalIPv6Group  = "[ff12::4c50:3250]:24827"
	DefaultLocalInterval   = 30
	DefaultHTTPAddress     = "127.0.0.1:0"
	DefaultMeshIPv6Prefix  = "fd9d:fdd:6c0::/48" // fd + first 40 bits of SHA-256("lapis-p2p mesh ula v1")
	DefaultMeshIPv4CIDR    = "100.112.0.0/16"
	DefaultMeshMTU         = 1280
	DefaultListenQUIC      = "quic://0.0.0.0:0"
	DefaultListenTCP       = "tcp://0.0.0.0:0"
	tailscaleULAPrefix     = "fd7a:115c:a1e0::/48"
	syncthingDiscoveryPort = 21027
)

// Default returns a config with every endpoint list empty: lapis-p2p never
// contacts a third-party server unless the user or embedding app configures one.
func Default() *Config {
	c := &Config{
		Version: CurrentVersion,
		Listen: ListenConfig{
			Addresses: []string{DefaultListenQUIC, DefaultListenTCP},
		},
		Discovery: DiscoveryConfig{
			Local: LocalDiscoveryConfig{
				Enabled:         true,
				IPv4Group:       DefaultLocalIPv4Group,
				IPv6Group:       DefaultLocalIPv6Group,
				IntervalSeconds: DefaultLocalInterval,
			},
		},
		NAT: NATConfig{UPnP: true, NATPMP: true},
		Control: ControlConfig{
			HTTP: HTTPAPIConfig{Enabled: false, Address: DefaultHTTPAddress},
		},
		Mesh: MeshConfig{
			Enabled:    false,
			IPv6Prefix: DefaultMeshIPv6Prefix,
			IPv4CIDR:   DefaultMeshIPv4CIDR,
			MTU:        DefaultMeshMTU,
		},
	}
	c.normalize()
	return c
}
