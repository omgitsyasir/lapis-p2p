// Copyright (C) 2026 The lapis-p2p Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package transport

import (
	"fmt"
	"net"
	"net/netip"
	"net/url"
	"strconv"
)

// Scheme names used in transport URLs.
const (
	SchemeQUIC = "quic"
	SchemeTCP  = "tcp"
	// SchemeRelay names connections carried over a relay (TLS+yamux on a relayed TCP stream).
	SchemeRelay = "relay"
	// SchemeCircuit names candidate addresses circuit://<host DeviceID>: a
	// circuit through a peer's relay server. Such connections report
	// SchemeRelay as their transport.
	SchemeCircuit = "circuit"
)

// Addr is a parsed transport URL such as quic://192.0.2.1:22000.
type Addr struct {
	Scheme string
	Host   string // IP literal, hostname, or "" for all interfaces
	Port   int
}

// ParseAddr parses a quic:// or tcp:// URL.
func ParseAddr(s string) (Addr, error) {
	u, err := url.Parse(s)
	if err != nil {
		return Addr{}, err
	}
	if u.Scheme != SchemeQUIC && u.Scheme != SchemeTCP {
		return Addr{}, fmt.Errorf("unsupported transport scheme %q", u.Scheme)
	}
	host, port, err := net.SplitHostPort(u.Host)
	if err != nil {
		return Addr{}, fmt.Errorf("%q: %w", s, err)
	}
	p, err := strconv.Atoi(port)
	if err != nil || p < 0 || p > 65535 {
		return Addr{}, fmt.Errorf("%q: invalid port", s)
	}
	return Addr{Scheme: u.Scheme, Host: host, Port: p}, nil
}

// HostPort returns host:port.
func (a Addr) HostPort() string { return net.JoinHostPort(a.Host, strconv.Itoa(a.Port)) }

func (a Addr) String() string { return a.Scheme + "://" + a.HostPort() }

// family returns "4", "6" or "" (dual stack / unknown) for the address host.
func (a Addr) family() string {
	ip, err := netip.ParseAddr(a.Host)
	switch {
	case a.Host == "" || err != nil:
		return ""
	case ip.Unmap().Is4():
		return "4"
	default:
		return "6"
	}
}

// network returns the Go network name for listening on a.
func (a Addr) network() string {
	base := "udp"
	if a.Scheme == SchemeTCP {
		base = "tcp"
	}
	return base + a.family()
}

// IsLocalNetwork reports whether ip is loopback, link-local, RFC 1918 or a
// unique local IPv6 address: the addresses that indicate a LAN connection.
func IsLocalNetwork(ip netip.Addr) bool {
	ip = ip.Unmap()
	return ip.IsLoopback() || ip.IsPrivate() || ip.IsLinkLocalUnicast()
}
