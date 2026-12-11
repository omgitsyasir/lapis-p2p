// Copyright (C) 2026 The lapis-p2p Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package config

import (
	"errors"
	"math/rand/v2"
	"net"
	"net/url"
	"strconv"
)

// Ports never chosen by PickListenPort: Syncthing's sync, discovery and relay
// ports, and our own LAN discovery port.
var reservedPorts = map[int]bool{21025: true, 21026: true, 21027: true, 22000: true, 22067: true, 22070: true, 24827: true}

// PickListenPort returns a random port in [20000, 60000) that is currently free
// for both TCP and UDP on all interfaces. The result is persisted in the
// profile config so NAT mappings, firewall state and cached discovery records
// survive restarts.
func PickListenPort() (int, error) {
	for range 64 {
		p := 20000 + rand.IntN(40000)
		if reservedPorts[p] {
			continue
		}
		if portFree(p) {
			return p, nil
		}
	}
	return 0, errors.New("no free listen port found")
}

func portFree(p int) bool {
	addr := net.JoinHostPort("", strconv.Itoa(p))
	tl, err := net.Listen("tcp", addr)
	if err != nil {
		return false
	}
	defer tl.Close()
	ul, err := net.ListenPacket("udp", addr)
	if err != nil {
		return false
	}
	ul.Close()
	return true
}

// PinEphemeralPorts replaces port 0 in quic:// and tcp:// listen addresses
// with port. It reports whether anything changed.
func (c *Config) PinEphemeralPorts(port int) bool {
	changed := false
	for i, a := range c.Listen.Addresses {
		u, err := url.Parse(a)
		if err != nil || (u.Scheme != "quic" && u.Scheme != "tcp") {
			continue
		}
		host, p, err := net.SplitHostPort(u.Host)
		if err != nil || p != "0" {
			continue
		}
		u.Host = net.JoinHostPort(host, strconv.Itoa(port))
		c.Listen.Addresses[i] = u.String()
		changed = true
	}
	return changed
}
