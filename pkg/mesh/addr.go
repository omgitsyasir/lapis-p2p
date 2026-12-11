// Copyright (C) 2026 The lapis-p2p Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

// Package mesh is lapis-p2p's userspace virtual network. Raw IP packets travel
// between peers as QUIC datagrams (or framed on a stream when relayed or too
// large) and terminate in an in-process gVisor netstack. The OS never sees the
// mesh addresses; applications reach them through port forwards.
//
// The netstack itself is only compiled with the "mesh" build tag. Address
// derivation in this file is always available, so CLIs and UIs can show mesh
// addresses in every tier.
package mesh

import (
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"net/netip"

	"github.com/omgitsyasir/lapis-p2p/pkg/identity"
)

const (
	iidLabel  = "lapis-p2p mesh iid v1"
	ipv4Label = "lapis-p2p mesh ipv4 v1"
)

// DeviceIPv6 returns the device's primary mesh address: the /48 prefix,
// subnet 0, and a 64-bit interface identifier hashed from the DeviceID.
// Collisions need ~2^32 devices, so no coordination is required.
func DeviceIPv6(prefix netip.Prefix, id identity.DeviceID) (netip.Addr, error) {
	if !prefix.Addr().Is6() || prefix.Bits() != 48 {
		return netip.Addr{}, fmt.Errorf("mesh: IPv6 prefix must be a /48, got %s", prefix)
	}
	h := sha256.New()
	h.Write([]byte(iidLabel))
	h.Write(id[:])
	sum := h.Sum(nil)

	a := prefix.Masked().Addr().As16()
	// bytes 6-7: subnet ID 0; bytes 8-15: interface identifier.
	copy(a[8:], sum[:8])
	return netip.AddrFrom16(a), nil
}

// IPv4Candidate returns the attempt-th candidate secondary IPv4 address for a
// device inside cidr, never the network or broadcast address. IPv4 ranges are
// small, so collisions are possible; callers resolve them by trying the next
// attempt (the resolution protocol is part of the mesh session, Phase 6).
func IPv4Candidate(cidr netip.Prefix, id identity.DeviceID, attempt uint32) (netip.Addr, error) {
	if !cidr.Addr().Is4() || cidr.Bits() < 8 || cidr.Bits() > 30 {
		return netip.Addr{}, fmt.Errorf("mesh: IPv4 range must be an IPv4 prefix /8-/30, got %s", cidr)
	}
	h := sha256.New()
	h.Write([]byte(ipv4Label))
	h.Write(id[:])
	var ab [4]byte
	binary.BigEndian.PutUint32(ab[:], attempt)
	h.Write(ab[:])
	sum := h.Sum(nil)

	hosts := uint32(1)<<(32-cidr.Bits()) - 2 // exclude network and broadcast
	host := 1 + binary.BigEndian.Uint32(sum[:4])%hosts
	base := cidr.Masked().Addr().As4()
	n := binary.BigEndian.Uint32(base[:]) + host
	var out [4]byte
	binary.BigEndian.PutUint32(out[:], n)
	return netip.AddrFrom4(out), nil
}

// ErrNotCompiled is returned when the mesh build tag was not set.
var ErrNotCompiled = errors.New("mesh: not compiled into this build (requires -tags mesh)")
