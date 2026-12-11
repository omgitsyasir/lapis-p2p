// Copyright (C) 2026 The lapis-p2p Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package mesh

import (
	"net/netip"
	"testing"

	"github.com/omgitsyasir/lapis-p2p/pkg/identity"
)

var (
	prefix6 = netip.MustParsePrefix("fd9d:fdd:6c0::/48")
	cidr4   = netip.MustParsePrefix("100.112.0.0/16")
)

func testID(b byte) identity.DeviceID {
	var id identity.DeviceID
	for i := range id {
		id[i] = b + byte(i)
	}
	return id
}

func TestDeviceIPv6(t *testing.T) {
	a, err := DeviceIPv6(prefix6, testID(1))
	if err != nil {
		t.Fatal(err)
	}
	if !prefix6.Contains(a) {
		t.Fatalf("%s not in %s", a, prefix6)
	}
	b, _ := DeviceIPv6(prefix6, testID(1))
	c, _ := DeviceIPv6(prefix6, testID(2))
	if a != b || a == c {
		t.Fatalf("not deterministic or not distinct: %s %s %s", a, b, c)
	}
	if _, err := DeviceIPv6(netip.MustParsePrefix("fd00::/64"), testID(1)); err == nil {
		t.Fatal("accepted a /64")
	}
}

func TestIPv4Candidate(t *testing.T) {
	for attempt := range uint32(200) {
		a, err := IPv4Candidate(cidr4, testID(3), attempt)
		if err != nil {
			t.Fatal(err)
		}
		if !cidr4.Contains(a) {
			t.Fatalf("%s not in %s", a, cidr4)
		}
		if a == cidr4.Addr() || a == netip.MustParseAddr("100.112.255.255") {
			t.Fatalf("got network/broadcast address %s", a)
		}
	}
	// A /30 has exactly two usable hosts.
	small := netip.MustParsePrefix("10.0.0.0/30")
	for attempt := range uint32(50) {
		a, _ := IPv4Candidate(small, testID(4), attempt)
		if a != netip.MustParseAddr("10.0.0.1") && a != netip.MustParseAddr("10.0.0.2") {
			t.Fatalf("/30 produced %s", a)
		}
	}
	x, _ := IPv4Candidate(cidr4, testID(3), 0)
	y, _ := IPv4Candidate(cidr4, testID(3), 1)
	if x == y {
		t.Log("attempts 0 and 1 collided (possible but unlikely)")
	}
}
