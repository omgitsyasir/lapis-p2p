// Copyright (C) 2026 The lapis-p2p Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package peers

import (
	"cmp"
	"net/netip"
	"net/url"
	"slices"
	"strings"

	"github.com/omgitsyasir/lapis-p2p/pkg/transport"
)

// Transport ranks, higher is better. A connection is only ever replaced by
// one of a strictly higher rank, or by the duplicate tie-break within a rank.
const (
	rankUnsupported = -1
	rankRelay       = 0
	rankTCP         = 1
	rankQUIC        = 2
)

func schemeRank(scheme string) int {
	switch scheme {
	case transport.SchemeQUIC:
		return rankQUIC
	case transport.SchemeTCP:
		return rankTCP
	case transport.SchemeRelay, transport.SchemeCircuit:
		return rankRelay
	default:
		return rankUnsupported
	}
}

// addrRank ranks a candidate address by its URL scheme.
func addrRank(addr string) int {
	scheme, _, ok := strings.Cut(addr, "://")
	if !ok {
		return rankUnsupported
	}
	return schemeRank(scheme)
}

// connRank ranks a live connection by its transport.
func connRank(c *transport.Conn) int { return schemeRank(c.Transport()) }

// isLANAddr reports whether a direct address points into a local network.
func isLANAddr(addr string) bool {
	u, err := url.Parse(addr)
	if err != nil {
		return false
	}
	ip, err := netip.ParseAddr(u.Hostname())
	return err == nil && transport.IsLocalNetwork(ip.Unmap())
}

// sortCandidates orders addresses deterministically for dialing: QUIC before
// TCP before relay; within a transport, LAN before WAN; then lexically, so the
// order never depends on discovery timing or map iteration. Unsupported
// schemes and duplicates are dropped.
func sortCandidates(addrs []string) []string {
	out := make([]string, 0, len(addrs))
	for _, a := range addrs {
		if a != "dynamic" && addrRank(a) != rankUnsupported && !slices.Contains(out, a) {
			out = append(out, a)
		}
	}
	slices.SortFunc(out, func(a, b string) int {
		return cmp.Or(
			cmp.Compare(addrRank(b), addrRank(a)),
			compareBool(isLANAddr(b), isLANAddr(a)),
			cmp.Compare(a, b),
		)
	})
	return out
}

func compareBool(a, b bool) int {
	switch {
	case a == b:
		return 0
	case a:
		return 1
	default:
		return -1
	}
}
