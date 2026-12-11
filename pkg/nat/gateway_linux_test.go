// Copyright (C) 2026 The lapis-p2p Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package nat

import (
	"strings"
	"testing"
)

func TestParseProcRoute(t *testing.T) {
	const table = `Iface	Destination	Gateway 	Flags	RefCnt	Use	Metric	Mask		MTU	Window	IRTT
tailscale0	00004064	00000000	0001	0	0	0	0000C0FF	0	0	0
wlp1s0	00000000	0130140A	0003	0	0	600	00000000	0	0	0
eth0	00000000	0101A8C0	0003	0	0	100	00000000	0	0	0
wlp1s0	0030140A	00000000	0001	0	0	600	00FCFFFF	0	0	0
`
	gw, err := parseProcRoute(strings.NewReader(table))
	if err != nil || gw.String() != "192.168.1.1" {
		t.Fatalf("got %v %v, want the lowest-metric default route 192.168.1.1", gw, err)
	}
	if _, err := parseProcRoute(strings.NewReader("Iface\tDestination\n")); err == nil {
		t.Fatal("no default route should be an error")
	}
}

func TestDefaultGatewayDoesNotPanic(t *testing.T) {
	gw, err := defaultGateway()
	t.Logf("default gateway: %v (%v)", gw, err)
}
