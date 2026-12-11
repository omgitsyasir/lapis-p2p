// Copyright (C) 2026 The lapis-p2p Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package proxy

import (
	"net/netip"
	"testing"
)

func TestExitAllowed(t *testing.T) {
	tests := []struct {
		ip         string
		plain, lan bool // allowed without / with allowLAN
	}{
		{"93.184.216.34", true, true},
		{"2606:2800:220:1::1", true, true},
		{"127.0.0.1", false, true},
		{"127.5.5.5", false, true},
		{"::1", false, true},
		{"::ffff:127.0.0.1", false, true},
		{"10.0.0.1", false, true},
		{"10.255.255.255", false, true},
		{"172.16.0.1", false, true},
		{"172.31.255.254", false, true},
		{"172.32.0.1", true, true},
		{"192.168.1.1", false, true},
		{"::ffff:192.168.1.1", false, true},
		{"169.254.1.1", false, true},
		{"fe80::1", false, true},
		{"fd00::1", false, true},
		{"100.64.0.1", false, true},
		{"100.127.255.255", false, true},
		{"100.128.0.1", true, true},
		{"0.0.0.0", false, false},
		{"0.1.2.3", false, false},
		{"::", false, false},
		{"224.0.0.1", false, false},
		{"ff02::1", false, false},
		{"255.255.255.255", false, false},
	}
	for _, tt := range tests {
		ip := netip.MustParseAddr(tt.ip)
		if got := ExitAllowed(ip, false); got != tt.plain {
			t.Errorf("ExitAllowed(%s, false) = %v", tt.ip, got)
		}
		if got := ExitAllowed(ip, true); got != tt.lan {
			t.Errorf("ExitAllowed(%s, true) = %v", tt.ip, got)
		}
	}
	if ExitAllowed(netip.Addr{}, true) {
		t.Error("invalid address allowed")
	}
}
