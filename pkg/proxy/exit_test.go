// Copyright (C) 2026 The lapis-p2p Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package proxy

import (
	"bytes"
	"net/netip"
	"strings"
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
		// IPv4 inside IPv6: mapped, NAT64 (well-known and local-use) and
		// the deprecated IPv4-compatible form.
		{"::ffff:10.0.0.1", false, true},
		{"::ffff:8.8.8.8", true, true},
		{"64:ff9b::7f00:1", false, true},
		{"64:ff9b::c0a8:101", false, true},
		{"64:ff9b::a9fe:a9fe", false, true},
		{"64:ff9b::808:808", true, true},
		{"64:ff9b:1::a00:1", false, true},
		{"64:ff9b::e000:1", false, false},
		{"64:ff9b::", false, false},
		{"::7f00:1", false, false},
		{"::a00:1", false, false},
		{"::808:808", false, false},
		{"fec0::1", false, true},
		{"fdff:ffff::1", false, true},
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

func TestExitDatagramFraming(t *testing.T) {
	for _, tc := range []struct {
		host string
		port uint16
	}{{"192.0.2.1", 53}, {"2001:db8::1", 443}, {"example.com", 27015}, {"::ffff:198.51.100.7", 1}} {
		b, err := appendDatagram(nil, tc.host, tc.port, []byte("payload"))
		if err != nil {
			t.Fatal(err)
		}
		f, err := readDatagram(bytes.NewReader(b), make([]byte, 65535))
		if err != nil {
			t.Fatal(err)
		}
		host, port, payload, err := parseDatagram(f)
		want := tc.host
		if ip, err := netip.ParseAddr(tc.host); err == nil {
			want = ip.Unmap().String()
		}
		if err != nil || host != want || port != tc.port || string(payload) != "payload" {
			t.Errorf("%+v: got %q %d %q %v", tc, host, port, payload, err)
		}
	}
	if _, err := appendDatagram(nil, strings.Repeat("a", 256), 1, nil); err == nil {
		t.Error("over-long name accepted")
	}
	for _, f := range [][]byte{{}, {1, 1, 2}, {3, 0, 0, 0}, {3, 5, 'a'}, {4, 1}, {9, 0, 0}} {
		if _, _, _, err := parseDatagram(f); err == nil {
			t.Errorf("malformed %x accepted", f)
		}
	}
}
