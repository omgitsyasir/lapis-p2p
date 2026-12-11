// Copyright (C) 2026 The lapis-p2p Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package nat

import (
	"encoding/binary"
	"net/netip"
	"unsafe"

	"golang.org/x/sys/windows"
)

var procGetIpForwardTable = windows.NewLazySystemDLL("iphlpapi.dll").NewProc("GetIpForwardTable")

// defaultGateway returns the lowest-metric IPv4 default route's next hop
// from GetIpForwardTable (MIB_IPFORWARDTABLE of 14-DWORD MIB_IPFORWARDROWs).
func defaultGateway() (netip.Addr, error) {
	var size uint32
	r, _, _ := procGetIpForwardTable.Call(0, uintptr(unsafe.Pointer(&size)), 0)
	if r != uintptr(windows.ERROR_INSUFFICIENT_BUFFER) || size == 0 {
		return netip.Addr{}, errNoGateway
	}
	buf := make([]byte, size)
	r, _, _ = procGetIpForwardTable.Call(uintptr(unsafe.Pointer(&buf[0])), uintptr(unsafe.Pointer(&size)), 0)
	if r != 0 {
		return netip.Addr{}, windows.Errno(r)
	}
	return parseForwardTable(buf)
}

func parseForwardTable(buf []byte) (netip.Addr, error) {
	const rowSize = 14 * 4
	if len(buf) < 4 {
		return netip.Addr{}, errNoGateway
	}
	n := int(binary.LittleEndian.Uint32(buf))
	best, bestMetric := netip.Addr{}, uint32(0)
	for i := range n {
		off := 4 + i*rowSize
		if off+rowSize > len(buf) {
			break
		}
		row := buf[off : off+rowSize]
		dest := binary.LittleEndian.Uint32(row[0:])
		mask := binary.LittleEndian.Uint32(row[4:])
		metric := binary.LittleEndian.Uint32(row[36:]) // dwForwardMetric1
		if dest != 0 || mask != 0 {
			continue
		}
		// DWORD addresses are in network byte order in memory.
		hop := netip.AddrFrom4([4]byte(row[12:16]))
		if hop.IsUnspecified() {
			continue
		}
		if !best.IsValid() || metric < bestMetric {
			best, bestMetric = hop, metric
		}
	}
	if !best.IsValid() {
		return netip.Addr{}, errNoGateway
	}
	return best, nil
}
