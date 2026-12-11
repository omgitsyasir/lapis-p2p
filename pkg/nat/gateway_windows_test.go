// Copyright (C) 2026 The lapis-p2p Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package nat

import (
	"encoding/binary"
	"testing"
)

func TestParseForwardTable(t *testing.T) {
	row := func(dest, mask [4]byte, hop [4]byte, metric uint32) []byte {
		r := make([]byte, 56)
		copy(r[0:], dest[:])
		copy(r[4:], mask[:])
		copy(r[12:], hop[:])
		binary.LittleEndian.PutUint32(r[36:], metric)
		return r
	}
	buf := binary.LittleEndian.AppendUint32(nil, 3)
	buf = append(buf, row([4]byte{10, 0, 0, 0}, [4]byte{255, 0, 0, 0}, [4]byte{}, 1)...)
	buf = append(buf, row([4]byte{}, [4]byte{}, [4]byte{192, 168, 1, 254}, 50)...)
	buf = append(buf, row([4]byte{}, [4]byte{}, [4]byte{192, 168, 1, 1}, 25)...)
	gw, err := parseForwardTable(buf)
	if err != nil || gw.String() != "192.168.1.1" {
		t.Fatalf("got %v %v", gw, err)
	}
}

func TestDefaultGatewayDoesNotPanic(t *testing.T) {
	gw, err := defaultGateway()
	t.Logf("default gateway: %v (%v)", gw, err)
}
