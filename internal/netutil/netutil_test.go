// Copyright (C) 2026 The lapis-p2p Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package netutil

import (
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"testing"
)

func TestIsAddrInUse(t *testing.T) {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	_, err = net.Listen("tcp", l.Addr().String())
	if !IsAddrInUse(err) {
		t.Fatalf("second TCP bind not detected: %v", err)
	}
	if !IsAddrInUse(fmt.Errorf("wrap: %w", err)) {
		t.Fatal("wrapped error not detected")
	}

	u, err := net.ListenPacket("udp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer u.Close()
	if _, err := net.ListenPacket("udp", u.LocalAddr().String()); err == nil {
		t.Log("second UDP bind succeeded on this OS; only TCP asserted")
	} else if !IsAddrInUse(err) {
		t.Fatalf("second UDP bind not detected: %v", err)
	}

	syn := syntheticAddrInUse()
	for _, e := range []error{
		syn,
		&net.OpError{Op: "listen", Net: "tcp", Err: os.NewSyscallError("bind", syn)},
	} {
		if !IsAddrInUse(e) {
			t.Fatalf("synthetic error not detected: %v", e)
		}
	}

	// Real dial refusal: close a listener and dial it.
	addr := l.Addr().String()
	l.Close()
	_, derr := net.Dial("tcp", addr)
	for _, e := range []error{nil, derr, context.Canceled, os.ErrPermission, errors.New("x")} {
		if IsAddrInUse(e) {
			t.Fatalf("false positive: %v", e)
		}
	}
}
