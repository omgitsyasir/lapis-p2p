// Copyright (C) 2026 The lapis-p2p Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

// Package nettest builds synthetic bind errors for tests. It is not for
// production code.
package nettest

import (
	"net"
	"os"
	"syscall"
)

// wrap builds the error shape net.Listen returns for a failed bind.
func wrap(errno syscall.Errno) error {
	return &net.OpError{Op: "listen", Net: "udp", Err: os.NewSyscallError("bind", errno)}
}
