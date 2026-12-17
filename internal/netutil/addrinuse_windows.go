// Copyright (C) 2026 The lapis-p2p Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

//go:build windows

package netutil

import (
	"errors"
	"syscall"
)

// wsaEADDRINUSE is Winsock's WSAEADDRINUSE. Go does not map it onto
// syscall.EADDRINUSE on Windows (that constant is an invented value).
const wsaEADDRINUSE syscall.Errno = 10048

// IsAddrInUse reports whether err is "address already in use".
func IsAddrInUse(err error) bool {
	return errors.Is(err, wsaEADDRINUSE) || errors.Is(err, syscall.EADDRINUSE)
}
