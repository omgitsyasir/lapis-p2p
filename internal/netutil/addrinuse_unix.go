// Copyright (C) 2026 The lapis-p2p Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

//go:build !windows

package netutil

import (
	"errors"
	"syscall"
)

// IsAddrInUse reports whether err is "address already in use" (EADDRINUSE).
func IsAddrInUse(err error) bool {
	return errors.Is(err, syscall.EADDRINUSE)
}

// IsAddrFamilyUnsupported reports whether err says the address family or
// protocol is not supported (EAFNOSUPPORT, EPROTONOSUPPORT).
func IsAddrFamilyUnsupported(err error) bool {
	return errors.Is(err, syscall.EAFNOSUPPORT) || errors.Is(err, syscall.EPROTONOSUPPORT)
}

// IsAddrNotAvailable reports whether err is "cannot assign requested address"
// (EADDRNOTAVAIL).
func IsAddrNotAvailable(err error) bool {
	return errors.Is(err, syscall.EADDRNOTAVAIL)
}

// IsPermissionDenied reports whether err is EACCES or EPERM.
func IsPermissionDenied(err error) bool {
	return errors.Is(err, syscall.EACCES) || errors.Is(err, syscall.EPERM)
}
