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

// Winsock error codes. Go does not map these onto the syscall.E* constants on
// Windows (those are invented values), so both forms are checked.
const (
	wsaEADDRINUSE      syscall.Errno = 10048
	wsaEADDRNOTAVAIL   syscall.Errno = 10049
	wsaEAFNOSUPPORT    syscall.Errno = 10047
	wsaEPROTONOSUPPORT syscall.Errno = 10043
	wsaEACCES          syscall.Errno = 10013
)

// IsAddrInUse reports whether err is "address already in use".
func IsAddrInUse(err error) bool {
	return errors.Is(err, wsaEADDRINUSE) || errors.Is(err, syscall.EADDRINUSE)
}

// IsAddrFamilyUnsupported reports whether err says the address family or
// protocol is not supported.
func IsAddrFamilyUnsupported(err error) bool {
	return errors.Is(err, wsaEAFNOSUPPORT) || errors.Is(err, wsaEPROTONOSUPPORT) ||
		errors.Is(err, syscall.EAFNOSUPPORT) || errors.Is(err, syscall.EPROTONOSUPPORT)
}

// IsAddrNotAvailable reports whether err is "cannot assign requested address".
func IsAddrNotAvailable(err error) bool {
	return errors.Is(err, wsaEADDRNOTAVAIL) || errors.Is(err, syscall.EADDRNOTAVAIL)
}

// IsPermissionDenied reports whether err is an access-denied error
// (WSAEACCES, also what excluded or exclusive-use ports look like).
func IsPermissionDenied(err error) bool {
	return errors.Is(err, wsaEACCES) || errors.Is(err, syscall.EACCES) || errors.Is(err, syscall.EPERM)
}
