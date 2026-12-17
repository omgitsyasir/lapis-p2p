// Copyright (C) 2026 The lapis-p2p Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

//go:build windows

package nettest

import "syscall"

// FamilyUnsupported is an "address family not supported" bind error (WSAEAFNOSUPPORT).
func FamilyUnsupported() error { return wrap(syscall.Errno(10047)) }

// AddrNotAvailable is a "cannot assign requested address" bind error (WSAEADDRNOTAVAIL).
func AddrNotAvailable() error { return wrap(syscall.Errno(10049)) }

// PermissionDenied is a "permission denied" bind error (WSAEACCES).
func PermissionDenied() error { return wrap(syscall.Errno(10013)) }

// AddrInUse is an "address already in use" bind error (WSAEADDRINUSE).
func AddrInUse() error { return wrap(syscall.Errno(10048)) }
