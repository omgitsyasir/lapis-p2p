// Copyright (C) 2026 The lapis-p2p Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

//go:build !windows

package nettest

import "syscall"

// FamilyUnsupported is an "address family not supported" bind error.
func FamilyUnsupported() error { return wrap(syscall.EAFNOSUPPORT) }

// AddrNotAvailable is a "cannot assign requested address" bind error.
func AddrNotAvailable() error { return wrap(syscall.EADDRNOTAVAIL) }

// PermissionDenied is a "permission denied" bind error.
func PermissionDenied() error { return wrap(syscall.EACCES) }

// AddrInUse is an "address already in use" bind error.
func AddrInUse() error { return wrap(syscall.EADDRINUSE) }
