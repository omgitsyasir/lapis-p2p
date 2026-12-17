// Copyright (C) 2026 The lapis-p2p Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

// Package netutil holds small portable network helpers: the bind-error
// predicates IsAddrInUse, IsAddrFamilyUnsupported, IsAddrNotAvailable and
// IsPermissionDenied, implemented per OS in addrinuse_unix.go and
// addrinuse_windows.go. Package nettest builds matching synthetic errors for
// tests.
package netutil
