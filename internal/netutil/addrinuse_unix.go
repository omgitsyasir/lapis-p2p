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
