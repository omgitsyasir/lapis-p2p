// Copyright (C) 2026 The lapis-p2p Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

//go:build !windows

package transfer

import "os"

// reparseTag is 0: only Windows has reparse points.
func reparseTag(*os.Root, string) (uint32, error) { return 0, nil }
