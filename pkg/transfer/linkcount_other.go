// Copyright (C) 2026 The lapis-p2p Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

//go:build !unix && !windows

package transfer

import "os"

// linkCount returns the number of names of the open file.
func linkCount(*os.File) (uint64, error) { return 1, nil }
