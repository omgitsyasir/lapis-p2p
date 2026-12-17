// Copyright (C) 2026 The lapis-p2p Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

//go:build !windows && !darwin

package config

import "path/filepath"

// pathKey is the form of a path used for comparisons.
func pathKey(p string) string { return filepath.Clean(p) }
