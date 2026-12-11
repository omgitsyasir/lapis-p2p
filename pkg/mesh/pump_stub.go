// Copyright (C) 2026 The lapis-p2p Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

//go:build !mesh

package mesh

import "context"

// Pump returns ErrNotCompiled without the mesh build tag.
func Pump(context.Context, *Stack, PacketLink) error { return ErrNotCompiled }
