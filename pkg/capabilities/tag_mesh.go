// Copyright (C) 2026 The lapis-p2p Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

//go:build mesh

package capabilities

func init() {
	register("mesh", Feature{
		Name: "mesh", Status: StatusExperimental, Tag: "mesh",
		Description: "Userspace virtual network (gVisor netstack) routed over peer connections; IPv6 ULA primary, IPv4 secondary addressing.",
	})
}
