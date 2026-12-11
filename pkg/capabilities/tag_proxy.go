// Copyright (C) 2026 The lapis-p2p Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

//go:build proxy

package capabilities

func init() {
	register("proxy", Feature{
		Name: "proxy", Status: StatusExperimental, Tag: "proxy",
		Description: "Loopback SOCKS5 and HTTP CONNECT proxy to <peer>.lapis names and mesh addresses only.",
	})
}
