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
		Description: "Loopback SOCKS5 (CONNECT, UDP ASSOCIATE) and HTTP proxy to <peer>.lapis names and mesh addresses, and to the internet through a selected exit peer.",
	}, Feature{
		Name: "exitNode", Status: StatusExperimental, Tag: "proxy",
		Description: "Exit node for peers with canExit (TCP and UDP): remote DNS resolution, loopback and private ranges blocked unless allowLAN (off by default).",
	})
}
