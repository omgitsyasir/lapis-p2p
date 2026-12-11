// Copyright (C) 2026 The lapis-p2p Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package nat

import "errors"

// errNoGateway means no IPv4 default route was found.
var errNoGateway = errors.New("nat: no IPv4 default gateway")
