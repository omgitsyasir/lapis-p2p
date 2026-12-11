// Copyright (C) 2026 The lapis-p2p Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package control

import "errors"

// ErrAlreadyRunning means another process is serving the control address.
var ErrAlreadyRunning = errors.New("control: another daemon is already serving this profile")
