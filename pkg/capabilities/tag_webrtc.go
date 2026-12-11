// Copyright (C) 2026 The lapis-p2p Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

//go:build webrtc

package capabilities

// The webrtc tag is reserved for the DataChannel gateway; no features are
// implemented yet, so only the tag is recorded.
func init() { register("webrtc") }
