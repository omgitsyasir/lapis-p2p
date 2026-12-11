// Copyright (C) 2026 The lapis-p2p Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package mesh

import "context"

// PacketLink carries raw IP packets to and from one peer.
// *transport.Conn implements it (QUIC datagrams with a framed-stream fallback).
type PacketLink interface {
	SendPacket(p []byte) error
	ReceivePacket(ctx context.Context) ([]byte, error)
}
