// Copyright (C) 2026 The lapis-p2p Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package services

import (
	"net"

	"github.com/omgitsyasir/lapis-p2p/pkg/identity"
	"github.com/omgitsyasir/lapis-p2p/pkg/transport"
)

// StreamConn adapts a tcp service stream to net.Conn, for code that wants
// one (HTTP clients, the proxy).
func StreamConn(st transport.Stream, peer identity.DeviceID, service string) net.Conn {
	return streamConn{Stream: st, addr: serviceAddr(service + "." + peer.String() + ".lapis")}
}

type streamConn struct {
	transport.Stream
	addr serviceAddr
}

func (c streamConn) LocalAddr() net.Addr  { return serviceAddr("local") }
func (c streamConn) RemoteAddr() net.Addr { return c.addr }

type serviceAddr string

func (a serviceAddr) Network() string { return "lapis" }
func (a serviceAddr) String() string  { return string(a) }
