// Copyright (C) 2026 The lapis-p2p Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

//go:build !mesh

package mesh

import (
	"context"
	"net"
	"net/netip"
)

// Stack is unavailable without the mesh build tag; every method fails with
// ErrNotCompiled. The method set matches the real implementation so library
// users compile against every tier.
type Stack struct{}

// NewStack returns ErrNotCompiled.
func NewStack(Options) (*Stack, error) { return nil, ErrNotCompiled }

func (*Stack) MTU() int                                     { return 0 }
func (*Stack) InjectInbound([]byte) error                   { return ErrNotCompiled }
func (*Stack) ReadOutbound(context.Context) ([]byte, error) { return nil, ErrNotCompiled }
func (*Stack) ListenTCP(uint16) (net.Listener, error)       { return nil, ErrNotCompiled }
func (*Stack) DialTCP(context.Context, netip.AddrPort) (net.Conn, error) {
	return nil, ErrNotCompiled
}
func (*Stack) Close() error                             { return nil }
func (*Stack) IPv6() netip.Addr                         { return netip.Addr{} }
func (*Stack) IPv4() netip.Addr                         { return netip.Addr{} }
func (*Stack) SetIPv4(netip.Addr) error                 { return ErrNotCompiled }
func (*Stack) ListenUDP(uint16) (net.PacketConn, error) { return nil, ErrNotCompiled }
func (*Stack) DialUDP(netip.AddrPort) (net.Conn, error) { return nil, ErrNotCompiled }
