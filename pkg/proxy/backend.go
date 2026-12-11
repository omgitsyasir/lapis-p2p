// Copyright (C) 2026 The lapis-p2p Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

// Package proxy is a loopback SOCKS5 (RFC 1928, CONNECT) and HTTP proxy
// (CONNECT and absolute-form requests) that reaches peers:
// <peer>.lapis, <service>.<peer>.lapis and mesh addresses. Every other
// destination goes to the selected exit peer (which resolves DNS) or, with
// none selected, is refused; it only listens on loopback, so it is never
// an open proxy. It needs the proxy build tag; without it New returns
// ErrNotCompiled.
package proxy

import (
	"context"
	"errors"
	"log/slog"
	"net"
	"net/netip"

	"github.com/omgitsyasir/lapis-p2p/pkg/capabilities"
	"github.com/omgitsyasir/lapis-p2p/pkg/events"
	"github.com/omgitsyasir/lapis-p2p/pkg/identity"
)

// ErrNotCompiled is returned by New without the proxy build tag.
var ErrNotCompiled = capabilities.ErrNotCompiled

// Routing errors; SOCKS5 and HTTP map them to reply codes.
var (
	ErrNotMesh     = errors.New("proxy: destination is not a peer or mesh address")
	ErrUnknownPeer = errors.New("proxy: unknown peer")
	ErrNoRoute     = errors.New("proxy: the peer exposes no service on that port and the mesh is not running")
	// ErrMeshDown is returned (wrapped) by Backend.DialMesh when the mesh
	// is not running; the proxy then tries a matching service instead.
	ErrMeshDown = errors.New("proxy: mesh is not running")
)

// Backend is what the proxy needs from the node.
type Backend interface {
	// ResolvePeer maps a peer name, full DeviceID or short ID (as used in
	// <x>.lapis) to a trusted peer.
	ResolvePeer(name string) (identity.DeviceID, bool)
	// PeerForAddr maps a mesh address to its peer.
	PeerForAddr(a netip.Addr) (identity.DeviceID, bool)
	// IsMeshAddr reports whether a is inside the configured mesh ranges.
	IsMeshAddr(a netip.Addr) bool
	// Services returns the peer's last service manifest.
	Services(id identity.DeviceID) ([]events.ServiceEntry, bool)
	// OpenService opens a tcp connection to a peer's service (dialing the
	// peer on demand).
	OpenService(ctx context.Context, id identity.DeviceID, service string, index int) (net.Conn, error)
	// DialMesh dials addr through the mesh netstack; it fails if the mesh
	// is not running.
	DialMesh(ctx context.Context, id identity.DeviceID, addr netip.AddrPort) (net.Conn, error)
	// MeshAddr returns the peer's primary mesh address (invalid if none).
	MeshAddr(id identity.DeviceID) netip.Addr
	// DialExit connects to host:port through the selected exit node, which
	// resolves host itself. It returns ErrNoExit when none is selected.
	DialExit(ctx context.Context, host string, port uint16) (net.Conn, error)
}

// UDPExitBackend is implemented by backends that can open UDP associations
// through the selected exit node (SOCKS5 UDP ASSOCIATE). It is separate from
// Backend so existing implementations keep compiling.
type UDPExitBackend interface {
	// OpenExitUDP opens a UDP association through the selected exit node.
	// It returns ErrNoExit when none is selected.
	OpenExitUDP(ctx context.Context) (*ExitUDPConn, error)
}

// Options configures a Server.
type Options struct {
	Address string // loopback host:port
	Backend Backend
	Logger  *slog.Logger
}
