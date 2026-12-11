// Copyright (C) 2026 The lapis-p2p Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package proxy

import (
	"errors"
	"fmt"
	"net"
	"net/netip"
	"time"

	"github.com/omgitsyasir/lapis-p2p/pkg/transport"
)

// Exit node protocol, on a ClassExit stream of a peer connection: the client
// sends ExitRequest (a uint16-framed JSON header, transport.WriteFrame), the
// exit answers ExitResponse, then raw TCP bytes flow (EOF = half-close).
// Host names travel unresolved: the exit node resolves them, so the client's
// DNS never sees them.

// ExitRequest asks the exit node for a TCP connection.
type ExitRequest struct {
	V    int    `json:"v"`
	Host string `json:"host" desc:"Domain name or IP literal; names are resolved by the exit node."`
	Port uint16 `json:"port"`
}

// ExitResponse answers an ExitRequest.
type ExitResponse struct {
	Error   string `json:"error,omitempty"`
	Code    string `json:"code,omitempty" enum:"notAllowed,unreachable,refused,failed"`
	Address string `json:"address,omitempty" desc:"The address the exit node connected to."`
}

// Exit response codes.
const (
	ExitCodeNotAllowed  = "notAllowed"  // not permitted, or every resolved address is blocked
	ExitCodeUnreachable = "unreachable" // DNS failure or no route
	ExitCodeRefused     = "refused"     // connection refused or timed out
	ExitCodeFailed      = "failed"
)

// ExitVersion is the ExitRequest version.
const ExitVersion = 1

// Exit errors, wrapped by DialExit so the proxy can map them to SOCKS5
// reply codes and HTTP statuses.
var (
	ErrExitNotAllowed  = errors.New("exit node: destination not allowed")
	ErrExitUnreachable = errors.New("exit node: destination unreachable")
	ErrExitRefused     = errors.New("exit node: connection refused")
	ErrNoExit          = errors.New("proxy: destination is outside the mesh and no exit node is selected")
)

// ExitHandshake sends req on st (an open ClassExit stream) and returns it
// as a net.Conn once the exit node connected. st is closed on failure.
func ExitHandshake(st transport.Stream, host string, port uint16, remote string) (net.Conn, error) {
	st.SetDeadline(time.Now().Add(dialTimeout))
	var resp ExitResponse
	err := transport.WriteFrame(st, ExitRequest{V: ExitVersion, Host: host, Port: port})
	if err == nil {
		err = transport.ReadFrame(st, &resp)
	}
	if err != nil {
		st.Close()
		return nil, fmt.Errorf("exit node: %w", err)
	}
	if resp.Error != "" {
		st.Close()
		base := map[string]error{ExitCodeNotAllowed: ErrExitNotAllowed, ExitCodeUnreachable: ErrExitUnreachable, ExitCodeRefused: ErrExitRefused}[resp.Code]
		if base == nil {
			base = errors.New("exit node failed")
		}
		return nil, fmt.Errorf("%w: %s", base, resp.Error)
	}
	st.SetDeadline(time.Time{})
	return transport.NetConn(st, remote), nil
}

var cgnat = netip.MustParsePrefix("100.64.0.0/10")

// ExitAllowed reports whether an exit node may connect to ip for a peer.
// Unspecified, multicast and broadcast addresses are never allowed.
// Loopback (127.0.0.0/8, ::1), private (RFC 1918 10/8, 172.16/12,
// 192.168/16 and ULA fc00::/7), link-local (169.254/16, fe80::/10) and
// shared address space (100.64.0.0/10, used by CGNAT and tailnets) need
// allowLAN.
func ExitAllowed(ip netip.Addr, allowLAN bool) bool {
	ip = ip.Unmap()
	switch {
	case !ip.IsValid(), ip.IsUnspecified(), ip.IsMulticast(),
		ip == netip.AddrFrom4([4]byte{255, 255, 255, 255}),
		ip.Is4() && ip.As4()[0] == 0:
		return false
	case ip.IsLoopback(), ip.IsPrivate(), ip.IsLinkLocalUnicast(), cgnat.Contains(ip):
		return allowLAN
	default:
		return true
	}
}

// RefuseExit reads the request on st (if it arrives in time), answers it
// with msg and closes st.
func RefuseExit(st transport.Stream, msg, code string) {
	defer st.Close()
	st.SetDeadline(time.Now().Add(10 * time.Second))
	var req ExitRequest
	if transport.ReadFrame(st, &req) == nil {
		transport.WriteFrame(st, ExitResponse{Error: msg, Code: code})
	}
}
