// Copyright (C) 2026 The lapis-p2p Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package proxy

import (
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"net/netip"
	"sync"
	"time"

	"github.com/omgitsyasir/lapis-p2p/pkg/transport"
)

// Exit node protocol, on a ClassExit stream of a peer connection: the client
// sends ExitRequest (a uint16-framed JSON header, transport.WriteFrame), the
// exit answers ExitResponse, then raw TCP bytes flow (EOF = half-close).
// Host names travel unresolved: the exit node resolves them, so the client's
// DNS never sees them.
//
// With proto "udp" (no host or port) the stream becomes a UDP association:
// both ways it carries datagrams framed as
//
//	uint16 length, then atyp(1) address port(2) payload
//
// with SOCKS5 address types (1 IPv4, 4 IPv6, 3 length-prefixed domain name;
// names only towards the exit, which resolves them). The exit node checks
// every destination with ExitAllowed, sends from one UDP socket of its own,
// and passes back only replies from addresses the client has sent to.
// Exit nodes without UDP support answer "bad request".

// ExitRequest asks the exit node for a TCP connection or a UDP association.
type ExitRequest struct {
	V     int    `json:"v"`
	Host  string `json:"host,omitempty" desc:"Domain name or IP literal; names are resolved by the exit node."`
	Port  uint16 `json:"port,omitempty"`
	Proto string `json:"proto,omitempty" enum:"tcp,udp" desc:"Absent: tcp."`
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

var (
	cgnat      = netip.MustParsePrefix("100.64.0.0/10")
	siteLocal  = netip.MustParsePrefix("fec0::/10")      // deprecated, still routed locally by some stacks
	v4compat   = netip.MustParsePrefix("::/96")          // deprecated IPv4-compatible addresses
	nat64      = netip.MustParsePrefix("64:ff9b::/96")   // RFC 6052 well-known NAT64 prefix
	nat64Local = netip.MustParsePrefix("64:ff9b:1::/48") // RFC 8215 local-use NAT64 prefix
)

// ExitAllowed reports whether an exit node may connect to ip for a peer.
// Unspecified, multicast and broadcast addresses are never allowed, nor are
// IPv4-compatible IPv6 addresses (::a.b.c.d). Loopback (127.0.0.0/8, ::1),
// private (RFC 1918 10/8, 172.16/12, 192.168/16 and ULA fc00::/7),
// link-local (169.254/16, fe80::/10), site-local (fec0::/10) and shared
// address space (100.64.0.0/10, used by CGNAT and tailnets) need allowLAN.
// IPv4-mapped addresses (::ffff:a.b.c.d) and NAT64 addresses (64:ff9b::/96,
// 64:ff9b:1::/48) are judged by the IPv4 address they carry, so a gateway
// on the exit's network cannot be used to reach its LAN.
func ExitAllowed(ip netip.Addr, allowLAN bool) bool {
	ip = ip.Unmap()
	if ip.Is6() && (nat64.Contains(ip) || nat64Local.Contains(ip)) {
		b := ip.As16()
		return ExitAllowed(netip.AddrFrom4([4]byte(b[12:])), allowLAN)
	}
	switch {
	case !ip.IsValid(), ip.IsUnspecified(), ip.IsMulticast(),
		ip == netip.AddrFrom4([4]byte{255, 255, 255, 255}),
		ip.Is4() && ip.As4()[0] == 0,
		ip.Is6() && v4compat.Contains(ip) && !ip.IsLoopback():
		return false
	case ip.IsLoopback(), ip.IsPrivate(), ip.IsLinkLocalUnicast(), siteLocal.Contains(ip), cgnat.Contains(ip):
		return allowLAN
	default:
		return true
	}
}

// ---- UDP associations ----

// Exit protocols.
const (
	ExitTCP = "tcp"
	ExitUDP = "udp"
)

// MaxExitDatagram is the largest UDP payload an association carries.
const MaxExitDatagram = 65535 - 1 - 1 - 255 - 2

// ErrExitUDPUnsupported: the exit node does not serve UDP.
var ErrExitUDPUnsupported = errors.New("exit node: UDP not supported by the exit node")

// appendDatagram frames a datagram for host:port.
func appendDatagram(b []byte, host string, port uint16, payload []byte) ([]byte, error) {
	start := len(b)
	b = append(b, 0, 0)
	if ip, err := netip.ParseAddr(host); err == nil {
		ip = ip.Unmap()
		if ip.Is4() {
			a := ip.As4()
			b = append(append(b, 1), a[:]...)
		} else {
			a := ip.As16()
			b = append(append(b, 4), a[:]...)
		}
	} else {
		if host == "" || len(host) > 255 {
			return nil, fmt.Errorf("exit node: invalid host %q", host)
		}
		b = append(append(b, 3, byte(len(host))), host...)
	}
	b = binary.BigEndian.AppendUint16(b, port)
	b = append(b, payload...)
	n := len(b) - start - 2
	if n > 65535 {
		return nil, errors.New("exit node: datagram too large")
	}
	binary.BigEndian.PutUint16(b[start:], uint16(n))
	return b, nil
}

// parseDatagram splits a frame body into destination (or source) and payload.
func parseDatagram(f []byte) (host string, port uint16, payload []byte, err error) {
	bad := errors.New("exit node: malformed datagram")
	if len(f) < 1 {
		return "", 0, nil, bad
	}
	atyp, f := f[0], f[1:]
	switch atyp {
	case 1:
		if len(f) < 4+2 {
			return "", 0, nil, bad
		}
		host, f = netip.AddrFrom4([4]byte(f[:4])).String(), f[4:]
	case 4:
		if len(f) < 16+2 {
			return "", 0, nil, bad
		}
		host, f = netip.AddrFrom16([16]byte(f[:16])).Unmap().String(), f[16:]
	case 3:
		if len(f) < 1 || len(f) < 1+int(f[0])+2 || f[0] == 0 {
			return "", 0, nil, bad
		}
		host, f = string(f[1:1+int(f[0])]), f[1+int(f[0]):]
	default:
		return "", 0, nil, bad
	}
	return host, binary.BigEndian.Uint16(f), f[2:], nil
}

// readDatagram reads one frame from r into buf (at least 65535 bytes).
func readDatagram(r io.Reader, buf []byte) ([]byte, error) {
	var l [2]byte
	if _, err := io.ReadFull(r, l[:]); err != nil {
		return nil, err
	}
	n := int(binary.BigEndian.Uint16(l[:]))
	if _, err := io.ReadFull(r, buf[:n]); err != nil {
		return nil, err
	}
	return buf[:n], nil
}

// ExitUDPConn is a UDP association through an exit node: datagrams to and
// from internet hosts, addressed per datagram. Safe for one reader and
// concurrent writers.
type ExitUDPConn struct {
	st   transport.Stream
	wmu  sync.Mutex
	wbuf []byte
	rbuf []byte
}

// ExitUDPHandshake asks the exit node on st (an open ClassExit stream) for
// a UDP association. st is closed on failure.
func ExitUDPHandshake(st transport.Stream) (*ExitUDPConn, error) {
	st.SetDeadline(time.Now().Add(dialTimeout))
	var resp ExitResponse
	err := transport.WriteFrame(st, ExitRequest{V: ExitVersion, Proto: ExitUDP})
	if err == nil {
		err = transport.ReadFrame(st, &resp)
	}
	if err != nil {
		st.Close()
		return nil, fmt.Errorf("exit node: %w", err)
	}
	if resp.Error != "" {
		st.Close()
		switch resp.Code {
		case ExitCodeNotAllowed:
			return nil, fmt.Errorf("%w: %s", ErrExitNotAllowed, resp.Error)
		case ExitCodeFailed:
			return nil, fmt.Errorf("%w: %s", ErrExitUDPUnsupported, resp.Error)
		}
		return nil, fmt.Errorf("exit node failed: %s", resp.Error)
	}
	st.SetDeadline(time.Time{})
	return &ExitUDPConn{st: st, rbuf: make([]byte, 65535)}, nil
}

// WriteTo sends payload to host:port; host may be a name, which the exit
// node resolves.
func (u *ExitUDPConn) WriteTo(payload []byte, host string, port uint16) error {
	u.wmu.Lock()
	defer u.wmu.Unlock()
	b, err := appendDatagram(u.wbuf[:0], host, port, payload)
	if err != nil {
		return err
	}
	u.wbuf = b
	_, err = u.st.Write(b)
	return err
}

// ReadFrom returns the next datagram and its source. The payload is valid
// until the next call.
func (u *ExitUDPConn) ReadFrom() ([]byte, netip.AddrPort, error) {
	for {
		f, err := readDatagram(u.st, u.rbuf)
		if err != nil {
			return nil, netip.AddrPort{}, err
		}
		host, port, payload, err := parseDatagram(f)
		ip, perr := netip.ParseAddr(host)
		if err != nil || perr != nil {
			continue // sources are always addresses
		}
		return payload, netip.AddrPortFrom(ip, port), nil
	}
}

// Close ends the association.
func (u *ExitUDPConn) Close() error { return u.st.Close() }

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
