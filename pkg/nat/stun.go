// Copyright (C) 2026 The lapis-p2p Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

// Package nat finds and keeps externally reachable addresses: STUN (RFC 5389
// Binding over the shared QUIC socket), and optional port mappings via
// UPnP IGD and NAT-PMP (RFC 6886) with lease renewal.
package nat

import (
	"context"
	"crypto/rand"
	"encoding/binary"
	"errors"
	"fmt"
	"net"
	"net/netip"
	"sync"
	"time"
)

// STUN message constants (RFC 5389).
const (
	stunMagicCookie     = 0x2112A442
	stunBindingRequest  = 0x0001
	stunBindingSuccess  = 0x0101
	stunHeaderLen       = 20
	attrMappedAddress   = 0x0001
	attrXORMappedAddr   = 0x0020
	attrXORMappedAddrV0 = 0x8020 // pre-RFC 5389 servers
	attrSoftware        = 0x8022

	// DefaultSTUNPort is used when a configured server has no port.
	DefaultSTUNPort = "3478"
)

// ErrSTUNTimeout means no server answered.
var ErrSTUNTimeout = errors.New("nat: STUN request timed out")

type txID [12]byte

// bindingRequest returns a Binding request with a fresh transaction ID.
func bindingRequest() (txID, []byte) {
	var id txID
	rand.Read(id[:])
	b := make([]byte, stunHeaderLen)
	binary.BigEndian.PutUint16(b[0:], stunBindingRequest)
	binary.BigEndian.PutUint16(b[2:], 0) // no attributes
	binary.BigEndian.PutUint32(b[4:], stunMagicCookie)
	copy(b[8:], id[:])
	return id, b
}

// parseBindingResponse extracts the transaction ID and mapped address from a
// Binding success response. XOR-MAPPED-ADDRESS is preferred over the legacy
// MAPPED-ADDRESS.
func parseBindingResponse(b []byte) (txID, netip.AddrPort, error) {
	var id txID
	if len(b) < stunHeaderLen || b[0]&0xC0 != 0 {
		return id, netip.AddrPort{}, errors.New("not a STUN message")
	}
	if binary.BigEndian.Uint16(b) != stunBindingSuccess || binary.BigEndian.Uint32(b[4:]) != stunMagicCookie {
		return id, netip.AddrPort{}, errors.New("not a STUN binding success response")
	}
	n := int(binary.BigEndian.Uint16(b[2:]))
	if n%4 != 0 || stunHeaderLen+n > len(b) {
		return id, netip.AddrPort{}, errors.New("bad STUN length")
	}
	copy(id[:], b[8:20])
	var mapped, xored netip.AddrPort
	attrs := b[stunHeaderLen : stunHeaderLen+n]
	for len(attrs) >= 4 {
		typ := binary.BigEndian.Uint16(attrs)
		l := int(binary.BigEndian.Uint16(attrs[2:]))
		if 4+l > len(attrs) {
			break
		}
		v := attrs[4 : 4+l]
		switch typ {
		case attrMappedAddress:
			if ap, ok := decodeAddr(v, nil); ok {
				mapped = ap
			}
		case attrXORMappedAddr, attrXORMappedAddrV0:
			if ap, ok := decodeAddr(v, b[4:20]); ok {
				xored = ap
			}
		}
		pad := (4 - l%4) % 4
		if 4+l+pad > len(attrs) {
			break
		}
		attrs = attrs[4+l+pad:]
	}
	switch {
	case xored.IsValid():
		return id, xored, nil
	case mapped.IsValid():
		return id, mapped, nil
	}
	return id, netip.AddrPort{}, errors.New("STUN response without a mapped address")
}

// decodeAddr decodes a (XOR-)MAPPED-ADDRESS value. key is the magic cookie
// followed by the transaction ID for XOR decoding, or nil.
func decodeAddr(v, key []byte) (netip.AddrPort, bool) {
	if len(v) < 4 {
		return netip.AddrPort{}, false
	}
	port := binary.BigEndian.Uint16(v[2:])
	var ip []byte
	switch v[1] {
	case 0x01:
		if len(v) != 8 {
			return netip.AddrPort{}, false
		}
		ip = append([]byte(nil), v[4:8]...)
	case 0x02:
		if len(v) != 20 {
			return netip.AddrPort{}, false
		}
		ip = append([]byte(nil), v[4:20]...)
	default:
		return netip.AddrPort{}, false
	}
	if key != nil {
		port ^= uint16(stunMagicCookie >> 16)
		for i := range ip {
			ip[i] ^= key[i]
		}
	}
	addr, ok := netip.AddrFromSlice(ip)
	if !ok {
		return netip.AddrPort{}, false
	}
	return netip.AddrPortFrom(addr.Unmap(), port), true
}

// encodeBindingSuccess builds a Binding success response (used by tests and
// mock servers).
func encodeBindingSuccess(id txID, mapped netip.AddrPort) []byte {
	ip := mapped.Addr()
	fam, raw := byte(0x01), ip.AsSlice()
	if ip.Is6() {
		fam = 0x02
	}
	v := make([]byte, 4+len(raw))
	v[1] = fam
	binary.BigEndian.PutUint16(v[2:], mapped.Port()^uint16(stunMagicCookie>>16))
	key := make([]byte, 16)
	binary.BigEndian.PutUint32(key, stunMagicCookie)
	copy(key[4:], id[:])
	for i := range raw {
		v[4+i] = raw[i] ^ key[i]
	}
	b := make([]byte, stunHeaderLen, stunHeaderLen+4+len(v))
	binary.BigEndian.PutUint16(b, stunBindingSuccess)
	binary.BigEndian.PutUint16(b[2:], uint16(4+len(v)))
	binary.BigEndian.PutUint32(b[4:], stunMagicCookie)
	copy(b[8:], id[:])
	b = binary.BigEndian.AppendUint16(b, attrXORMappedAddr)
	b = binary.BigEndian.AppendUint16(b, uint16(len(v)))
	return append(b, v...)
}

// STUNClient sends Binding requests over a (shared) packet conn. Exactly one
// STUNClient may read from a given conn; Run must be running before Query,
// because the shared QUIC socket drops non-QUIC packets nobody is reading.
type STUNClient struct {
	pc      net.PacketConn
	network string // udp4 or udp6, for resolving servers

	mu      sync.Mutex
	waiters map[txID]chan netip.AddrPort
}

// NewSTUNClient returns a client for pc. network is "udp4" or "udp6" and
// selects which addresses server names resolve to.
func NewSTUNClient(pc net.PacketConn, network string) *STUNClient {
	return &STUNClient{pc: pc, network: network, waiters: map[txID]chan netip.AddrPort{}}
}

// Run reads responses until ctx is done.
func (c *STUNClient) Run(ctx context.Context) {
	buf := make([]byte, 1500)
	for ctx.Err() == nil {
		c.pc.SetReadDeadline(time.Now().Add(500 * time.Millisecond))
		n, _, err := c.pc.ReadFrom(buf)
		if err != nil {
			if ne, ok := errors.AsType[net.Error](err); ok && ne.Timeout() || errors.Is(err, context.DeadlineExceeded) {
				continue
			}
			if ctx.Err() != nil || errors.Is(err, net.ErrClosed) {
				return
			}
			time.Sleep(100 * time.Millisecond)
			continue
		}
		id, mapped, err := parseBindingResponse(buf[:n])
		if err != nil {
			continue // not ours: ignore anything that isn't a valid response
		}
		c.mu.Lock()
		ch := c.waiters[id]
		c.mu.Unlock()
		if ch != nil {
			select {
			case ch <- mapped:
			default:
			}
		}
	}
}

// Query asks server (host[:port]) for our mapped address, retransmitting
// with RFC 5389 doubling from 250ms, for at most about 4s.
func (c *STUNClient) Query(ctx context.Context, server string) (netip.AddrPort, error) {
	if _, _, err := net.SplitHostPort(server); err != nil {
		server = net.JoinHostPort(server, DefaultSTUNPort)
	}
	raddr, err := net.ResolveUDPAddr(c.network, server)
	if err != nil {
		return netip.AddrPort{}, fmt.Errorf("nat: resolve STUN server %s: %w", server, err)
	}
	id, req := bindingRequest()
	ch := make(chan netip.AddrPort, 1)
	c.mu.Lock()
	c.waiters[id] = ch
	c.mu.Unlock()
	defer func() {
		c.mu.Lock()
		delete(c.waiters, id)
		c.mu.Unlock()
	}()
	rto := 250 * time.Millisecond
	for range 5 {
		if _, err := c.pc.WriteTo(req, raddr); err != nil {
			return netip.AddrPort{}, fmt.Errorf("nat: STUN send to %s: %w", server, err)
		}
		t := time.NewTimer(rto)
		select {
		case ap := <-ch:
			t.Stop()
			return ap, nil
		case <-ctx.Done():
			t.Stop()
			return netip.AddrPort{}, ctx.Err()
		case <-t.C:
		}
		rto *= 2
	}
	return netip.AddrPort{}, fmt.Errorf("%w: %s", ErrSTUNTimeout, server)
}
