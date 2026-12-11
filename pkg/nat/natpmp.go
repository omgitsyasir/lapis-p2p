// Copyright (C) 2026 The lapis-p2p Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package nat

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"net"
	"net/netip"
	"time"
)

// NAT-PMP (RFC 6886). The client talks to the default gateway on UDP 5351.
const natpmpPort = 5351

var natpmpResultText = map[uint16]string{
	1: "unsupported version", 2: "not authorized/refused", 3: "network failure",
	4: "out of resources", 5: "unsupported opcode",
}

type natPMP struct {
	server *net.UDPAddr
}

func newNATPMP(gateway netip.AddrPort) *natPMP {
	return &natPMP{server: net.UDPAddrFromAddrPort(gateway)}
}

// call sends req and waits for a response to the same opcode, retrying with
// RFC 6886 §3.1 doubling from 250ms (shortened to 4 attempts).
func (c *natPMP) call(ctx context.Context, req []byte, respLen int) ([]byte, error) {
	conn, err := net.DialUDP("udp", nil, c.server)
	if err != nil {
		return nil, err
	}
	defer conn.Close()
	buf := make([]byte, 64)
	rto := 250 * time.Millisecond
	for range 4 {
		if _, err := conn.Write(req); err != nil {
			return nil, err
		}
		deadline := time.Now().Add(rto)
		if d, ok := ctx.Deadline(); ok && d.Before(deadline) {
			deadline = d
		}
		conn.SetReadDeadline(deadline)
		for {
			n, err := conn.Read(buf)
			if err != nil {
				break // timeout (or ICMP unreachable): retransmit
			}
			r := buf[:n]
			if n < 8 || r[0] != 0 || r[1] != req[1]|0x80 {
				continue
			}
			if code := binary.BigEndian.Uint16(r[2:]); code != 0 {
				msg := natpmpResultText[code]
				return nil, fmt.Errorf("nat: NAT-PMP error %d (%s)", code, msg)
			}
			if n < respLen {
				return nil, errors.New("nat: short NAT-PMP response")
			}
			return r[:respLen], nil
		}
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		rto *= 2
	}
	return nil, errors.New("nat: NAT-PMP gateway did not answer")
}

// ExternalAddress returns the gateway's public IPv4 address.
func (c *natPMP) ExternalAddress(ctx context.Context) (netip.Addr, error) {
	r, err := c.call(ctx, []byte{0, 0}, 12)
	if err != nil {
		return netip.Addr{}, err
	}
	return netip.AddrFrom4([4]byte(r[8:12])), nil
}

// Map requests (or renews, or with lifetime 0 deletes) a mapping. It returns
// the external port and granted lifetime, which may differ from the request.
func (c *natPMP) Map(ctx context.Context, protocol string, internal, external uint16, lifetime time.Duration) (uint16, time.Duration, error) {
	if lifetime > 0 && lifetime < time.Second {
		lifetime = time.Second // whole seconds on the wire; 0 would mean "delete"
	}
	op := byte(1)
	if protocol == "tcp" {
		op = 2
	}
	req := make([]byte, 12)
	req[1] = op
	binary.BigEndian.PutUint16(req[4:], internal)
	binary.BigEndian.PutUint16(req[6:], external)
	binary.BigEndian.PutUint32(req[8:], uint32(lifetime/time.Second))
	r, err := c.call(ctx, req, 16)
	if err != nil {
		return 0, 0, err
	}
	if got := binary.BigEndian.Uint16(r[8:]); got != internal {
		return 0, 0, fmt.Errorf("nat: NAT-PMP mapped internal port %d, asked %d", got, internal)
	}
	return binary.BigEndian.Uint16(r[10:]), time.Duration(binary.BigEndian.Uint32(r[12:])) * time.Second, nil
}
