// Copyright (C) 2014 The Syncthing Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.
//
// Adapted from syncthing/lib/beacon/multicast.go for lapis-p2p, 2026: one
// implementation for IPv4 and IPv6 multicast (Syncthing uses IPv4 broadcast),
// interfaces joined lazily, no suture/service framework, loopback enabled so
// several profiles on one machine can see each other.

package discovery

import (
	"context"
	"errors"
	"fmt"
	"net"
	"sync"
	"time"

	"golang.org/x/net/ipv4"
	"golang.org/x/net/ipv6"
)

// beacon sends and receives small datagrams on a multicast group.
type beacon interface {
	Send(b []byte) error
	Recv(ctx context.Context) ([]byte, net.Addr, error)
	Close() error
}

// ErrNoMulticast means no interface can carry multicast.
var ErrNoMulticast = errors.New("discovery: no multicast-capable network interface")

type multicastBeacon struct {
	group *net.UDPAddr
	v6    bool

	recv *net.UDPConn
	send net.PacketConn

	mu     sync.Mutex
	joined map[int]bool
}

// multicastInterfaces returns interfaces that are up and multicast-capable,
// excluding loopback and point-to-point links (VPN tunnels such as
// tailscale0 should not carry LAN announcements).
func multicastInterfaces() []net.Interface {
	ifs, err := net.Interfaces()
	if err != nil {
		return nil
	}
	var out []net.Interface
	for _, ifi := range ifs {
		f := ifi.Flags
		if f&net.FlagUp == 0 || f&net.FlagMulticast == 0 || f&net.FlagLoopback != 0 || f&net.FlagPointToPoint != 0 {
			continue
		}
		out = append(out, ifi)
	}
	return out
}

func newMulticast(group string) (*multicastBeacon, error) {
	gaddr, err := net.ResolveUDPAddr("udp", group)
	if err != nil {
		return nil, err
	}
	if !gaddr.IP.IsMulticast() {
		return nil, fmt.Errorf("discovery: %s is not a multicast address", group)
	}
	v6 := gaddr.IP.To4() == nil
	network := "udp4"
	if v6 {
		network = "udp6"
	}
	ifs := multicastInterfaces()
	if len(ifs) == 0 {
		return nil, ErrNoMulticast
	}
	// ListenMulticastUDP sets SO_REUSEADDR (several daemons/profiles may
	// listen on the same group) and binds the group address portably.
	var recv *net.UDPConn
	var first int
	for i := range ifs {
		if recv, err = net.ListenMulticastUDP(network, &ifs[i], gaddr); err == nil {
			first = ifs[i].Index
			break
		}
	}
	if recv == nil {
		return nil, fmt.Errorf("discovery: listen %s: %w", group, err)
	}
	// ListenMulticastUDP turns IP_MULTICAST_LOOP off on the socket it
	// returns. On Unix that option governs what a socket *sends* and is
	// irrelevant here, but Winsock applies it to the *receive* path: with it
	// off, Windows never delivers multicast sent from this host, so two
	// daemons (profiles) on one Windows machine could not find each other.
	if err := setLoopback(recv, v6); err != nil {
		recv.Close()
		return nil, fmt.Errorf("discovery: enable multicast loopback: %w", err)
	}
	send, err := net.ListenPacket(network, ":0")
	if err != nil {
		recv.Close()
		return nil, err
	}
	b := &multicastBeacon{group: gaddr, v6: v6, recv: recv, send: send, joined: map[int]bool{first: true}}
	// On Unix, loopback on the sending socket lets other daemons on this host
	// hear us. Announcements never leave the local link (TTL/hop limit 1).
	if v6 {
		ipv6.NewPacketConn(send).SetMulticastHopLimit(1)
	} else {
		ipv4.NewPacketConn(send).SetMulticastTTL(1)
	}
	setLoopback(send, v6)
	b.joinAll()
	return b, nil
}

// setLoopback enables IP_MULTICAST_LOOP / IPV6_MULTICAST_LOOP on c. The option
// must be on for both sockets to work on every OS: Unix reads it on send and
// Windows on receive.
func setLoopback(c net.PacketConn, v6 bool) error {
	if v6 {
		return ipv6.NewPacketConn(c).SetMulticastLoopback(true)
	}
	return ipv4.NewPacketConn(c).SetMulticastLoopback(true)
}

// loopback reports whether IP_MULTICAST_LOOP is on for c (for tests).
func loopback(c net.PacketConn, v6 bool) (bool, error) {
	if v6 {
		return ipv6.NewPacketConn(c).MulticastLoopback()
	}
	return ipv4.NewPacketConn(c).MulticastLoopback()
}

// joinAll joins the group on interfaces that appeared since the last call.
func (b *multicastBeacon) joinAll() []net.Interface {
	ifs := multicastInterfaces()
	b.mu.Lock()
	defer b.mu.Unlock()
	for i := range ifs {
		if b.joined[ifs[i].Index] {
			continue
		}
		var err error
		if b.v6 {
			err = ipv6.NewPacketConn(b.recv).JoinGroup(&ifs[i], &net.UDPAddr{IP: b.group.IP})
		} else {
			err = ipv4.NewPacketConn(b.recv).JoinGroup(&ifs[i], &net.UDPAddr{IP: b.group.IP})
		}
		if err == nil {
			b.joined[ifs[i].Index] = true
		}
	}
	return ifs
}

// Send transmits b on every multicast interface. It fails only if no
// interface accepted the packet.
func (b *multicastBeacon) Send(pkt []byte) error {
	ifs := b.joinAll()
	var lastErr error = ErrNoMulticast
	sent := 0
	b.mu.Lock()
	defer b.mu.Unlock()
	for i := range ifs {
		var err error
		if b.v6 {
			err = ipv6.NewPacketConn(b.send).SetMulticastInterface(&ifs[i])
		} else {
			err = ipv4.NewPacketConn(b.send).SetMulticastInterface(&ifs[i])
		}
		if err != nil {
			lastErr = err
			continue
		}
		b.send.SetWriteDeadline(time.Now().Add(time.Second))
		if _, err := b.send.WriteTo(pkt, b.group); err != nil {
			lastErr = err
			continue
		}
		sent++
	}
	if sent == 0 {
		return lastErr
	}
	return nil
}

// Recv blocks for the next packet or until ctx is done.
func (b *multicastBeacon) Recv(ctx context.Context) ([]byte, net.Addr, error) {
	stop := context.AfterFunc(ctx, func() { b.recv.SetReadDeadline(time.Now()) })
	defer stop()
	buf := make([]byte, maxPacket+1)
	n, src, err := b.recv.ReadFromUDP(buf)
	if err != nil {
		if ctx.Err() != nil {
			return nil, nil, ctx.Err()
		}
		return nil, nil, err
	}
	return buf[:n], src, nil
}

func (b *multicastBeacon) Close() error {
	return errors.Join(b.recv.Close(), b.send.Close())
}
