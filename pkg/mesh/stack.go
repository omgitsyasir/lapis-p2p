// Copyright (C) 2026 The lapis-p2p Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

//go:build mesh

package mesh

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/netip"
	"sync"

	"gvisor.dev/gvisor/pkg/buffer"
	"gvisor.dev/gvisor/pkg/tcpip"
	"gvisor.dev/gvisor/pkg/tcpip/adapters/gonet"
	"gvisor.dev/gvisor/pkg/tcpip/header"
	"gvisor.dev/gvisor/pkg/tcpip/link/channel"
	"gvisor.dev/gvisor/pkg/tcpip/network/ipv4"
	"gvisor.dev/gvisor/pkg/tcpip/network/ipv6"
	"gvisor.dev/gvisor/pkg/tcpip/stack"
	"gvisor.dev/gvisor/pkg/tcpip/transport/icmp"
	"gvisor.dev/gvisor/pkg/tcpip/transport/tcp"
	"gvisor.dev/gvisor/pkg/tcpip/transport/udp"
)

// Adapted in part from wireguard-go tun/netstack (MIT, Copyright (C) 2017-2025
// WireGuard LLC): stack options and NIC/address setup.

const nicID = 1

// Stack is an in-process TCP/IP stack holding this device's mesh addresses.
// Packets addressed elsewhere come out of ReadOutbound; packets from peers go
// in through InjectInbound.
type Stack struct {
	opts  Options
	s     *stack.Stack
	ep    *channel.Endpoint
	close sync.Once

	mu   sync.Mutex
	ipv4 netip.Addr // current IPv4 address (may change after collision resolution)
}

// NewStack creates a netstack with the given addresses.
func NewStack(opts Options) (*Stack, error) {
	if err := opts.validate(); err != nil {
		return nil, err
	}
	s := stack.New(stack.Options{
		NetworkProtocols:   []stack.NetworkProtocolFactory{ipv4.NewProtocol, ipv6.NewProtocol},
		TransportProtocols: []stack.TransportProtocolFactory{tcp.NewProtocol, udp.NewProtocol, icmp.NewProtocol4, icmp.NewProtocol6},
		HandleLocal:        true,
	})
	sack := tcpip.TCPSACKEnabled(true)
	if err := s.SetTransportProtocolOption(tcp.ProtocolNumber, &sack); err != nil {
		s.Close()
		return nil, fmt.Errorf("mesh: enable SACK: %v", err)
	}
	ep := channel.New(1024, uint32(opts.MTU), "")
	if err := s.CreateNIC(nicID, ep); err != nil {
		s.Close()
		return nil, fmt.Errorf("mesh: create NIC: %v", err)
	}
	addrs := []netip.Addr{opts.IPv6}
	if opts.IPv4.IsValid() {
		addrs = append(addrs, opts.IPv4)
	}
	for _, a := range addrs {
		pa := tcpip.ProtocolAddress{
			Protocol:          protoFor(a),
			AddressWithPrefix: tcpip.AddrFromSlice(a.AsSlice()).WithPrefix(),
		}
		if err := s.AddProtocolAddress(nicID, pa, stack.AddressProperties{}); err != nil {
			s.Close()
			return nil, fmt.Errorf("mesh: add address %s: %v", a, err)
		}
	}
	s.AddRoute(tcpip.Route{Destination: header.IPv6EmptySubnet, NIC: nicID})
	if opts.IPv4.IsValid() {
		s.AddRoute(tcpip.Route{Destination: header.IPv4EmptySubnet, NIC: nicID})
	}
	return &Stack{opts: opts, s: s, ep: ep, ipv4: opts.IPv4}, nil
}

// IPv6 returns the stack's IPv6 address.
func (st *Stack) IPv6() netip.Addr { return st.opts.IPv6 }

// IPv4 returns the stack's current IPv4 address (invalid if none).
func (st *Stack) IPv4() netip.Addr {
	st.mu.Lock()
	defer st.mu.Unlock()
	return st.ipv4
}

// SetIPv4 replaces the stack's IPv4 address, e.g. after an address
// collision. Connections on the old address break.
func (st *Stack) SetIPv4(a netip.Addr) error {
	if !a.Is4() {
		return errors.New("mesh: not an IPv4 address")
	}
	st.mu.Lock()
	defer st.mu.Unlock()
	if a == st.ipv4 {
		return nil
	}
	pa := tcpip.ProtocolAddress{Protocol: ipv4.ProtocolNumber, AddressWithPrefix: tcpip.AddrFromSlice(a.AsSlice()).WithPrefix()}
	if err := st.s.AddProtocolAddress(nicID, pa, stack.AddressProperties{}); err != nil {
		return fmt.Errorf("mesh: add address %s: %v", a, err)
	}
	if st.ipv4.IsValid() {
		st.s.RemoveAddress(nicID, tcpip.AddrFromSlice(st.ipv4.AsSlice()))
	} else {
		st.s.AddRoute(tcpip.Route{Destination: header.IPv4EmptySubnet, NIC: nicID})
	}
	st.ipv4 = a
	return nil
}

func protoFor(a netip.Addr) tcpip.NetworkProtocolNumber {
	if a.Is4() {
		return ipv4.ProtocolNumber
	}
	return ipv6.ProtocolNumber
}

// MTU returns the virtual link MTU.
func (st *Stack) MTU() int { return st.opts.MTU }

// InjectInbound delivers a raw IP packet received from a peer.
func (st *Stack) InjectInbound(pkt []byte) error {
	if len(pkt) == 0 {
		return errors.New("mesh: empty packet")
	}
	var proto tcpip.NetworkProtocolNumber
	switch header.IPVersion(pkt) {
	case header.IPv4Version:
		proto = header.IPv4ProtocolNumber
	case header.IPv6Version:
		proto = header.IPv6ProtocolNumber
	default:
		return errors.New("mesh: not an IP packet")
	}
	pb := stack.NewPacketBuffer(stack.PacketBufferOptions{Payload: buffer.MakeWithData(pkt)})
	st.ep.InjectInbound(proto, pb)
	pb.DecRef()
	return nil
}

// ReadOutbound blocks until the stack emits a packet for a peer, then returns
// a copy of it. It returns ctx.Err() when ctx is done, or net.ErrClosed after Close.
func (st *Stack) ReadOutbound(ctx context.Context) ([]byte, error) {
	pb := st.ep.ReadContext(ctx)
	if pb == nil {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		return nil, net.ErrClosed
	}
	defer pb.DecRef()
	v := pb.ToView()
	defer v.Release()
	return append([]byte(nil), v.AsSlice()...), nil
}

// ListenTCP listens on a port at all of the stack's addresses.
func (st *Stack) ListenTCP(port uint16) (net.Listener, error) {
	return gonet.ListenTCP(st.s, tcpip.FullAddress{NIC: nicID, Port: port}, ipv6.ProtocolNumber)
}

// ListenUDP opens a UDP socket on a port at all of the stack's addresses.
func (st *Stack) ListenUDP(port uint16) (net.PacketConn, error) {
	return gonet.DialUDP(st.s, &tcpip.FullAddress{NIC: nicID, Port: port}, nil, ipv6.ProtocolNumber)
}

// DialUDP opens a connected UDP socket through the mesh.
func (st *Stack) DialUDP(addr netip.AddrPort) (net.Conn, error) {
	fa := tcpip.FullAddress{NIC: nicID, Addr: tcpip.AddrFromSlice(addr.Addr().AsSlice()), Port: addr.Port()}
	return gonet.DialUDP(st.s, nil, &fa, protoFor(addr.Addr()))
}

// DialTCP opens a TCP connection through the mesh.
func (st *Stack) DialTCP(ctx context.Context, addr netip.AddrPort) (net.Conn, error) {
	fa := tcpip.FullAddress{NIC: nicID, Addr: tcpip.AddrFromSlice(addr.Addr().AsSlice()), Port: addr.Port()}
	return gonet.DialContextTCP(ctx, st.s, fa, protoFor(addr.Addr()))
}

// Close tears down the stack. Pending ReadOutbound calls return net.ErrClosed.
func (st *Stack) Close() error {
	st.close.Do(func() {
		st.ep.Close()
		st.s.Close()
		st.s.Wait()
	})
	return nil
}
