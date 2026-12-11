// Copyright (C) 2026 The lapis-p2p Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package node

import (
	"context"
	"fmt"
	"net"
	"net/netip"
	"strings"

	"github.com/omgitsyasir/lapis-p2p/pkg/events"
	"github.com/omgitsyasir/lapis-p2p/pkg/identity"
	"github.com/omgitsyasir/lapis-p2p/pkg/mesh"
	"github.com/omgitsyasir/lapis-p2p/pkg/proxy"
	"github.com/omgitsyasir/lapis-p2p/pkg/services"
)

// proxyBackend gives the proxy access to peers, manifests and the mesh.
type proxyBackend struct {
	n  *Node
	nw *network
}

// ResolvePeer accepts a configured peer name as a DNS label (lower case;
// spaces, '-', '_', '.', '/', ':' become '-'; other characters are dropped,
// so "Alice's Deck" is alices-deck), a full DeviceID or its short form.
func (b *proxyBackend) ResolvePeer(name string) (identity.DeviceID, bool) {
	return b.n.resolvePeer(name)
}

func (n *Node) resolvePeer(name string) (identity.DeviceID, bool) {
	cfg := n.Config()
	if id, err := identity.ParseDeviceID(name); err == nil {
		_, ok := cfg.Peer(id)
		return id, ok
	}
	want := strings.ToLower(name)
	var found []identity.DeviceID
	for _, p := range cfg.Peers {
		if hostLabel(p.Name) == want || strings.EqualFold(p.DeviceID.Short().String(), want) {
			found = append(found, p.DeviceID)
		}
	}
	if len(found) != 1 {
		return identity.DeviceID{}, false // unknown or ambiguous
	}
	return found[0], true
}

// hostLabel turns a peer name into the DNS label used in <label>.lapis.
func hostLabel(name string) string {
	var b strings.Builder
	dash := false
	for _, r := range strings.ToLower(name) {
		switch {
		case (r >= 'a' && r <= 'z') || (r >= '0' && r <= '9'):
			b.WriteRune(r)
			dash = false
		case strings.ContainsRune(" \t-_./:", r): // separators become '-'
			if !dash && b.Len() > 0 {
				b.WriteByte('-')
				dash = true
			}
		}
		// anything else (apostrophes, accents, emoji) is dropped
	}
	return strings.TrimSuffix(b.String(), "-")
}

func (b *proxyBackend) PeerForAddr(a netip.Addr) (identity.DeviceID, bool) {
	if r := b.nw.router; r != nil {
		return r.PeerFor(a) // negotiated IPv4 addresses
	}
	cfg := b.n.Config()
	prefix, _ := netip.ParsePrefix(cfg.Mesh.IPv6Prefix)
	cidr, _ := netip.ParsePrefix(cfg.Mesh.IPv4CIDR)
	for _, p := range cfg.Peers {
		for _, x := range mesh.Addresses(prefix, cidr, p.DeviceID) {
			if x == a {
				return p.DeviceID, true
			}
		}
	}
	return identity.DeviceID{}, false
}

func (b *proxyBackend) IsMeshAddr(a netip.Addr) bool {
	cfg := b.n.Config()
	for _, s := range []string{cfg.Mesh.IPv6Prefix, cfg.Mesh.IPv4CIDR} {
		if p, err := netip.ParsePrefix(s); err == nil && p.Contains(a) {
			return true
		}
	}
	return false
}

func (b *proxyBackend) Services(id identity.DeviceID) ([]events.ServiceEntry, bool) {
	return b.nw.services.Remote(id)
}

func (b *proxyBackend) OpenService(ctx context.Context, id identity.DeviceID, service string, index int) (net.Conn, error) {
	st, err := b.nw.services.Open(ctx, id, service, "tcp", index)
	if err != nil {
		return nil, err
	}
	return services.StreamConn(st, id, service), nil
}

func (b *proxyBackend) DialMesh(ctx context.Context, id identity.DeviceID, addr netip.AddrPort) (net.Conn, error) {
	r := b.nw.router
	if r == nil {
		return nil, proxy.ErrMeshDown
	}
	// Make sure the peer is (being) connected; the router has no link otherwise.
	if _, err := b.nw.peers.WaitConn(ctx, id); err != nil {
		return nil, fmt.Errorf("proxy: %w", err)
	}
	return r.Stack().DialTCP(ctx, addr)
}

func (b *proxyBackend) MeshAddr(id identity.DeviceID) netip.Addr {
	prefix, err := netip.ParsePrefix(b.n.Config().Mesh.IPv6Prefix)
	if err != nil {
		return netip.Addr{}
	}
	a, _ := mesh.DeviceIPv6(prefix, id)
	return a
}
