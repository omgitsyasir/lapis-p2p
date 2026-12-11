// Copyright (C) 2026 The lapis-p2p Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package node

import (
	"cmp"
	"context"
	"errors"
	"net"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/omgitsyasir/lapis-p2p/pkg/capabilities"
	"github.com/omgitsyasir/lapis-p2p/pkg/config"
	"github.com/omgitsyasir/lapis-p2p/pkg/discovery"
	"github.com/omgitsyasir/lapis-p2p/pkg/identity"
	"github.com/omgitsyasir/lapis-p2p/pkg/nat"
	"github.com/omgitsyasir/lapis-p2p/pkg/pairing"
	"github.com/omgitsyasir/lapis-p2p/pkg/peers"
	"github.com/omgitsyasir/lapis-p2p/pkg/relay"
	"github.com/omgitsyasir/lapis-p2p/pkg/transport"
	"github.com/omgitsyasir/lapis-p2p/pkg/version"
)

// network holds the peer-to-peer services of a running node.
type network struct {
	transport *transport.Transport
	peers     *peers.Manager
	lan       *discovery.Local  // nil when LAN discovery is disabled
	global    *discovery.Global // inert without servers
	nat       *nat.Service
	relay     *relay.Service
	pairing   *pairing.Manager
}

// startNetwork binds the transport and starts every network service.
// Listen, discovery, NAT and relay settings are read once; changing them
// requires a daemon restart. Peer list changes apply live.
func (n *Node) startNetwork(ctx context.Context, wg *sync.WaitGroup) (*network, error) {
	cfg := n.Config()
	nw := &network{}
	cert := n.id.TLSCertificate()

	lookup := func(id identity.DeviceID) []string {
		var out []string
		if nw.lan != nil {
			out = nw.lan.Lookup(id)
		}
		for _, a := range nw.global.Lookup(id) {
			if !slices.Contains(out, a) {
				out = append(out, a)
			}
		}
		return out
	}
	nw.peers = peers.New(peers.Options{
		Self:          n.DeviceID(),
		Peers:         cfg.Peers,
		Bus:           n.bus,
		Logger:        n.logger.With("component", "peers"),
		Lookup:        lookup,
		PunchAddrs:    func() []string { return nw.nat.PunchAddrs() },
		PunchLoopback: n.testLoopback,
	})

	tr, err := transport.New(transport.Options{
		Identity: n.id,
		Listen:   cfg.Listen.Addresses,
		Authorize: func(id identity.DeviceID, inbound bool) error {
			err := nw.peers.Authorize(id, inbound)
			if errors.Is(err, peers.ErrNotTrusted) && nw.pairing != nil &&
				((inbound && nw.pairing.AllowInbound()) || (!inbound && nw.pairing.AllowDial(id))) {
				return nil // pairing exception; see handleInbound
			}
			return err
		},
		OnReject: nw.peers.OnReject,
		Hello: func() transport.Hello {
			return transport.Hello{DeviceName: n.Config().Device.Name, Version: version.Version, Tier: capabilities.Get().Tier}
		},
		Logger: n.logger.With("component", "transport"),
	})
	if err != nil {
		return nil, err
	}
	nw.transport = tr
	dial := func(ctx context.Context, addr string, expect identity.DeviceID) (*transport.Conn, error) {
		if strings.HasPrefix(addr, transport.SchemeRelay+"://") {
			raw, err := relay.Dial(ctx, addr, cert, expect)
			if err != nil {
				return nil, err
			}
			c, err := tr.DialRelayed(ctx, raw, expect)
			if err != nil {
				raw.Close()
			}
			return c, err
		}
		return tr.Dial(ctx, addr, expect)
	}
	nw.peers.SetDialer(dialerFunc(dial))

	// Inbound connections from trusted peers go to the peer manager; the
	// only untrusted ones the transport lets through are pairing attempts.
	handleInbound := func(c *transport.Conn) {
		if nw.peers.IsTrusted(c.RemoteID()) {
			nw.peers.Attach(c)
			return
		}
		wg.Go(func() { nw.pairing.HandleInbound(c) })
	}

	nw.nat = nat.New(nat.Options{
		Sockets:     tr,
		STUNServers: cfg.NAT.STUNServers,
		UPnP:        cfg.NAT.UPnP,
		NATPMP:      cfg.NAT.NATPMP,
		Bus:         n.bus,
		Logger:      n.logger.With("component", "nat"),
	})

	nw.relay = relay.NewService(relay.Options{
		Relays: cfg.Relays,
		Cert:   cert,
		Accept: func(ctx context.Context, raw net.Conn) {
			c, err := tr.AcceptRelayed(ctx, raw)
			if err != nil {
				raw.Close()
				n.logger.Debug("relayed session handshake failed", "err", err)
				return
			}
			handleInbound(c)
		},
		Bus:    n.bus,
		Logger: n.logger.With("component", "relay"),
	})

	nw.global, err = discovery.NewGlobal(discovery.GlobalOptions{
		Servers:       cfg.Discovery.Global,
		Cert:          cert,
		Addresses:     nw.announceAddresses,
		OnDiscovered:  func(id identity.DeviceID, _ []string) { nw.peers.Wake(id) },
		IsTrusted:     nw.peers.IsTrusted,
		Bus:           n.bus,
		Logger:        n.logger.With("component", "global-discovery"),
		AllowLoopback: n.testLoopback,
	})
	if err != nil {
		tr.Close()
		return nil, err
	}

	if l := cfg.Discovery.Local; l.Enabled {
		nw.lan = discovery.NewLocal(discovery.Options{
			Self:      n.DeviceID(),
			IPv4Group: l.IPv4Group,
			IPv6Group: l.IPv6Group,
			Interval:  time.Duration(l.IntervalSeconds) * time.Second,
			Addresses: tr.ListenAddrs,
			IsTrusted: nw.peers.IsTrusted,
			OnDiscovered: func(id identity.DeviceID, _ []string) {
				if nw.peers.IsTrusted(id) {
					nw.peers.Wake(id)
				}
			},
			Bus:    n.bus,
			Logger: n.logger.With("component", "discovery"),
		})
	}

	popts := pairing.Options{
		Self:      n.DeviceID(),
		Dial:      dial,
		Addresses: nw.inviteAddresses,
		Name:      func() string { return n.Config().Device.Name },
		IsTrusted: nw.peers.IsTrusted,
		Paired: func(p config.PeerConfig, c *transport.Conn) error {
			if err := n.addPairedPeer(p); err != nil {
				return err
			}
			nw.peers.Attach(c)
			return nil
		},
		Bus:    n.bus,
		Logger: n.logger.With("component", "pairing"),
	}
	if nw.lan != nil {
		popts.Advertise = nw.lan.SetPairTag
		popts.FindLAN = func(tag string) []pairing.Candidate {
			var out []pairing.Candidate
			for _, e := range nw.lan.FindPair(tag) {
				out = append(out, pairing.Candidate{DeviceID: e.DeviceID, Addresses: e.Addresses})
			}
			return out
		}
	}
	nw.pairing = pairing.New(popts)

	if nw.lan != nil {
		wg.Go(func() { nw.lan.Run(ctx) })
	}
	wg.Go(func() { nw.nat.Run(ctx) })
	wg.Go(func() { nw.relay.Run(ctx) })
	wg.Go(func() { nw.global.Run(ctx) })
	wg.Go(func() { tr.Serve(ctx, handleInbound) })
	wg.Go(func() { nw.peers.Run(ctx) })

	n.mu.Lock()
	n.net = nw
	n.mu.Unlock()
	return nw, nil
}

type dialerFunc func(ctx context.Context, addr string, expect identity.DeviceID) (*transport.Conn, error)

func (f dialerFunc) Dial(ctx context.Context, addr string, expect identity.DeviceID) (*transport.Conn, error) {
	return f(ctx, addr, expect)
}

// announceAddresses is what global discovery may announce (it filters out
// unroutable ones): listen URLs (unspecified hosts are filled in by the
// server), NAT-discovered external addresses and the joined relay.
func (nw *network) announceAddresses() []string {
	out := slices.Clone(nw.transport.ListenAddrs())
	out = append(out, nw.nat.ExternalAddresses()...)
	if u := nw.relay.URL(); u != "" {
		out = append(out, u)
	}
	return out
}

// inviteAddresses is what an invite URI carries: concrete local addresses
// (for the LAN), external ones, and the relay.
func (nw *network) inviteAddresses() []string {
	out := discovery.ExpandAddresses(nw.transport.ListenAddrs())
	out = append(out, nw.nat.ExternalAddresses()...)
	if u := nw.relay.URL(); u != "" {
		out = append(out, u)
	}
	var keep []string
	for _, a := range out {
		if strings.HasPrefix(a, transport.SchemeRelay+"://") {
			keep = append(keep, a)
			continue
		}
		addr, err := transport.ParseAddr(a)
		if err != nil || addr.Host == "" || slices.Contains(keep, a) {
			continue
		}
		if ip := net.ParseIP(addr.Host); ip != nil && ip.IsUnspecified() {
			continue
		}
		keep = append(keep, a)
	}
	return keep
}

// addPairedPeer persists a peer learnt through pairing, merging it with an
// existing entry if there is one.
func (n *Node) addPairedPeer(p config.PeerConfig) error {
	n.pairMu.Lock()
	defer n.pairMu.Unlock()
	c := n.Config()
	if old, ok := c.Peer(p.DeviceID); ok {
		var err error
		if c, err = c.RemovePeer(p.DeviceID); err != nil {
			return err
		}
		p.Name, p.AutoAccept = cmp.Or(old.Name, p.Name), old.AutoAccept
		for _, a := range old.Addresses {
			if !slices.Contains(p.Addresses, a) {
				p.Addresses = append(p.Addresses, a)
			}
		}
	}
	c, err := c.AddPeer(p)
	if err != nil {
		return err
	}
	return n.SetConfig(c, "pairing")
}

func (n *Node) network() *network {
	n.mu.RLock()
	defer n.mu.RUnlock()
	return n.net
}

// Peers returns the peer manager of a running node, or nil before Run has
// started networking.
func (n *Node) Peers() *peers.Manager {
	if nw := n.network(); nw != nil {
		return nw.peers
	}
	return nil
}

// Transport returns the transport of a running node, or nil.
func (n *Node) Transport() *transport.Transport {
	if nw := n.network(); nw != nil {
		return nw.transport
	}
	return nil
}

// Pairing returns the pairing manager of a running node, or nil.
func (n *Node) Pairing() *pairing.Manager {
	if nw := n.network(); nw != nil {
		return nw.pairing
	}
	return nil
}

// LANDevices returns devices currently seen by LAN discovery.
func (n *Node) LANDevices() []discovery.Entry {
	nw := n.network()
	if nw == nil || nw.lan == nil {
		return []discovery.Entry{}
	}
	return nw.lan.Entries()
}

func (n *Node) listenAddresses() []string {
	if t := n.Transport(); t != nil {
		return t.ListenAddrs()
	}
	return nil
}
