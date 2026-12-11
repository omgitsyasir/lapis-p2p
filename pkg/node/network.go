// Copyright (C) 2026 The lapis-p2p Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package node

import (
	"context"
	"sync"
	"time"

	"github.com/omgitsyasir/lapis-p2p/pkg/capabilities"
	"github.com/omgitsyasir/lapis-p2p/pkg/discovery"
	"github.com/omgitsyasir/lapis-p2p/pkg/identity"
	"github.com/omgitsyasir/lapis-p2p/pkg/peers"
	"github.com/omgitsyasir/lapis-p2p/pkg/transport"
	"github.com/omgitsyasir/lapis-p2p/pkg/version"
)

// network holds the peer-to-peer services of a running node.
type network struct {
	transport *transport.Transport
	peers     *peers.Manager
	lan       *discovery.Local // nil when LAN discovery is disabled
}

// startNetwork binds the transport and starts the peer manager and LAN
// discovery. Listen-address and discovery settings are read once; changing
// them requires a daemon restart. Peer list changes apply live.
func (n *Node) startNetwork(ctx context.Context, wg *sync.WaitGroup) (*network, error) {
	cfg := n.Config()
	nw := &network{}

	nw.peers = peers.New(peers.Options{
		Self:   n.DeviceID(),
		Peers:  cfg.Peers,
		Bus:    n.bus,
		Logger: n.logger.With("component", "peers"),
		Lookup: func(id identity.DeviceID) []string {
			if nw.lan == nil {
				return nil
			}
			return nw.lan.Lookup(id)
		},
	})

	tr, err := transport.New(transport.Options{
		Identity:  n.id,
		Listen:    cfg.Listen.Addresses,
		Authorize: nw.peers.Authorize,
		OnReject:  nw.peers.OnReject,
		Hello: func() transport.Hello {
			return transport.Hello{DeviceName: n.Config().Device.Name, Version: version.Version, Tier: capabilities.Get().Tier}
		},
		Logger: n.logger.With("component", "transport"),
	})
	if err != nil {
		return nil, err
	}
	nw.transport = tr
	nw.peers.SetDialer(tr)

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
		wg.Go(func() { nw.lan.Run(ctx) })
	}
	wg.Go(func() { tr.Serve(ctx, nw.peers.Attach) })
	wg.Go(func() { nw.peers.Run(ctx) })

	n.mu.Lock()
	n.net = nw
	n.mu.Unlock()
	return nw, nil
}

// Peers returns the peer manager of a running node, or nil before Run has
// started networking.
func (n *Node) Peers() *peers.Manager {
	n.mu.RLock()
	defer n.mu.RUnlock()
	if n.net == nil {
		return nil
	}
	return n.net.peers
}

// Transport returns the transport of a running node, or nil.
func (n *Node) Transport() *transport.Transport {
	n.mu.RLock()
	defer n.mu.RUnlock()
	if n.net == nil {
		return nil
	}
	return n.net.transport
}

// LANDevices returns devices currently seen by LAN discovery.
func (n *Node) LANDevices() []discovery.Entry {
	n.mu.RLock()
	defer n.mu.RUnlock()
	if n.net == nil || n.net.lan == nil {
		return []discovery.Entry{}
	}
	return n.net.lan.Entries()
}

func (n *Node) listenAddresses() []string {
	if t := n.Transport(); t != nil {
		return t.ListenAddrs()
	}
	return nil
}
