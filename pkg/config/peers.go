// Copyright (C) 2026 The lapis-p2p Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package config

import (
	"errors"
	"fmt"

	"github.com/omgitsyasir/lapis-p2p/pkg/identity"
)

// Peer list errors.
var (
	ErrPeerExists   = errors.New("peer already configured")
	ErrPeerNotFound = errors.New("peer not configured")
)

// Peer returns the configured peer with the given ID.
func (c *Config) Peer(id identity.DeviceID) (PeerConfig, bool) {
	for _, p := range c.Peers {
		if p.DeviceID == id {
			return p, true
		}
	}
	return PeerConfig{}, false
}

// AddPeer returns a validated copy of c with p appended. Empty addresses
// default to ["dynamic"].
func (c *Config) AddPeer(p PeerConfig) (*Config, error) {
	if _, ok := c.Peer(p.DeviceID); ok {
		return nil, fmt.Errorf("%w: %s", ErrPeerExists, p.DeviceID)
	}
	if len(p.Addresses) == 0 {
		p.Addresses = []string{"dynamic"}
	}
	if p.Role == RoleRestricted {
		p.Role = ""
	}
	out := c.Clone()
	out.Peers = append(out.Peers, p)
	out.normalize()
	if err := out.Validate(); err != nil {
		return nil, err
	}
	return out, nil
}

// RemovePeer returns a copy of c without the peer.
func (c *Config) RemovePeer(id identity.DeviceID) (*Config, error) {
	out := c.Clone()
	for i, p := range out.Peers {
		if p.DeviceID == id {
			out.Peers = append(out.Peers[:i], out.Peers[i+1:]...)
			if out.Proxy.Exit == id {
				out.Proxy.Exit = identity.DeviceID{}
			}
			return out, nil
		}
	}
	return nil, fmt.Errorf("%w: %s", ErrPeerNotFound, id)
}
