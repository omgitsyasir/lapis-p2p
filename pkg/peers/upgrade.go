// Copyright (C) 2026 The lapis-p2p Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package peers

import (
	"context"
	"encoding/json"
	"net/netip"
	"slices"
	"sync"
	"time"

	"github.com/omgitsyasir/lapis-p2p/pkg/identity"
	"github.com/omgitsyasir/lapis-p2p/pkg/transport"
)

// Hole punching. Two peers behind NATs that already share a connection (a
// relay, or TCP) coordinate over its control stream:
//
//	A → B  punch     {addresses: A's STUN-mapped quic:// addresses}
//	B → A  punch-ack {addresses: B's STUN-mapped quic:// addresses}
//
// B starts dialing A's addresses as it sends the ack, and A dials B's as soon
// as the ack arrives, so both NATs see outbound packets to the other side
// within about one round trip. QUIC retransmits its Initial packets for the
// whole handshake timeout, so the first packets lost to a not-yet-open
// mapping are recovered. Every dial goes through the shared QUIC socket
// (transport.Transport reuses its listener), so the mapping STUN observed is
// the one being punched. Whichever QUIC connections complete are resolved by
// Attach like any duplicate.
const (
	msgPunch    = "punch"
	msgPunchAck = "punch-ack"

	maxPunchAddrs = 8
	punchAckWait  = 5 * time.Second
)

type punchData struct {
	Addresses []string `json:"addresses"`
}

// canUpgrade reports whether a connected peer could move to a better
// transport. Caller holds m.mu.
func (m *Manager) canUpgrade(p *peer) bool {
	r := connRank(p.conn)
	if r >= rankQUIC {
		return false
	}
	for _, a := range m.candidates(p) {
		if addrRank(a) > r {
			return true
		}
	}
	return len(m.opts.PunchAddrs()) > 0
}

// upgrade tries better direct candidates, then a coordinated hole punch.
func (m *Manager) upgrade(ctx context.Context, id identity.DeviceID) {
	m.mu.Lock()
	p, ok := m.peers[id]
	if !ok || p.conn == nil {
		if ok {
			p.dialing = false
		}
		m.mu.Unlock()
		return
	}
	cur := p.conn
	rank := connRank(cur)
	var better []string
	for _, a := range m.candidates(p) {
		if addrRank(a) > rank {
			better = append(better, a)
		}
	}
	dialer := m.opts.Dialer
	m.mu.Unlock()

	if len(better) > 0 {
		if c, _ := m.tryDial(ctx, dialer, id, better); c != nil {
			m.Attach(c)
		}
	}
	if m.rankOf(id) <= rank && rank < rankQUIC && cur.Err() == nil {
		m.punch(ctx, cur)
	}

	m.mu.Lock()
	if p, ok := m.peers[id]; ok {
		p.dialing = false
		if p.conn == nil || connRank(p.conn) <= rank {
			p.nextUpgrade = time.Now().Add(jitter(p.upBackoff))
			p.upBackoff = min(p.upBackoff*2, m.opts.UpgradeMax)
		}
	}
	m.mu.Unlock()
	m.signal()
}

// rankOf returns the rank of id's current connection, or -1.
func (m *Manager) rankOf(id identity.DeviceID) int {
	m.mu.Lock()
	defer m.mu.Unlock()
	if p, ok := m.peers[id]; ok && p.conn != nil {
		return connRank(p.conn)
	}
	return rankUnsupported
}

// punch runs the initiator side over c.
func (m *Manager) punch(ctx context.Context, c *transport.Conn) {
	own := m.punchAddrs(m.opts.PunchAddrs())
	if len(own) == 0 {
		return
	}
	nonce := m.pingID.Add(1)
	ch := make(chan []string, 1)
	m.pingMu.Lock()
	m.punchAcks[nonce] = ch
	m.pingMu.Unlock()
	defer func() {
		m.pingMu.Lock()
		delete(m.punchAcks, nonce)
		m.pingMu.Unlock()
	}()

	m.opts.Logger.Debug("hole punch: requesting", "device", c.RemoteID(), "offer", own)
	if err := c.Control().SendData(msgPunch, nonce, punchData{Addresses: own}); err != nil {
		return
	}
	var theirs []string
	select {
	case theirs = <-ch:
	case <-time.After(punchAckWait):
		return
	case <-ctx.Done():
		return
	case <-c.Done():
		return
	}
	m.punchDial(ctx, c.RemoteID(), theirs)
}

func (m *Manager) handlePunch(c *transport.Conn, msg transport.Message) {
	var d punchData
	if json.Unmarshal(msg.Data, &d) != nil {
		return
	}
	theirs := m.punchAddrs(d.Addresses)
	own := m.punchAddrs(m.opts.PunchAddrs())
	if err := c.Control().SendData(msgPunchAck, msg.ID, punchData{Addresses: own}); err != nil {
		return
	}
	id := c.RemoteID()
	m.mu.Lock()
	p, ok := m.peers[id]
	start := ok && !p.punching && len(theirs) > 0
	if start {
		p.punching = true
	}
	ctx := m.ctx
	m.mu.Unlock()
	if !start {
		return
	}
	m.opts.Logger.Debug("hole punch: answering", "device", id, "offer", own, "target", theirs)
	m.wg.Go(func() {
		defer func() {
			m.mu.Lock()
			if p, ok := m.peers[id]; ok {
				p.punching = false
			}
			m.mu.Unlock()
		}()
		m.punchDial(ctx, id, theirs)
	})
}

func (m *Manager) handlePunchAck(_ *transport.Conn, msg transport.Message) {
	var d punchData
	if json.Unmarshal(msg.Data, &d) != nil {
		return
	}
	m.pingMu.Lock()
	ch := m.punchAcks[msg.ID]
	m.pingMu.Unlock()
	if ch != nil {
		select {
		case ch <- m.punchAddrs(d.Addresses):
		default:
		}
	}
}

// punchDial dials all target addresses concurrently and attaches whatever
// connects; Attach keeps the best.
func (m *Manager) punchDial(ctx context.Context, id identity.DeviceID, targets []string) {
	m.mu.Lock()
	dialer := m.opts.Dialer
	m.mu.Unlock()
	if dialer == nil || len(targets) == 0 {
		return
	}
	var wg sync.WaitGroup
	for _, a := range targets {
		wg.Go(func() {
			dctx, cancel := context.WithTimeout(ctx, m.opts.DialTimeout)
			defer cancel()
			if c, err := dialer.Dial(dctx, a, id); err == nil {
				m.Attach(c)
			}
		})
	}
	wg.Wait()
}

// punchAddrs keeps quic:// URLs with literal IPs; a peer's offer never makes
// us dial hostnames, multicast, or (unless PunchLoopback) loopback addresses.
func (m *Manager) punchAddrs(in []string) []string {
	var out []string
	for _, s := range in {
		a, err := transport.ParseAddr(s)
		if err != nil || a.Scheme != transport.SchemeQUIC || a.Port == 0 {
			continue
		}
		ip, err := netip.ParseAddr(a.Host)
		if err != nil || ip.IsUnspecified() || ip.IsMulticast() || (ip.IsLoopback() && !m.opts.PunchLoopback) {
			continue
		}
		if s := a.String(); !slices.Contains(out, s) {
			out = append(out, s)
		}
		if len(out) == maxPunchAddrs {
			break
		}
	}
	return out
}
