// Copyright (C) 2026 The lapis-p2p Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

// Package peers tracks trusted peers and keeps one authenticated connection
// to each: it authorizes handshakes, dials with exponential backoff, resolves
// simultaneous connections deterministically, upgrades connections to better
// transports (relay → TCP → QUIC, including coordinated UDP hole punching),
// measures RTT over the control stream and publishes peer events.
package peers

import (
	"bytes"
	"cmp"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"net/netip"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/omgitsyasir/lapis-p2p/pkg/config"
	"github.com/omgitsyasir/lapis-p2p/pkg/events"
	"github.com/omgitsyasir/lapis-p2p/pkg/identity"
	"github.com/omgitsyasir/lapis-p2p/pkg/transport"
)

// State is a peer's connection state.
type State string

// Connection states.
const (
	StateDisconnected State = "disconnected"
	StateDialing      State = "dialing"
	StateConnectedLAN State = "connected-lan"
	StateConnectedWAN State = "connected-wan"
	StateRelayed      State = "relayed"
)

func (s State) String() string { return string(s) }

// Connected reports whether s is one of the connected states.
func (s State) Connected() bool {
	return s == StateConnectedLAN || s == StateConnectedWAN || s == StateRelayed
}

// ErrNotTrusted is returned by Authorize for devices that are not configured.
var ErrNotTrusted = errors.New("device is not a trusted peer")

// ErrNotConnected is returned when an operation needs a live connection.
var ErrNotConnected = errors.New("peer is not connected")

// UnsupportedError is returned by RequireFeature when the peer is connected
// but did not announce the feature.
type UnsupportedError struct{ Feature string }

func (e *UnsupportedError) Error() string { return "peer does not support " + e.Feature }

// Dialer opens pinned connections to quic://, tcp:// and relay:// addresses.
type Dialer interface {
	Dial(ctx context.Context, addr string, expect identity.DeviceID) (*transport.Conn, error)
}

// Options configures a Manager.
type Options struct {
	Self   identity.DeviceID
	Dialer Dialer
	// Lookup returns discovered addresses for a peer configured as "dynamic".
	// It must not block; slow sources (global discovery) answer from cache
	// and call Wake when fresh results arrive. Optional.
	Lookup func(identity.DeviceID) []string
	// PunchAddrs returns this device's externally reachable QUIC addresses
	// (STUN-mapped or port-mapped) to offer in hole-punch requests. Optional.
	PunchAddrs func() []string
	// PunchLoopback accepts loopback addresses in hole-punch offers. Only
	// useful for tests and single-host setups; off by default.
	PunchLoopback bool
	Peers         []config.PeerConfig
	Bus           *events.Bus
	Logger        *slog.Logger

	BackoffMin   time.Duration // default 1s
	BackoffMax   time.Duration // default 2m
	UpgradeMin   time.Duration // first upgrade attempt after connecting; default 2s
	UpgradeMax   time.Duration // default 5m
	PingInterval time.Duration // default 15s
	// ReplaceGrace keeps a replaced or losing duplicate connection open this
	// long so the other side can switch over first; closing it at once can
	// reach the peer before its own replacement is attached, which it would
	// see as a disconnect. Default 2s.
	ReplaceGrace time.Duration
	// RetireMax bounds how long a replaced connection is kept open while it
	// still carries service or bulk streams (forwarded TCP connections
	// survive an upgrade until they end). Default 1h.
	RetireMax   time.Duration
	DialTimeout time.Duration // per address, default 10s
	// OnConnected is called for every connection that becomes a peer's
	// current one (including upgrades). It must not block.
	OnConnected func(c *transport.Conn)
	// SeenFile persists when each peer was last seen; empty keeps it in
	// memory only.
	SeenFile    string
	SeenRefresh time.Duration // presence refresh while connected; default 5m
}

// Status is a snapshot of one peer.
type Status struct {
	DeviceID            string                `json:"deviceId"`
	Name                string                `json:"name,omitempty"`
	Addresses           []string              `json:"addresses"`
	AutoAccept          bool                  `json:"autoAccept"`
	Role                string                `json:"role" enum:"restricted,full,admin" desc:"What the peer may use on this device (see v1.peer.permissions for the effective result)."`
	Overrides           *config.PeerOverrides `json:"overrides,omitempty"`
	Introducer          bool                  `json:"introducer,omitempty" desc:"Peers this device introduces are added (as restricted)."`
	IntroducedBy        string                `json:"introducedBy,omitempty" desc:"Introducer that added this peer."`
	State               State                 `json:"state" enum:"disconnected,dialing,connected-lan,connected-wan,relayed"`
	Transport           string                `json:"transport,omitempty" enum:"quic,tcp,relay"`
	Datagrams           bool                  `json:"datagrams,omitempty" desc:"Mesh packets travel as QUIC datagrams (else on a framed stream)."`
	PacketsDropped      uint64                `json:"packetsDropped,omitempty" desc:"Inbound mesh packets dropped on a full receive queue."`
	LocalAddress        string                `json:"localAddress,omitempty"`
	RemoteAddress       string                `json:"remoteAddress,omitempty" desc:"For relayed connections, the relay's address."`
	Outbound            bool                  `json:"outbound,omitempty"`
	RTTMillis           *float64              `json:"rttMillis,omitempty" desc:"Last control-stream round trip; absent until measured. 0 means below the clock resolution (about 15.6ms on Windows by default, finer elsewhere)."`
	ConnectedAt         *time.Time            `json:"connectedAt,omitempty"`
	RemoteName          string                `json:"remoteName,omitempty" desc:"Device name from the peer's hello."`
	RemoteVersion       string                `json:"remoteVersion,omitempty"`
	Features            []string              `json:"features,omitempty" desc:"Wire features the peer announced in its hello (names as in v1.capabilities). Absent when disconnected or when the peer sent none (v0.1.0)."`
	DiscoveredAddresses []string              `json:"discoveredAddresses,omitempty"`
	LastError           string                `json:"lastError,omitempty"`
	NextDialAt          *time.Time            `json:"nextDialAt,omitempty"`
	LastSeenAt          *time.Time            `json:"lastSeenAt,omitempty" desc:"RFC 3339 UTC time this peer was last seen: set on connect, every 5 minutes while connected and on disconnect. Absent if never."`
	LastAddress         string                `json:"lastAddress,omitempty" desc:"host:port of the connection at lastSeenAt (relayed: the relay's address)."`
}

type peer struct {
	cfg         config.PeerConfig
	conn        *transport.Conn
	state       State
	dialing     bool // a dial or an upgrade attempt is running
	backoff     time.Duration
	nextDial    time.Time
	upBackoff   time.Duration
	nextUpgrade time.Time
	punching    bool
	urgent      bool // an on-demand dial (WaitConn) is running beside the regular one
	lastErr     string
	rtt         time.Duration
	rttOK       bool // rtt holds a measurement; 0 is a valid one on coarse clocks
	connectedAt time.Time
}

// ControlHandler handles a control message type on a peer connection.
type ControlHandler func(c *transport.Conn, msg transport.Message)

// Manager owns the connections to trusted peers.
type Manager struct {
	opts Options
	wake chan struct{}

	mu       sync.Mutex
	ctx      context.Context // set by Run; background work stops with it
	peers    map[identity.DeviceID]*peer
	handlers map[string]ControlHandler
	retiring map[*transport.Conn]*time.Timer
	connCh   chan struct{} // closed and replaced whenever a connection attaches
	// stopped is set when Run starts shutting down. Goroutines that wg does
	// not track must check it and add to wg in one mu critical section, so
	// that no Add can race Run's Wait.
	stopped bool
	wg      sync.WaitGroup

	// seen holds the presence records; guarded by mu, as is seenDirty.
	// seenMu serialises file writes and is taken before mu.
	seen      map[identity.DeviceID]seenRecord
	seenDirty bool
	seenMu    sync.Mutex
	// seenFailing is set while writes fail, to warn only once; guarded by
	// seenMu.
	seenFailing bool

	pingID    atomic.Uint64
	pingMu    sync.Mutex // guards pending and punchAcks
	pending   map[uint64]chan struct{}
	punchAcks map[uint64]chan []string
}

// New returns a manager. Set Options.Dialer (or call SetDialer) before Run.
func New(opts Options) *Manager {
	if opts.Logger == nil {
		opts.Logger = slog.New(slog.DiscardHandler)
	}
	if opts.Bus == nil {
		opts.Bus = events.NewBus()
	}
	if opts.Lookup == nil {
		opts.Lookup = func(identity.DeviceID) []string { return nil }
	}
	if opts.PunchAddrs == nil {
		opts.PunchAddrs = func() []string { return nil }
	}
	opts.BackoffMin = cmp.Or(opts.BackoffMin, time.Second)
	opts.BackoffMax = cmp.Or(opts.BackoffMax, 2*time.Minute)
	opts.UpgradeMin = cmp.Or(opts.UpgradeMin, 2*time.Second)
	opts.UpgradeMax = cmp.Or(opts.UpgradeMax, 5*time.Minute)
	opts.PingInterval = cmp.Or(opts.PingInterval, 15*time.Second)
	opts.ReplaceGrace = cmp.Or(opts.ReplaceGrace, 2*time.Second)
	opts.RetireMax = cmp.Or(opts.RetireMax, time.Hour)
	opts.DialTimeout = cmp.Or(opts.DialTimeout, 10*time.Second)
	opts.SeenRefresh = cmp.Or(opts.SeenRefresh, defaultSeenRefresh)
	m := &Manager{
		opts:      opts,
		wake:      make(chan struct{}, 1),
		ctx:       context.Background(),
		peers:     map[identity.DeviceID]*peer{},
		handlers:  map[string]ControlHandler{},
		retiring:  map[*transport.Conn]*time.Timer{},
		connCh:    make(chan struct{}),
		pending:   map[uint64]chan struct{}{},
		punchAcks: map[uint64]chan []string{},
		seen:      map[identity.DeviceID]seenRecord{},
	}
	m.handlers[msgPunch] = m.handlePunch
	m.handlers[msgPunchAck] = m.handlePunchAck
	m.loadSeen()
	m.SetPeers(opts.Peers)
	return m
}

// SetDialer sets the dialer; used when the transport needs the manager's
// Authorize before it can be created.
func (m *Manager) SetDialer(d Dialer) {
	m.mu.Lock()
	m.opts.Dialer = d
	m.mu.Unlock()
}

// HandleControl registers a handler for a control message type received from
// any connected peer. Types "ping", "pong", "punch" and "punch-ack" are
// reserved. Handlers run on the connection's read loop and must not block.
func (m *Manager) HandleControl(typ string, h ControlHandler) {
	m.mu.Lock()
	m.handlers[typ] = h
	m.mu.Unlock()
}

// SetPeers replaces the trusted peer list. Removed peers are disconnected.
func (m *Manager) SetPeers(list []config.PeerConfig) {
	m.mu.Lock()
	keep := map[identity.DeviceID]bool{}
	for _, c := range list {
		keep[c.DeviceID] = true
		if p, ok := m.peers[c.DeviceID]; ok {
			p.cfg = c
			continue
		}
		m.peers[c.DeviceID] = &peer{cfg: c, state: StateDisconnected, backoff: m.opts.BackoffMin, upBackoff: m.opts.UpgradeMin}
	}
	var drop []*transport.Conn
	for id, p := range m.peers {
		if !keep[id] {
			if p.conn != nil {
				drop = append(drop, p.conn)
			}
			delete(m.peers, id)
		}
	}
	// No I/O here (the caller may hold locks): the signal below makes Run save.
	for id := range m.seen {
		if !keep[id] {
			delete(m.seen, id)
			m.seenDirty = true
		}
	}
	m.mu.Unlock()
	for _, c := range drop {
		c.Close("peer removed")
	}
	m.signal()
}

// IsTrusted reports whether id is a configured peer.
func (m *Manager) IsTrusted(id identity.DeviceID) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	_, ok := m.peers[id]
	return ok
}

// Authorize implements transport.Authorizer: only configured peers may
// connect in either direction. Pairing adds its exception in the node.
func (m *Manager) Authorize(id identity.DeviceID, _ bool) error {
	if id == m.opts.Self {
		return errors.New("connection to self")
	}
	if !m.IsTrusted(id) {
		return ErrNotTrusted
	}
	return nil
}

// OnReject publishes peer.rejected; wire it to transport.Options.OnReject.
func (m *Manager) OnReject(id identity.DeviceID, inbound bool, reason string) {
	m.opts.Logger.Info("rejected peer handshake", "device", id, "inbound", inbound, "reason", reason)
	m.opts.Bus.Publish(events.PeerRejected, events.PeerRejectedData{DeviceID: id.String(), Inbound: inbound, Reason: reason})
}

// Wake schedules an immediate dial (or, if connected, upgrade) attempt for
// id, for example after discovery found new addresses, resetting its backoff.
// The zero ID just wakes the loop.
func (m *Manager) Wake(id identity.DeviceID) {
	if !id.IsEmpty() {
		m.mu.Lock()
		if p, ok := m.peers[id]; ok {
			p.backoff, p.nextDial = m.opts.BackoffMin, time.Time{}
			p.upBackoff, p.nextUpgrade = m.opts.UpgradeMin, time.Time{}
		}
		m.mu.Unlock()
	}
	m.signal()
}

// signal wakes the dial loop without changing any schedule.
func (m *Manager) signal() {
	select {
	case m.wake <- struct{}{}:
	default:
	}
}

// Run dials disconnected peers and upgrades connected ones until ctx is
// done, then closes all connections.
func (m *Manager) Run(ctx context.Context) error {
	m.mu.Lock()
	m.ctx = ctx
	m.mu.Unlock()
	defer func() {
		m.mu.Lock()
		m.stopped = true
		var conns []*transport.Conn
		for _, p := range m.peers {
			if p.conn != nil {
				conns = append(conns, p.conn)
			}
		}
		for c, t := range m.retiring {
			t.Stop()
			conns = append(conns, c)
		}
		clear(m.retiring)
		m.mu.Unlock()
		for _, c := range conns {
			c.Close("shutting down")
		}
		m.wg.Wait()
		m.saveSeen()
	}()
	timer := time.NewTimer(0)
	defer timer.Stop()
	refresh := time.NewTicker(m.opts.SeenRefresh)
	defer refresh.Stop()
	for {
		m.saveSeen()
		dials, upgrades := m.due()
		for _, id := range dials {
			m.wg.Go(func() { m.dial(ctx, id) })
		}
		for _, id := range upgrades {
			m.wg.Go(func() { m.upgrade(ctx, id) })
		}
		timer.Reset(m.untilNext())
		select {
		case <-ctx.Done():
			return nil
		case <-timer.C:
		case <-m.wake:
		case <-refresh.C:
			m.refreshSeen()
		}
	}
}

// untilNext returns how long the loop may sleep: until the earliest scheduled
// dial or upgrade, but at most 5s so newly discovered addresses are noticed
// even without a Wake.
func (m *Manager) untilNext() time.Duration {
	const maxSleep = 5 * time.Second
	m.mu.Lock()
	defer m.mu.Unlock()
	d := maxSleep
	now := time.Now()
	for _, p := range m.peers {
		if p.dialing {
			continue
		}
		next := p.nextDial
		if p.conn != nil {
			next = p.nextUpgrade
		}
		if !next.IsZero() {
			d = min(d, max(next.Sub(now), 5*time.Millisecond))
		}
	}
	return d
}

// due marks and returns peers to dial and connected peers to try upgrading.
func (m *Manager) due() (dials, upgrades []identity.DeviceID) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.opts.Dialer == nil {
		return nil, nil
	}
	now := time.Now()
	for id, p := range m.peers {
		if p.dialing {
			continue
		}
		if p.conn == nil {
			if now.Before(p.nextDial) || len(m.candidates(p)) == 0 {
				continue
			}
			p.dialing = true
			p.state = StateDialing
			dials = append(dials, id)
			continue
		}
		if now.Before(p.nextUpgrade) || !m.canUpgrade(p) {
			continue
		}
		p.dialing = true
		upgrades = append(upgrades, id)
	}
	return dials, upgrades
}

// candidates returns the addresses to dial, best first (see sortCandidates).
// Caller holds m.mu.
func (m *Manager) candidates(p *peer) []string {
	addrs := slices.Clone(p.cfg.Addresses)
	if p.cfg.HasDynamic() {
		addrs = append(addrs, m.opts.Lookup(p.cfg.DeviceID)...)
	}
	return sortCandidates(addrs)
}

// urgentDial is one extra dial attempt for WaitConn; duplicate resolution
// sorts out a race with the regular dial.
func (m *Manager) urgentDial(id identity.DeviceID) {
	defer func() {
		m.mu.Lock()
		if p, ok := m.peers[id]; ok {
			p.urgent = false
		}
		m.mu.Unlock()
	}()
	m.mu.Lock()
	p, ok := m.peers[id]
	if !ok {
		m.mu.Unlock()
		return
	}
	addrs, dialer, ctx := m.candidates(p), m.opts.Dialer, m.ctx
	m.mu.Unlock()
	if c, _ := m.tryDial(ctx, dialer, id, addrs); c != nil {
		m.Attach(c)
	}
}

func (m *Manager) dial(ctx context.Context, id identity.DeviceID) {
	m.mu.Lock()
	p, ok := m.peers[id]
	if !ok {
		m.mu.Unlock()
		return
	}
	addrs := m.candidates(p)
	dialer := m.opts.Dialer
	m.mu.Unlock()

	c, errs := m.tryDial(ctx, dialer, id, addrs)
	if c != nil {
		m.mu.Lock()
		if p, ok := m.peers[id]; ok {
			p.dialing = false
		}
		m.mu.Unlock()
		m.Attach(c)
		return
	}

	m.mu.Lock()
	if p, ok := m.peers[id]; ok {
		p.dialing = false
		if p.conn == nil {
			p.state = StateDisconnected
		}
		p.lastErr = strings.Join(errs, "; ")
		p.nextDial = time.Now().Add(jitter(p.backoff))
		p.backoff = min(p.backoff*2, m.opts.BackoffMax)
	}
	m.mu.Unlock()
	m.signal() // the loop may be sleeping without knowing this retry time
}

// tryDial dials addrs in order and returns the first connection.
func (m *Manager) tryDial(ctx context.Context, dialer Dialer, id identity.DeviceID, addrs []string) (*transport.Conn, []string) {
	var errs []string
	for _, addr := range addrs {
		dctx, cancel := context.WithTimeout(ctx, m.opts.DialTimeout)
		c, err := dialer.Dial(dctx, addr, id)
		cancel()
		if err == nil {
			return c, errs
		}
		errs = append(errs, err.Error())
		if ctx.Err() != nil {
			break
		}
	}
	return nil, errs
}

// jitter spreads d by ±20%.
func jitter(d time.Duration) time.Duration {
	return time.Duration(float64(d) * (0.8 + 0.4*rand.Float64()))
}

// dialedBySmaller is the duplicate tie-break within one transport rank: both
// sides must agree without talking, so the connection dialed by the device
// with the smaller DeviceID wins.
func (m *Manager) dialedBySmaller(c *transport.Conn) bool {
	dialer, other := m.opts.Self, c.RemoteID()
	if !c.Outbound() {
		dialer, other = other, dialer
	}
	return dialer.Compare(other) < 0
}

// better reports whether c should replace old. Both ends see the same
// transport for a connection, so ranking by transport first and then by the
// tie-break gives the same answer on both sides. When both were dialed by the
// same device (a regular dial racing an on-demand one, or both racing a hole
// punch), the smaller TLS tie-break key wins: the order in which the two
// handshakes complete may differ between the ends, and keeping the first one
// would let each end keep a different connection, leaving the other end's
// streams unserved.
func (m *Manager) better(c, old *transport.Conn) bool {
	if rc, ro := connRank(c), connRank(old); rc != ro {
		return rc > ro
	}
	if sc, so := m.dialedBySmaller(c), m.dialedBySmaller(old); sc != so {
		return sc
	}
	kc, ko := c.TieBreakKey(), old.TieBreakKey()
	return kc != nil && ko != nil && bytes.Compare(kc, ko) < 0
}

// Attach adopts an authenticated connection (inbound from the transport, or
// outbound from a dial). Duplicates are resolved deterministically: a better
// transport wins, then the tie-break. After Run has begun shutting down, c is
// closed instead.
func (m *Manager) Attach(c *transport.Conn) {
	id := c.RemoteID()
	m.mu.Lock()
	if m.stopped {
		m.mu.Unlock()
		c.Close("shutting down")
		return
	}
	p, ok := m.peers[id]
	if !ok {
		m.mu.Unlock()
		c.Close("not a trusted peer")
		return
	}
	upgraded := false
	if old := p.conn; old != nil && old.Err() == nil {
		if !m.better(c, old) {
			m.retire(c, "duplicate connection")
			m.mu.Unlock()
			return
		}
		upgraded = connRank(c) > connRank(old)
		m.retire(old, "replaced by a preferred connection")
	}
	p.conn = c
	p.state = classify(c)
	p.connectedAt = time.Now()
	p.lastErr = ""
	p.backoff = m.opts.BackoffMin
	p.upBackoff = m.opts.UpgradeMin
	p.nextUpgrade = time.Now().Add(jitter(p.upBackoff))
	p.rtt, p.rttOK = 0, false
	m.markSeen(c)
	state := p.state
	close(m.connCh)
	m.connCh = make(chan struct{})
	// Reserve serve's slot now: Run then waits for this whole call, and
	// serve still starts only after the event and OnConnected.
	m.wg.Add(1)
	m.mu.Unlock()

	m.saveSeen()
	m.opts.Logger.Info("peer connected", "device", id, "transport", c.Transport(), "remote", c.RemoteAddr(), "outbound", c.Outbound(), "upgrade", upgraded)
	m.opts.Bus.Publish(events.PeerConnected, events.PeerConnectedData{
		DeviceID: id.String(), Name: c.Hello().DeviceName, State: string(state),
		Transport: c.Transport(), RemoteAddress: c.RemoteAddr().String(), Outbound: c.Outbound(),
		Upgrade: upgraded, Features: c.Features(),
	})
	if m.opts.OnConnected != nil {
		m.opts.OnConnected(c)
	}
	go func() {
		defer m.wg.Done()
		m.serve(c)
	}()
	m.signal()
}

// retire closes c after the grace period. Its read loop keeps answering
// pings meanwhile; detach ignores it because it is no longer p.conn.
// Caller holds m.mu.
func (m *Manager) retire(c *transport.Conn, reason string) {
	m.retireAfter(c, reason, m.opts.ReplaceGrace, time.Now())
}

// retireAfter closes c after d, or later while it still carries streams.
// Callers hold m.mu.
func (m *Manager) retireAfter(c *transport.Conn, reason string, d time.Duration, since time.Time) {
	m.retiring[c] = time.AfterFunc(d, func() {
		m.mu.Lock()
		if _, ok := m.retiring[c]; ok && c.ActiveStreams() > 0 && c.Err() == nil && time.Since(since) < m.opts.RetireMax {
			m.retireAfter(c, reason, max(m.opts.ReplaceGrace, time.Second), since)
			m.mu.Unlock()
			return
		}
		delete(m.retiring, c)
		m.mu.Unlock()
		c.Close(reason)
	})
}

// WaitConn returns id's connection, asking for an immediate dial and
// waiting until ctx is done if the peer is not connected (on-demand
// connection for forwarded services).
func (m *Manager) WaitConn(ctx context.Context, id identity.DeviceID) (*transport.Conn, error) {
	woken := false
	for {
		m.mu.Lock()
		p, ok := m.peers[id]
		if !ok {
			m.mu.Unlock()
			return nil, ErrNotTrusted
		}
		if c := p.conn; c != nil && c.Err() == nil {
			m.mu.Unlock()
			return c, nil
		}
		ch := m.connCh
		// A dial already in flight may be stuck in a slow retransmit (e.g.
		// a QUIC Initial sent before the peer was up); race a fresh one.
		if !woken && p.dialing && !p.urgent && !m.stopped && m.opts.Dialer != nil {
			p.urgent = true
			m.wg.Go(func() { m.urgentDial(id) })
		}
		m.mu.Unlock()
		if !woken {
			m.Wake(id)
			woken = true
		}
		select {
		case <-ch:
		case <-ctx.Done():
			return nil, fmt.Errorf("peer %s not connected: %w", id.Short(), ctx.Err())
		}
	}
}

func classify(c *transport.Conn) State {
	if c.Transport() == transport.SchemeRelay {
		return StateRelayed
	}
	ap, err := netip.ParseAddrPort(c.RemoteAddr().String())
	if err == nil && transport.IsLocalNetwork(ap.Addr().Unmap()) {
		return StateConnectedLAN
	}
	return StateConnectedWAN
}

// serve runs the control loop for one connection until it ends.
func (m *Manager) serve(c *transport.Conn) {
	m.mu.Lock()
	parent := m.ctx
	m.mu.Unlock()
	ctx, cancel := context.WithCancel(parent)
	defer cancel()
	go func() {
		select {
		case <-c.Done():
		case <-ctx.Done():
		}
		cancel()
	}()
	go m.pingLoop(ctx, c)

	for {
		msg, err := c.Control().Receive()
		if err != nil {
			break
		}
		switch msg.Type {
		case "ping":
			c.Control().SendData("pong", msg.ID, nil)
		case "pong":
			m.pingMu.Lock()
			if ch, ok := m.pending[msg.ID]; ok {
				close(ch)
				delete(m.pending, msg.ID)
			}
			m.pingMu.Unlock()
		default:
			m.mu.Lock()
			h := m.handlers[msg.Type]
			m.mu.Unlock()
			if h != nil {
				h(c, msg)
			} else {
				m.opts.Logger.Debug("ignoring unknown control message", "device", c.RemoteID(), "type", msg.Type)
			}
		}
	}
	c.Close("control stream ended")
	m.detach(c)
}

func (m *Manager) pingLoop(ctx context.Context, c *transport.Conn) {
	t := time.NewTicker(m.opts.PingInterval)
	defer t.Stop()
	for {
		if _, err := m.ping(ctx, c); err != nil && ctx.Err() != nil {
			return
		}
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
	}
}

// ping sends one ping and records the RTT.
func (m *Manager) ping(ctx context.Context, c *transport.Conn) (time.Duration, error) {
	id := m.pingID.Add(1)
	ch := make(chan struct{})
	m.pingMu.Lock()
	m.pending[id] = ch
	m.pingMu.Unlock()
	defer func() {
		m.pingMu.Lock()
		delete(m.pending, id)
		m.pingMu.Unlock()
	}()
	start := time.Now()
	if err := c.Control().SendData("ping", id, nil); err != nil {
		return 0, err
	}
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	select {
	case <-ch:
	case <-ctx.Done():
		return 0, ctx.Err()
	case <-c.Done():
		return 0, ErrNotConnected
	}
	rtt := time.Since(start)
	m.mu.Lock()
	if p, ok := m.peers[c.RemoteID()]; ok && p.conn == c {
		p.rtt, p.rttOK = rtt, true
	}
	m.mu.Unlock()
	return rtt, nil
}

// Ping measures the round trip to a connected peer over its control stream.
func (m *Manager) Ping(ctx context.Context, id identity.DeviceID) (time.Duration, error) {
	c := m.Conn(id)
	if c == nil {
		return 0, ErrNotConnected
	}
	return m.ping(ctx, c)
}

func (m *Manager) detach(c *transport.Conn) {
	id := c.RemoteID()
	m.mu.Lock()
	p, ok := m.peers[id]
	if !ok || p.conn != c {
		m.mu.Unlock()
		return // replaced or removed; nothing to report
	}
	p.conn = nil
	p.state = StateDisconnected
	p.rtt, p.rttOK = 0, false
	// Reconnect soon, but not in a tight loop if the peer keeps dropping us.
	p.nextDial = time.Now().Add(p.backoff)
	seenAt := m.markSeen(c)
	m.mu.Unlock()
	m.saveSeen()

	reason := "connection closed"
	if err := c.Err(); err != nil {
		reason = err.Error()
	}
	m.opts.Logger.Info("peer disconnected", "device", id, "reason", reason)
	m.opts.Bus.Publish(events.PeerDisconnected, events.PeerDisconnectedData{DeviceID: id.String(), Reason: reason, LastSeenAt: seenAt})
	m.signal()
}

// Conn returns the live connection to id, or nil.
// Conns returns the current connection of every connected peer.
func (m *Manager) Conns() []*transport.Conn {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make([]*transport.Conn, 0, len(m.peers))
	for _, p := range m.peers {
		if p.conn != nil && p.conn.Err() == nil {
			out = append(out, p.conn)
		}
	}
	return out
}

func (m *Manager) Conn(id identity.DeviceID) *transport.Conn {
	m.mu.Lock()
	defer m.mu.Unlock()
	if p, ok := m.peers[id]; ok {
		return p.conn
	}
	return nil
}

// List returns all peers sorted by name, then DeviceID.
func (m *Manager) List() []Status {
	m.mu.Lock()
	out := make([]Status, 0, len(m.peers))
	for _, p := range m.peers {
		out = append(out, m.status(p))
	}
	m.mu.Unlock()
	SortStatuses(out)
	return out
}

// Get returns one peer's status.
func (m *Manager) Get(id identity.DeviceID) (Status, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	p, ok := m.peers[id]
	if !ok {
		return Status{}, false
	}
	return m.status(p), true
}

// connFor returns the live current connection of a trusted peer.
func (m *Manager) connFor(id identity.DeviceID) (c *transport.Conn, trusted bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	p, ok := m.peers[id]
	if !ok {
		return nil, false
	}
	if p.conn != nil && p.conn.Err() == nil {
		c = p.conn
	}
	return c, true
}

// HasFeature reports whether the peer is connected (live connection) and
// whether it announced the named wire feature.
func (m *Manager) HasFeature(id identity.DeviceID, name string) (connected, has bool) {
	c, _ := m.connFor(id)
	if c == nil {
		return false, false
	}
	return true, c.HasFeature(name)
}

// RequireFeature returns nil when the peer is connected and announced the
// feature, ErrNotTrusted for an unknown device, ErrNotConnected when there is
// no live connection and *UnsupportedError otherwise.
func (m *Manager) RequireFeature(id identity.DeviceID, name string) error {
	c, trusted := m.connFor(id)
	if !trusted {
		return ErrNotTrusted
	}
	if c == nil {
		return ErrNotConnected
	}
	if !c.HasFeature(name) {
		return &UnsupportedError{Feature: name}
	}
	return nil
}

// status snapshots p. Caller holds m.mu.
func (m *Manager) status(p *peer) Status {
	s := StatusFromConfig(p.cfg)
	s.State = p.state
	s.LastError = p.lastErr
	if r, ok := m.seen[p.cfg.DeviceID]; ok {
		at := r.LastSeenAt
		s.LastSeenAt, s.LastAddress = &at, r.LastAddress
	}
	if p.cfg.HasDynamic() {
		s.DiscoveredAddresses = m.opts.Lookup(p.cfg.DeviceID)
	}
	if c := p.conn; c != nil {
		at := p.connectedAt.UTC()
		s.ConnectedAt = &at
		s.Transport = c.Transport()
		s.Datagrams = c.SupportsDatagrams()
		s.PacketsDropped = c.PacketsDropped()
		s.LocalAddress = c.LocalAddr().String()
		s.RemoteAddress = c.RemoteAddr().String()
		s.Outbound = c.Outbound()
		s.RemoteName = c.Hello().DeviceName
		s.RemoteVersion = c.Hello().Version
		s.Features = c.Features()
		if p.rttOK {
			ms := float64(p.rtt.Microseconds()) / 1000
			s.RTTMillis = &ms
		}
	} else if !p.nextDial.IsZero() && !p.dialing {
		at := p.nextDial.UTC()
		s.NextDialAt = &at
	}
	return s
}

// StatusFromConfig describes a configured peer with no runtime state, for
// when no daemon is running.
func StatusFromConfig(c config.PeerConfig) Status {
	s := Status{
		DeviceID:   c.DeviceID.String(),
		Name:       c.Name,
		Addresses:  slices.Clone(c.Addresses),
		AutoAccept: c.AutoAccept,
		Role:       c.EffectiveRole(),
		Overrides:  c.Overrides,
		Introducer: c.Introducer,
		State:      StateDisconnected,
	}
	if !c.IntroducedBy.IsEmpty() {
		s.IntroducedBy = c.IntroducedBy.String()
	}
	return s
}

// SortStatuses orders statuses by name, then DeviceID.
func SortStatuses(s []Status) {
	slices.SortFunc(s, func(a, b Status) int {
		return cmp.Or(cmp.Compare(strings.ToLower(a.Name), strings.ToLower(b.Name)), cmp.Compare(a.DeviceID, b.DeviceID))
	})
}
