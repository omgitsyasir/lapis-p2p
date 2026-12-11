// Copyright (C) 2026 The lapis-p2p Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

// Package peers tracks trusted peers and keeps one authenticated connection
// to each: it authorizes handshakes, dials with exponential backoff, resolves
// simultaneous connections deterministically, measures RTT over the control
// stream and publishes peer events.
package peers

import (
	"cmp"
	"context"
	"errors"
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

// Connection states. StateRelayed is used from Phase 3.
const (
	StateDisconnected State = "disconnected"
	StateDialing      State = "dialing"
	StateConnectedLAN State = "connected-lan"
	StateConnectedWAN State = "connected-wan"
	StateRelayed      State = "relayed"
)

// ErrNotTrusted is returned by Authorize for devices that are not configured.
var ErrNotTrusted = errors.New("device is not a trusted peer")

// ErrNotConnected is returned when an operation needs a live connection.
var ErrNotConnected = errors.New("peer is not connected")

// Dialer opens pinned connections (implemented by *transport.Transport).
type Dialer interface {
	Dial(ctx context.Context, addr string, expect identity.DeviceID) (*transport.Conn, error)
}

// Options configures a Manager.
type Options struct {
	Self   identity.DeviceID
	Dialer Dialer
	// Lookup returns discovered addresses for a peer configured as "dynamic". Optional.
	Lookup func(identity.DeviceID) []string
	Peers  []config.PeerConfig
	Bus    *events.Bus
	Logger *slog.Logger

	BackoffMin   time.Duration // default 1s
	BackoffMax   time.Duration // default 2m
	PingInterval time.Duration // default 15s
	DialTimeout  time.Duration // per address, default 10s
}

// Status is a snapshot of one peer.
type Status struct {
	DeviceID            string     `json:"deviceId"`
	Name                string     `json:"name,omitempty"`
	Addresses           []string   `json:"addresses"`
	AutoAccept          bool       `json:"autoAccept"`
	State               State      `json:"state" enum:"disconnected,dialing,connected-lan,connected-wan,relayed"`
	Transport           string     `json:"transport,omitempty" enum:"quic,tcp"`
	Datagrams           bool       `json:"datagrams,omitempty" desc:"Mesh packets travel as QUIC datagrams (else on a framed stream)."`
	PacketsDropped      uint64     `json:"packetsDropped,omitempty" desc:"Inbound mesh packets dropped on a full receive queue."`
	LocalAddress        string     `json:"localAddress,omitempty"`
	RemoteAddress       string     `json:"remoteAddress,omitempty"`
	Outbound            bool       `json:"outbound,omitempty"`
	RTTMillis           *float64   `json:"rttMillis,omitempty" desc:"Last control-stream round trip; absent until measured. 0 means below the clock resolution (about 15.6ms on Windows by default, finer elsewhere)."`
	ConnectedAt         *time.Time `json:"connectedAt,omitempty"`
	RemoteName          string     `json:"remoteName,omitempty" desc:"Device name from the peer's hello."`
	RemoteVersion       string     `json:"remoteVersion,omitempty"`
	DiscoveredAddresses []string   `json:"discoveredAddresses,omitempty"`
	LastError           string     `json:"lastError,omitempty"`
	NextDialAt          *time.Time `json:"nextDialAt,omitempty"`
}

type peer struct {
	cfg         config.PeerConfig
	conn        *transport.Conn
	state       State
	dialing     bool
	backoff     time.Duration
	nextDial    time.Time
	lastErr     string
	rtt         time.Duration
	rttOK       bool // rtt holds a measurement; 0 is a valid one on coarse clocks
	connectedAt time.Time
}

// Manager owns the connections to trusted peers.
type Manager struct {
	opts Options
	wake chan struct{}

	mu    sync.Mutex
	peers map[identity.DeviceID]*peer

	pingID  atomic.Uint64
	pingMu  sync.Mutex
	pending map[uint64]chan struct{}
}

// New returns a manager. Set Options.Dialer before Run.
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
	opts.BackoffMin = cmp.Or(opts.BackoffMin, time.Second)
	opts.BackoffMax = cmp.Or(opts.BackoffMax, 2*time.Minute)
	opts.PingInterval = cmp.Or(opts.PingInterval, 15*time.Second)
	opts.DialTimeout = cmp.Or(opts.DialTimeout, 10*time.Second)
	m := &Manager{
		opts:    opts,
		wake:    make(chan struct{}, 1),
		peers:   map[identity.DeviceID]*peer{},
		pending: map[uint64]chan struct{}{},
	}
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
		m.peers[c.DeviceID] = &peer{cfg: c, state: StateDisconnected, backoff: m.opts.BackoffMin}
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
	m.mu.Unlock()
	for _, c := range drop {
		c.Close("peer removed")
	}
	m.Wake(identity.DeviceID{})
}

// IsTrusted reports whether id is a configured peer.
func (m *Manager) IsTrusted(id identity.DeviceID) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	_, ok := m.peers[id]
	return ok
}

// Authorize implements transport.Authorizer: only configured peers may
// connect in either direction. (Pairing, Phase 4, adds a temporary exception.)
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

// Wake schedules an immediate dial attempt for id (for example after LAN
// discovery saw it), resetting its backoff. The zero ID just wakes the loop.
func (m *Manager) Wake(id identity.DeviceID) {
	if !id.IsEmpty() {
		m.mu.Lock()
		if p, ok := m.peers[id]; ok {
			p.backoff = m.opts.BackoffMin
			p.nextDial = time.Time{}
		}
		m.mu.Unlock()
	}
	m.signal()
}

// Run dials disconnected peers until ctx is done, then closes all connections.
func (m *Manager) Run(ctx context.Context) error {
	var wg sync.WaitGroup
	defer func() {
		m.mu.Lock()
		var conns []*transport.Conn
		for _, p := range m.peers {
			if p.conn != nil {
				conns = append(conns, p.conn)
			}
		}
		m.mu.Unlock()
		for _, c := range conns {
			c.Close("shutting down")
		}
		wg.Wait()
	}()
	timer := time.NewTimer(0)
	defer timer.Stop()
	for {
		for _, id := range m.due() {
			wg.Go(func() { m.dial(ctx, id) })
		}
		timer.Reset(m.untilNextDial())
		select {
		case <-ctx.Done():
			return nil
		case <-timer.C:
		case <-m.wake:
		}
	}
}

// untilNextDial returns how long the dial loop may sleep: until the earliest
// scheduled retry, but at most 5s so newly discovered addresses are noticed
// even without a Wake.
func (m *Manager) untilNextDial() time.Duration {
	const maxSleep = 5 * time.Second
	m.mu.Lock()
	defer m.mu.Unlock()
	d := maxSleep
	now := time.Now()
	for _, p := range m.peers {
		if p.conn == nil && !p.dialing && !p.nextDial.IsZero() {
			d = min(d, max(p.nextDial.Sub(now), 5*time.Millisecond))
		}
	}
	return d
}

// due marks and returns peers that should be dialed now.
func (m *Manager) due() []identity.DeviceID {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.opts.Dialer == nil {
		return nil
	}
	now := time.Now()
	var out []identity.DeviceID
	for id, p := range m.peers {
		if p.conn != nil || p.dialing || now.Before(p.nextDial) || len(m.candidates(p)) == 0 {
			continue
		}
		p.dialing = true
		p.state = StateDialing
		out = append(out, id)
	}
	return out
}

// candidates returns the addresses to try, QUIC before TCP. Caller holds m.mu.
func (m *Manager) candidates(p *peer) []string {
	var out []string
	for _, a := range p.cfg.Addresses {
		if a != "dynamic" && !slices.Contains(out, a) {
			out = append(out, a)
		}
	}
	if p.cfg.HasDynamic() {
		for _, a := range m.opts.Lookup(p.cfg.DeviceID) {
			if !slices.Contains(out, a) {
				out = append(out, a)
			}
		}
	}
	slices.SortStableFunc(out, func(a, b string) int {
		return cmp.Compare(schemeRank(a), schemeRank(b))
	})
	return out
}

func schemeRank(addr string) int {
	switch {
	case strings.HasPrefix(addr, "quic://"):
		return 0
	case strings.HasPrefix(addr, "tcp://"):
		return 1
	default:
		return 2 // relay:// (Phase 3) and unknown: unsupported for now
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

	var errs []string
	for _, addr := range addrs {
		if schemeRank(addr) > 1 {
			continue
		}
		dctx, cancel := context.WithTimeout(ctx, m.opts.DialTimeout)
		c, err := dialer.Dial(dctx, addr, id)
		cancel()
		if err == nil {
			m.mu.Lock()
			if p, ok := m.peers[id]; ok {
				p.dialing = false
			}
			m.mu.Unlock()
			m.Attach(c)
			return
		}
		errs = append(errs, err.Error())
		if ctx.Err() != nil {
			break
		}
	}

	m.mu.Lock()
	defer m.mu.Unlock()
	if p, ok := m.peers[id]; ok {
		p.dialing = false
		if p.conn == nil {
			p.state = StateDisconnected
		}
		p.lastErr = strings.Join(errs, "; ")
		// Exponential backoff with ±20% jitter.
		jitter := time.Duration(float64(p.backoff) * (0.8 + 0.4*rand.Float64()))
		p.nextDial = time.Now().Add(jitter)
		p.backoff = min(p.backoff*2, m.opts.BackoffMax)
	}
	m.signal() // the loop may be sleeping without knowing this retry time
}

// signal wakes the dial loop without changing any schedule.
func (m *Manager) signal() {
	select {
	case m.wake <- struct{}{}:
	default:
	}
}

// preferred reports whether c should win over another live connection to the
// same peer. Both sides must agree without talking, so the connection dialed
// by the device with the smaller DeviceID wins.
func (m *Manager) preferred(c *transport.Conn) bool {
	dialer := m.opts.Self
	if !c.Outbound() {
		dialer = c.RemoteID()
	}
	other := c.RemoteID()
	if !c.Outbound() {
		other = m.opts.Self
	}
	return dialer.Compare(other) < 0
}

// Attach adopts an authenticated connection (inbound from the transport, or
// outbound from dial). Duplicate connections are resolved deterministically.
func (m *Manager) Attach(c *transport.Conn) {
	id := c.RemoteID()
	m.mu.Lock()
	p, ok := m.peers[id]
	if !ok {
		m.mu.Unlock()
		c.Close("not a trusted peer")
		return
	}
	if old := p.conn; old != nil && old.Err() == nil {
		if !m.preferred(c) || m.preferred(old) {
			m.mu.Unlock()
			c.Close("duplicate connection")
			return
		}
		old.Close("replaced by preferred connection")
	}
	p.conn = c
	p.state = classify(c)
	p.connectedAt = time.Now()
	p.lastErr = ""
	p.backoff = m.opts.BackoffMin
	p.rtt, p.rttOK = 0, false
	m.mu.Unlock()

	m.opts.Logger.Info("peer connected", "device", id, "transport", c.Transport(), "remote", c.RemoteAddr(), "outbound", c.Outbound())
	m.opts.Bus.Publish(events.PeerConnected, events.PeerConnectedData{
		DeviceID: id.String(), Name: c.Hello().DeviceName, State: string(p.state),
		Transport: c.Transport(), RemoteAddress: c.RemoteAddr().String(), Outbound: c.Outbound(),
	})
	go m.serve(c)
}

func classify(c *transport.Conn) State {
	ap, err := netip.ParseAddrPort(c.RemoteAddr().String())
	if err == nil && transport.IsLocalNetwork(ap.Addr()) {
		return StateConnectedLAN
	}
	return StateConnectedWAN
}

// serve runs the control loop for one connection until it ends.
func (m *Manager) serve(c *transport.Conn) {
	ctx, cancel := context.WithCancel(context.Background())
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
			m.opts.Logger.Debug("ignoring unknown control message", "device", c.RemoteID(), "type", msg.Type)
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
	m.mu.Unlock()

	reason := "connection closed"
	if err := c.Err(); err != nil {
		reason = err.Error()
	}
	m.opts.Logger.Info("peer disconnected", "device", id, "reason", reason)
	m.opts.Bus.Publish(events.PeerDisconnected, events.PeerDisconnectedData{DeviceID: id.String(), Reason: reason})
	m.Wake(identity.DeviceID{})
}

// Conn returns the live connection to id, or nil.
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

// status snapshots p. Caller holds m.mu.
func (m *Manager) status(p *peer) Status {
	s := StatusFromConfig(p.cfg)
	s.State = p.state
	s.LastError = p.lastErr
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
	return Status{
		DeviceID:   c.DeviceID.String(),
		Name:       c.Name,
		Addresses:  slices.Clone(c.Addresses),
		AutoAccept: c.AutoAccept,
		State:      StateDisconnected,
	}
}

// SortStatuses orders statuses by name, then DeviceID.
func SortStatuses(s []Status) {
	slices.SortFunc(s, func(a, b Status) int {
		return cmp.Or(cmp.Compare(strings.ToLower(a.Name), strings.ToLower(b.Name)), cmp.Compare(a.DeviceID, b.DeviceID))
	})
}

func (s State) String() string { return string(s) }
