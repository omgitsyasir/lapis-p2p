// Copyright (C) 2026 The lapis-p2p Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package services

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"slices"
	"strconv"
	"sync"
	"time"

	"github.com/omgitsyasir/lapis-p2p/pkg/config"
	"github.com/omgitsyasir/lapis-p2p/pkg/events"
	"github.com/omgitsyasir/lapis-p2p/pkg/identity"
	"github.com/omgitsyasir/lapis-p2p/pkg/peers"
	"github.com/omgitsyasir/lapis-p2p/pkg/transport"
)

// Peers is what the manager needs from the peer manager (*peers.Manager).
type Peers interface {
	WaitConn(ctx context.Context, id identity.DeviceID) (*transport.Conn, error)
	IsTrusted(id identity.DeviceID) bool
	HandleControl(typ string, h peers.ControlHandler)
}

// Options configures a Manager.
type Options struct {
	Peers  Peers
	Bus    *events.Bus
	Logger *slog.Logger
	// FullAccess reports peers that may use every exposed service, beyond
	// those whose allow list names them (role full or admin). Optional; it
	// is called while config changes are applied, so it must not block.
	FullAccess func(identity.DeviceID) bool

	DialTimeout    time.Duration // dialing an exposed target, default 10s
	UDPIdle        time.Duration // UDP session idle timeout, default 2m
	ConnectTimeout time.Duration // default wait for an on-demand peer connection, 30s
	RetryInterval  time.Duration // re-binding persisted forwards that failed, default 30s
}

// ErrNotRunning is returned after Run has returned.
var ErrNotRunning = errors.New("services: not running")

// Manager owns exposed services, peers' manifests and local forwards.
type Manager struct {
	opts   Options
	ctx    context.Context
	cancel context.CancelFunc

	mu        sync.Mutex
	wg        sync.WaitGroup
	stopped   bool
	services  map[string]config.ServiceConfig
	conns     map[identity.DeviceID]*transport.Conn
	remote    map[identity.DeviceID][]events.ServiceEntry
	forwards  map[string]*forward // by ID
	persisted []config.ForwardConfig
	serving   map[*served]struct{}
	mesh      MeshHost

	meshMu sync.Mutex // serialises reconcileMesh
	meshL  map[meshKey]io.Closer
}

// served is one inbound service stream, closed if its permission goes away.
type served struct {
	peer    identity.DeviceID
	service string
	closers []func() error
}

// New returns a manager; call Run.
func New(opts Options) *Manager {
	if opts.Logger == nil {
		opts.Logger = slog.New(slog.DiscardHandler)
	}
	if opts.Bus == nil {
		opts.Bus = events.NewBus()
	}
	if opts.FullAccess == nil {
		opts.FullAccess = func(identity.DeviceID) bool { return false }
	}
	opts.DialTimeout = cmp.Or(opts.DialTimeout, 10*time.Second)
	opts.UDPIdle = cmp.Or(opts.UDPIdle, 2*time.Minute)
	opts.ConnectTimeout = cmp.Or(opts.ConnectTimeout, 30*time.Second)
	opts.RetryInterval = cmp.Or(opts.RetryInterval, 30*time.Second)
	m := &Manager{
		opts:     opts,
		services: map[string]config.ServiceConfig{},
		conns:    map[identity.DeviceID]*transport.Conn{},
		remote:   map[identity.DeviceID][]events.ServiceEntry{},
		forwards: map[string]*forward{},
		serving:  map[*served]struct{}{},
	}
	m.ctx, m.cancel = context.WithCancel(context.Background())
	opts.Peers.HandleControl(controlType, m.handleManifest)
	return m
}

// goTracked starts f unless the manager is stopping.
func (m *Manager) goTracked(f func()) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.stopped {
		return false
	}
	m.wg.Go(f)
	return true
}

// Run keeps persisted forwards bound until ctx is done, then closes every
// forward and service stream.
func (m *Manager) Run(ctx context.Context) error {
	tick := time.NewTicker(m.opts.RetryInterval)
	defer tick.Stop()
	m.reconcile()
	for {
		select {
		case <-ctx.Done():
			m.mu.Lock()
			m.stopped = true
			fws := make([]*forward, 0, len(m.forwards))
			for _, f := range m.forwards {
				fws = append(fws, f)
			}
			clear(m.forwards)
			for s := range m.serving {
				for _, c := range s.closers {
					c()
				}
			}
			m.mu.Unlock()
			m.cancel()
			m.closeMesh()
			for _, f := range fws {
				f.close()
			}
			m.wg.Wait()
			return nil
		case <-tick.C:
			m.reconcile()
		}
	}
}

// SetConfig applies exposed services and persisted forwards. Manifests are
// re-sent to connected peers, and inbound streams that are no longer
// permitted are closed.
func (m *Manager) SetConfig(svcs []config.ServiceConfig, fwds []config.ForwardConfig) {
	m.mu.Lock()
	m.services = map[string]config.ServiceConfig{}
	for _, s := range svcs {
		m.services[s.Name] = s
	}
	for s := range m.serving {
		if svc, ok := m.services[s.service]; !ok || !m.allows(svc, s.peer) {
			for _, c := range s.closers {
				c()
			}
			delete(m.serving, s)
		}
	}
	m.persisted = slices.Clone(fwds)
	conns := make([]*transport.Conn, 0, len(m.conns))
	for _, c := range m.conns {
		conns = append(conns, c)
	}
	m.mu.Unlock()
	for _, c := range conns {
		m.goTracked(func() { m.sendManifest(c) }) // never block the caller on a slow peer
	}
	m.reconcile()
	m.reconcileMesh()
}

// ---- manifests ----

// Manifest lists the services id may use, as announced to it.
func (m *Manager) manifestFor(id identity.DeviceID) []events.ServiceEntry {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := []events.ServiceEntry{}
	for _, s := range m.services {
		if !m.allows(s, id) {
			continue
		}
		_, first, last, err := config.ParsePortRange(s.Target)
		if err != nil {
			continue
		}
		out = append(out, events.ServiceEntry{Name: s.Name, Protocols: slices.Clone(s.Protocols), Port: first, Count: int(last-first) + 1, Mode: s.Mode})
	}
	slices.SortFunc(out, func(a, b events.ServiceEntry) int { return cmp.Compare(a.Name, b.Name) })
	return out
}

type manifestMsg struct {
	Services []events.ServiceEntry `json:"services"`
}

func (m *Manager) sendManifest(c *transport.Conn) {
	if err := c.Control().SendData(controlType, 0, manifestMsg{Services: m.manifestFor(c.RemoteID())}); err != nil {
		m.opts.Logger.Debug("sending service manifest failed", "device", c.RemoteID(), "err", err)
	}
}

func (m *Manager) handleManifest(c *transport.Conn, msg transport.Message) {
	var mm manifestMsg
	if err := json.Unmarshal(msg.Data, &mm); err != nil || len(mm.Services) > 1024 {
		return
	}
	valid := make([]events.ServiceEntry, 0, len(mm.Services))
	for _, s := range mm.Services {
		if config.ValidName(s.Name) && s.Count >= 1 && s.Count <= config.MaxPortRange && len(s.Protocols) > 0 {
			valid = append(valid, s)
		}
	}
	id := c.RemoteID()
	m.mu.Lock()
	m.remote[id] = valid
	m.mu.Unlock()
	m.opts.Bus.Publish(events.ServicesManifest, events.ServicesManifestData{DeviceID: id.String(), Services: valid})
}

// Remote returns the last manifest received from id (kept while the peer is
// offline), and whether one was received.
func (m *Manager) Remote(id identity.DeviceID) ([]events.ServiceEntry, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	s, ok := m.remote[id]
	return slices.Clone(s), ok
}

// RemoteAll returns every known manifest.
func (m *Manager) RemoteAll() map[identity.DeviceID][]events.ServiceEntry {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make(map[identity.DeviceID][]events.ServiceEntry, len(m.remote))
	for id, s := range m.remote {
		out[id] = slices.Clone(s)
	}
	return out
}

// OnConnected sends our manifest on a new peer connection and serves the
// service streams it opens. Wire it to peers.Options.OnConnected.
func (m *Manager) OnConnected(c *transport.Conn) {
	id := c.RemoteID()
	m.mu.Lock()
	m.conns[id] = c
	m.mu.Unlock()
	m.sendManifest(c)
	m.goTracked(func() {
		defer func() {
			m.mu.Lock()
			if m.conns[id] == c {
				delete(m.conns, id)
			}
			m.mu.Unlock()
		}()
		for {
			st, err := c.AcceptService(m.ctx)
			if err != nil {
				return
			}
			if !m.goTracked(func() { m.serveStream(c, st) }) {
				st.Close()
			}
		}
	})
}

// ---- exposing side ----

func (m *Manager) serveStream(c *transport.Conn, st transport.Stream) {
	id := c.RemoteID()
	st.SetDeadline(time.Now().Add(headerTimeout))
	var req openRequest
	if err := readFrame(st, &req); err != nil {
		st.Close()
		return
	}
	target := m.target(id, req.Service, req.Proto, req.Index, req.V)
	if target == "" {
		writeFrame(st, openResponse{Error: errUnavailable})
		st.Close()
		m.opts.Logger.Info("refused service request", "device", id, "service", req.Service, "proto", req.Proto)
		m.opts.Bus.Publish(events.ServiceDenied, events.ServiceDeniedData{DeviceID: id.String(), Service: req.Service, Proto: req.Proto})
		return
	}
	var dst net.Conn
	var err error
	if req.Proto == "tcp" {
		dst, err = net.DialTimeout("tcp", target, m.opts.DialTimeout)
	} else {
		dst, err = dialUDP(target, m.opts.DialTimeout)
	}
	if err != nil {
		m.opts.Logger.Info("service target unreachable", "service", req.Service, "target", target, "err", err)
		writeFrame(st, openResponse{Error: "target unreachable"})
		st.Close()
		return
	}
	var resp openResponse
	var flow *transport.Flow
	if req.Proto == "udp" && req.Datagrams && c.SupportsDatagrams() {
		// Register the flow before answering, so no early datagram is lost.
		if f, err := c.OpenFlow(c.NewFlowID(), true); err == nil {
			flow, resp.Flow = f, f.ID()
		}
	}
	if err := writeFrame(st, resp); err != nil {
		if flow != nil {
			flow.Close()
		}
		dst.Close()
		st.Close()
		return
	}
	st.SetDeadline(time.Time{})

	s := &served{peer: id, service: req.Service, closers: []func() error{st.Close, dst.Close}}
	m.mu.Lock()
	if cur, still := m.services[req.Service]; !still || !m.allows(cur, id) || m.stopped {
		m.mu.Unlock()
		if flow != nil {
			flow.Close()
		}
		dst.Close()
		st.Close()
		return
	}
	m.serving[s] = struct{}{}
	m.mu.Unlock()
	defer func() {
		m.mu.Lock()
		delete(m.serving, s)
		m.mu.Unlock()
	}()
	if req.Proto == "tcp" {
		pipe(dst, st)
	} else {
		m.relayUDP(st, flow, dst)
	}
}

// target returns the host:port a permitted request reaches, or "" when the
// service is unknown or id may not use it (same answer for both).
func (m *Manager) target(id identity.DeviceID, service, proto string, index, v int) string {
	m.mu.Lock()
	svc, ok := m.services[service]
	m.mu.Unlock()
	if !ok || v != protoVersion || !m.allows(svc, id) || !slices.Contains(svc.Protocols, proto) || !m.opts.Peers.IsTrusted(id) {
		return ""
	}
	host, first, last, err := config.ParsePortRange(svc.Target)
	if err != nil || index < 0 || index > int(last-first) {
		return ""
	}
	return net.JoinHostPort(host, strconv.Itoa(int(first)+index))
}

// allows reports whether id may use svc: listed in it, or with full access.
func (m *Manager) allows(svc config.ServiceConfig, id identity.DeviceID) bool {
	return svc.Allows(id) || m.opts.FullAccess(id)
}

// relayUDP moves datagrams between a service stream (plus its datagram
// flow, if any) and a connected UDP socket until either fails or the session
// is idle for UDPIdle.
func (m *Manager) relayUDP(st transport.Stream, flow *transport.Flow, dst net.Conn) {
	ctx, cancel := context.WithCancel(m.ctx)
	var fwg sync.WaitGroup // the flow reader; cancelled, then joined
	defer func() {
		cancel()
		fwg.Wait()
	}()
	defer st.Close()
	defer dst.Close()
	if flow != nil {
		defer flow.Close()
	}
	idle := newIdleTimer(m.opts.UDPIdle, func() { st.Close(); dst.Close() })
	defer idle.stop()
	done := make(chan struct{})
	go func() {
		defer close(done)
		buf := make([]byte, maxDatagram)
		for {
			n, err := dst.Read(buf)
			if err != nil {
				st.Close()
				return
			}
			idle.touch()
			if sendUDP(st, flow, buf[:n]) != nil {
				st.Close()
				return
			}
		}
	}()
	if flow != nil {
		fwg.Go(func() {
			for {
				p, err := flow.Receive(ctx)
				if err != nil {
					return
				}
				idle.touch()
				dst.Write(p)
			}
		})
	}
	buf := make([]byte, maxDatagram)
	for {
		p, err := readDatagram(st, buf)
		if err != nil {
			break
		}
		idle.touch()
		dst.Write(p)
	}
	dst.Close()
	<-done
}

type idleTimer struct {
	d     time.Duration
	mu    sync.Mutex
	last  time.Time
	timer *time.Timer
}

func newIdleTimer(d time.Duration, fire func()) *idleTimer {
	t := &idleTimer{d: d, last: time.Now()}
	var check func()
	check = func() {
		t.mu.Lock()
		defer t.mu.Unlock()
		if wait := t.d - time.Since(t.last); wait > 0 {
			t.timer.Reset(wait)
			return
		}
		go fire()
	}
	t.mu.Lock()
	t.timer = time.AfterFunc(d, check)
	t.mu.Unlock()
	return t
}

func (t *idleTimer) touch() {
	t.mu.Lock()
	t.last = time.Now()
	t.mu.Unlock()
}

func (t *idleTimer) stop() {
	t.mu.Lock()
	t.timer.Stop()
	t.mu.Unlock()
}

// ---- opening side ----

// Open connects to a peer's service, dialing the peer on demand and waiting
// for it until ctx is done. proto is "tcp" or "udp"; index is the port
// offset within the service. For udp, use the stream with Datagram helpers.
func (m *Manager) Open(ctx context.Context, peer identity.DeviceID, service, proto string, index int) (transport.Stream, error) {
	c, err := m.opts.Peers.WaitConn(ctx, peer)
	if err != nil {
		return nil, err
	}
	st, _, err := openOn(ctx, c, service, proto, index, false)
	return st, err
}

// openOn opens a service stream on c. With datagrams (udp only) it asks for
// a datagram flow; the returned flow is nil when the peer or the connection
// does not provide one, and the stream framing is used instead.
func openOn(ctx context.Context, c *transport.Conn, service, proto string, index int, datagrams bool) (transport.Stream, *transport.Flow, error) {
	st, err := c.OpenService(ctx)
	if err != nil {
		return nil, nil, err
	}
	deadline := time.Now().Add(headerTimeout)
	if d, ok := ctx.Deadline(); ok && d.Before(deadline) {
		deadline = d
	}
	st.SetDeadline(deadline)
	req := openRequest{V: protoVersion, Service: service, Proto: proto, Index: index}
	req.Datagrams = datagrams && proto == "udp" && c.SupportsDatagrams()
	if err := writeFrame(st, req); err != nil {
		st.Close()
		return nil, nil, err
	}
	var resp openResponse
	if err := readFrame(st, &resp); err != nil {
		st.Close()
		return nil, nil, fmt.Errorf("services: %w", err)
	}
	if resp.Error != "" {
		st.Close()
		if resp.Error == errUnavailable {
			return nil, nil, fmt.Errorf("%w: %s on %s", ErrUnavailable, service, c.RemoteID().Short())
		}
		return nil, nil, fmt.Errorf("services: %s: %s", service, resp.Error)
	}
	st.SetDeadline(time.Time{})
	var flow *transport.Flow
	if resp.Flow != 0 && req.Datagrams {
		if flow, err = c.OpenFlow(resp.Flow, false); err != nil {
			flow = nil // keep using the stream
		}
	}
	return st, flow, nil
}

// WriteDatagram and ReadDatagram frame UDP payloads on a udp service stream.
func WriteDatagram(st transport.Stream, p []byte) error { return writeDatagram(st, p) }

// ReadDatagram reads one framed payload into buf.
func ReadDatagram(st transport.Stream, buf []byte) ([]byte, error) { return readDatagram(st, buf) }
