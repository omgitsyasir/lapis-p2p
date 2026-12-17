// Copyright (C) 2026 The lapis-p2p Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package services

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/netip"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/omgitsyasir/lapis-p2p/internal/netutil"
	"github.com/omgitsyasir/lapis-p2p/pkg/config"
	"github.com/omgitsyasir/lapis-p2p/pkg/control"
	"github.com/omgitsyasir/lapis-p2p/pkg/events"
	"github.com/omgitsyasir/lapis-p2p/pkg/transport"
)

// ForwardStatus describes a local forward.
type ForwardStatus struct {
	ID                string   `json:"id" desc:"Identifies the forward: its bound listen address."`
	Peer              string   `json:"peer"`
	Service           string   `json:"service"`
	Protocols         []string `json:"protocols"`
	Listen            string   `json:"listen" desc:"Bound loopback address (actual ports)."`
	Persisted         bool     `json:"persisted" desc:"Stored in config.json and restored at start."`
	ActiveConnections int64    `json:"activeConnections" desc:"Open TCP connections and UDP sessions."`
	Error             string   `json:"error,omitempty" desc:"Why a persisted forward is not bound (retried every 30s)."`
	ErrorReason       string   `json:"errorReason,omitempty" desc:"Machine-readable reason for error: address-in-use or bind-failed."`
	Mode              string   `json:"mode,omitempty" enum:"stream,datagram" desc:"Configured UDP delivery; empty follows the service's announcement."`
}

// ErrForwardNotFound is returned by Disconnect for an unknown ID.
var ErrForwardNotFound = errors.New("services: no such forward")

type forward struct {
	cfg       config.ForwardConfig
	persisted bool
	key       string // canonical cfg, for persisted reconciliation
	id        string
	err       string
	errReason string

	ctx    context.Context
	cancel context.CancelFunc
	tcp    []net.Listener
	udp    []*net.UDPConn
	active atomic.Int64
}

func (f *forward) close() {
	if f.cancel != nil {
		f.cancel()
	}
	for _, l := range f.tcp {
		l.Close()
	}
	for _, u := range f.udp {
		u.Close()
	}
}

func (f *forward) status() ForwardStatus {
	listen := f.id
	if f.err != "" {
		listen = f.cfg.Listen
	}
	return ForwardStatus{
		ID: f.id, Peer: f.cfg.Peer.String(), Service: f.cfg.Service, Protocols: slices.Clone(f.cfg.Protocols),
		Listen: listen, Persisted: f.persisted, ActiveConnections: f.active.Load(), Error: f.err, ErrorReason: f.errReason, Mode: f.cfg.Mode,
	}
}

func forwardKey(c config.ForwardConfig) string {
	b, _ := json.Marshal(c)
	return string(b)
}

// Connect binds a local forward. persisted forwards are managed by
// SetConfig; Connect is for ephemeral ones, which last until Disconnect or
// daemon exit.
func (m *Manager) Connect(cfg config.ForwardConfig) (ForwardStatus, error) {
	f := &forward{cfg: cfg, key: forwardKey(cfg)}
	if err := m.bind(f); err != nil {
		return ForwardStatus{}, err
	}
	if err := m.register(f); err != nil {
		f.close()
		return ForwardStatus{}, err
	}
	return f.status(), nil
}

func (m *Manager) register(f *forward) error {
	m.mu.Lock()
	if m.stopped {
		m.mu.Unlock()
		return ErrNotRunning
	}
	m.forwards[f.id] = f
	m.mu.Unlock()
	for i, l := range f.tcp {
		m.goTracked(func() { m.serveTCP(f, l, i) })
	}
	for i, u := range f.udp {
		m.goTracked(func() { m.serveUDP(f, u, i) })
	}
	m.opts.Logger.Info("forward bound", "listen", f.id, "peer", f.cfg.Peer, "service", f.cfg.Service, "protocols", f.cfg.Protocols)
	return nil
}

// Disconnect closes a forward by ID. It returns the forward's config and
// whether it was persisted (the caller removes persisted ones from config).
func (m *Manager) Disconnect(id string) (config.ForwardConfig, bool, error) {
	m.mu.Lock()
	f, ok := m.forwards[id]
	if !ok {
		for _, o := range m.forwards {
			if o.cfg.Listen == id {
				f, ok = o, true
				break
			}
		}
	}
	if ok {
		delete(m.forwards, f.id)
	}
	m.mu.Unlock()
	if !ok {
		return config.ForwardConfig{}, false, fmt.Errorf("%w: %s", ErrForwardNotFound, id)
	}
	f.close()
	return f.cfg, f.persisted, nil
}

// Lookup finds a forward by ID or configured listen address.
func (m *Manager) Lookup(id string) (cfg config.ForwardConfig, persisted, ok bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, f := range m.forwards {
		if f.id == id || f.cfg.Listen == id {
			return f.cfg, f.persisted, true
		}
	}
	return config.ForwardConfig{}, false, false
}

// PersistedStatus returns the status of the persisted forward with cfg.
func (m *Manager) PersistedStatus(cfg config.ForwardConfig) (ForwardStatus, bool) {
	key := forwardKey(cfg)
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, f := range m.forwards {
		if f.persisted && f.key == key {
			return f.status(), true
		}
	}
	return ForwardStatus{}, false
}

// SameForward reports whether two forward configs are identical.
func SameForward(a, b config.ForwardConfig) bool { return forwardKey(a) == forwardKey(b) }

// Forwards lists local forwards.
func (m *Manager) Forwards() []ForwardStatus {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make([]ForwardStatus, 0, len(m.forwards))
	for _, f := range m.forwards {
		out = append(out, f.status())
	}
	slices.SortFunc(out, func(a, b ForwardStatus) int {
		if a.Listen != b.Listen {
			if a.Listen < b.Listen {
				return -1
			}
			return 1
		}
		return 0
	})
	return out
}

// reconcile binds persisted forwards that are missing or failed, and closes
// persisted ones that were removed from config.
func (m *Manager) reconcile() {
	m.mu.Lock()
	if m.stopped {
		m.mu.Unlock()
		return
	}
	want := map[string]config.ForwardConfig{}
	for _, c := range m.persisted {
		want[forwardKey(c)] = c
	}
	var stale []*forward
	have := map[string]bool{}
	for id, f := range m.forwards {
		if !f.persisted {
			continue
		}
		if _, ok := want[f.key]; !ok || f.err != "" {
			stale = append(stale, f)
			delete(m.forwards, id)
			continue
		}
		have[f.key] = true
	}
	m.mu.Unlock()
	for _, f := range stale {
		f.close()
	}
	for key, c := range want {
		if have[key] {
			continue
		}
		f := &forward{cfg: c, persisted: true, key: key}
		if err := m.bind(f); err != nil {
			f.err, f.id = err.Error(), "failed:"+c.Listen
			f.errReason = BindFailureReason(err)
			m.opts.Logger.Warn("persisted forward not bound; will retry", "listen", c.Listen, "err", err)
			m.mu.Lock()
			if !m.stopped {
				m.forwards[f.id] = f
			}
			m.mu.Unlock()
			continue
		}
		if err := m.register(f); err != nil {
			f.close()
		}
	}
}

// bind opens the local sockets. Port 0 (single port only) picks a free port
// usable by every protocol of the forward.
func (m *Manager) bind(f *forward) error {
	host, first, last, err := config.ParsePortRange(f.cfg.Listen)
	if err != nil {
		return err
	}
	ip, err := netip.ParseAddr(host)
	if host == "localhost" {
		ip, err = netip.MustParseAddr("127.0.0.1"), nil
	}
	if err != nil || !ip.IsLoopback() {
		return fmt.Errorf("services: forwards listen on loopback only, not %q", host)
	}
	if len(f.cfg.Protocols) == 0 {
		return errors.New("services: no protocols")
	}
	for attempt := 0; ; attempt++ {
		err = m.bindPorts(f, ip, first, last, pickOrder(f.cfg.Protocols, attempt))
		if err == nil || first != 0 || attempt == bindAttempts-1 {
			break
		}
	}
	if err != nil {
		return err
	}
	f.ctx, f.cancel = context.WithCancel(m.ctx)
	return nil
}

// bindAttempts bounds how often a port-0 forward asks for another port.
const bindAttempts = 20

// pickOrder is the order protocols are bound in. With port 0 the first one
// picks the port and the rest must take the same number, so attempts alternate:
// UDP picks, then TCP picks. Windows hands out TCP ports in sequence and can
// reserve a whole run of them for UDP, so letting only TCP pick can fail every
// time.
func pickOrder(protocols []string, attempt int) []string {
	order := slices.Clone(protocols)
	slices.Sort(order) // tcp, udp
	if attempt%2 == 0 {
		slices.Reverse(order)
	}
	return order
}

func (m *Manager) bindPorts(f *forward, ip netip.Addr, first, last uint16, protocols []string) error {
	f.close()
	f.tcp, f.udp = nil, nil
	port := first
	for i := 0; i <= int(last-first); i++ {
		for _, proto := range protocols {
			ap := netip.AddrPortFrom(ip, port+uint16(i))
			switch proto {
			case "tcp":
				l, err := net.Listen("tcp", ap.String())
				if err != nil {
					f.close()
					return err
				}
				f.tcp = append(f.tcp, l)
				if port == 0 {
					port = uint16(l.Addr().(*net.TCPAddr).Port)
				}
			case "udp":
				u, err := net.ListenUDP("udp", net.UDPAddrFromAddrPort(ap))
				if err != nil {
					f.close()
					return err
				}
				f.udp = append(f.udp, u)
				if port == 0 {
					port = uint16(u.LocalAddr().(*net.UDPAddr).Port)
				}
			}
		}
	}
	id := netip.AddrPortFrom(ip, port).String()
	if last > first {
		id += "-" + strconv.Itoa(int(port)+int(last-first))
	}
	f.id = id
	return nil
}

func (m *Manager) connectTimeout(f *forward) time.Duration {
	if f.cfg.ConnectTimeoutSeconds > 0 {
		return time.Duration(f.cfg.ConnectTimeoutSeconds) * time.Second
	}
	return m.opts.ConnectTimeout
}

func (m *Manager) failed(f *forward, proto string, err error) {
	m.opts.Logger.Info("forwarded connection failed", "listen", f.id, "peer", f.cfg.Peer, "service", f.cfg.Service, "err", err)
	m.opts.Bus.Publish(events.ForwardFailed, events.ForwardFailedData{
		Listen: f.id, DeviceID: f.cfg.Peer.String(), Service: f.cfg.Service, Proto: proto, Reason: err.Error(),
	})
}

func (m *Manager) serveTCP(f *forward, l net.Listener, index int) {
	for {
		c, err := l.Accept()
		if err != nil {
			return
		}
		if !m.goTracked(func() {
			f.active.Add(1)
			defer f.active.Add(-1)
			ctx, cancel := context.WithTimeout(f.ctx, m.connectTimeout(f))
			st, err := m.Open(ctx, f.cfg.Peer, f.cfg.Service, "tcp", index)
			cancel()
			if err != nil {
				c.Close()
				m.failed(f, "tcp", err)
				return
			}
			stop := context.AfterFunc(f.ctx, func() { c.Close(); st.Close() })
			defer stop()
			pipe(c, st)
		}) {
			c.Close()
		}
	}
}

// udpSession is one local UDP client (source address) of a forward.
type udpSession struct {
	queue chan []byte
}

const udpQueue = 256

func (m *Manager) serveUDP(f *forward, pc *net.UDPConn, index int) {
	var mu sync.Mutex
	sessions := map[netip.AddrPort]*udpSession{}
	buf := make([]byte, maxDatagram)
	for {
		n, src, err := pc.ReadFromUDPAddrPort(buf)
		if err != nil {
			return
		}
		p := append([]byte(nil), buf[:n]...)
		mu.Lock()
		s := sessions[src]
		if s == nil {
			s = &udpSession{queue: make(chan []byte, udpQueue)}
			sessions[src] = s
			if !m.goTracked(func() {
				defer func() {
					mu.Lock()
					delete(sessions, src)
					mu.Unlock()
				}()
				m.runUDPSession(f, pc, src, s, index)
			}) {
				mu.Unlock()
				return
			}
		}
		mu.Unlock()
		select {
		case s.queue <- p:
		default: // session still connecting or stream backed up: drop, as UDP may
		}
	}
}

// udpDatagrams reports whether a forward's UDP sessions ask for datagram
// mode: the forward's own mode, else what the peer's manifest announces.
func (m *Manager) udpDatagrams(f *forward) bool {
	if f.cfg.Mode != "" {
		return f.cfg.Mode == config.ModeDatagram
	}
	entries, _ := m.Remote(f.cfg.Peer)
	for _, e := range entries {
		if e.Name == f.cfg.Service {
			return e.Mode == config.ModeDatagram
		}
	}
	return false
}

func (m *Manager) runUDPSession(f *forward, pc *net.UDPConn, src netip.AddrPort, s *udpSession, index int) {
	f.active.Add(1)
	defer f.active.Add(-1)
	ctx, cancel := context.WithTimeout(f.ctx, m.connectTimeout(f))
	var st transport.Stream
	var flow *transport.Flow
	c, err := m.opts.Peers.WaitConn(ctx, f.cfg.Peer)
	if err == nil {
		st, flow, err = openOn(ctx, c, f.cfg.Service, "udp", index, m.udpDatagrams(f))
	}
	cancel()
	if err != nil {
		m.failed(f, "udp", err)
		return
	}
	defer st.Close()
	if flow != nil {
		defer flow.Close()
	}
	idle := newIdleTimer(m.opts.UDPIdle, func() { st.Close() })
	defer idle.stop()
	sctx, scancel := context.WithCancel(f.ctx)
	var fwg sync.WaitGroup // the flow reader; cancelled, then joined
	defer func() {
		scancel()
		fwg.Wait()
	}()
	stop := context.AfterFunc(sctx, func() { st.Close() })
	defer stop()
	done := make(chan struct{})
	go func() {
		defer close(done)
		buf := make([]byte, maxDatagram)
		for {
			p, err := readDatagram(st, buf)
			if err != nil {
				return
			}
			idle.touch()
			pc.WriteToUDPAddrPort(p, src)
		}
	}()
	if flow != nil {
		fwg.Go(func() {
			for {
				p, err := flow.Receive(sctx)
				if err != nil {
					return
				}
				idle.touch()
				pc.WriteToUDPAddrPort(p, src)
			}
		})
	}
	for {
		select {
		case p := <-s.queue:
			idle.touch()
			if sendUDP(st, flow, p) != nil {
				st.Close()
				<-done
				return
			}
		case <-done:
			return
		}
	}
}

// BindFailureReason classifies a failed loopback bind: address-in-use when
// the port is taken, bind-failed for anything else.
func BindFailureReason(err error) string {
	if netutil.IsAddrInUse(err) {
		return control.ReasonAddressInUse
	}
	return control.ReasonBindFailed
}
