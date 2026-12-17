// Copyright (C) 2026 The lapis-p2p Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

// Package bridge relays UDP broadcast and multicast discovery traffic (LAN
// game lobbies, service beacons) between this device's LAN and peers, so
// apps that find each other by broadcasting see remote peers without a VPN.
//
// Per bridge (a name and a UDP port):
//   - A capture socket shares the port with local apps (SO_REUSEADDR) and
//     forwards datagrams *sent by this host* to peers' bridges of the same
//     name, as "bridge.packet" control messages.
//   - The receiving side re-emits them from an injector socket (one per
//     remote sender) to the broadcast address or group on its own port.
//     Unicast replies to the injector go back to the original sender, which
//     receives them from the capture socket (port = bridge port).
//
// Packets from peers are never forwarded again, packets from injector ports
// are never captured, and only local senders are captured, so two bridged
// LANs cannot loop. Gameplay traffic that is unicast to the discovered host
// still needs a port forward (lapis-p2p connect) or the mesh.
package bridge

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net"
	"net/netip"
	"slices"
	"strconv"
	"sync"
	"time"

	"golang.org/x/net/ipv4"

	"github.com/omgitsyasir/lapis-p2p/pkg/config"
	"github.com/omgitsyasir/lapis-p2p/pkg/events"
	"github.com/omgitsyasir/lapis-p2p/pkg/identity"
	"github.com/omgitsyasir/lapis-p2p/pkg/peers"
	"github.com/omgitsyasir/lapis-p2p/pkg/transport"
)

const (
	controlType   = "bridge.packet"
	maxPayload    = 8 << 10
	injectorIdle  = 2 * time.Minute
	ratePerSecond = 200 // packets per second per bridge and direction
	reportEvery   = 10 * time.Second
)

// Peers is what the bridge needs from the peer manager (*peers.Manager).
type Peers interface {
	Conns() []*transport.Conn
	IsTrusted(identity.DeviceID) bool
	HandleControl(typ string, h peers.ControlHandler)
}

// Options configures a Manager.
type Options struct {
	Peers  Peers
	Bus    *events.Bus
	Logger *slog.Logger
}

type packetMsg struct {
	Bridge string `json:"bridge"`
	Src    string `json:"src"`  // original sender (ip:port) on the originating host
	Data   []byte `json:"data"` // base64 in JSON
	Reply  bool   `json:"reply,omitempty"`
}

// Manager runs the configured bridges.
type Manager struct {
	opts   Options
	ctx    context.Context
	cancel context.CancelFunc

	mu      sync.Mutex
	wg      sync.WaitGroup
	stopped bool
	bridges map[string]*bridge
	locals  localAddrs
}

// New returns a manager; call Run and SetConfig.
func New(opts Options) *Manager {
	if opts.Logger == nil {
		opts.Logger = slog.New(slog.DiscardHandler)
	}
	if opts.Bus == nil {
		opts.Bus = events.NewBus()
	}
	m := &Manager{opts: opts, bridges: map[string]*bridge{}}
	m.ctx, m.cancel = context.WithCancel(context.Background())
	opts.Peers.HandleControl(controlType, m.handlePacket)
	return m
}

// Run serves until ctx is done, then closes every bridge.
func (m *Manager) Run(ctx context.Context) error {
	<-ctx.Done()
	m.mu.Lock()
	m.stopped = true
	bs := m.bridges
	m.bridges = map[string]*bridge{}
	m.mu.Unlock()
	m.cancel()
	for _, b := range bs {
		b.close()
	}
	m.wg.Wait()
	return nil
}

// Status describes one bridge.
type Status struct {
	Name   string `json:"name"`
	Port   int    `json:"port"`
	Active bool   `json:"active"`
	Error  string `json:"error,omitempty"`
	Sent   uint64 `json:"sent" desc:"Packets forwarded to peers."`
	Recv   uint64 `json:"received" desc:"Packets injected from peers."`
}

// SetConfig opens, changes and closes bridges to match cfgs.
func (m *Manager) SetConfig(cfgs []config.BridgeConfig) {
	m.mu.Lock()
	if m.stopped {
		m.mu.Unlock()
		return
	}
	want := map[string]config.BridgeConfig{}
	for _, c := range cfgs {
		want[c.Name] = c
	}
	var closing []*bridge
	for name, b := range m.bridges {
		if c, ok := want[name]; !ok || !sameConfig(c, b.cfg) {
			closing = append(closing, b)
			delete(m.bridges, name)
		}
	}
	var opening []config.BridgeConfig
	for name, c := range want {
		if _, ok := m.bridges[name]; !ok {
			opening = append(opening, c)
		}
	}
	m.mu.Unlock()
	for _, b := range closing {
		b.close()
	}
	for _, c := range opening {
		b := &bridge{m: m, cfg: c, injectors: map[string]*injector{}}
		if err := b.open(); err != nil {
			b.err = err.Error()
			m.opts.Logger.Warn("bridge not started", "bridge", c.Name, "port", c.Port, "err", err)
		}
		m.mu.Lock()
		if m.stopped {
			m.mu.Unlock()
			b.close()
			return
		}
		m.bridges[c.Name] = b
		if b.capture != nil {
			m.wg.Go(b.captureLoop)
		}
		m.mu.Unlock()
	}
}

func sameConfig(a, b config.BridgeConfig) bool {
	x, _ := json.Marshal(a)
	y, _ := json.Marshal(b)
	return string(x) == string(y)
}

// Status lists bridges.
func (m *Manager) Status() []Status {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make([]Status, 0, len(m.bridges))
	for _, b := range m.bridges {
		b.mu.Lock()
		out = append(out, Status{Name: b.cfg.Name, Port: b.cfg.Port, Active: b.capture != nil, Error: b.err, Sent: b.sent, Recv: b.recv})
		b.mu.Unlock()
	}
	slices.SortFunc(out, func(a, b Status) int { return cmp.Compare(a.Name, b.Name) })
	return out
}

func (m *Manager) bridge(name string) *bridge {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.bridges[name]
}

// handlePacket receives a packet from a peer. It runs on the peer's control
// read loop and must not block.
func (m *Manager) handlePacket(c *transport.Conn, msg transport.Message) {
	var p packetMsg
	if json.Unmarshal(msg.Data, &p) != nil || len(p.Data) == 0 || len(p.Data) > maxPayload {
		return
	}
	b := m.bridge(p.Bridge)
	if b == nil || b.capture == nil || !b.allows(c.RemoteID()) {
		return
	}
	src, err := netip.ParseAddrPort(p.Src)
	if err != nil {
		return
	}
	if !b.inLimit.allow() {
		b.dropped()
		return
	}
	if p.Reply {
		b.deliverReply(src, p.Data)
	} else {
		b.inject(c, src, p.Data)
	}
}

// ---- one bridge ----

type bridge struct {
	m   *Manager
	cfg config.BridgeConfig

	mu        sync.Mutex
	closed    bool
	capture   *net.UDPConn
	err       string
	injectors map[string]*injector // by peer + original sender
	sent      uint64
	recv      uint64
	drops     int
	lastDrop  time.Time

	outLimit, inLimit limiter
}

type injector struct {
	conn *net.UDPConn
	peer *transport.Conn
	src  netip.AddrPort
	last time.Time
}

func (b *bridge) open() error {
	lc := net.ListenConfig{Control: shareControl}
	pc, err := lc.ListenPacket(context.Background(), "udp4", ":"+strconv.Itoa(b.cfg.Port))
	if err != nil {
		return err
	}
	u := pc.(*net.UDPConn)
	if b.cfg.Group != "" {
		p := ipv4.NewPacketConn(u)
		group := &net.UDPAddr{IP: net.ParseIP(b.cfg.Group)}
		joined := 0
		ifs, _ := net.Interfaces()
		for i := range ifs {
			if ifs[i].Flags&net.FlagUp != 0 && ifs[i].Flags&net.FlagMulticast != 0 && p.JoinGroup(&ifs[i], group) == nil {
				joined++
			}
		}
		if joined == 0 {
			u.Close()
			return errors.New("bridge: could not join " + b.cfg.Group + " on any interface")
		}
		// Windows applies IP_MULTICAST_LOOP on the receiving socket (docs/agents/reference.md §12).
		p.SetMulticastLoopback(true)
	}
	b.capture = u
	b.outLimit, b.inLimit = newLimiter(), newLimiter()
	return nil
}

func (b *bridge) close() {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.closed = true
	if b.capture != nil {
		b.capture.Close()
	}
	for k, inj := range b.injectors {
		inj.conn.Close()
		delete(b.injectors, k)
	}
}

func (b *bridge) allows(id identity.DeviceID) bool {
	return b.m.opts.Peers.IsTrusted(id) && (len(b.cfg.Peers) == 0 || slices.Contains(b.cfg.Peers, id))
}

func (b *bridge) isInjectorPort(port uint16) bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	for _, inj := range b.injectors {
		if uint16(inj.conn.LocalAddr().(*net.UDPAddr).Port) == port {
			return true
		}
	}
	return false
}

// captureLoop forwards datagrams that apps on this host send to the port.
func (b *bridge) captureLoop() {
	buf := make([]byte, 65535)
	for {
		n, src, err := b.capture.ReadFromUDPAddrPort(buf)
		if err != nil {
			return
		}
		src = netip.AddrPortFrom(src.Addr().Unmap(), src.Port())
		if n == 0 || n > maxPayload || !b.m.locals.contains(src.Addr()) || b.isInjectorPort(src.Port()) {
			continue
		}
		if !b.outLimit.allow() {
			b.dropped()
			continue
		}
		msg := packetMsg{Bridge: b.cfg.Name, Src: src.String(), Data: append([]byte(nil), buf[:n]...)}
		sent := false
		for _, c := range b.m.opts.Peers.Conns() {
			if b.allows(c.RemoteID()) && c.Control().SendData(controlType, 0, msg) == nil {
				sent = true
			}
		}
		if sent {
			b.mu.Lock()
			b.sent++
			b.mu.Unlock()
		}
	}
}

func (b *bridge) target() *net.UDPAddr {
	ip := "255.255.255.255"
	if b.cfg.Group != "" {
		ip = b.cfg.Group
	}
	if b.cfg.Inject != "" {
		ip = b.cfg.Inject
	}
	return &net.UDPAddr{IP: net.ParseIP(ip), Port: b.cfg.Port}
}

// inject re-emits a peer's packet locally from that sender's injector.
func (b *bridge) inject(c *transport.Conn, src netip.AddrPort, data []byte) {
	key := c.RemoteID().String() + "|" + src.String()
	b.mu.Lock()
	if b.closed {
		b.mu.Unlock()
		return
	}
	inj := b.injectors[key]
	if inj == nil {
		lc := net.ListenConfig{Control: broadcastControl}
		pc, err := lc.ListenPacket(context.Background(), "udp4", ":0")
		if err != nil {
			b.mu.Unlock()
			return
		}
		u := pc.(*net.UDPConn)
		ipv4.NewPacketConn(u).SetMulticastLoopback(true)
		inj = &injector{conn: u, peer: c, src: src}
		b.injectors[key] = inj
		b.m.mu.Lock()
		if b.m.stopped {
			b.m.mu.Unlock()
			delete(b.injectors, key)
			b.mu.Unlock()
			u.Close()
			return
		}
		b.m.wg.Go(func() { b.replyLoop(key, inj) })
		b.m.mu.Unlock()
	}
	inj.peer = c // follow connection upgrades
	inj.last = time.Now()
	b.recv++
	b.mu.Unlock()
	inj.conn.WriteToUDP(data, b.target())
}

// replyLoop sends unicast replies to an injector back to the original sender.
func (b *bridge) replyLoop(key string, inj *injector) {
	defer func() {
		b.mu.Lock()
		if b.injectors[key] == inj {
			delete(b.injectors, key)
		}
		b.mu.Unlock()
		inj.conn.Close()
	}()
	buf := make([]byte, 65535)
	for {
		inj.conn.SetReadDeadline(time.Now().Add(injectorIdle))
		n, from, err := inj.conn.ReadFromUDPAddrPort(buf)
		if err != nil {
			b.mu.Lock()
			idle := time.Since(inj.last) >= injectorIdle
			b.mu.Unlock()
			var ne net.Error
			if errors.As(err, &ne) && ne.Timeout() && !idle {
				continue
			}
			return
		}
		if n == 0 || n > maxPayload || !b.m.locals.contains(from.Addr().Unmap()) || !b.outLimit.allow() {
			continue
		}
		b.mu.Lock()
		peer := inj.peer
		inj.last = time.Now()
		b.mu.Unlock()
		peer.Control().SendData(controlType, 0, packetMsg{Bridge: b.cfg.Name, Src: inj.src.String(), Data: append([]byte(nil), buf[:n]...), Reply: true})
	}
}

// deliverReply sends a remote reply to the local app that broadcast. Only
// local addresses are accepted, so a peer cannot use us to send UDP
// anywhere else.
func (b *bridge) deliverReply(to netip.AddrPort, data []byte) {
	if !b.m.locals.contains(to.Addr().Unmap()) || to.Port() == 0 {
		return
	}
	b.mu.Lock()
	b.recv++
	b.mu.Unlock()
	b.capture.WriteToUDPAddrPort(data, to)
}

func (b *bridge) dropped() {
	b.mu.Lock()
	b.drops++
	report := time.Since(b.lastDrop) >= reportEvery
	n := b.drops
	if report {
		b.drops, b.lastDrop = 0, time.Now()
	}
	b.mu.Unlock()
	if report {
		b.m.opts.Bus.Publish(events.BridgeDropped, events.BridgeDroppedData{Bridge: b.cfg.Name, Count: n})
	}
}

// ---- helpers ----

// limiter is a token bucket of ratePerSecond packets with a one-second burst.
type limiter struct {
	mu     *sync.Mutex
	tokens float64
	last   time.Time
}

func newLimiter() limiter {
	return limiter{mu: &sync.Mutex{}, tokens: ratePerSecond, last: time.Now()}
}

func (l *limiter) allow() bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	now := time.Now()
	l.tokens = min(ratePerSecond, l.tokens+now.Sub(l.last).Seconds()*ratePerSecond)
	l.last = now
	if l.tokens < 1 {
		return false
	}
	l.tokens--
	return true
}

// localAddrs caches this host's interface addresses.
type localAddrs struct {
	mu      sync.Mutex
	addrs   []netip.Addr
	fetched time.Time
}

func (l *localAddrs) contains(a netip.Addr) bool {
	if a.IsLoopback() {
		return true
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if time.Since(l.fetched) > 30*time.Second {
		l.addrs = l.addrs[:0]
		if as, err := net.InterfaceAddrs(); err == nil {
			for _, x := range as {
				if p, err := netip.ParsePrefix(x.String()); err == nil {
					l.addrs = append(l.addrs, p.Addr().Unmap())
				}
			}
		}
		l.fetched = time.Now()
	}
	return slices.Contains(l.addrs, a)
}
