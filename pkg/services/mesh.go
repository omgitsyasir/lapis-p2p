// Copyright (C) 2026 The lapis-p2p Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package services

import (
	"io"
	"maps"
	"net"
	"net/netip"
	"slices"
	"strconv"
	"sync"

	"github.com/omgitsyasir/lapis-p2p/pkg/config"
	"github.com/omgitsyasir/lapis-p2p/pkg/events"
	"github.com/omgitsyasir/lapis-p2p/pkg/identity"
)

// MeshHost is the node's mesh netstack as seen by exposed services: they are
// also accepted on the device's own mesh addresses. Callers are identified by
// their source mesh address, which the router's anti-spoofing check makes
// trustworthy (a peer can only send from its own addresses).
type MeshHost interface {
	ListenTCP(port uint16) (net.Listener, error)
	ListenUDP(port uint16) (net.PacketConn, error)
	PeerFor(a netip.Addr) (identity.DeviceID, bool)
}

// meshKey is one bound mesh port of a service.
type meshKey struct {
	service string
	proto   string
	port    uint16
	index   int
}

// SetMesh makes exposed services reachable on the mesh netstack (nil stops
// that). It is called once by the node when the mesh runs.
func (m *Manager) SetMesh(h MeshHost) {
	m.mu.Lock()
	m.mesh = h
	m.mu.Unlock()
	m.reconcileMesh()
}

// MeshPorts lists the mesh ports exposed services are bound to, as
// "proto/port" (e.g. "tcp/8080").
func (m *Manager) MeshPorts() []string {
	m.meshMu.Lock()
	defer m.meshMu.Unlock()
	var out []string
	for k := range m.meshL {
		out = append(out, k.proto+"/"+strconv.Itoa(int(k.port)))
	}
	slices.Sort(out)
	return out
}

// reconcileMesh binds and unbinds mesh listeners to match exposed services.
func (m *Manager) reconcileMesh() {
	m.meshMu.Lock()
	defer m.meshMu.Unlock()
	m.mu.Lock()
	h, stopped := m.mesh, m.stopped
	want := map[meshKey]bool{}
	if h != nil && !stopped {
		for _, s := range m.services {
			_, first, last, err := config.ParsePortRange(s.Target)
			if err != nil || first == 0 {
				continue
			}
			for _, proto := range s.Protocols {
				for i := 0; i <= int(last-first); i++ {
					want[meshKey{s.Name, proto, first + uint16(i), i}] = true
				}
			}
		}
	}
	m.mu.Unlock()
	if m.meshL == nil {
		m.meshL = map[meshKey]io.Closer{}
	}
	for _, k := range slices.Collect(maps.Keys(m.meshL)) {
		if !want[k] {
			m.meshL[k].Close()
			delete(m.meshL, k)
		}
	}
	for k := range want {
		if _, ok := m.meshL[k]; ok {
			continue
		}
		var l io.Closer
		var serve func()
		switch k.proto {
		case "tcp":
			ln, err := h.ListenTCP(k.port)
			if err != nil {
				m.opts.Logger.Warn("cannot expose service on the mesh", "service", k.service, "proto", k.proto, "port", k.port, "err", err)
				continue
			}
			l, serve = ln, func() { m.serveMeshTCP(h, ln, k) }
		case "udp":
			pc, err := h.ListenUDP(k.port)
			if err != nil {
				m.opts.Logger.Warn("cannot expose service on the mesh", "service", k.service, "proto", k.proto, "port", k.port, "err", err)
				continue
			}
			l, serve = pc, func() { m.serveMeshUDP(h, pc, k) }
		default:
			continue
		}
		if !m.goTracked(serve) {
			l.Close()
			continue
		}
		m.meshL[k] = l
	}
}

// closeMesh closes every mesh listener (at shutdown).
func (m *Manager) closeMesh() {
	m.meshMu.Lock()
	defer m.meshMu.Unlock()
	for k, l := range m.meshL {
		l.Close()
		delete(m.meshL, k)
	}
}

func meshSource(h MeshHost, a net.Addr) (identity.DeviceID, bool) {
	var ap netip.AddrPort
	switch v := a.(type) {
	case *net.TCPAddr:
		ap = v.AddrPort()
	case *net.UDPAddr:
		ap = v.AddrPort()
	default:
		return identity.DeviceID{}, false
	}
	return h.PeerFor(ap.Addr().Unmap())
}

// authorizeMesh returns the target for a caller on the mesh, or "" after
// publishing service.denied.
func (m *Manager) authorizeMesh(id identity.DeviceID, known bool, k meshKey) string {
	if known {
		if t := m.target(id, k.service, k.proto, k.index, protoVersion); t != "" {
			return t
		}
	}
	dev := ""
	if known {
		dev = id.String()
	}
	m.opts.Logger.Info("refused service request on the mesh", "device", dev, "service", k.service, "proto", k.proto)
	m.opts.Bus.Publish(events.ServiceDenied, events.ServiceDeniedData{DeviceID: dev, Service: k.service, Proto: k.proto, Mesh: true})
	return ""
}

func (m *Manager) serveMeshTCP(h MeshHost, ln net.Listener, k meshKey) {
	for {
		c, err := ln.Accept()
		if err != nil {
			return
		}
		if !m.goTracked(func() { m.serveMeshConn(h, c, k) }) {
			c.Close()
		}
	}
}

func (m *Manager) serveMeshConn(h MeshHost, c net.Conn, k meshKey) {
	id, known := meshSource(h, c.RemoteAddr())
	target := m.authorizeMesh(id, known, k)
	if target == "" {
		c.Close()
		return
	}
	dst, err := net.DialTimeout("tcp", target, m.opts.DialTimeout)
	if err != nil {
		m.opts.Logger.Info("service target unreachable", "service", k.service, "target", target, "err", err)
		c.Close()
		return
	}
	if !m.track(&served{peer: id, service: k.service, closers: []func() error{c.Close, dst.Close}}, func() { pipe(dst, c) }) {
		c.Close()
		dst.Close()
	}
}

// serveMeshUDP demultiplexes one mesh UDP port into per-source sessions,
// each with its own connected socket to the target.
func (m *Manager) serveMeshUDP(h MeshHost, pc net.PacketConn, k meshKey) {
	var mu sync.Mutex
	sessions := map[netip.AddrPort]net.Conn{}
	denied := map[netip.AddrPort]bool{}
	buf := make([]byte, maxDatagram)
	for {
		n, from, err := pc.ReadFrom(buf)
		if err != nil {
			return
		}
		ua, ok := from.(*net.UDPAddr)
		if !ok {
			continue
		}
		src := netip.AddrPortFrom(ua.AddrPort().Addr().Unmap(), ua.AddrPort().Port())
		mu.Lock()
		dst := sessions[src]
		mu.Unlock()
		if dst == nil {
			if denied[src] {
				continue
			}
			id, known := meshSource(h, from)
			target := m.authorizeMesh(id, known, k)
			if target == "" {
				if len(denied) > 1024 {
					clear(denied)
				}
				denied[src] = true // report once per source, then drop silently
				continue
			}
			if dst, err = dialUDP(target, m.opts.DialTimeout); err != nil {
				continue
			}
			mu.Lock()
			sessions[src] = dst
			mu.Unlock()
			s := &served{peer: id, service: k.service, closers: []func() error{dst.Close}}
			sess := dst
			ok := m.track(s, func() {
				defer func() {
					mu.Lock()
					delete(sessions, src)
					mu.Unlock()
					sess.Close()
				}()
				idle := newIdleTimer(m.opts.UDPIdle, func() { sess.Close() })
				defer idle.stop()
				rb := make([]byte, maxDatagram)
				for {
					n, err := sess.Read(rb)
					if err != nil {
						return
					}
					idle.touch()
					pc.WriteTo(rb[:n], net.UDPAddrFromAddrPort(src))
				}
			})
			if !ok {
				dst.Close()
				return
			}
		}
		dst.Write(buf[:n])
	}
}

// track registers s (so revoking permission closes it) and runs f in a
// tracked goroutine. It reports false if the manager is stopping or the
// permission is already gone.
func (m *Manager) track(s *served, f func()) bool {
	m.mu.Lock()
	if cur, ok := m.services[s.service]; !ok || !m.allows(cur, s.peer) || m.stopped {
		m.mu.Unlock()
		return false
	}
	m.serving[s] = struct{}{}
	m.wg.Go(func() {
		defer func() {
			m.mu.Lock()
			delete(m.serving, s)
			m.mu.Unlock()
		}()
		f()
	})
	m.mu.Unlock()
	return true
}
