// Copyright (C) 2026 The lapis-p2p Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

// Package relaytest is an in-process stand-in for strelaysrv, following its
// observable behaviour: one TCP port serves both the TLS protocol (ALPN
// bep-relay; client identity from its certificate) and plain session joins;
// the requester of a session gets ServerSocket=false, the joined device true.
package relaytest

import (
	"bufio"
	"crypto/rand"
	"crypto/tls"
	"io"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/omgitsyasir/lapis-p2p/pkg/identity"
	"github.com/omgitsyasir/lapis-p2p/pkg/relay"
)

// Server is a mock relay.
type Server struct {
	ID   identity.DeviceID
	Addr string // host:port

	ln   net.Listener
	tls  *tls.Config
	port uint16

	mu       sync.Mutex
	joined   map[identity.DeviceID]chan relay.SessionInvitation
	sessions map[string]*session

	// Counters for assertions.
	Sessions atomic.Int64 // sessions fully joined
	Bytes    atomic.Int64 // bytes relayed
}

type session struct {
	mu    sync.Mutex
	conns []net.Conn
	keys  [2]string
	ready chan struct{}
}

// New starts a relay on 127.0.0.1 that is closed with the test.
func New(t testing.TB) *Server {
	t.Helper()
	id, err := identity.Generate()
	if err != nil {
		t.Fatal(err)
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	s := &Server{
		ID: id.DeviceID(), Addr: ln.Addr().String(), ln: ln,
		port:     uint16(ln.Addr().(*net.TCPAddr).Port),
		joined:   map[identity.DeviceID]chan relay.SessionInvitation{},
		sessions: map[string]*session{},
		tls: &tls.Config{
			Certificates: []tls.Certificate{id.TLSCertificate()},
			NextProtos:   []string{relay.ProtocolName},
			ClientAuth:   tls.RequireAnyClientCert,
			MinVersion:   tls.VersionTLS12,
		},
	}
	go s.serve()
	t.Cleanup(func() { ln.Close() })
	return s
}

// URL is the relay:// URL with the server's id pinned.
func (s *Server) URL() string { return "relay://" + s.Addr + "/?id=" + s.ID.String() }

// Joined reports whether id is joined in permanent mode.
func (s *Server) Joined(id identity.DeviceID) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	_, ok := s.joined[id]
	return ok
}

func (s *Server) serve() {
	for {
		c, err := s.ln.Accept()
		if err != nil {
			return
		}
		go s.handle(c)
	}
}

// peekConn lets us sniff the first byte and still hand the stream on.
type peekConn struct {
	net.Conn
	r *bufio.Reader
}

func (p peekConn) Read(b []byte) (int, error) { return p.r.Read(b) }

func (s *Server) handle(c net.Conn) {
	br := bufio.NewReader(c)
	c.SetReadDeadline(time.Now().Add(10 * time.Second))
	first, err := br.Peek(1)
	if err != nil {
		c.Close()
		return
	}
	c.SetReadDeadline(time.Time{})
	pc := peekConn{c, br}
	if first[0] == 0x16 { // TLS handshake record
		s.protocol(tls.Server(pc, s.tls))
		return
	}
	s.join(pc)
}

func (s *Server) protocol(c *tls.Conn) {
	defer c.Close()
	if err := c.Handshake(); err != nil {
		return
	}
	cs := c.ConnectionState()
	if cs.NegotiatedProtocol != relay.ProtocolName || len(cs.PeerCertificates) == 0 {
		return
	}
	id := identity.NewDeviceID(cs.PeerCertificates[0].Raw)
	msg, err := relay.ReadMessage(c)
	if err != nil {
		return
	}
	switch m := msg.(type) {
	case relay.JoinRelayRequest:
		inbox := make(chan relay.SessionInvitation, 8)
		s.mu.Lock()
		if _, dup := s.joined[id]; dup {
			s.mu.Unlock()
			relay.WriteMessage(c, relay.ResponseAlreadyConnected)
			return
		}
		s.joined[id] = inbox
		s.mu.Unlock()
		defer func() {
			s.mu.Lock()
			delete(s.joined, id)
			s.mu.Unlock()
		}()
		if relay.WriteMessage(c, relay.ResponseSuccess) != nil {
			return
		}
		go func() { // detect disconnects; answer nothing else
			for {
				if _, err := relay.ReadMessage(c); err != nil {
					c.Close()
					return
				}
			}
		}()
		ping := time.NewTicker(time.Second)
		defer ping.Stop()
		for {
			select {
			case inv := <-inbox:
				if relay.WriteMessage(c, inv) != nil {
					return
				}
			case <-ping.C:
				if relay.WriteMessage(c, relay.Ping{}) != nil {
					return
				}
			}
		}
	case relay.ConnectRequest:
		target, err := identity.DeviceIDFromBytes(m.ID)
		s.mu.Lock()
		inbox, ok := s.joined[target]
		s.mu.Unlock()
		if err != nil || !ok {
			relay.WriteMessage(c, relay.ResponseNotFound)
			return
		}
		ses := &session{ready: make(chan struct{})}
		ses.keys = [2]string{randKey(), randKey()}
		s.mu.Lock()
		s.sessions[ses.keys[0]] = ses
		s.sessions[ses.keys[1]] = ses
		s.mu.Unlock()
		inbox <- relay.SessionInvitation{From: id[:], Key: []byte(ses.keys[1]), Port: s.port, ServerSocket: true}
		relay.WriteMessage(c, relay.SessionInvitation{From: target[:], Key: []byte(ses.keys[0]), Port: s.port, ServerSocket: false})
	default:
		relay.WriteMessage(c, relay.ResponseUnexpectedMessage)
	}
}

func (s *Server) join(c net.Conn) {
	c.SetDeadline(time.Now().Add(10 * time.Second))
	msg, err := relay.ReadMessage(c)
	req, ok := msg.(relay.JoinSessionRequest)
	if err != nil || !ok {
		c.Close()
		return
	}
	s.mu.Lock()
	ses := s.sessions[string(req.Key)]
	delete(s.sessions, string(req.Key))
	s.mu.Unlock()
	if ses == nil {
		relay.WriteMessage(c, relay.ResponseNotFound)
		c.Close()
		return
	}
	relay.WriteMessage(c, relay.ResponseSuccess)
	c.SetDeadline(time.Time{})
	ses.mu.Lock()
	ses.conns = append(ses.conns, c)
	both := len(ses.conns) == 2
	ses.mu.Unlock()
	if !both {
		return
	}
	s.Sessions.Add(1)
	a, b := ses.conns[0], ses.conns[1]
	pipe := func(dst, src net.Conn) {
		n, _ := io.Copy(dst, src)
		s.Bytes.Add(n)
		dst.Close()
		src.Close()
	}
	go pipe(a, b)
	go pipe(b, a)
}

func randKey() string { return rand.Text()[:16] }
