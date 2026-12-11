// Copyright (C) 2026 The lapis-p2p Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package transport

import (
	"context"
	"crypto/tls"
	"errors"
	"io"
	"net"
	"sync/atomic"
	"time"

	"github.com/hashicorp/yamux"
	"github.com/quic-go/quic-go"
)

// Stream is a bidirectional byte stream inside a peer connection.
type Stream interface {
	io.ReadWriteCloser // Close closes both directions
	// CloseWrite sends EOF to the peer and keeps reading possible.
	CloseWrite() error
	SetDeadline(time.Time) error
	SetReadDeadline(time.Time) error
	SetWriteDeadline(time.Time) error
}

var errNoDatagrams = errors.New("transport: datagrams not supported on this connection")

// session abstracts a multiplexed, authenticated connection: QUIC natively,
// or yamux over TLS-over-TCP.
type session interface {
	openStream(ctx context.Context, class StreamClass) (Stream, error)
	acceptStream(ctx context.Context) (Stream, error)
	sendDatagram(p []byte) error // errNoDatagrams or *quic.DatagramTooLargeError → use the stream path
	receiveDatagram(ctx context.Context) ([]byte, error)
	supportsDatagrams() bool
	close(reason string) error
	done() <-chan struct{}
	localAddr() net.Addr
	remoteAddr() net.Addr
	kind() string
	tlsState() tls.ConnectionState
}

// ---- QUIC ----

type quicSession struct{ c *quic.Conn }

// RFC 9218 urgencies (lower is more urgent). Control and mesh packets must not
// queue behind bulk transfers sharing the connection.
func quicUrgency(class StreamClass) (int8, bool) {
	switch class {
	case ClassControl:
		return 0, false
	case ClassPackets:
		return 1, true
	case ClassService, ClassCircuit, ClassExit, ClassAdmin:
		return 2, true
	default:
		return 5, true
	}
}

func (s quicSession) openStream(ctx context.Context, class StreamClass) (Stream, error) {
	st, err := s.c.OpenStreamSync(ctx)
	if err != nil {
		return nil, err
	}
	st.SetPriority(quicUrgency(class))
	return &quicStream{Stream: st}, nil
}

func (s quicSession) acceptStream(ctx context.Context) (Stream, error) {
	st, err := s.c.AcceptStream(ctx)
	if err != nil {
		return nil, err
	}
	return &quicStream{Stream: st}, nil
}

func (s quicSession) sendDatagram(p []byte) error { return s.c.SendDatagram(p) }
func (s quicSession) receiveDatagram(ctx context.Context) ([]byte, error) {
	return s.c.ReceiveDatagram(ctx)
}
func (s quicSession) supportsDatagrams() bool {
	ds := s.c.ConnectionState().SupportsDatagrams
	return ds.Local && ds.Remote
}
func (s quicSession) close(reason string) error { return s.c.CloseWithError(0, reason) }
func (s quicSession) done() <-chan struct{}     { return s.c.Context().Done() }
func (s quicSession) localAddr() net.Addr       { return s.c.LocalAddr() }
func (s quicSession) remoteAddr() net.Addr      { return s.c.RemoteAddr() }
func (s quicSession) kind() string              { return SchemeQUIC }
func (s quicSession) tlsState() tls.ConnectionState {
	return s.c.ConnectionState().TLS
}

// quicStream makes Close close both directions, like a net.Conn.
//
// quic-go's Close only queues a FIN: a Write blocked on flow control (the
// peer stopped reading) stays blocked. A Close that races a Write is an
// abort (a context ended, a peer lost a permission, the node is stopping),
// so it resets the write side, which wakes the writer. A Close after the
// writes returned keeps the graceful FIN, so buffered data still arrives.
type quicStream struct {
	*quic.Stream
	writing atomic.Int32
}

func (s *quicStream) Write(p []byte) (int, error) {
	s.writing.Add(1)
	defer s.writing.Add(-1)
	return s.Stream.Write(p)
}

func (s *quicStream) Close() error {
	s.CancelRead(0)
	if s.writing.Load() > 0 {
		s.CancelWrite(0)
		return nil
	}
	return s.Stream.Close()
}

func (s *quicStream) CloseWrite() error { return s.Stream.Close() }

// yamuxStream adds CloseWrite; yamux's Close already only half-closes (it
// sends FIN and reads continue until the peer's FIN).
type yamuxStream struct{ *yamux.Stream }

func (s yamuxStream) CloseWrite() error { return s.Stream.Close() }

// ---- yamux over TLS/TCP ----

type yamuxSession struct {
	s    *yamux.Session
	conn *tls.Conn
	k    string // SchemeTCP, or SchemeRelay for relayed streams
}

func yamuxConfig() *yamux.Config {
	c := yamux.DefaultConfig()
	c.LogOutput = io.Discard
	c.EnableKeepAlive = true
	c.KeepAliveInterval = 15 * time.Second
	c.ConnectionWriteTimeout = 15 * time.Second
	c.MaxStreamWindowSize = 1 << 20
	return c
}

func (s yamuxSession) openStream(ctx context.Context, _ StreamClass) (Stream, error) {
	type res struct {
		st  *yamux.Stream
		err error
	}
	ch := make(chan res, 1)
	go func() {
		st, err := s.s.OpenStream()
		ch <- res{st, err}
	}()
	select {
	case r := <-ch:
		if r.err != nil {
			return nil, r.err
		}
		return yamuxStream{r.st}, nil
	case <-ctx.Done():
		go func() {
			if r := <-ch; r.st != nil {
				r.st.Close()
			}
		}()
		return nil, ctx.Err()
	}
}

func (s yamuxSession) acceptStream(ctx context.Context) (Stream, error) {
	type res struct {
		st  *yamux.Stream
		err error
	}
	ch := make(chan res, 1)
	go func() {
		st, err := s.s.AcceptStream()
		ch <- res{st, err}
	}()
	select {
	case r := <-ch:
		if r.err != nil {
			return nil, r.err
		}
		return yamuxStream{r.st}, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func (yamuxSession) sendDatagram([]byte) error                       { return errNoDatagrams }
func (yamuxSession) receiveDatagram(context.Context) ([]byte, error) { return nil, errNoDatagrams }
func (yamuxSession) supportsDatagrams() bool                         { return false }
func (s yamuxSession) close(string) error                            { return s.s.Close() }
func (s yamuxSession) done() <-chan struct{}                         { return s.s.CloseChan() }
func (s yamuxSession) localAddr() net.Addr                           { return s.conn.LocalAddr() }
func (s yamuxSession) remoteAddr() net.Addr                          { return s.conn.RemoteAddr() }
func (s yamuxSession) kind() string                                  { return s.k }
func (s yamuxSession) tlsState() tls.ConnectionState                 { return s.conn.ConnectionState() }
