// Copyright (C) 2026 The lapis-p2p Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

// Package transport provides authenticated, multiplexed peer connections over
// QUIC (with datagrams) and TLS-over-TCP (multiplexed with yamux).
//
// Peers are authenticated only by DeviceID pinning: the SHA-256 of the peer's
// Ed25519 certificate must be a DeviceID the Authorizer accepts (and, when
// dialing, the one we asked for). ALPN must be "lapis-p2p/1".
//
// Each QUIC listener owns one UDP socket through a quic.Transport. Outbound
// QUIC dials reuse it, and PacketConn exposes its non-QUIC traffic, so STUN
// (Phase 3) discovers exactly the NAT mapping our QUIC connections use.
package transport

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"strconv"
	"sync"
	"time"

	"github.com/hashicorp/yamux"
	"github.com/quic-go/quic-go"

	"github.com/omgitsyasir/lapis-p2p/pkg/events"
	"github.com/omgitsyasir/lapis-p2p/pkg/identity"
)

// Authorizer decides, during the TLS handshake, whether a device may connect.
// inbound is true when the device is connecting to us.
type Authorizer func(id identity.DeviceID, inbound bool) error

// Options configures a Transport.
type Options struct {
	Identity  *identity.Identity
	Listen    []string   // quic:// and tcp:// URLs; port 0 = ephemeral
	Authorize Authorizer // required
	// OnReject is called when a handshake is refused because of the peer's
	// identity (untrusted, wrong DeviceID, not Ed25519). Optional.
	OnReject func(id identity.DeviceID, inbound bool, reason string)
	// Hello returns the hello we send on every new connection. Optional.
	Hello            func() Hello
	Logger           *slog.Logger
	HandshakeTimeout time.Duration // default 10s
	// Strict makes a listener that cannot bind (even on the ephemeral
	// fallback port) fail New. Default: the listener is skipped and recorded
	// in ListenErrors.
	Strict bool
	// BindHook is called immediately before every real bind attempt with the
	// Go network name and host:port; a non-nil result counts as that
	// attempt's error. Tests only.
	BindHook func(network, hostPort string) error
}

// Transport listens for and dials peer connections.
type Transport struct {
	opts Options

	mu         sync.Mutex
	quicTr     map[string]*quic.Transport // listener sockets by family: "4", "6", "" (dual stack)
	dialTr     map[string]*quic.Transport // dial-only sockets, created when no listener fits
	udpConns   []net.PacketConn           // handed to quic.Transport, which does not close them
	quicLn     []*quic.Listener
	tcpLn      []net.Listener
	addrs      []string
	listenErrs []events.ListenError
	closing    bool
}

var quicConfig = &quic.Config{
	EnableDatagrams:      true,
	KeepAlivePeriod:      15 * time.Second,
	MaxIdleTimeout:       45 * time.Second,
	HandshakeIdleTimeout: 10 * time.Second,
	MaxIncomingStreams:   256,
}

// New binds all listen addresses. If a configured non-zero port is busy, it
// falls back to an ephemeral port and logs a warning rather than failing.
func New(opts Options) (*Transport, error) {
	if opts.Identity == nil || opts.Authorize == nil {
		return nil, errors.New("transport: Identity and Authorize are required")
	}
	if opts.Logger == nil {
		opts.Logger = slog.New(slog.DiscardHandler)
	}
	if opts.Hello == nil {
		opts.Hello = func() Hello { return Hello{} }
	}
	if opts.OnReject == nil {
		opts.OnReject = func(identity.DeviceID, bool, string) {}
	}
	if opts.HandshakeTimeout <= 0 {
		opts.HandshakeTimeout = 10 * time.Second
	}
	t := &Transport{opts: opts, quicTr: map[string]*quic.Transport{}, dialTr: map[string]*quic.Transport{}}
	for _, s := range opts.Listen {
		a, err := ParseAddr(s)
		if err != nil {
			t.Close()
			return nil, err
		}
		if err := t.listen(a); err != nil {
			t.Close()
			return nil, err
		}
	}
	if len(t.addrs) == 0 {
		opts.Logger.Warn("no listeners bound; running outbound-only")
	}
	return t, nil
}

// listen binds one configured address. If the configured non-zero port is busy
// or forbidden it retries once on an ephemeral port (recording the fallback).
// A listener that still cannot bind is recorded and skipped, unless Strict is
// set, in which case the error is returned.
func (t *Transport) listen(a Addr) error {
	bind := func(a Addr) error {
		if t.opts.BindHook != nil {
			if err := t.opts.BindHook(a.network(), a.HostPort()); err != nil {
				return err
			}
		}
		switch a.Scheme {
		case SchemeQUIC:
			udp, err := net.ListenPacket(a.network(), a.HostPort())
			if err != nil {
				return err
			}
			tr := &quic.Transport{Conn: udp}
			ln, err := tr.Listen(t.serverTLS(), quicConfig)
			if err != nil {
				tr.Close()
				udp.Close()
				return err
			}
			t.udpConns = append(t.udpConns, udp)
			fam := a.family()
			if _, dup := t.quicTr[fam]; !dup {
				t.quicTr[fam] = tr
			}
			t.quicLn = append(t.quicLn, ln)
			a.Port = udp.LocalAddr().(*net.UDPAddr).Port
		case SchemeTCP:
			ln, err := net.Listen(a.network(), a.HostPort())
			if err != nil {
				return err
			}
			t.tcpLn = append(t.tcpLn, ln)
			a.Port = ln.Addr().(*net.TCPAddr).Port
		}
		t.addrs = append(t.addrs, a.String())
		return nil
	}
	configured := a
	err := bind(a)
	if err == nil {
		return nil
	}
	le := events.ListenError{Address: configured.String(), Reason: listenReason(err, configured), Message: err.Error()}
	if a.Port != 0 && retryableOnEphemeral(le.Reason) {
		t.opts.Logger.Warn("listen port unavailable, using an ephemeral port", "address", configured.String(), "reason", le.Reason, "err", err)
		a.Port = 0
		ferr := bind(a)
		if ferr == nil {
			le.Fallback = t.addrs[len(t.addrs)-1]
			t.listenErrs = append(t.listenErrs, le)
			return nil
		}
		le.Message += "; then ephemeral port also failed: " + ferr.Error()
	}
	if t.opts.Strict {
		return fmt.Errorf("transport: listen %s: %w", configured, err)
	}
	t.listenErrs = append(t.listenErrs, le)
	t.opts.Logger.Warn("listener skipped", "address", le.Address, "reason", le.Reason, "message", le.Message)
	return nil
}

// ListenErrors lists the listeners that could not bind as configured: with
// Fallback set they run on another port, without they are skipped. Never nil.
func (t *Transport) ListenErrors() []events.ListenError {
	t.mu.Lock()
	defer t.mu.Unlock()
	return append([]events.ListenError{}, t.listenErrs...)
}

func (t *Transport) serverTLS() *tls.Config {
	return tlsConfig(t.opts.Identity, identity.DeviceID{}, true, t.opts.Authorize, func(id identity.DeviceID, reason string) {
		t.opts.OnReject(id, true, reason)
	})
}

func (t *Transport) clientTLS(expect identity.DeviceID) *tls.Config {
	return tlsConfig(t.opts.Identity, expect, false, t.opts.Authorize, func(id identity.DeviceID, reason string) {
		t.opts.OnReject(id, false, reason)
	})
}

// ListenAddrs returns the bound listen URLs with actual ports.
func (t *Transport) ListenAddrs() []string {
	t.mu.Lock()
	defer t.mu.Unlock()
	return append([]string{}, t.addrs...)
}

// Serve accepts connections until ctx is done, calling handle (in its own
// goroutine) for every authenticated connection. It closes the transport on return.
func (t *Transport) Serve(ctx context.Context, handle func(*Conn)) error {
	ctx, cancel := context.WithCancel(ctx)
	var wg sync.WaitGroup
	defer func() {
		cancel()
		t.Close()
		wg.Wait()
	}()
	for _, ln := range t.quicLn {
		wg.Go(func() {
			for {
				qc, err := ln.Accept(ctx)
				if err != nil {
					return
				}
				wg.Go(func() { t.handleQUIC(ctx, qc, handle) })
			}
		})
	}
	for _, ln := range t.tcpLn {
		wg.Go(func() {
			for {
				raw, err := ln.Accept()
				if err != nil {
					return
				}
				wg.Go(func() { t.handleTCP(ctx, raw, handle) })
			}
		})
	}
	<-ctx.Done()
	return nil
}

func (t *Transport) handleQUIC(ctx context.Context, qc *quic.Conn, handle func(*Conn)) {
	id, err := peerDeviceID(qc.ConnectionState().TLS)
	if err != nil {
		qc.CloseWithError(1, "bad handshake")
		return
	}
	c, err := newConn(ctx, quicSession{qc}, id, false, t.opts.Hello(), t.opts.HandshakeTimeout)
	if err != nil {
		t.opts.Logger.Debug("inbound QUIC hello failed", "device", id, "err", err)
		return
	}
	handle(c)
}

func (t *Transport) handleTCP(ctx context.Context, raw net.Conn, handle func(*Conn)) {
	c, err := t.acceptStream(ctx, raw, SchemeTCP)
	if err != nil {
		t.opts.Logger.Debug("inbound TCP connection failed", "remote", raw.RemoteAddr(), "err", err)
		return
	}
	handle(c)
}

// AcceptRelayed runs the inbound (TLS server) side of a peer connection over
// an already established relayed byte stream. Authorization and pinning are
// exactly as for direct connections; the relay sees only TLS ciphertext.
func (t *Transport) AcceptRelayed(ctx context.Context, raw net.Conn) (*Conn, error) {
	return t.acceptStream(ctx, raw, SchemeRelay)
}

// DialRelayed runs the outbound (TLS client) side over a relayed byte stream,
// pinned to expect.
func (t *Transport) DialRelayed(ctx context.Context, raw net.Conn, expect identity.DeviceID) (*Conn, error) {
	if expect.IsEmpty() {
		raw.Close()
		return nil, errors.New("transport: dial requires the expected device ID")
	}
	return t.dialStream(ctx, raw, expect, SchemeRelay)
}

func (t *Transport) acceptStream(ctx context.Context, raw net.Conn, kind string) (*Conn, error) {
	tc := tls.Server(raw, t.serverTLS())
	hctx, cancel := context.WithTimeout(ctx, t.opts.HandshakeTimeout)
	defer cancel()
	if err := tc.HandshakeContext(hctx); err != nil {
		raw.Close()
		return nil, err
	}
	id, err := peerDeviceID(tc.ConnectionState())
	if err != nil {
		tc.Close()
		return nil, err
	}
	ys, err := yamux.Server(tc, yamuxConfig())
	if err != nil {
		tc.Close()
		return nil, err
	}
	return newConn(ctx, yamuxSession{s: ys, conn: tc, k: kind}, id, false, t.opts.Hello(), t.opts.HandshakeTimeout)
}

// Dial connects to addr (a quic:// or tcp:// URL) and requires the peer to
// present the certificate of expect.
func (t *Transport) Dial(ctx context.Context, addr string, expect identity.DeviceID) (*Conn, error) {
	if expect.IsEmpty() {
		return nil, errors.New("transport: Dial requires the expected device ID")
	}
	a, err := ParseAddr(addr)
	if err != nil {
		return nil, err
	}
	if a.Port == 0 {
		return nil, fmt.Errorf("transport: %s: port 0 is not dialable", addr)
	}
	ctx, cancel := context.WithTimeout(ctx, t.opts.HandshakeTimeout)
	defer cancel()
	switch a.Scheme {
	case SchemeQUIC:
		return t.dialQUIC(ctx, a, expect)
	default:
		return t.dialTCP(ctx, a, expect)
	}
}

func (t *Transport) dialQUIC(ctx context.Context, a Addr, expect identity.DeviceID) (*Conn, error) {
	udpAddr, err := net.ResolveUDPAddr("udp", a.HostPort())
	if err != nil {
		return nil, err
	}
	tr, err := t.transportFor(udpAddr)
	if err != nil {
		return nil, err
	}
	qc, err := tr.Dial(ctx, udpAddr, t.clientTLS(expect), quicConfig)
	if err != nil {
		return nil, fmt.Errorf("transport: dial %s: %w", a, err)
	}
	if _, err := peerDeviceID(qc.ConnectionState().TLS); err != nil {
		qc.CloseWithError(1, "bad handshake")
		return nil, err
	}
	return newConn(ctx, quicSession{qc}, expect, true, t.opts.Hello(), t.opts.HandshakeTimeout)
}

// transportFor picks the listener socket matching the target's address family,
// so outbound packets leave from the port STUN and UPnP know about.
func (t *Transport) transportFor(target *net.UDPAddr) (*quic.Transport, error) {
	fam := "6"
	if target.IP.To4() != nil {
		fam = "4"
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.closing {
		return nil, net.ErrClosed
	}
	if tr := t.quicTr[fam]; tr != nil {
		return tr, nil
	}
	if tr := t.quicTr[""]; tr != nil {
		return tr, nil
	}
	if tr := t.dialTr[fam]; tr != nil {
		return tr, nil
	}
	udp, err := net.ListenPacket("udp"+fam, net.JoinHostPort("", strconv.Itoa(0)))
	if err != nil {
		return nil, err
	}
	tr := &quic.Transport{Conn: udp}
	t.udpConns = append(t.udpConns, udp)
	t.dialTr[fam] = tr
	return tr, nil
}

func (t *Transport) dialTCP(ctx context.Context, a Addr, expect identity.DeviceID) (*Conn, error) {
	var d net.Dialer
	raw, err := d.DialContext(ctx, "tcp", a.HostPort())
	if err != nil {
		return nil, fmt.Errorf("transport: dial %s: %w", a, err)
	}
	c, err := t.dialStream(ctx, raw, expect, SchemeTCP)
	if err != nil {
		return nil, fmt.Errorf("transport: dial %s: %w", a, err)
	}
	return c, nil
}

func (t *Transport) dialStream(ctx context.Context, raw net.Conn, expect identity.DeviceID, kind string) (*Conn, error) {
	tc := tls.Client(raw, t.clientTLS(expect))
	hctx, cancel := context.WithTimeout(ctx, t.opts.HandshakeTimeout)
	defer cancel()
	if err := tc.HandshakeContext(hctx); err != nil {
		raw.Close()
		return nil, err
	}
	if _, err := peerDeviceID(tc.ConnectionState()); err != nil {
		tc.Close()
		return nil, err
	}
	ys, err := yamux.Client(tc, yamuxConfig())
	if err != nil {
		tc.Close()
		return nil, err
	}
	return newConn(ctx, yamuxSession{s: ys, conn: tc, k: kind}, expect, true, t.opts.Hello(), t.opts.HandshakeTimeout)
}

// Close stops all listeners and sockets. Existing connections on QUIC sockets
// are closed with them.
func (t *Transport) Close() error {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.closing = true
	for _, ln := range t.quicLn {
		ln.Close()
	}
	for _, ln := range t.tcpLn {
		ln.Close()
	}
	for _, m := range []map[string]*quic.Transport{t.quicTr, t.dialTr} {
		for _, tr := range m {
			tr.Close()
		}
	}
	for _, c := range t.udpConns {
		c.Close()
	}
	return nil
}
