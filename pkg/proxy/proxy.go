// Copyright (C) 2026 The lapis-p2p Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

//go:build proxy

package proxy

import (
	"bufio"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/netip"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/omgitsyasir/lapis-p2p/pkg/identity"
	"github.com/omgitsyasir/lapis-p2p/pkg/services"
)

const (
	dialTimeout      = 30 * time.Second // includes on-demand peer dialing
	handshakeTimeout = 15 * time.Second
)

// Server serves SOCKS5 and HTTP proxy requests on one loopback port; the
// first byte tells them apart (SOCKS5 starts with 0x05).
type Server struct {
	opts Options
	ln   net.Listener
	http *http.Server
	hl   *chanListener
	tr   *http.Transport
}

// New binds the listener. The address must be a loopback address.
func New(opts Options) (*Server, error) {
	host, _, err := net.SplitHostPort(opts.Address)
	if err != nil {
		return nil, err
	}
	if ip, err := netip.ParseAddr(host); host != "localhost" && (err != nil || !ip.IsLoopback()) {
		return nil, fmt.Errorf("proxy: refusing to listen on non-loopback address %q", opts.Address)
	}
	if opts.Logger == nil {
		opts.Logger = slog.New(slog.DiscardHandler)
	}
	ln, err := net.Listen("tcp", opts.Address)
	if err != nil {
		return nil, err
	}
	s := &Server{opts: opts, ln: ln, hl: newChanListener(ln.Addr())}
	s.tr = &http.Transport{
		Proxy:               nil, // never chain to another proxy
		DialContext:         s.dialAddr,
		MaxIdleConnsPerHost: 4,
		IdleConnTimeout:     90 * time.Second,
	}
	s.http = &http.Server{Handler: http.HandlerFunc(s.serveHTTP), ReadHeaderTimeout: handshakeTimeout, ErrorLog: slog.NewLogLogger(opts.Logger.Handler(), slog.LevelDebug)}
	return s, nil
}

// Addr returns the bound address.
func (s *Server) Addr() string { return s.ln.Addr().String() }

// CloseIdleConnections drops pooled keep-alive connections of absolute-form
// HTTP requests, so a route change (another exit node, or none) applies to
// the next request.
func (s *Server) CloseIdleConnections() { s.tr.CloseIdleConnections() }

// Run serves until ctx is done.
func (s *Server) Run(ctx context.Context) error {
	var wg sync.WaitGroup
	defer func() {
		s.ln.Close()
		s.hl.Close()
		s.http.Close()
		s.tr.CloseIdleConnections()
		wg.Wait()
	}()
	stop := context.AfterFunc(ctx, func() { s.ln.Close() })
	defer stop()
	wg.Go(func() { s.http.Serve(s.hl) })
	for {
		c, err := s.ln.Accept()
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			return err
		}
		wg.Go(func() { s.handle(ctx, c) })
	}
}

type peekedConn struct {
	net.Conn
	r *bufio.Reader
}

func (p peekedConn) Read(b []byte) (int, error) { return p.r.Read(b) }

func (s *Server) handle(ctx context.Context, c net.Conn) {
	c.SetReadDeadline(time.Now().Add(handshakeTimeout))
	br := bufio.NewReader(c)
	first, err := br.Peek(1)
	if err != nil {
		c.Close()
		return
	}
	pc := peekedConn{c, br}
	if first[0] == 0x05 {
		s.socks(ctx, pc)
		return
	}
	c.SetReadDeadline(time.Time{})
	if !s.hl.deliver(pc) {
		c.Close()
	}
}

// ---- routing ----

// route resolves host:port to a connection inside the mesh.
func (s *Server) route(ctx context.Context, host string, port uint16) (net.Conn, error) {
	b := s.opts.Backend
	host = strings.TrimSuffix(strings.ToLower(host), ".")
	if name, ok := strings.CutSuffix(host, ".lapis"); ok {
		labels := strings.Split(name, ".")
		switch len(labels) {
		case 1: // <peer>.lapis
			id, ok := b.ResolvePeer(labels[0])
			if !ok {
				return nil, fmt.Errorf("%w: %s", ErrUnknownPeer, labels[0])
			}
			if svc, idx, ok := s.serviceFor(id, port); ok {
				return b.OpenService(ctx, id, svc, idx)
			}
			if a := b.MeshAddr(id); a.IsValid() {
				if c, err := b.DialMesh(ctx, id, netip.AddrPortFrom(a, port)); err == nil || !errors.Is(err, ErrMeshDown) {
					return c, err
				}
			}
			return nil, ErrNoRoute
		case 2: // <service>.<peer>.lapis
			id, ok := b.ResolvePeer(labels[1])
			if !ok {
				return nil, fmt.Errorf("%w: %s", ErrUnknownPeer, labels[1])
			}
			idx := 0
			if entries, ok := b.Services(id); ok {
				for _, e := range entries {
					if e.Name == labels[0] && int(port) >= int(e.Port) && int(port) < int(e.Port)+e.Count {
						idx = int(port) - int(e.Port)
					}
				}
			}
			return b.OpenService(ctx, id, labels[0], idx)
		default:
			return nil, ErrNotMesh
		}
	}
	a, err := netip.ParseAddr(strings.Trim(host, "[]"))
	if err != nil || !b.IsMeshAddr(a.Unmap()) {
		// Outside the mesh: the exit node, if one is selected. The name is
		// passed on unresolved so DNS happens there.
		c, err := b.DialExit(ctx, strings.Trim(host, "[]"), port)
		if errors.Is(err, ErrNoExit) {
			return nil, fmt.Errorf("%w (%w)", ErrNotMesh, err)
		}
		return c, err
	}
	a = a.Unmap()
	id, ok := b.PeerForAddr(a)
	if !ok {
		return nil, fmt.Errorf("%w: no peer has %s", ErrUnknownPeer, a)
	}
	// An explicit mesh address means the mesh; fall back to a service on
	// that port when the mesh is not running.
	c, err := b.DialMesh(ctx, id, netip.AddrPortFrom(a, port))
	if err == nil || !errors.Is(err, ErrMeshDown) {
		return c, err
	}
	if svc, idx, ok := s.serviceFor(id, port); ok {
		return b.OpenService(ctx, id, svc, idx)
	}
	return nil, ErrNoRoute
}

func (s *Server) serviceFor(id identity.DeviceID, port uint16) (string, int, bool) {
	entries, _ := s.opts.Backend.Services(id)
	for _, e := range entries {
		if int(port) >= int(e.Port) && int(port) < int(e.Port)+e.Count {
			for _, p := range e.Protocols {
				if p == "tcp" {
					return e.Name, int(port) - int(e.Port), true
				}
			}
		}
	}
	return "", 0, false
}

func (s *Server) dialAddr(ctx context.Context, _, addr string) (net.Conn, error) {
	host, ps, err := net.SplitHostPort(addr)
	if err != nil {
		return nil, err
	}
	port, err := strconv.ParseUint(ps, 10, 16)
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(ctx, dialTimeout)
	defer cancel()
	return s.route(ctx, host, uint16(port))
}

func pipe(a, b net.Conn) {
	var wg sync.WaitGroup
	cp := func(dst, src net.Conn) {
		io.Copy(dst, src)
		if hc, ok := dst.(interface{ CloseWrite() error }); ok && hc.CloseWrite() == nil {
			return
		}
		dst.Close()
	}
	wg.Go(func() { cp(a, b) })
	wg.Go(func() { cp(b, a) })
	wg.Wait()
	a.Close()
	b.Close()
}

// ---- SOCKS5 ----

const (
	socksOK          = 0x00
	socksFailure     = 0x01
	socksNotAllowed  = 0x02
	socksHostUnreach = 0x04
	socksRefused     = 0x05
	socksCmdUnsupp   = 0x07
	socksAddrUnsupp  = 0x08
)

func (s *Server) socks(ctx context.Context, c net.Conn) {
	defer c.Close()
	var hdr [2]byte
	if _, err := io.ReadFull(c, hdr[:]); err != nil || hdr[0] != 5 {
		return
	}
	methods := make([]byte, hdr[1])
	if _, err := io.ReadFull(c, methods); err != nil {
		return
	}
	noAuth := false
	for _, m := range methods {
		noAuth = noAuth || m == 0x00
	}
	if !noAuth {
		c.Write([]byte{5, 0xFF})
		return
	}
	if _, err := c.Write([]byte{5, 0x00}); err != nil {
		return
	}
	var req [4]byte
	if _, err := io.ReadFull(c, req[:]); err != nil || req[0] != 5 {
		return
	}
	var host string
	switch req[3] {
	case 1:
		var a [4]byte
		if _, err := io.ReadFull(c, a[:]); err != nil {
			return
		}
		host = netip.AddrFrom4(a).String()
	case 4:
		var a [16]byte
		if _, err := io.ReadFull(c, a[:]); err != nil {
			return
		}
		host = netip.AddrFrom16(a).String()
	case 3:
		var n [1]byte
		if _, err := io.ReadFull(c, n[:]); err != nil {
			return
		}
		name := make([]byte, n[0])
		if _, err := io.ReadFull(c, name); err != nil {
			return
		}
		host = string(name)
	default:
		socksReply(c, socksAddrUnsupp)
		return
	}
	var pb [2]byte
	if _, err := io.ReadFull(c, pb[:]); err != nil {
		return
	}
	if req[1] == 3 { // UDP ASSOCIATE: through the exit node only
		s.associate(ctx, c, host, binary.BigEndian.Uint16(pb[:]))
		return
	}
	if req[1] != 1 { // otherwise only CONNECT
		socksReply(c, socksCmdUnsupp)
		return
	}
	c.SetReadDeadline(time.Time{})
	dctx, cancel := context.WithTimeout(ctx, dialTimeout)
	dst, err := s.route(dctx, host, binary.BigEndian.Uint16(pb[:]))
	cancel()
	if err != nil {
		s.opts.Logger.Debug("socks5 request refused", "host", host, "err", err)
		socksReply(c, socksCode(err))
		return
	}
	if socksReply(c, socksOK) != nil {
		dst.Close()
		return
	}
	pipe(c, dst)
}

func socksCode(err error) byte {
	switch {
	case errors.Is(err, ErrNotMesh), errors.Is(err, ErrExitNotAllowed), errors.Is(err, ErrNoExit):
		return socksNotAllowed
	case errors.Is(err, ErrExitUDPUnsupported):
		return socksCmdUnsupp
	case errors.Is(err, ErrExitUnreachable):
		return socksHostUnreach
	case errors.Is(err, ErrExitRefused):
		return socksRefused
	case errors.Is(err, ErrUnknownPeer), errors.Is(err, ErrNoRoute):
		return socksHostUnreach
	case errors.Is(err, services.ErrUnavailable):
		return socksRefused
	default:
		return socksFailure
	}
}

func socksReply(c net.Conn, code byte) error {
	_, err := c.Write([]byte{5, code, 0, 1, 0, 0, 0, 0, 0, 0})
	return err
}

// socksReplyAddr answers with a bound address (UDP ASSOCIATE).
func socksReplyAddr(c net.Conn, code byte, a netip.AddrPort) error {
	b := []byte{5, code, 0}
	if ip := a.Addr().Unmap(); ip.Is4() {
		v := ip.As4()
		b = append(append(b, 1), v[:]...)
	} else {
		v := ip.As16()
		b = append(append(b, 4), v[:]...)
	}
	_, err := c.Write(binary.BigEndian.AppendUint16(b, a.Port()))
	return err
}

// associate serves SOCKS5 UDP ASSOCIATE (RFC 1928 §7) through the selected
// exit node: datagrams to destinations outside the mesh go to the exit
// node, which resolves names and applies its own rules. Mesh and .lapis
// destinations are not carried (use a datagram-mode forward). The relay
// socket listens on the loopback address the client connected to and
// accepts datagrams only from the client's address (and port, once the
// first datagram or the request named it). The association ends with the
// TCP connection.
func (s *Server) associate(ctx context.Context, c net.Conn, host string, port uint16) {
	ub, ok := s.opts.Backend.(UDPExitBackend)
	if !ok {
		socksReply(c, socksCmdUnsupp)
		return
	}
	local, err1 := netip.ParseAddrPort(c.LocalAddr().String())
	remote, err2 := netip.ParseAddrPort(c.RemoteAddr().String())
	if err1 != nil || err2 != nil {
		socksReply(c, socksFailure)
		return
	}
	dctx, cancel := context.WithTimeout(ctx, dialTimeout)
	eu, err := ub.OpenExitUDP(dctx)
	cancel()
	if err != nil {
		s.opts.Logger.Debug("socks5 UDP associate refused", "err", err)
		socksReply(c, socksCode(err))
		return
	}
	defer eu.Close()
	pc, err := net.ListenUDP("udp", net.UDPAddrFromAddrPort(netip.AddrPortFrom(local.Addr(), 0)))
	if err != nil {
		socksReply(c, socksFailure)
		return
	}
	defer pc.Close()
	bound, _ := netip.ParseAddrPort(pc.LocalAddr().String())
	if socksReplyAddr(c, socksOK, bound) != nil {
		return
	}
	c.SetReadDeadline(time.Time{})

	// The client: its control connection's address; the port from the
	// request if it gave one, else from its first datagram.
	var mu sync.Mutex
	client := netip.AddrPort{}
	if ip, err := netip.ParseAddr(host); err == nil && !ip.IsUnspecified() && port != 0 {
		client = netip.AddrPortFrom(ip.Unmap(), port)
	}
	clientIP := remote.Addr().Unmap()

	ctx, cancelAll := context.WithCancel(ctx)
	defer cancelAll()
	stop := context.AfterFunc(ctx, func() { c.Close(); pc.Close(); eu.Close() })
	defer stop()
	var wg sync.WaitGroup
	defer wg.Wait()
	defer cancelAll()
	// Client → exit.
	wg.Go(func() {
		defer cancelAll()
		buf := make([]byte, 65535)
		for {
			n, from, err := pc.ReadFromUDPAddrPort(buf)
			if err != nil {
				return
			}
			from = netip.AddrPortFrom(from.Addr().Unmap(), from.Port())
			mu.Lock()
			if from.Addr() != clientIP || (client.IsValid() && from != client) {
				mu.Unlock()
				continue
			}
			client = from
			mu.Unlock()
			// RSV(2) FRAG(1) then a SOCKS address; fragments are dropped.
			if n < 4 || buf[2] != 0 {
				continue
			}
			dh, dp, payload, err := parseDatagram(buf[3:n])
			if err != nil || dp == 0 || s.inMesh(dh) {
				continue
			}
			if eu.WriteTo(payload, dh, dp) != nil {
				return
			}
		}
	})
	// Exit → client.
	wg.Go(func() {
		defer cancelAll()
		var out []byte
		for {
			payload, from, err := eu.ReadFrom()
			if err != nil {
				return
			}
			mu.Lock()
			to := client
			mu.Unlock()
			if !to.IsValid() {
				continue
			}
			b, err := appendDatagram(append(out[:0], 0, 0, 0), from.Addr().String(), from.Port(), payload)
			if err != nil {
				continue
			}
			out = b
			// appendDatagram put a length where SOCKS5 has nothing: drop it.
			pkt := append(out[:3:3], out[5:]...)
			pc.WriteToUDPAddrPort(pkt, to)
		}
	})
	io.Copy(io.Discard, c) // until the client closes the TCP connection
}

// inMesh reports destinations the exit node must not see: .lapis names
// and mesh addresses.
func (s *Server) inMesh(host string) bool {
	h := strings.TrimSuffix(strings.ToLower(host), ".")
	if h == "lapis" || strings.HasSuffix(h, ".lapis") {
		return true
	}
	a, err := netip.ParseAddr(h)
	return err == nil && s.opts.Backend.IsMeshAddr(a.Unmap())
}

// ---- HTTP ----

func (s *Server) serveHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Method == http.MethodConnect {
		s.connect(w, r)
		return
	}
	if r.URL.Host == "" || r.URL.Scheme != "http" {
		http.Error(w, "lapis-p2p proxy: send absolute-form http:// requests or CONNECT", http.StatusBadRequest)
		return
	}
	out := r.Clone(r.Context())
	out.RequestURI = ""
	for _, h := range []string{"Proxy-Connection", "Proxy-Authorization", "Connection", "Keep-Alive", "Te", "Trailer", "Transfer-Encoding", "Upgrade"} {
		out.Header.Del(h)
	}
	resp, err := s.tr.RoundTrip(out)
	if err != nil {
		http.Error(w, err.Error(), httpCode(err))
		return
	}
	defer resp.Body.Close()
	for k, vs := range resp.Header {
		for _, v := range vs {
			w.Header().Add(k, v)
		}
	}
	w.WriteHeader(resp.StatusCode)
	io.Copy(w, resp.Body)
}

func (s *Server) connect(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), dialTimeout)
	dst, err := s.dialAddr(ctx, "tcp", r.Host)
	cancel()
	if err != nil {
		s.opts.Logger.Debug("CONNECT refused", "host", r.Host, "err", err)
		http.Error(w, err.Error(), httpCode(err))
		return
	}
	hj, ok := w.(http.Hijacker)
	if !ok {
		dst.Close()
		http.Error(w, "hijacking not supported", http.StatusInternalServerError)
		return
	}
	c, rw, err := hj.Hijack()
	if err != nil {
		dst.Close()
		return
	}
	if _, err := rw.WriteString("HTTP/1.1 200 Connection Established\r\n\r\n"); err != nil || rw.Flush() != nil {
		c.Close()
		dst.Close()
		return
	}
	if n := rw.Reader.Buffered(); n > 0 { // client sent data ahead of our reply
		b, _ := rw.Reader.Peek(n)
		dst.Write(b)
	}
	pipe(c, dst)
}

func httpCode(err error) int {
	switch {
	case errors.Is(err, ErrNotMesh), errors.Is(err, ErrExitNotAllowed):
		return http.StatusForbidden
	case errors.Is(err, ErrUnknownPeer), errors.Is(err, ErrNoRoute), errors.Is(err, services.ErrUnavailable):
		return http.StatusBadGateway
	case errors.Is(err, context.DeadlineExceeded):
		return http.StatusGatewayTimeout
	default:
		return http.StatusBadGateway
	}
}

// chanListener feeds connections already accepted (and sniffed) to the
// HTTP server.
type chanListener struct {
	addr net.Addr
	ch   chan net.Conn
	once sync.Once
	done chan struct{}
}

func newChanListener(a net.Addr) *chanListener {
	return &chanListener{addr: a, ch: make(chan net.Conn), done: make(chan struct{})}
}

func (l *chanListener) deliver(c net.Conn) bool {
	select {
	case l.ch <- c:
		return true
	case <-l.done:
		return false
	}
}

func (l *chanListener) Accept() (net.Conn, error) {
	select {
	case c := <-l.ch:
		return c, nil
	case <-l.done:
		return nil, net.ErrClosed
	}
}

func (l *chanListener) Close() error {
	l.once.Do(func() { close(l.done) })
	return nil
}

func (l *chanListener) Addr() net.Addr { return l.addr }
