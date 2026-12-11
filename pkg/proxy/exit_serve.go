// Copyright (C) 2026 The lapis-p2p Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

//go:build proxy

package proxy

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/netip"
	"strconv"
	"sync"
	"syscall"
	"time"

	"github.com/omgitsyasir/lapis-p2p/pkg/transport"
)

// ExitOptions configures ServeExit for one request.
type ExitOptions struct {
	AllowLAN bool // the peer may reach loopback and private addresses
	// Resolve looks host names up; nil uses the system resolver.
	Resolve     func(ctx context.Context, host string) ([]netip.Addr, error)
	DialTimeout time.Duration // per address, default 10s
	Logger      *slog.Logger
	// OnRequest is told the request before it is served (logging, events).
	OnRequest func(req ExitRequest)
	// OnDenied is told about refused destinations.
	OnDenied func(req ExitRequest, reason string)
}

// ServeExit serves one exit stream: it reads the request, resolves the host
// here (so the client's DNS never sees it), refuses destinations that
// ExitAllowed rejects, connects and pipes until both sides are done.
func ServeExit(ctx context.Context, st transport.Stream, opts ExitOptions) error {
	defer st.Close()
	if opts.Logger == nil {
		opts.Logger = slog.New(slog.DiscardHandler)
	}
	if opts.DialTimeout <= 0 {
		opts.DialTimeout = 10 * time.Second
	}
	if opts.Resolve == nil {
		opts.Resolve = func(ctx context.Context, host string) ([]netip.Addr, error) {
			return net.DefaultResolver.LookupNetIP(ctx, "ip", host)
		}
	}
	st.SetDeadline(time.Now().Add(handshakeTimeout))
	var req ExitRequest
	if err := transport.ReadFrame(st, &req); err != nil {
		return err
	}
	if opts.OnRequest != nil {
		opts.OnRequest(req)
	}
	fail := func(code, msg string) error {
		transport.WriteFrame(st, ExitResponse{Error: msg, Code: code})
		if code == ExitCodeNotAllowed && opts.OnDenied != nil {
			opts.OnDenied(req, msg)
		}
		return errors.New(msg)
	}
	if req.V == ExitVersion && req.Proto == ExitUDP && req.Host == "" && req.Port == 0 {
		return serveExitUDP(ctx, st, req, opts)
	}
	if req.V != ExitVersion || req.Host == "" || req.Port == 0 || len(req.Host) > 255 || (req.Proto != "" && req.Proto != ExitTCP) {
		return fail(ExitCodeFailed, "bad request")
	}

	dctx, cancel := context.WithTimeout(ctx, dialTimeout)
	defer cancel()
	var ips []netip.Addr
	if ip, err := netip.ParseAddr(req.Host); err == nil {
		ips = []netip.Addr{ip}
	} else {
		var err error
		if ips, err = opts.Resolve(dctx, req.Host); err != nil || len(ips) == 0 {
			return fail(ExitCodeUnreachable, fmt.Sprintf("cannot resolve %s", req.Host))
		}
	}
	var allowed []netip.Addr
	for _, ip := range ips {
		if ExitAllowed(ip, opts.AllowLAN) {
			allowed = append(allowed, ip.Unmap())
		}
	}
	if len(allowed) == 0 {
		return fail(ExitCodeNotAllowed, fmt.Sprintf("%s resolves only to addresses this exit node does not serve", req.Host))
	}

	// Check the address actually connected to as well: nothing reaches a
	// blocked address even if the resolver and the dial disagree.
	d := net.Dialer{Timeout: opts.DialTimeout, Control: func(_, address string, _ syscall.RawConn) error {
		ap, err := netip.ParseAddrPort(address)
		if err != nil || !ExitAllowed(ap.Addr(), opts.AllowLAN) {
			return ErrExitNotAllowed
		}
		return nil
	}}
	var dst net.Conn
	var lastErr error
	for _, ip := range allowed {
		dst, lastErr = d.DialContext(dctx, "tcp", net.JoinHostPort(ip.String(), strconv.Itoa(int(req.Port))))
		if lastErr == nil {
			break
		}
	}
	if dst == nil {
		if errors.Is(lastErr, ErrExitNotAllowed) {
			return fail(ExitCodeNotAllowed, "destination not allowed")
		}
		return fail(ExitCodeRefused, fmt.Sprintf("cannot connect to %s:%d", req.Host, req.Port))
	}
	if err := transport.WriteFrame(st, ExitResponse{Address: dst.RemoteAddr().String()}); err != nil {
		dst.Close()
		return err
	}
	st.SetDeadline(time.Time{})
	opts.Logger.Debug("exit connection", "host", req.Host, "port", req.Port, "address", dst.RemoteAddr())
	stop := context.AfterFunc(ctx, func() { st.Close(); dst.Close() })
	defer stop()
	pipe(transport.NetConn(st, "exit"), dst)
	return nil
}

const (
	exitUDPIdle     = 2 * time.Minute
	exitUDPMaxPeers = 4096 // remote endpoints remembered per association
	exitDNSTTL      = time.Minute
)

// serveExitUDP serves a UDP association: datagrams from the client go out
// of one UDP socket to destinations ExitAllowed accepts (names resolved
// here); replies come back only from endpoints the client has sent to.
func serveExitUDP(ctx context.Context, st transport.Stream, req ExitRequest, opts ExitOptions) error {
	pc, err := net.ListenUDP("udp", nil)
	if err != nil {
		transport.WriteFrame(st, ExitResponse{Error: "cannot open a UDP socket", Code: ExitCodeFailed})
		return err
	}
	defer pc.Close()
	if err := transport.WriteFrame(st, ExitResponse{}); err != nil {
		return err
	}
	st.SetDeadline(time.Time{})
	opts.Logger.Debug("exit UDP association opened")

	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	stop := context.AfterFunc(ctx, func() { st.Close(); pc.Close() })
	defer stop()

	var mu sync.Mutex
	contacted := map[netip.AddrPort]bool{}
	last := time.Now()
	touch := func() {
		mu.Lock()
		last = time.Now()
		mu.Unlock()
	}
	type dnsEntry struct {
		addr    netip.Addr
		expires time.Time
	}
	dns := map[string]dnsEntry{}
	denied := map[string]bool{}
	deny := func(host string, port uint16, reason string) {
		key := net.JoinHostPort(host, strconv.Itoa(int(port)))
		if !denied[key] && len(denied) < 1024 {
			denied[key] = true
			if opts.OnDenied != nil {
				opts.OnDenied(ExitRequest{V: req.V, Host: host, Port: port, Proto: ExitUDP}, reason)
			}
		}
	}
	resolve := func(host string) (netip.Addr, string) {
		if ip, err := netip.ParseAddr(host); err == nil {
			if !ExitAllowed(ip, opts.AllowLAN) {
				return netip.Addr{}, "destination not allowed"
			}
			return ip.Unmap(), ""
		}
		if e, ok := dns[host]; ok && time.Now().Before(e.expires) {
			return e.addr, ""
		}
		rctx, rcancel := context.WithTimeout(ctx, 5*time.Second)
		ips, err := opts.Resolve(rctx, host)
		rcancel()
		if err != nil || len(ips) == 0 {
			return netip.Addr{}, ""
		}
		for _, ip := range ips {
			if ExitAllowed(ip, opts.AllowLAN) {
				if len(dns) >= 1024 {
					clear(dns)
				}
				dns[host] = dnsEntry{ip.Unmap(), time.Now().Add(exitDNSTTL)}
				return ip.Unmap(), ""
			}
		}
		return netip.Addr{}, host + " resolves only to addresses this exit node does not serve"
	}

	var wg sync.WaitGroup
	defer wg.Wait()
	defer cancel()
	// Replies: only from endpoints the client sent to.
	wg.Go(func() {
		defer cancel()
		buf := make([]byte, 65535)
		var out []byte
		for {
			n, from, err := pc.ReadFromUDPAddrPort(buf)
			if err != nil {
				return
			}
			from = netip.AddrPortFrom(from.Addr().Unmap(), from.Port())
			mu.Lock()
			ok := contacted[from]
			mu.Unlock()
			if !ok {
				continue
			}
			touch()
			if out, err = appendDatagram(out[:0], from.Addr().String(), from.Port(), buf[:n]); err != nil {
				continue
			}
			if _, err := st.Write(out); err != nil {
				return
			}
		}
	})
	// Idle timeout.
	wg.Go(func() {
		t := time.NewTicker(exitUDPIdle / 4)
		defer t.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-t.C:
				mu.Lock()
				idle := time.Since(last) > exitUDPIdle
				mu.Unlock()
				if idle {
					cancel()
					return
				}
			}
		}
	})
	buf := make([]byte, 65535)
	for {
		f, err := readDatagram(st, buf)
		if err != nil {
			return nil
		}
		host, port, payload, err := parseDatagram(f)
		if err != nil || port == 0 {
			continue
		}
		ip, reason := resolve(host)
		if !ip.IsValid() {
			if reason != "" {
				deny(host, port, reason)
			}
			continue
		}
		dst := netip.AddrPortFrom(ip, port)
		mu.Lock()
		if !contacted[dst] && len(contacted) >= exitUDPMaxPeers {
			clear(contacted)
		}
		contacted[dst] = true
		mu.Unlock()
		touch()
		pc.WriteToUDPAddrPort(payload, dst)
	}
}
