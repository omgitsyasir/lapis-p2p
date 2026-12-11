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
	if req.V != ExitVersion || req.Host == "" || req.Port == 0 || len(req.Host) > 255 {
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
