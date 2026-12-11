// Copyright (C) 2026 The lapis-p2p Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

//go:build !proxy

package proxy

import (
	"context"
	"log/slog"
	"net/netip"
	"time"

	"github.com/omgitsyasir/lapis-p2p/pkg/transport"
)

// Server is unavailable without the proxy build tag. The method set matches
// the real implementation.
type Server struct{}

// New returns ErrNotCompiled.
func New(Options) (*Server, error) { return nil, ErrNotCompiled }

func (*Server) Addr() string              { return "" }
func (*Server) Run(context.Context) error { return ErrNotCompiled }
func (*Server) CloseIdleConnections()     {}

// ExitOptions configures ServeExit (unused without the proxy build tag).
type ExitOptions struct {
	AllowLAN    bool
	Resolve     func(ctx context.Context, host string) ([]netip.Addr, error)
	DialTimeout time.Duration
	Logger      *slog.Logger
	OnRequest   func(req ExitRequest)
	OnDenied    func(req ExitRequest, reason string)
}

// ServeExit refuses the request: the exit node needs the proxy build tag.
func ServeExit(_ context.Context, st transport.Stream, _ ExitOptions) error {
	RefuseExit(st, "exit node not compiled into this build", ExitCodeFailed)
	return ErrNotCompiled
}

const dialTimeout = 30 * time.Second
