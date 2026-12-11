// Copyright (C) 2026 The lapis-p2p Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

//go:build !proxy

package proxy

import "context"

// Server is unavailable without the proxy build tag. The method set matches
// the real implementation.
type Server struct{}

// New returns ErrNotCompiled.
func New(Options) (*Server, error) { return nil, ErrNotCompiled }

func (*Server) Addr() string              { return "" }
func (*Server) Run(context.Context) error { return ErrNotCompiled }
