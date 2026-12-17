// Copyright (C) 2026 The lapis-p2p Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package control

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net"
	"sync"

	"github.com/omgitsyasir/lapis-p2p/internal/apptopic"
	"github.com/omgitsyasir/lapis-p2p/pkg/events"
)

const (
	// MaxMessageSize bounds a single request line.
	MaxMessageSize = 1 << 20
	// maxInflight bounds concurrently running requests per connection.
	maxInflight = 16
	// defaultSubscriptionBuffer is used when the subscriber does not ask for one.
	defaultSubscriptionBuffer = 256
)

// Server serves a Mux over stream connections.
type Server struct {
	mux    *Mux
	bus    *events.Bus
	logger *slog.Logger

	mu    sync.Mutex
	conns map[net.Conn]struct{}
}

// NewServer returns a server for mux. bus may be nil if events are not
// offered. The built-in methods v1.methods, v1.events.subscribe and
// v1.events.unsubscribe are registered on mux.
func NewServer(mux *Mux, bus *events.Bus, logger *slog.Logger) *Server {
	if logger == nil {
		logger = slog.New(slog.DiscardHandler)
	}
	s := &Server{mux: mux, bus: bus, logger: logger, conns: map[net.Conn]struct{}{}}
	mux.Register(
		Typed("v1.methods", "List available methods.", func(context.Context, struct{}) ([]MethodInfo, error) {
			var out []MethodInfo
			for _, m := range mux.Methods() {
				out = append(out, MethodInfo{Name: m.Name, Description: m.Description})
			}
			return out, nil
		}),
		Typed("v1.events.subscribe", "Start receiving "+EventNotification+" notifications on this connection.", s.subscribe),
		Typed("v1.events.unsubscribe", "Stop receiving event notifications on this connection.", s.unsubscribe),
	)
	return s
}

// MethodInfo is a v1.methods result entry.
type MethodInfo struct {
	Name        string `json:"name"`
	Description string `json:"description"`
}

// SubscribeParams are the params of v1.events.subscribe.
type SubscribeParams struct {
	Types  []string `json:"types,omitempty" desc:"Exact event types or prefixes like \"peer.*\"; empty means all."`
	Buffer int      `json:"buffer,omitempty" desc:"Events buffered before the subscriber is considered slow (default 256)."`
	Topics []string `json:"topics,omitempty" desc:"App message topics (exact or \"prefix.*\") filtering app.* events; other event types are unaffected. With topics and no types, types defaults to app.*."`
}

// SubscribeResult is the result of v1.events.subscribe.
type SubscribeResult struct {
	Subscribed bool `json:"subscribed"`
}

// Serve accepts connections until ctx is done or ln fails. On return the
// listener and every connection it accepted are closed.
func (s *Server) Serve(ctx context.Context, ln net.Listener) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	go func() {
		<-ctx.Done()
		ln.Close()
		s.closeAll()
	}()

	var wg sync.WaitGroup
	defer wg.Wait()
	for {
		conn, err := ln.Accept()
		if err != nil {
			if ctx.Err() != nil || errors.Is(err, net.ErrClosed) {
				return nil
			}
			return err
		}
		if err := authorizeConn(conn); err != nil {
			s.logger.Warn("rejected control connection", "err", err)
			conn.Close()
			continue
		}
		wg.Go(func() { s.ServeConn(ctx, conn) })
	}
}

func (s *Server) closeAll() {
	s.mu.Lock()
	defer s.mu.Unlock()
	for c := range s.conns {
		c.Close()
	}
}

// connState is per-connection state reachable from handlers via the context.
type connState struct {
	conn net.Conn
	enc  *events.NDJSONEncoder
	mu   sync.Mutex
	sub  *events.Subscription
}

type connStateKey struct{}

// ServeConn serves one connection until it closes or ctx is done.
func (s *Server) ServeConn(ctx context.Context, conn net.Conn) {
	s.mu.Lock()
	s.conns[conn] = struct{}{}
	s.mu.Unlock()

	st := &connState{conn: conn, enc: events.NewNDJSONEncoder(conn)}
	ctx, cancel := context.WithCancel(context.WithValue(ctx, connStateKey{}, st))
	var wg sync.WaitGroup
	defer func() {
		cancel()
		conn.Close()
		st.mu.Lock()
		if st.sub != nil {
			st.sub.Close()
		}
		st.mu.Unlock()
		wg.Wait()
		s.mu.Lock()
		delete(s.conns, conn)
		s.mu.Unlock()
	}()

	sem := make(chan struct{}, maxInflight)
	sc := bufio.NewScanner(conn)
	sc.Buffer(make([]byte, 0, 4096), MaxMessageSize)
	for sc.Scan() {
		line := bytes.TrimSpace(sc.Bytes())
		if len(line) == 0 {
			continue
		}
		req, rerr := parseRequest(line)
		if rerr != nil {
			st.enc.Encode(Response{JSONRPC: JSONRPCVersion, ID: json.RawMessage("null"), Error: rerr})
			continue
		}
		select {
		case sem <- struct{}{}:
		case <-ctx.Done():
			return
		}
		wg.Go(func() {
			defer func() { <-sem }()
			if resp := s.Handle(ctx, req); resp != nil {
				if err := st.enc.Encode(resp); err != nil {
					conn.Close()
				}
			}
		})
	}
	if err := sc.Err(); err != nil && !errors.Is(err, net.ErrClosed) {
		s.logger.Debug("control connection read error", "err", err)
		if errors.Is(err, bufio.ErrTooLong) {
			st.enc.Encode(Response{JSONRPC: JSONRPCVersion, ID: json.RawMessage("null"), Error: Errorf(CodeInvalidRequest, "message exceeds %d bytes", MaxMessageSize)})
		}
	}
}

func parseRequest(line []byte) (*Request, *Error) {
	if line[0] == '[' {
		return nil, Errorf(CodeInvalidRequest, "batch requests are not supported")
	}
	var req Request
	if err := json.Unmarshal(line, &req); err != nil {
		return nil, Errorf(CodeParseError, "parse error: %v", err)
	}
	if req.JSONRPC != JSONRPCVersion || req.Method == "" {
		return nil, Errorf(CodeInvalidRequest, `invalid request: need "jsonrpc":"2.0" and a method`)
	}
	return &req, nil
}

// Handle runs one request. It returns nil for notifications (requests without an ID).
func (s *Server) Handle(ctx context.Context, req *Request) *Response {
	var result any
	var err error
	if meth, ok := s.mux.Lookup(req.Method); ok {
		result, err = meth.Handler(ctx, req.Params)
	} else {
		// reasonless: protocol-level
		err = Errorf(CodeMethodNotFound, "method not found: %s", req.Method)
	}
	if len(req.ID) == 0 {
		return nil
	}
	resp := &Response{JSONRPC: JSONRPCVersion, ID: req.ID}
	if err != nil {
		resp.Error = ToError(err)
		return resp
	}
	b, merr := json.Marshal(result)
	if merr != nil {
		resp.Error = Errorf(CodeInternalError, "encode result: %v", merr)
		return resp
	}
	resp.Result = b
	return resp
}

func (s *Server) subscribe(ctx context.Context, p SubscribeParams) (SubscribeResult, error) {
	st, ok := ctx.Value(connStateKey{}).(*connState)
	if !ok {
		return SubscribeResult{}, ReasonError(ReasonUnsupportedTransport, "subscriptions need a persistent connection; use GET /v1/events over HTTP")
	}
	if s.bus == nil {
		return SubscribeResult{}, ReasonError(ReasonUnsupportedTransport, "events are not available")
	}
	st.mu.Lock()
	defer st.mu.Unlock()
	if st.sub != nil {
		return SubscribeResult{}, ReasonError(ReasonAlreadySubscribed, "already subscribed on this connection")
	}
	buf := p.Buffer
	if buf <= 0 {
		buf = defaultSubscriptionBuffer
	}
	if err := ValidateTopics(p.Topics); err != nil {
		return SubscribeResult{}, err
	}
	sub := s.bus.SubscribeWith(events.SubscribeOptions{Buffer: buf, Types: p.Types, Topics: p.Topics})
	st.sub = sub
	go func() {
		for ev := range sub.C() {
			if err := st.enc.Encode(Notification{JSONRPC: JSONRPCVersion, Method: EventNotification, Params: ev}); err != nil {
				st.conn.Close() // a dead write side: tear down and remove the subscription at once
				return
			}
		}
	}()
	return SubscribeResult{Subscribed: true}, nil
}

func (s *Server) unsubscribe(ctx context.Context, _ struct{}) (SubscribeResult, error) {
	st, ok := ctx.Value(connStateKey{}).(*connState)
	if !ok {
		return SubscribeResult{}, ReasonError(ReasonUnsupportedTransport, "no subscription on this transport")
	}
	st.mu.Lock()
	defer st.mu.Unlock()
	if st.sub != nil {
		st.sub.Close()
		st.sub = nil
	}
	return SubscribeResult{Subscribed: false}, nil
}

// maxTopicFilters bounds the topics of one subscription.
const maxTopicFilters = 64

// ValidateTopics checks subscription topic filters (also used by embedders).
func ValidateTopics(topics []string) error {
	if len(topics) > maxTopicFilters {
		return ReasonError(ReasonInvalid, "at most %d topic filters", maxTopicFilters)
	}
	for _, t := range topics {
		if !apptopic.ValidFilter(t) {
			return ReasonError(ReasonInvalid, "invalid topic filter %q (want a topic or \"prefix.*\")", t)
		}
	}
	return nil
}
