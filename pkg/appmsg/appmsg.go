// Copyright (C) 2026 The lapis-p2p Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

// Package appmsg carries small JSON messages between paired peers: a sender
// names a topic, the receiver decides which topics it accepts (and from whom),
// and the message is delivered to local event subscribers. It is the generic
// "app message" channel for embedding applications; the data is opaque and
// never interpreted here.
package appmsg

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"time"

	"github.com/omgitsyasir/lapis-p2p/pkg/events"
	"github.com/omgitsyasir/lapis-p2p/pkg/identity"
	"github.com/omgitsyasir/lapis-p2p/pkg/peers"
	"github.com/omgitsyasir/lapis-p2p/pkg/transport"
)

// Feature is the wire feature a peer announces when it handles app messages.
const Feature = "app.messages"

// Defaults.
const (
	DefaultAckTimeout = 10 * time.Second
	// MaxDataBytes bounds the compact JSON encoding of a message's data.
	MaxDataBytes = 64 << 10
	// SeenIDs and SeenAge bound the per-peer duplicate-ID memory.
	SeenIDs = 1024
	SeenAge = 10 * time.Minute
)

// Errors. Callers map them to RPC reasons.
var (
	ErrNoAck             = errors.New("the peer did not acknowledge the app message in time")
	ErrNoReceiver        = errors.New("the peer allows the topic but nothing is listening on it right now")
	ErrTopicNotAvailable = errors.New("the peer does not accept this topic from this device")
	ErrRateLimited       = errors.New("the peer's app message rate limit was exceeded")
	ErrInvalid           = errors.New("invalid app message")
	ErrNotRunning        = errors.New("app messages are not running")
)

// Peers is the part of the peer manager appmsg needs.
type Peers interface {
	Conn(id identity.DeviceID) *transport.Conn
	WaitConn(ctx context.Context, id identity.DeviceID) (*transport.Conn, error)
	HandleControl(typ string, h peers.ControlHandler)
}

// Options configures a Manager.
type Options struct {
	Peers  Peers
	Bus    *events.Bus
	Logger *slog.Logger

	// Allowed reports whether the (trusted) peer may send on the topic. It
	// must answer the same for unknown and forbidden topics.
	Allowed func(id identity.DeviceID, topic string) bool
	// RateLimit returns the messages per second accepted from one peer.
	RateLimit func() int

	// AckTimeout is how long Send waits for the receiver's answer
	// (default DefaultAckTimeout).
	AckTimeout time.Duration
	// Mute makes the receiver answer nothing (tests only).
	Mute bool
	// Now is the clock (tests only).
	Now func() time.Time
}

// Manager sends and receives app messages for one node.
type Manager struct {
	opts   Options
	ctx    context.Context
	cancel context.CancelFunc

	mu      sync.Mutex
	pending map[string]*pendingAck

	rxMu  sync.Mutex // check + publish + record of a received message is atomic
	seen  map[identity.DeviceID]*seenSet
	limit *limiter

	liveFn func(identity.DeviceID) link // tests replace it; default m.opts.Peers.Conn
}

// New returns a Manager and registers its control message handlers.
func New(opts Options) *Manager {
	if opts.Logger == nil {
		opts.Logger = slog.New(slog.DiscardHandler)
	}
	if opts.AckTimeout <= 0 {
		opts.AckTimeout = DefaultAckTimeout
	}
	if opts.Now == nil {
		opts.Now = time.Now
	}
	if opts.RateLimit == nil {
		opts.RateLimit = func() int { return 50 }
	}
	m := &Manager{
		opts:    opts,
		pending: map[string]*pendingAck{},
		seen:    map[identity.DeviceID]*seenSet{},
		limit:   newLimiter(opts.Now),
	}
	m.ctx, m.cancel = context.WithCancel(context.Background())
	opts.Peers.HandleControl(msgMessage, m.handleMessage)
	opts.Peers.HandleControl(msgAck, m.handleAck)
	opts.Peers.HandleControl(msgNack, m.handleNack)
	return m
}

// Run blocks until ctx is done, then releases waiting senders.
func (m *Manager) Run(ctx context.Context) error {
	<-ctx.Done()
	m.cancel()
	return nil
}

// PendingAcks returns the number of sends waiting for an answer (tests).
func (m *Manager) PendingAcks() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return len(m.pending)
}
