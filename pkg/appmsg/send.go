// Copyright (C) 2026 The lapis-p2p Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package appmsg

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/omgitsyasir/lapis-p2p/pkg/identity"
	"github.com/omgitsyasir/lapis-p2p/pkg/peers"
	"github.com/omgitsyasir/lapis-p2p/pkg/transport"
)

// SendRequest is one message to send.
type SendRequest struct {
	Topic string
	Data  json.RawMessage // any JSON value; compacted and size-checked by Send
	// ConnectTimeout is how long to wait for a connection when the peer is not
	// connected: it wakes the dialer (on-demand dial). Zero fails at once and
	// leaves the dialer alone.
	ConnectTimeout time.Duration
	// Queue keeps the message on disk and sends it later when it cannot be
	// delivered now.
	Queue bool
	// TTL bounds how long a queued message is kept (0 = DefaultTTL, at most
	// MaxTTL). Ignored without Queue.
	TTL time.Duration
}

// Delivery states of a SendResult.
const (
	StateDelivered = "delivered"
	StateQueued    = "queued"
)

// SendResult describes an accepted message.
type SendResult struct {
	ID    string
	State string
}

// reply is the peer's answer to one message.
type reply struct {
	ack    bool
	reason string
}

type pendingAck struct {
	peer identity.DeviceID
	ch   chan reply
}

// Send delivers one message to a peer and waits for its answer: state
// StateDelivered means the receiver handed the message to a live
// subscription. With req.Queue, a message that cannot be delivered now is
// stored and the state is StateQueued; only a refused topic and a connected
// peer without the feature are still errors.
func (m *Manager) Send(ctx context.Context, peer identity.DeviceID, req SendRequest) (SendResult, error) {
	data, err := Validate(req.Topic, req.Data)
	if err != nil {
		return SendResult{}, err
	}
	ttl := req.TTL
	if req.Queue {
		switch {
		case m.opts.StateDir == "":
			return SendResult{}, fmt.Errorf("%w: no queue directory is configured", ErrInvalid)
		case ttl == 0:
			ttl = DefaultTTL
		case ttl < 0 || ttl > MaxTTL:
			return SendResult{}, fmt.Errorf("%w: ttl must be positive and at most %s", ErrInvalid, MaxTTL)
		}
	}
	if m.ctx.Err() != nil {
		return SendResult{}, ErrNotRunning
	}
	since := m.removalCount(peer) // before anything that can block
	id := rand.Text()
	// queue stores the message; the kick covers a connection that appeared in
	// the meantime.
	queue := func() (SendResult, error) {
		if err := m.enqueue(peer, since, id, req.Topic, data, ttl); err != nil {
			return SendResult{}, err
		}
		m.kick(peer)
		return SendResult{ID: id, State: StateQueued}, nil
	}

	if req.Queue && req.ConnectTimeout <= 0 && m.live(peer) == nil {
		res, err := queue()
		if err == nil {
			m.opts.Peers.Wake(peer)
		}
		return res, err
	}
	c, err := m.connect(ctx, peer, req.ConnectTimeout)
	if err != nil {
		if req.Queue && errors.Is(err, peers.ErrNotConnected) {
			return queue()
		}
		return SendResult{}, err
	}
	if !c.HasFeature(Feature) {
		return SendResult{}, &peers.UnsupportedError{Feature: Feature}
	}
	if req.Queue && m.hasQueued(peer, req.Topic) {
		return queue() // never ahead of the topic's queued messages
	}
	if err := m.transmit(ctx, connLink{c}, id, req.Topic, data); err != nil {
		if req.Queue && (errors.Is(err, ErrNoReceiver) || errors.Is(err, ErrRateLimited) || errors.Is(err, ErrNoAck)) {
			return queue()
		}
		return SendResult{}, err
	}
	m.publishDelivered(peer, id, req.Topic)
	return SendResult{ID: id, State: StateDelivered}, nil
}

// connect returns the live connection to peer, waiting up to timeout.
func (m *Manager) connect(ctx context.Context, peer identity.DeviceID, timeout time.Duration) (*transport.Conn, error) {
	if c := m.opts.Peers.Conn(peer); c != nil && c.Err() == nil {
		return c, nil
	}
	if timeout <= 0 {
		return nil, peers.ErrNotConnected
	}
	wctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	stop := context.AfterFunc(m.ctx, cancel)
	defer stop()
	c, err := m.opts.Peers.WaitConn(wctx, peer)
	switch {
	case err == nil:
		return c, nil
	case errors.Is(err, peers.ErrNotTrusted):
		return nil, err
	case ctx.Err() != nil:
		return nil, ctx.Err()
	case m.ctx.Err() != nil:
		return nil, ErrNotRunning
	}
	return nil, fmt.Errorf("%w (waited %s)", peers.ErrNotConnected, timeout)
}

// maxResends bounds how often one send moves to another connection.
const maxResends = 4

// link is the part of a connection that transmit uses (fakes in tests).
type link interface {
	RemoteID() identity.DeviceID
	HasFeature(name string) bool
	Done() <-chan struct{}
	SendMessage(typ string, data any) error
}

// connLink adapts a transport connection to link.
type connLink struct{ c *transport.Conn }

func (l connLink) RemoteID() identity.DeviceID { return l.c.RemoteID() }
func (l connLink) HasFeature(name string) bool { return l.c.HasFeature(name) }
func (l connLink) Done() <-chan struct{}       { return l.c.Done() }
func (l connLink) SendMessage(typ string, data any) error {
	return l.c.Control().SendData(typ, 0, data)
}

// live returns the peer's current live connection, or nil.
func (m *Manager) live(peer identity.DeviceID) link {
	if m.liveFn != nil {
		return m.liveFn(peer)
	}
	if c := m.opts.Peers.Conn(peer); c != nil && c.Err() == nil {
		return connLink{c}
	}
	return nil
}

// transmit sends one message on c and waits for the answer. When c closes
// before any answer (typically a losing duplicate connection that the
// receiver never reads) and the peer has another live connection, it sends
// the same id again there, within the one AckTimeout deadline. The
// receiver's id dedupe makes that safe.
func (m *Manager) transmit(ctx context.Context, c link, id, topic string, data json.RawMessage) error {
	peer := c.RemoteID()
	p := &pendingAck{peer: peer, ch: make(chan reply, 1)}
	m.mu.Lock()
	m.pending[id] = p
	m.mu.Unlock()
	defer func() {
		m.mu.Lock()
		delete(m.pending, id)
		m.mu.Unlock()
	}()

	msg := wireMessage{ID: id, Topic: topic, Data: data}
	if err := c.SendMessage(msgMessage, msg); err != nil {
		return fmt.Errorf("%w: %v", ErrNoAck, err)
	}
	timer := time.NewTimer(m.opts.AckTimeout)
	defer timer.Stop()
	for resends := 0; ; {
		select {
		case r := <-p.ch:
			return replyError(r)
		case <-c.Done():
			select { // the answer may have arrived just before the close
			case r := <-p.ch:
				return replyError(r)
			default:
			}
			next := m.live(peer)
			if next == nil || next == c || resends >= maxResends || !next.HasFeature(Feature) {
				return fmt.Errorf("%w: connection lost", ErrNoAck)
			}
			resends++
			c = next
			if err := c.SendMessage(msgMessage, msg); err != nil {
				return fmt.Errorf("%w: %v", ErrNoAck, err)
			}
		case <-timer.C:
			return ErrNoAck
		case <-ctx.Done():
			return ctx.Err()
		case <-m.ctx.Done():
			return ErrNotRunning
		}
	}
}

func replyError(r reply) error {
	if r.ack {
		return nil
	}
	switch r.reason {
	case NackTopicNotAvailable:
		return ErrTopicNotAvailable
	case NackNoReceiver:
		return ErrNoReceiver
	case NackRateLimited:
		return ErrRateLimited
	}
	return fmt.Errorf("%w: the peer answered %q", ErrInvalid, r.reason)
}

// resolve hands an answer to the send waiting for id, if it went to peer.
func (m *Manager) resolve(peer identity.DeviceID, id string, r reply) {
	m.mu.Lock()
	p := m.pending[id]
	m.mu.Unlock()
	if p == nil || p.peer != peer {
		return
	}
	select {
	case p.ch <- r:
	default:
	}
}

func (m *Manager) handleAck(c *transport.Conn, msg transport.Message) {
	var a wireAck
	if json.Unmarshal(msg.Data, &a) == nil {
		m.resolve(c.RemoteID(), a.ID, reply{ack: true})
	}
}

func (m *Manager) handleNack(c *transport.Conn, msg transport.Message) {
	var n wireNack
	if json.Unmarshal(msg.Data, &n) == nil {
		m.resolve(c.RemoteID(), n.ID, reply{reason: n.Reason})
	}
}
