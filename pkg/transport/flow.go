// Copyright (C) 2026 The lapis-p2p Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package transport

import (
	"context"
	"encoding/binary"
	"errors"
	"net"
	"sync"
	"sync/atomic"

	"github.com/quic-go/quic-go"
)

// Flow datagrams share the connection's QUIC datagrams with mesh IP packets.
// The first byte tells them apart: IP packets start with version nibble 4 or
// 6 (0x40-0x4f, 0x60-0x6f); a flow datagram starts with a type byte saying
// which side allocated the flow ID, then the ID as a uvarint, then the payload.
// Both sides allocate IDs independently, so the type byte keeps the two ID
// spaces apart.
const (
	flowSenderAlloc   = 0x01 // the flow ID was allocated by the sender of this datagram
	flowReceiverAlloc = 0x02 // the flow ID was allocated by the receiver of this datagram
)

const flowQueue = 256

// Flow errors.
var (
	// ErrNoDatagrams means the connection has no QUIC datagrams (TCP or a
	// relay); use a stream instead.
	ErrNoDatagrams = errors.New("transport: this connection carries no datagrams (TCP or relay)")
	// ErrDatagramTooLarge means the payload exceeds the path's current
	// datagram limit; send it on a stream instead.
	ErrDatagramTooLarge = errors.New("transport: payload exceeds the current datagram size limit")
	// ErrFlowExists is returned when a flow ID is registered twice.
	ErrFlowExists = errors.New("transport: flow already open")
)

type flowKey struct {
	local bool // this side allocated the ID
	id    uint64
}

// Flow is one numbered, unreliable, unordered datagram channel inside a QUIC
// connection, e.g. a forwarded UDP session. Lost datagrams are never
// retransmitted, so one loss never delays later payloads.
type Flow struct {
	c       *Conn
	key     flowKey
	in      chan []byte
	done    chan struct{}
	once    sync.Once
	dropped atomic.Uint64
}

// NewFlowID allocates a flow ID that is unique among the flows this side
// allocates on c.
func (c *Conn) NewFlowID() uint64 { return c.flowSeq.Add(1) }

// OpenFlow registers flow id on c. local says whether this side allocated id
// (with NewFlowID) or the peer did and told us, e.g. in a stream header.
func (c *Conn) OpenFlow(id uint64, local bool) (*Flow, error) {
	if !c.SupportsDatagrams() {
		return nil, ErrNoDatagrams
	}
	if id == 0 {
		return nil, errors.New("transport: flow ID 0 is reserved")
	}
	f := &Flow{c: c, key: flowKey{local, id}, in: make(chan []byte, flowQueue), done: make(chan struct{})}
	c.flowMu.Lock()
	defer c.flowMu.Unlock()
	if c.flows == nil {
		c.flows = map[flowKey]*Flow{}
	}
	if _, ok := c.flows[f.key]; ok {
		return nil, ErrFlowExists
	}
	c.flows[f.key] = f
	return f, nil
}

// ID returns the flow ID.
func (f *Flow) ID() uint64 { return f.key.id }

// Send sends one payload as a QUIC datagram. It returns ErrDatagramTooLarge
// when the payload does not fit the path's current limit (callers then use
// their stream), and blocks briefly when the send queue is full.
func (f *Flow) Send(p []byte) error {
	select {
	case <-f.done:
		return net.ErrClosed
	default:
	}
	typ := byte(flowReceiverAlloc)
	if f.key.local {
		typ = flowSenderAlloc
	}
	buf := make([]byte, 0, 1+binary.MaxVarintLen64+len(p))
	buf = append(buf, typ)
	buf = binary.AppendUvarint(buf, f.key.id)
	buf = append(buf, p...)
	err := f.c.sess.sendDatagram(buf)
	var tooLarge *quic.DatagramTooLargeError
	switch {
	case errors.As(err, &tooLarge):
		return ErrDatagramTooLarge
	case errors.Is(err, errNoDatagrams):
		return ErrNoDatagrams
	}
	return err
}

// Receive returns the next payload of the flow. It fails when ctx is done,
// the flow is closed or the connection ends.
func (f *Flow) Receive(ctx context.Context) ([]byte, error) {
	select {
	case p := <-f.in:
		return p, nil
	case <-f.done:
		return nil, net.ErrClosed
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-f.c.ctx.Done():
		return nil, context.Cause(f.c.ctx)
	}
}

// Dropped counts inbound payloads dropped because Receive was not keeping up.
func (f *Flow) Dropped() uint64 { return f.dropped.Load() }

// Close unregisters the flow; later datagrams for it are dropped.
func (f *Flow) Close() error {
	f.once.Do(func() {
		close(f.done)
		f.c.flowMu.Lock()
		if f.c.flows[f.key] == f {
			delete(f.c.flows, f.key)
		}
		f.c.flowMu.Unlock()
	})
	return nil
}

// deliverDatagram routes one received QUIC datagram: flow datagrams to their
// flow, everything else to the mesh packet queue.
func (c *Conn) deliverDatagram(p []byte) {
	if len(p) == 0 {
		return
	}
	var local bool
	switch p[0] {
	case flowSenderAlloc:
		local = false // the peer allocated it
	case flowReceiverAlloc:
		local = true
	default:
		c.deliverPacket(p)
		return
	}
	id, n := binary.Uvarint(p[1:])
	if n <= 0 {
		return
	}
	c.flowMu.Lock()
	f := c.flows[flowKey{local, id}]
	c.flowMu.Unlock()
	if f == nil {
		return // unknown or closed flow
	}
	select {
	case f.in <- p[1+n:]:
	default:
		f.dropped.Add(1)
	}
}
