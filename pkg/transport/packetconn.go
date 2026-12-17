// Copyright (C) 2014 The Syncthing Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.
//
// Adapted from syncthing/lib/connections/quic_misc.go (transportPacketConn)
// for lapis-p2p, 2026: exported through Transport.PacketConn; Close is a no-op
// error so STUN can never tear down the shared QUIC socket.

package transport

import (
	"context"
	"errors"
	"net"
	"slices"
	"sync/atomic"
	"time"

	"github.com/quic-go/quic-go"
)

var errSharedSocket = errors.New("transport: the shared QUIC socket cannot be closed through its packet conn")

// PacketConn returns a net.PacketConn over the QUIC listener socket of the
// given family ("4", "6", or "" for a dual-stack listener). It reads only
// non-QUIC packets (STUN messages have the QUIC fixed bit clear), and writes
// go out from the same port as our QUIC traffic, so NAT mappings match.
// Non-QUIC packets that arrive before the first ReadFrom call are dropped by
// quic-go, so start reading before sending requests. It returns nil if there
// is no such listener (a listener that was skipped, see ListenErrors, is
// absent from QUICFamilies).
func (t *Transport) PacketConn(family string) net.PacketConn {
	t.mu.Lock()
	defer t.mu.Unlock()
	tr := t.quicTr[family]
	if tr == nil {
		return nil
	}
	return &transportPacketConn{tran: tr}
}

// QUICFamilies lists the families ("4", "6", "") that have a QUIC listener,
// i.e. the valid arguments to PacketConn.
func (t *Transport) QUICFamilies() []string {
	t.mu.Lock()
	defer t.mu.Unlock()
	out := make([]string, 0, len(t.quicTr))
	for f := range t.quicTr {
		out = append(out, f)
	}
	slices.Sort(out)
	return out
}

type transportPacketConn struct {
	tran         *quic.Transport
	readDeadline atomic.Value // time.Time
}

func (t *transportPacketConn) ReadFrom(p []byte) (int, net.Addr, error) {
	ctx := context.Background()
	if deadline, ok := t.readDeadline.Load().(time.Time); ok && !deadline.IsZero() {
		var cancel context.CancelFunc
		ctx, cancel = context.WithDeadline(ctx, deadline)
		defer cancel()
	}
	return t.tran.ReadNonQUICPacket(ctx, p)
}

func (t *transportPacketConn) WriteTo(p []byte, addr net.Addr) (int, error) {
	return t.tran.WriteTo(p, addr)
}

func (*transportPacketConn) Close() error { return errSharedSocket }

func (t *transportPacketConn) LocalAddr() net.Addr { return t.tran.Conn.LocalAddr() }

func (t *transportPacketConn) SetDeadline(d time.Time) error { return t.SetReadDeadline(d) }

func (t *transportPacketConn) SetReadDeadline(d time.Time) error {
	t.readDeadline.Store(d)
	return nil
}

func (*transportPacketConn) SetWriteDeadline(time.Time) error { return nil }
