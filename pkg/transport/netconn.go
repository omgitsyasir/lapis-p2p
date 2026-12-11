// Copyright (C) 2026 The lapis-p2p Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package transport

import (
	"encoding/binary"
	"encoding/json"
	"errors"
	"io"
	"net"
)

// NetConn adapts a stream to net.Conn (TLS, HTTP clients, io.Copy pipes).
// remote names the other end in RemoteAddr, e.g. "circuit://<DeviceID>".
// CloseWrite stays available for half-closing.
func NetConn(st Stream, remote string) net.Conn {
	return streamNetConn{Stream: st, remote: lapisAddr(remote)}
}

type streamNetConn struct {
	Stream
	remote lapisAddr
}

func (c streamNetConn) LocalAddr() net.Addr  { return lapisAddr("local") }
func (c streamNetConn) RemoteAddr() net.Addr { return c.remote }

type lapisAddr string

func (a lapisAddr) Network() string { return "lapis" }
func (a lapisAddr) String() string  { return string(a) }

// MaxFrame bounds a JSON frame written by WriteFrame.
const MaxFrame = 1<<16 - 1

// WriteFrame writes v as JSON with a uint16 big-endian length prefix: the
// header format of service, circuit and exit streams.
func WriteFrame(w io.Writer, v any) error {
	b, err := json.Marshal(v)
	if err != nil {
		return err
	}
	if len(b) > MaxFrame {
		return errors.New("transport: frame too large")
	}
	buf := make([]byte, 2+len(b))
	binary.BigEndian.PutUint16(buf, uint16(len(b)))
	copy(buf[2:], b)
	_, err = w.Write(buf)
	return err
}

// ReadFrame reads one frame written by WriteFrame into v.
func ReadFrame(r io.Reader, v any) error {
	var hdr [2]byte
	if _, err := io.ReadFull(r, hdr[:]); err != nil {
		return err
	}
	b := make([]byte, binary.BigEndian.Uint16(hdr[:]))
	if _, err := io.ReadFull(r, b); err != nil {
		return err
	}
	return json.Unmarshal(b, v)
}
