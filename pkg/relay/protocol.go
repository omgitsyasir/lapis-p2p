// Copyright (C) 2015 The Syncthing Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.
//
// Adapted from syncthing/lib/relay/protocol (packets.go, protocol.go,
// packets_xdr.go) for lapis-p2p, 2026: the generated calmh/xdr code is
// replaced by a hand-written encoder for the same wire format, and device
// IDs use pkg/identity.

// Package relay is a client for Syncthing-compatible relays (strelaysrv,
// protocol "bep-relay"). A relay only joins two TCP streams; lapis-p2p runs
// its own DeviceID-pinned TLS and stream multiplexing over the joined
// stream, so the relay never sees plaintext.
package relay

import (
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
)

const (
	magic = 0x9E79BC40
	// ProtocolName is the ALPN strelaysrv requires.
	ProtocolName = "bep-relay"

	maxMessage = 1024
	maxBytes   = 32
)

const (
	typePing int32 = iota
	typePong
	typeJoinRelayRequest
	typeJoinSessionRequest
	typeResponse
	typeConnectRequest
	typeSessionInvitation
	typeRelayFull
)

// Messages.
type (
	Ping      struct{}
	Pong      struct{}
	RelayFull struct{}

	JoinRelayRequest struct {
		Token string
	}
	JoinSessionRequest struct {
		Key []byte // max 32
	}
	Response struct {
		Code    int32
		Message string
	}
	ConnectRequest struct {
		ID []byte // max 32
	}
	SessionInvitation struct {
		From         []byte // max 32
		Key          []byte // max 32
		Address      []byte // max 32; empty means "the relay's address"
		Port         uint16
		ServerSocket bool
	}
)

// Standard responses.
var (
	ResponseSuccess           = Response{0, "success"}
	ResponseNotFound          = Response{1, "not found"}
	ResponseAlreadyConnected  = Response{2, "already connected"}
	ResponseWrongToken        = Response{3, "wrong token"}
	ResponseUnexpectedMessage = Response{100, "unexpected message"}
)

// ResponseError is a non-success Response from the relay.
type ResponseError struct{ Response }

func (e *ResponseError) Error() string {
	return fmt.Sprintf("relay: response %d: %s", e.Code, e.Message)
}

func (i SessionInvitation) String() string {
	return fmt.Sprintf("session@%s:%d server=%v", net.IP(i.Address), i.Port, i.ServerSocket)
}

// ---- XDR (RFC 4506) helpers ----

type xdrWriter struct {
	b   []byte
	err error
}

func (w *xdrWriter) u32(v uint32) { w.b = binary.BigEndian.AppendUint32(w.b, v) }

func (w *xdrWriter) opaque(v []byte, maxLen int) {
	if maxLen > 0 && len(v) > maxLen {
		w.err = fmt.Errorf("relay: field of %d bytes exceeds %d", len(v), maxLen)
		return
	}
	w.u32(uint32(len(v)))
	w.b = append(w.b, v...)
	w.b = append(w.b, make([]byte, (4-len(v)%4)%4)...)
}

type xdrReader struct {
	b   []byte
	err error
}

func (r *xdrReader) u32() uint32 {
	if r.err != nil {
		return 0
	}
	if len(r.b) < 4 {
		r.err = io.ErrUnexpectedEOF
		return 0
	}
	v := binary.BigEndian.Uint32(r.b)
	r.b = r.b[4:]
	return v
}

func (r *xdrReader) opaque(maxLen int) []byte {
	n := int(r.u32())
	if r.err != nil {
		return nil
	}
	if maxLen > 0 && n > maxLen {
		r.err = fmt.Errorf("relay: field of %d bytes exceeds %d", n, maxLen)
		return nil
	}
	padded := n + (4-n%4)%4
	if len(r.b) < padded {
		r.err = io.ErrUnexpectedEOF
		return nil
	}
	v := append([]byte(nil), r.b[:n]...)
	r.b = r.b[padded:]
	return v
}

// WriteMessage writes one framed message.
func WriteMessage(w io.Writer, msg any) error {
	var p xdrWriter
	var typ int32
	switch m := msg.(type) {
	case Ping:
		typ = typePing
	case Pong:
		typ = typePong
	case RelayFull:
		typ = typeRelayFull
	case JoinRelayRequest:
		typ = typeJoinRelayRequest
		p.opaque([]byte(m.Token), 0)
	case JoinSessionRequest:
		typ = typeJoinSessionRequest
		p.opaque(m.Key, maxBytes)
	case Response:
		typ = typeResponse
		p.u32(uint32(m.Code))
		p.opaque([]byte(m.Message), 0)
	case ConnectRequest:
		typ = typeConnectRequest
		p.opaque(m.ID, maxBytes)
	case SessionInvitation:
		typ = typeSessionInvitation
		p.opaque(m.From, maxBytes)
		p.opaque(m.Key, maxBytes)
		p.opaque(m.Address, maxBytes)
		p.u32(uint32(m.Port)) // XDR has no 16-bit type: 16 zero bits, then the port
		var b uint32
		if m.ServerSocket {
			b = 1
		}
		p.u32(b)
	default:
		return fmt.Errorf("relay: unknown message type %T", msg)
	}
	if p.err != nil {
		return p.err
	}
	var h xdrWriter
	h.u32(magic)
	h.u32(uint32(typ))
	h.u32(uint32(len(p.b)))
	_, err := w.Write(append(h.b, p.b...))
	return err
}

// ReadMessage reads one framed message.
func ReadMessage(r io.Reader) (any, error) {
	var hdr [12]byte
	if _, err := io.ReadFull(r, hdr[:]); err != nil {
		return nil, err
	}
	if binary.BigEndian.Uint32(hdr[0:]) != magic {
		return nil, errors.New("relay: magic mismatch")
	}
	typ := int32(binary.BigEndian.Uint32(hdr[4:]))
	n := int32(binary.BigEndian.Uint32(hdr[8:]))
	if n < 0 || n > maxMessage {
		return nil, fmt.Errorf("relay: bad message length %d", n)
	}
	buf := make([]byte, n)
	if _, err := io.ReadFull(r, buf); err != nil {
		return nil, err
	}
	x := &xdrReader{b: buf}
	var msg any
	switch typ {
	case typePing:
		msg = Ping{}
	case typePong:
		msg = Pong{}
	case typeRelayFull:
		msg = RelayFull{}
	case typeJoinRelayRequest:
		var m JoinRelayRequest
		if n > 0 { // old clients send an empty body
			m.Token = string(x.opaque(maxMessage))
		}
		msg = m
	case typeJoinSessionRequest:
		msg = JoinSessionRequest{Key: x.opaque(maxBytes)}
	case typeResponse:
		code := int32(x.u32())
		msg = Response{Code: code, Message: string(x.opaque(maxMessage))}
	case typeConnectRequest:
		msg = ConnectRequest{ID: x.opaque(maxBytes)}
	case typeSessionInvitation:
		var m SessionInvitation
		m.From = x.opaque(maxBytes)
		m.Key = x.opaque(maxBytes)
		m.Address = x.opaque(maxBytes)
		m.Port = uint16(x.u32())
		m.ServerSocket = x.u32() != 0
		msg = m
	default:
		return nil, fmt.Errorf("relay: unknown message type %d", typ)
	}
	if x.err != nil {
		return nil, x.err
	}
	return msg, nil
}
