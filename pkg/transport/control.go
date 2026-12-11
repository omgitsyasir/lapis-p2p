// Copyright (C) 2026 The lapis-p2p Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package transport

import (
	"bufio"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"io"
	"sync"
)

// MaxControlMessage bounds one control message.
const MaxControlMessage = 1 << 20

// Message is one control-stream message: a 4-byte big-endian length followed
// by this object as JSON.
type Message struct {
	Type string          `json:"type"`
	ID   uint64          `json:"id,omitempty"`
	Data json.RawMessage `json:"data,omitempty"`
}

// ControlStream carries framed control messages. Send is safe for concurrent
// use; Receive must be called from a single goroutine.
type ControlStream struct {
	st  Stream
	r   *bufio.Reader
	wmu sync.Mutex
}

func newControlStream(st Stream) *ControlStream {
	return &ControlStream{st: st, r: bufio.NewReader(st)}
}

// Send writes one message.
func (c *ControlStream) Send(m Message) error {
	b, err := json.Marshal(m)
	if err != nil {
		return err
	}
	if len(b) > MaxControlMessage {
		return fmt.Errorf("transport: control message of %d bytes exceeds limit", len(b))
	}
	buf := make([]byte, 4+len(b))
	binary.BigEndian.PutUint32(buf, uint32(len(b)))
	copy(buf[4:], b)
	c.wmu.Lock()
	defer c.wmu.Unlock()
	_, err = c.st.Write(buf)
	return err
}

// SendData marshals data into a message of the given type and sends it.
func (c *ControlStream) SendData(typ string, id uint64, data any) error {
	var raw json.RawMessage
	if data != nil {
		b, err := json.Marshal(data)
		if err != nil {
			return err
		}
		raw = b
	}
	return c.Send(Message{Type: typ, ID: id, Data: raw})
}

// Receive reads the next message.
func (c *ControlStream) Receive() (Message, error) {
	var hdr [4]byte
	if _, err := io.ReadFull(c.r, hdr[:]); err != nil {
		return Message{}, err
	}
	n := binary.BigEndian.Uint32(hdr[:])
	if n > MaxControlMessage {
		return Message{}, fmt.Errorf("transport: control message of %d bytes exceeds limit", n)
	}
	b := make([]byte, n)
	if _, err := io.ReadFull(c.r, b); err != nil {
		return Message{}, err
	}
	var m Message
	if err := json.Unmarshal(b, &m); err != nil {
		return Message{}, fmt.Errorf("transport: bad control message: %w", err)
	}
	return m, nil
}
