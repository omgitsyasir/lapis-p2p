// Copyright (C) 2026 The lapis-p2p Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package control

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"strconv"
	"sync"
	"sync/atomic"

	"github.com/omgitsyasir/lapis-p2p/pkg/events"
)

// ErrClientClosed is returned by calls on a closed client.
var ErrClientClosed = errors.New("control: client closed")

// Client is a control-socket client. It is safe for concurrent use.
type Client struct {
	conn   net.Conn
	enc    *events.NDJSONEncoder
	nextID atomic.Uint64

	mu      sync.Mutex
	pending map[string]chan *Response
	events  chan events.Event
	err     error
	done    chan struct{}
}

// Dial connects to the control socket or named pipe at addr.
func Dial(ctx context.Context, addr string) (*Client, error) {
	conn, err := dialRaw(ctx, addr)
	if err != nil {
		return nil, err
	}
	return NewClient(conn), nil
}

// NewClient wraps an established connection.
func NewClient(conn net.Conn) *Client {
	c := &Client{
		conn:    conn,
		enc:     events.NewNDJSONEncoder(conn),
		pending: map[string]chan *Response{},
		done:    make(chan struct{}),
	}
	go c.readLoop()
	return c
}

func (c *Client) readLoop() {
	sc := bufio.NewScanner(c.conn)
	sc.Buffer(make([]byte, 0, 4096), MaxMessageSize)
	for sc.Scan() {
		var msg struct {
			ID     json.RawMessage `json:"id"`
			Method string          `json:"method"`
			Params json.RawMessage `json:"params"`
			Result json.RawMessage `json:"result"`
			Error  *Error          `json:"error"`
		}
		if err := json.Unmarshal(sc.Bytes(), &msg); err != nil {
			continue
		}
		if msg.Method == EventNotification {
			c.deliverEvent(msg.Params)
			continue
		}
		c.mu.Lock()
		ch, ok := c.pending[string(msg.ID)]
		delete(c.pending, string(msg.ID))
		c.mu.Unlock()
		if ok {
			ch <- &Response{ID: msg.ID, Result: msg.Result, Error: msg.Error}
		}
	}
	err := sc.Err()
	if err == nil {
		err = ErrClientClosed
	}
	c.mu.Lock()
	c.err = err
	for id, ch := range c.pending {
		close(ch)
		delete(c.pending, id)
	}
	if c.events != nil {
		close(c.events)
	}
	c.mu.Unlock()
	close(c.done)
}

func (c *Client) deliverEvent(raw json.RawMessage) {
	var ev events.Event
	if err := json.Unmarshal(raw, &ev); err != nil {
		return
	}
	c.mu.Lock()
	ch := c.events
	c.mu.Unlock()
	if ch == nil {
		return
	}
	// Block rather than drop: the server already handles slow subscribers, and
	// dropping here would hide gaps from the caller.
	select {
	case ch <- ev:
	case <-c.done:
	}
}

// Call invokes method with params and decodes the result into result (which
// may be nil). RPC errors are returned as *Error.
func (c *Client) Call(ctx context.Context, method string, params, result any) error {
	id := json.RawMessage(strconv.FormatUint(c.nextID.Add(1), 10))
	req := Request{JSONRPC: JSONRPCVersion, ID: id, Method: method}
	if params != nil {
		b, err := json.Marshal(params)
		if err != nil {
			return err
		}
		req.Params = b
	}
	ch := make(chan *Response, 1)
	c.mu.Lock()
	if c.err != nil {
		c.mu.Unlock()
		return c.err
	}
	c.pending[string(id)] = ch
	c.mu.Unlock()

	if err := c.enc.Encode(req); err != nil {
		c.mu.Lock()
		delete(c.pending, string(id))
		c.mu.Unlock()
		return err
	}
	select {
	case resp, ok := <-ch:
		if !ok {
			return fmt.Errorf("control: connection lost: %w", c.closeErr())
		}
		if resp.Error != nil {
			return resp.Error
		}
		if result != nil && len(resp.Result) > 0 {
			return json.Unmarshal(resp.Result, result)
		}
		return nil
	case <-ctx.Done():
		c.mu.Lock()
		delete(c.pending, string(id))
		c.mu.Unlock()
		return ctx.Err()
	}
}

// Subscribe starts the event stream on this connection. The returned channel
// is closed when the connection ends. Only one subscription per client.
func (c *Client) Subscribe(ctx context.Context, p SubscribeParams) (<-chan events.Event, error) {
	ch := make(chan events.Event, 64)
	c.mu.Lock()
	if c.events != nil {
		c.mu.Unlock()
		return nil, ReasonError(ReasonAlreadySubscribed, "already subscribed")
	}
	c.events = ch
	c.mu.Unlock()
	if err := c.Call(ctx, "v1.events.subscribe", p, nil); err != nil {
		c.mu.Lock()
		if c.events == ch {
			c.events = nil
		}
		c.mu.Unlock()
		return nil, err
	}
	return ch, nil
}

// Done is closed when the connection ends.
func (c *Client) Done() <-chan struct{} { return c.done }

func (c *Client) closeErr() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.err
}

// Close closes the connection.
func (c *Client) Close() error {
	err := c.conn.Close()
	<-c.done
	return err
}
