// Copyright (C) 2026 The lapis-p2p Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package transport

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/quic-go/quic-go"

	"github.com/omgitsyasir/lapis-p2p/pkg/identity"
)

// StreamClass is the first byte written on every stream; it tells the
// receiver what the stream carries.
type StreamClass byte

// Stream classes. On QUIC each class gets an RFC 9218 urgency so control and
// mesh traffic are scheduled ahead of bulk data on the same connection.
const (
	// ClassControl is the single long-lived control stream, opened by the
	// dialer. It starts with the hello exchange.
	ClassControl StreamClass = 1
	// ClassPackets carries length-prefixed raw IP packets when datagrams are
	// unavailable (TCP, relays) or a packet exceeds the datagram size limit.
	ClassPackets StreamClass = 2
	// ClassBulk streams carry file/chunk transfers.
	ClassBulk StreamClass = 3
	// ClassService streams carry one forwarded TCP connection or UDP session
	// to an exposed service (pkg/services).
	ClassService StreamClass = 4
	// ClassCircuit streams carry a relay circuit through a peer-hosted
	// relay server: a nested, end-to-end TLS peer connection (pkg/node).
	ClassCircuit StreamClass = 5
	// ClassExit streams carry one TCP connection through a peer's exit node.
	ClassExit StreamClass = 6
	// ClassAdmin streams carry JSON-RPC from an admin peer (remote management).
	ClassAdmin StreamClass = 7
)

// acceptedClasses are the stream classes handed out by OpenStream/AcceptStream.
var acceptedClasses = []StreamClass{ClassCircuit, ClassExit, ClassAdmin}

// MaxPacketSize is the largest mesh packet accepted by SendPacket.
const MaxPacketSize = 65535

const (
	packetQueue  = 1024
	bulkQueue    = 16
	serviceQueue = 64
)

// Hello is exchanged on the control stream right after the TLS handshake.
type Hello struct {
	DeviceName string `json:"deviceName"`
	Version    string `json:"version"`
	Tier       string `json:"tier,omitempty"`
	// Features are the sorted, deduplicated wire-feature names the sender
	// implements (names match v1.capabilities). Absent in v0.1.0 hellos.
	Features []string `json:"features,omitempty"`
}

// Limits for announced feature names.
const (
	maxFeatures       = 64
	maxFeatureNameLen = 64
)

func validFeatureName(s string) bool {
	if len(s) == 0 || len(s) > maxFeatureNameLen {
		return false
	}
	for i := 0; i < len(s); i++ {
		ch := s[i]
		switch {
		case ch >= 'a' && ch <= 'z', ch >= '0' && ch <= '9':
		case (ch == '.' || ch == '-') && i > 0:
		default:
			return false
		}
	}
	return true
}

// CleanFeatures keeps only valid feature names ([a-z0-9][a-z0-9.-]{0,63}),
// removes duplicates, sorts, and caps the result at 64 entries. It returns
// nil for an empty result and never modifies its input.
func CleanFeatures(in []string) []string {
	var out []string
	for _, f := range in {
		if validFeatureName(f) {
			out = append(out, f)
		}
	}
	if len(out) == 0 {
		return nil
	}
	slices.Sort(out)
	out = slices.Compact(out)
	if len(out) > maxFeatures {
		out = out[:maxFeatures]
	}
	return out
}

// Conn is an authenticated, multiplexed connection to one peer.
type Conn struct {
	sess     session
	remoteID identity.DeviceID
	outbound bool
	hello    Hello
	control  *ControlStream

	ctx    context.Context
	cancel context.CancelCauseFunc

	packets chan []byte
	dropped atomic.Uint64 // inbound packets dropped because the receive queue was full
	bulk    chan Stream
	svc     chan Stream
	extra   map[StreamClass]chan Stream
	active  atomic.Int64 // open service, bulk, circuit, exit and admin streams

	pktMu  sync.Mutex
	pktOut Stream

	flowSeq atomic.Uint64
	flowMu  sync.Mutex
	flows   map[flowKey]*Flow

	tieOnce sync.Once
	tieKey  []byte
}

// ErrClosed is the cause recorded when Close is called locally without a reason.
var ErrClosed = errors.New("transport: connection closed")

func newConn(ctx context.Context, sess session, remote identity.DeviceID, outbound bool, local Hello, timeout time.Duration) (*Conn, error) {
	c := &Conn{
		sess:     sess,
		remoteID: remote,
		outbound: outbound,
		packets:  make(chan []byte, packetQueue),
		bulk:     make(chan Stream, bulkQueue),
		svc:      make(chan Stream, serviceQueue),
		extra:    map[StreamClass]chan Stream{},
	}
	for _, cl := range acceptedClasses {
		c.extra[cl] = make(chan Stream, serviceQueue)
	}
	c.ctx, c.cancel = context.WithCancelCause(context.Background())

	hctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	if err := c.handshake(hctx, local, timeout); err != nil {
		sess.close("handshake failed")
		c.cancel(err)
		return nil, err
	}

	go func() {
		select {
		case <-sess.done():
			c.cancel(errors.New("connection closed by peer or network"))
		case <-c.ctx.Done():
		}
	}()
	go c.acceptLoop()
	if sess.supportsDatagrams() {
		go c.datagramLoop()
	}
	return c, nil
}

func (c *Conn) handshake(ctx context.Context, local Hello, timeout time.Duration) error {
	var st Stream
	var err error
	if c.outbound {
		if st, err = c.sess.openStream(ctx, ClassControl); err != nil {
			return fmt.Errorf("transport: open control stream: %w", err)
		}
		if _, err := st.Write([]byte{byte(ClassControl)}); err != nil {
			return fmt.Errorf("transport: hello: %w", err)
		}
	} else {
		if st, err = c.sess.acceptStream(ctx); err != nil {
			return fmt.Errorf("transport: accept control stream: %w", err)
		}
		st.SetReadDeadline(time.Now().Add(timeout))
		var cls [1]byte
		if _, err := io.ReadFull(st, cls[:]); err != nil || StreamClass(cls[0]) != ClassControl {
			return errors.New("transport: first stream is not a control stream")
		}
	}
	st.SetDeadline(time.Now().Add(timeout))
	cs := newControlStream(st)

	sendHello := func() error { return cs.SendData("hello", 0, local) }
	recvHello := func() error {
		m, err := cs.Receive()
		if err != nil {
			return fmt.Errorf("transport: hello: %w", err)
		}
		if m.Type != "hello" {
			return fmt.Errorf("transport: expected hello, got %q", m.Type)
		}
		if err := json.Unmarshal(m.Data, &c.hello); err != nil {
			return err
		}
		c.hello.Features = CleanFeatures(c.hello.Features)
		return nil
	}
	if c.outbound {
		err = errors.Join(sendHello(), recvHello())
	} else {
		if err = recvHello(); err == nil {
			err = sendHello()
		}
	}
	if err != nil {
		return err
	}
	st.SetDeadline(time.Time{})
	c.control = cs
	return nil
}

// RemoteID is the peer's authenticated DeviceID.
func (c *Conn) RemoteID() identity.DeviceID { return c.remoteID }

// Hello is what the peer sent in its hello.
func (c *Conn) Hello() Hello { return c.hello }

// Features returns a copy of the wire features the peer announced (nil when
// it announced none, e.g. a v0.1.0 peer).
func (c *Conn) Features() []string { return slices.Clone(c.hello.Features) }

// HasFeature reports whether the peer announced the named wire feature.
func (c *Conn) HasFeature(name string) bool {
	_, ok := slices.BinarySearch(c.hello.Features, name)
	return ok
}

// Outbound reports whether we dialed this connection.
func (c *Conn) Outbound() bool { return c.outbound }

// Transport returns "quic" or "tcp".
func (c *Conn) Transport() string { return c.sess.kind() }

// LocalAddr returns the local network address.
func (c *Conn) LocalAddr() net.Addr { return c.sess.localAddr() }

// RemoteAddr returns the peer's network address.
func (c *Conn) RemoteAddr() net.Addr { return c.sess.remoteAddr() }

// SupportsDatagrams reports whether packets can travel as QUIC datagrams.
func (c *Conn) SupportsDatagrams() bool { return c.sess.supportsDatagrams() }

// ExportKeyingMaterial derives n bytes bound to this connection's TLS session
// (RFC 8446 §7.5 / RFC 9266 "tls-exporter" channel binding). Both ends get the
// same bytes only if they share one TLS session, i.e. no one sits in between.
func (c *Conn) ExportKeyingMaterial(label string, context []byte, n int) ([]byte, error) {
	cs := c.sess.tlsState()
	return cs.ExportKeyingMaterial(label, context, n)
}

// tieBreakLabel is the TLS exporter label of TieBreakKey.
const tieBreakLabel = "EXPORTER-lapis-p2p tie-break v1"

// TieBreakKey is a value both ends of this connection compute identically
// (a TLS exporter) and that differs between connections. Duplicate
// connections dialed by the same device are told apart with it: their
// handshakes may finish in a different order on each end, so "keep the first
// one" would let the two ends keep different connections. It is nil if the
// TLS state cannot export (never for a working connection).
func (c *Conn) TieBreakKey() []byte {
	c.tieOnce.Do(func() {
		c.tieKey, _ = c.ExportKeyingMaterial(tieBreakLabel, nil, 16)
	})
	return c.tieKey
}

// Control returns the control stream. Exactly one goroutine may call Receive on it.
func (c *Conn) Control() *ControlStream { return c.control }

// Done is closed when the connection ends.
func (c *Conn) Done() <-chan struct{} { return c.ctx.Done() }

// Err returns why the connection ended, or nil while it is open.
func (c *Conn) Err() error {
	if c.ctx.Err() == nil {
		return nil
	}
	return context.Cause(c.ctx)
}

// Close closes the connection, telling the peer reason.
func (c *Conn) Close(reason string) error {
	if c.ctx.Err() != nil {
		return nil
	}
	cause := ErrClosed
	if reason != "" {
		cause = fmt.Errorf("%w: %s", ErrClosed, reason)
	}
	c.cancel(cause)
	return c.sess.close(reason)
}

// OpenBulk opens a low-priority stream for bulk data.
func (c *Conn) OpenBulk(ctx context.Context) (Stream, error) {
	st, err := c.sess.openStream(ctx, ClassBulk)
	if err != nil {
		return nil, err
	}
	if _, err := st.Write([]byte{byte(ClassBulk)}); err != nil {
		st.Close()
		return nil, err
	}
	return c.track(st), nil
}

// OpenService opens a stream for a forwarded connection (urgency between
// mesh packets and bulk data).
func (c *Conn) OpenService(ctx context.Context) (Stream, error) {
	st, err := c.sess.openStream(ctx, ClassService)
	if err != nil {
		return nil, err
	}
	if _, err := st.Write([]byte{byte(ClassService)}); err != nil {
		st.Close()
		return nil, err
	}
	return c.track(st), nil
}

// AcceptService waits for the peer to open a service stream.
func (c *Conn) AcceptService(ctx context.Context) (Stream, error) {
	select {
	case st := <-c.svc:
		return st, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-c.ctx.Done():
		return nil, context.Cause(c.ctx)
	}
}

// OpenStream opens a stream of one of the classes ClassCircuit, ClassExit
// or ClassAdmin. Like service streams it counts as active (see ActiveStreams).
func (c *Conn) OpenStream(ctx context.Context, class StreamClass) (Stream, error) {
	if _, ok := c.extra[class]; !ok {
		return nil, fmt.Errorf("transport: OpenStream: unsupported class %d", class)
	}
	st, err := c.sess.openStream(ctx, class)
	if err != nil {
		return nil, err
	}
	if _, err := st.Write([]byte{byte(class)}); err != nil {
		st.Close()
		return nil, err
	}
	return c.track(st), nil
}

// AcceptStream waits for the peer to open a stream of class (ClassCircuit,
// ClassExit or ClassAdmin). Streams of a class nobody accepts are closed
// once its queue is full.
func (c *Conn) AcceptStream(ctx context.Context, class StreamClass) (Stream, error) {
	ch, ok := c.extra[class]
	if !ok {
		return nil, fmt.Errorf("transport: AcceptStream: unsupported class %d", class)
	}
	select {
	case st := <-ch:
		return st, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-c.ctx.Done():
		return nil, context.Cause(c.ctx)
	}
}

// ActiveStreams counts open service and bulk streams. A connection that is
// being replaced stays open while it carries any (see pkg/peers).
func (c *Conn) ActiveStreams() int64 { return c.active.Load() }

// trackedStream decrements the active count once, on Close.
type trackedStream struct {
	Stream
	once sync.Once
	n    *atomic.Int64
}

func (s *trackedStream) Close() error {
	s.once.Do(func() { s.n.Add(-1) })
	return s.Stream.Close()
}

func (c *Conn) track(st Stream) Stream {
	c.active.Add(1)
	return &trackedStream{Stream: st, n: &c.active}
}

// AcceptBulk waits for the peer to open a bulk stream.
func (c *Conn) AcceptBulk(ctx context.Context) (Stream, error) {
	select {
	case st := <-c.bulk:
		return st, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-c.ctx.Done():
		return nil, context.Cause(c.ctx)
	}
}

// SendPacket sends one raw IP packet. It uses a QUIC datagram when possible
// and falls back to the framed packet stream when datagrams are unsupported
// (TCP) or the packet exceeds the current datagram limit. Datagrams are
// unreliable; callers must tolerate loss, as IP does.
func (c *Conn) SendPacket(p []byte) error {
	if len(p) == 0 || len(p) > MaxPacketSize {
		return fmt.Errorf("transport: packet size %d out of range", len(p))
	}
	// Bytes 0x01/0x02 start flow datagrams (flow.go); IP packets never do, but
	// anything else that does takes the stream so it is not misrouted.
	if c.sess.supportsDatagrams() && p[0] != flowSenderAlloc && p[0] != flowReceiverAlloc {
		err := c.sess.sendDatagram(p)
		var tooLarge *quic.DatagramTooLargeError
		if err == nil || !errors.As(err, &tooLarge) {
			return err
		}
	}
	return c.sendPacketStream(p)
}

func (c *Conn) sendPacketStream(p []byte) error {
	c.pktMu.Lock()
	defer c.pktMu.Unlock()
	if c.pktOut == nil {
		ctx, cancel := context.WithTimeout(c.ctx, 10*time.Second)
		st, err := c.sess.openStream(ctx, ClassPackets)
		cancel()
		if err != nil {
			return err
		}
		if _, err := st.Write([]byte{byte(ClassPackets)}); err != nil {
			st.Close()
			return err
		}
		c.pktOut = st
	}
	buf := make([]byte, 2+len(p))
	binary.BigEndian.PutUint16(buf, uint16(len(p)))
	copy(buf[2:], p)
	if _, err := c.pktOut.Write(buf); err != nil {
		c.pktOut.Close()
		c.pktOut = nil
		return err
	}
	return nil
}

// ReceivePacket returns the next packet from the peer, from either path. When
// the receiver falls behind, packets are dropped rather than queued without bound.
func (c *Conn) ReceivePacket(ctx context.Context) ([]byte, error) {
	select {
	case p := <-c.packets:
		return p, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-c.ctx.Done():
		return nil, context.Cause(c.ctx)
	}
}

func (c *Conn) deliverPacket(p []byte) {
	select {
	case c.packets <- p:
	default: // receiver too slow: drop, like a full NIC queue
		c.dropped.Add(1)
	}
}

// PacketsDropped counts inbound mesh packets dropped because ReceivePacket
// was not keeping up.
func (c *Conn) PacketsDropped() uint64 { return c.dropped.Load() }

func (c *Conn) datagramLoop() {
	for {
		p, err := c.sess.receiveDatagram(c.ctx)
		if err != nil {
			return
		}
		c.deliverDatagram(p)
	}
}

func (c *Conn) acceptLoop() {
	for {
		st, err := c.sess.acceptStream(c.ctx)
		if err != nil {
			return
		}
		go c.dispatch(st)
	}
}

func (c *Conn) dispatch(st Stream) {
	st.SetReadDeadline(time.Now().Add(10 * time.Second))
	var cls [1]byte
	if _, err := io.ReadFull(st, cls[:]); err != nil {
		st.Close()
		return
	}
	st.SetReadDeadline(time.Time{})
	switch StreamClass(cls[0]) {
	case ClassPackets:
		c.readPacketStream(st)
	case ClassBulk:
		ts := c.track(st)
		select {
		case c.bulk <- ts:
		default:
			ts.Close() // nobody accepting bulk streams
		}
	case ClassService:
		ts := c.track(st)
		select {
		case c.svc <- ts:
		default:
			ts.Close() // nobody accepting, or overloaded
		}
	default:
		if ch, ok := c.extra[StreamClass(cls[0])]; ok {
			ts := c.track(st)
			select {
			case ch <- ts:
			default:
				ts.Close()
			}
			return
		}
		st.Close() // a second control stream or unknown class
	}
}

func (c *Conn) readPacketStream(st Stream) {
	defer st.Close()
	var hdr [2]byte
	for {
		if _, err := io.ReadFull(st, hdr[:]); err != nil {
			return
		}
		p := make([]byte, binary.BigEndian.Uint16(hdr[:]))
		if _, err := io.ReadFull(st, p); err != nil {
			return
		}
		c.deliverPacket(p)
	}
}
