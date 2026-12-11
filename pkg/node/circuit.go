// Copyright (C) 2026 The lapis-p2p Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package node

import (
	"context"
	"errors"
	"fmt"
	"io"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/omgitsyasir/lapis-p2p/pkg/events"
	"github.com/omgitsyasir/lapis-p2p/pkg/identity"
	"github.com/omgitsyasir/lapis-p2p/pkg/transport"
)

// Relay circuits through a peer-hosted relay server.
//
// A (requester) opens a ClassCircuit stream to host H with the frame
// {v:1, target:B}. H checks that relayServer is enabled, that A and B both
// have canRelay, that B is connected and that neither is at
// maxCircuitsPerPeer, then opens a ClassCircuit stream to B with
// {v:1, source:A}. B answers {} (or {error}), H answers A, and H splices the
// two streams. A runs the TLS client and B the TLS server of a normal,
// DeviceID-pinned peer connection over the splice, so H only ever sees
// ciphertext. The connection's transport is "relay" (rank 0); the upgrade
// loop keeps trying direct candidates and hole punching.

type circuitRequest struct {
	V      int               `json:"v"`
	Target identity.DeviceID `json:"target,omitzero"`
	Source identity.DeviceID `json:"source,omitzero"`
}

type circuitResponse struct {
	Error string `json:"error,omitempty"`
}

const circuitVersion = 1

// errCircuitRefused is the requester's view of any refusal by the host.
var errCircuitRefused = errors.New("circuit refused")

// circuit is one spliced pair of streams on the relay host.
type circuit struct {
	from, to identity.DeviceID
	a, b     transport.Stream
	bytes    atomic.Int64
	once     sync.Once
	done     chan struct{} // closed by close
}

func (c *circuit) close() {
	c.once.Do(func() {
		close(c.done)
		c.a.Close()
		c.b.Close()
	})
}

// rateLimiter paces the bytes of several streams to one shared rate: the
// relay server's maxBytesPerSec is an aggregate per requesting peer and
// direction, over all of that peer's circuits.
type rateLimiter struct {
	mu   sync.Mutex
	next time.Time // when the bytes accounted so far have been paid for
	refs int       // circuits using it (guarded by host.mu)
}

// wait accounts for n bytes at bps bytes/s and sleeps until the shared rate
// allows them, or done closes. Idle time earns no burst credit.
func (l *rateLimiter) wait(n int, bps int64, done <-chan struct{}) {
	if l == nil || bps <= 0 || n <= 0 {
		return
	}
	l.mu.Lock()
	now := time.Now()
	if l.next.Before(now) {
		l.next = now
	}
	l.next = l.next.Add(time.Duration(float64(n) / float64(bps) * float64(time.Second)))
	until := l.next
	l.mu.Unlock()
	d := time.Until(until)
	if d <= 0 {
		return
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
	case <-done:
	}
}

// relayLimiters returns the shared limiters of a requesting peer (bytes it
// sends, bytes sent to it) and a release func. Callers hold h.mu.
func (h *host) relayLimiters(from identity.DeviceID) (up, down *rateLimiter, release func()) {
	get := func(m map[identity.DeviceID]*rateLimiter) *rateLimiter {
		l := m[from]
		if l == nil {
			l = &rateLimiter{}
			m[from] = l
		}
		l.refs++
		return l
	}
	up, down = get(h.relayUp), get(h.relayDown)
	return up, down, func() {
		for _, m := range []map[identity.DeviceID]*rateLimiter{h.relayUp, h.relayDown} {
			if l := m[from]; l != nil {
				if l.refs--; l.refs <= 0 {
					delete(m, from)
				}
			}
		}
	}
}

// dialCircuit is the requester side, used by the node's dialer for
// circuit://<host DeviceID> candidates.
func (nw *network) dialCircuit(ctx context.Context, addr string, expect identity.DeviceID) (*transport.Conn, error) {
	hostID, err := identity.ParseDeviceID(strings.TrimPrefix(addr, transport.SchemeCircuit+"://"))
	if err != nil {
		return nil, fmt.Errorf("circuit: %s: %w", addr, err)
	}
	if hostID == expect {
		return nil, errors.New("circuit: the host is the target")
	}
	st, err := openCircuit(ctx, nw.peers.Conn(hostID), expect)
	if err != nil {
		return nil, fmt.Errorf("circuit via %s: %w", hostID.Short(), err)
	}
	c, err := nw.transport.DialRelayed(ctx, transport.NetConn(st, addr), expect)
	if err != nil {
		st.Close()
		return nil, fmt.Errorf("circuit via %s: %w", hostID.Short(), err)
	}
	return c, nil
}

// openCircuit asks the host on hc for a circuit to target and returns the
// stream once both the host and the target accepted it.
func openCircuit(ctx context.Context, hc *transport.Conn, target identity.DeviceID) (transport.Stream, error) {
	if hc == nil || hc.Err() != nil {
		return nil, errors.New("not connected to the relay host")
	}
	st, err := hc.OpenStream(ctx, transport.ClassCircuit)
	if err != nil {
		return nil, err
	}
	deadline := time.Now().Add(2 * hostHeaderTimeout)
	if d, ok := ctx.Deadline(); ok && d.Before(deadline) {
		deadline = d
	}
	st.SetDeadline(deadline)
	var resp circuitResponse
	if err := transport.WriteFrame(st, circuitRequest{V: circuitVersion, Target: target}); err != nil {
		st.Close()
		return nil, err
	}
	if err := transport.ReadFrame(st, &resp); err != nil {
		st.Close()
		return nil, err
	}
	if resp.Error != "" {
		st.Close()
		return nil, fmt.Errorf("%w: %s", errCircuitRefused, resp.Error)
	}
	st.SetDeadline(time.Time{})
	return st, nil
}

// serveCircuit handles a ClassCircuit stream: a request (we are the relay
// host) or an incoming circuit (we are the target).
func (h *host) serveCircuit(ctx context.Context, c *transport.Conn, st transport.Stream) {
	st.SetDeadline(time.Now().Add(hostHeaderTimeout))
	var req circuitRequest
	if err := transport.ReadFrame(st, &req); err != nil || req.V != circuitVersion {
		st.Close()
		return
	}
	switch {
	case !req.Source.IsEmpty():
		h.acceptCircuit(ctx, c, st, req.Source)
	case !req.Target.IsEmpty():
		h.relayCircuit(ctx, c, st, req.Target)
	default:
		st.Close()
	}
}

// acceptCircuit: the relay host delivers a circuit from source. The nested
// TLS handshake authenticates the real device; it must be the claimed one.
func (h *host) acceptCircuit(ctx context.Context, hc *transport.Conn, st transport.Stream, source identity.DeviceID) {
	if !h.nw.peers.IsTrusted(source) {
		transport.WriteFrame(st, circuitResponse{Error: "unknown peer"})
		st.Close()
		return
	}
	if err := transport.WriteFrame(st, circuitResponse{}); err != nil {
		st.Close()
		return
	}
	st.SetDeadline(time.Time{})
	conn, err := h.nw.transport.AcceptRelayed(ctx, transport.NetConn(st, transport.SchemeCircuit+"://"+hc.RemoteID().String()))
	if err != nil {
		st.Close()
		h.n.logger.Debug("circuit handshake failed", "via", hc.RemoteID(), "err", err)
		return
	}
	if conn.RemoteID() != source || !h.nw.peers.IsTrusted(source) {
		conn.Close("circuit source mismatch")
		return
	}
	h.nw.peers.Attach(conn)
}

func (h *host) relayDeny(st transport.Stream, from, to identity.DeviceID, reason string) {
	transport.WriteFrame(st, circuitResponse{Error: reason})
	st.Close()
	h.n.logger.Info("refused relay circuit", "from", from, "to", to, "reason", reason)
	h.n.bus.Publish(events.HostDenied, events.HostDeniedData{DeviceID: from.String(), Module: "relay", Reason: reason, Target: to.String()})
}

// relayCircuit: we are the relay host for a circuit from A to target.
func (h *host) relayCircuit(ctx context.Context, ac *transport.Conn, ast transport.Stream, target identity.DeviceID) {
	from := ac.RemoteID()
	cfg := h.n.snap.Load()
	if !h.n.perms(from).CanRelay {
		h.relayDeny(ast, from, target, "relay not available")
		return
	}
	bc := h.nw.peers.Conn(target)
	if target == from || !h.n.perms(target).CanRelay || bc == nil || bc.Err() != nil {
		h.relayDeny(ast, from, target, "target not reachable through this relay")
		return
	}
	limit := cfg.RelayServer.MaxCircuitsPerPeer
	h.mu.Lock()
	if h.perPeer[from] >= limit || h.perPeer[target] >= limit {
		h.mu.Unlock()
		h.relayDeny(ast, from, target, "too many circuits (maxCircuitsPerPeer "+strconv.Itoa(limit)+")")
		return
	}
	h.perPeer[from]++
	h.perPeer[target]++
	up, down, releaseLimits := h.relayLimiters(from)
	h.mu.Unlock()
	release := func() {
		h.mu.Lock()
		h.perPeer[from]--
		h.perPeer[target]--
		releaseLimits()
		h.mu.Unlock()
	}

	octx, cancel := context.WithTimeout(ctx, hostHeaderTimeout)
	bst, err := bc.OpenStream(octx, transport.ClassCircuit)
	cancel()
	if err != nil {
		release()
		h.relayDeny(ast, from, target, "target not reachable through this relay")
		return
	}
	bst.SetDeadline(time.Now().Add(hostHeaderTimeout))
	var resp circuitResponse
	if err := transport.WriteFrame(bst, circuitRequest{V: circuitVersion, Source: from}); err == nil {
		err = transport.ReadFrame(bst, &resp)
	}
	if err != nil || resp.Error != "" {
		bst.Close()
		release()
		h.relayDeny(ast, from, target, "target refused the circuit")
		return
	}
	if err := transport.WriteFrame(ast, circuitResponse{}); err != nil {
		bst.Close()
		ast.Close()
		release()
		return
	}
	ast.SetDeadline(time.Time{})
	bst.SetDeadline(time.Time{})

	cc := &circuit{from: from, to: target, a: ast, b: bst, done: make(chan struct{})}
	h.mu.Lock()
	h.circuits[cc] = struct{}{}
	h.mu.Unlock()
	h.n.bus.Publish(events.CircuitOpened, events.CircuitData{From: from.String(), To: target.String()})
	h.n.logger.Info("relay circuit opened", "from", from, "to", target)

	stop := context.AfterFunc(ctx, cc.close)
	bps := func() int64 { return h.n.snap.Load().RelayServer.MaxBytesPerSec } // applies live
	splice(ast, bst, &cc.bytes, cc.done, limited{down, bps}, limited{up, bps})
	stop()
	cc.close()
	h.mu.Lock()
	delete(h.circuits, cc)
	h.mu.Unlock()
	release()
	h.n.bus.Publish(events.CircuitClosed, events.CircuitData{From: from.String(), To: target.String(), Bytes: cc.bytes.Load()})
}

// revokeCircuits closes circuits whose ends lost canRelay.
func (h *host) revokeCircuits() {
	h.mu.Lock()
	var drop []*circuit
	for c := range h.circuits {
		if !h.n.perms(c.from).CanRelay || !h.n.perms(c.to).CanRelay {
			drop = append(drop, c)
		}
	}
	h.mu.Unlock()
	for _, c := range drop {
		c.close()
	}
}

// CircuitCount returns the number of circuits this device relays.
func (h *host) CircuitCount() int {
	h.mu.Lock()
	defer h.mu.Unlock()
	return len(h.circuits)
}

// limited is a direction's shared limiter and its current rate.
type limited struct {
	l   *rateLimiter
	bps func() int64
}

// splice copies both ways (half-closing like TCP) until both directions
// end; toA paces the b→a direction and toB the a→b one.
func splice(a, b transport.Stream, n *atomic.Int64, done <-chan struct{}, toA, toB limited) {
	var wg sync.WaitGroup
	cp := func(dst, src transport.Stream, lim limited) {
		copyLimited(dst, src, n, done, lim)
		if dst.CloseWrite() != nil {
			dst.Close()
		}
	}
	wg.Go(func() { cp(a, b, toA) })
	wg.Go(func() { cp(b, a, toB) })
	wg.Wait()
}

func copyLimited(dst io.Writer, src io.Reader, n *atomic.Int64, done <-chan struct{}, lim limited) {
	buf := make([]byte, 32<<10)
	for {
		bps := int64(0)
		if lim.bps != nil {
			bps = lim.bps()
		}
		k := len(buf)
		if bps > 0 && int64(k) > bps {
			k = int(max(bps, 1)) // pace in pieces of at most a second
		}
		k, err := src.Read(buf[:k])
		if k > 0 {
			if _, werr := dst.Write(buf[:k]); werr != nil {
				return
			}
			n.Add(int64(k))
			lim.l.wait(k, bps, done)
		}
		if err != nil {
			return
		}
	}
}
