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
}

func (c *circuit) close() {
	c.once.Do(func() {
		c.a.Close()
		c.b.Close()
	})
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
	h.mu.Unlock()
	release := func() {
		h.mu.Lock()
		h.perPeer[from]--
		h.perPeer[target]--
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

	cc := &circuit{from: from, to: target, a: ast, b: bst}
	h.mu.Lock()
	h.circuits[cc] = struct{}{}
	h.mu.Unlock()
	h.n.bus.Publish(events.CircuitOpened, events.CircuitData{From: from.String(), To: target.String()})
	h.n.logger.Info("relay circuit opened", "from", from, "to", target)

	stop := context.AfterFunc(ctx, cc.close)
	splice(ast, bst, cfg.RelayServer.MaxBytesPerSec, &cc.bytes)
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

// splice copies both ways (half-closing like TCP) until both directions
// end, optionally capped at bps bytes per second per direction.
func splice(a, b transport.Stream, bps int64, n *atomic.Int64) {
	var wg sync.WaitGroup
	cp := func(dst, src transport.Stream) {
		copyLimited(dst, src, bps, n)
		if dst.CloseWrite() != nil {
			dst.Close()
		}
	}
	wg.Go(func() { cp(a, b) })
	wg.Go(func() { cp(b, a) })
	wg.Wait()
}

func copyLimited(dst io.Writer, src io.Reader, bps int64, n *atomic.Int64) {
	buf := make([]byte, 32<<10)
	if bps > 0 && int64(len(buf)) > bps {
		buf = buf[:max(bps, 1)]
	}
	start := time.Now()
	var total int64
	for {
		k, err := src.Read(buf)
		if k > 0 {
			if _, werr := dst.Write(buf[:k]); werr != nil {
				return
			}
			total += int64(k)
			n.Add(int64(k))
			if bps > 0 {
				// Sleep until the average rate since start is back under bps.
				if ahead := time.Duration(float64(total)/float64(bps)*float64(time.Second)) - time.Since(start); ahead > 0 {
					time.Sleep(ahead)
				}
			}
		}
		if err != nil {
			return
		}
	}
}
