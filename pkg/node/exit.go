// Copyright (C) 2026 The lapis-p2p Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package node

import (
	"context"
	"fmt"
	"net"
	"strconv"

	"github.com/omgitsyasir/lapis-p2p/pkg/capabilities"
	"github.com/omgitsyasir/lapis-p2p/pkg/config"
	"github.com/omgitsyasir/lapis-p2p/pkg/control"
	"github.com/omgitsyasir/lapis-p2p/pkg/events"
	"github.com/omgitsyasir/lapis-p2p/pkg/identity"
	"github.com/omgitsyasir/lapis-p2p/pkg/proxy"
	"github.com/omgitsyasir/lapis-p2p/pkg/transport"
)

// exitCompiled reports whether this build can serve as an exit node.
func exitCompiled() bool { return capabilities.Has("proxy") }

// serveExit handles one exit stream from c's peer.
func (h *host) serveExit(ctx context.Context, c *transport.Conn, st transport.Stream) {
	id := c.RemoteID()
	p := h.n.perms(id)
	if !p.CanExit {
		h.n.bus.Publish(events.HostDenied, events.HostDeniedData{DeviceID: id.String(), Module: "exit", Reason: "exit node not available"})
		proxy.RefuseExit(st, "exit node not available", proxy.ExitCodeNotAllowed)
		return
	}
	h.mu.Lock()
	h.exits[st] = exitSession{id: id, lan: p.AllowLAN}
	h.mu.Unlock()
	defer func() {
		h.mu.Lock()
		delete(h.exits, st)
		h.mu.Unlock()
	}()
	opts := proxy.ExitOptions{
		AllowLAN: p.AllowLAN,
		Resolve:  h.n.testResolver,
		Logger:   h.n.logger.With("component", "exit"),
		OnDenied: func(req proxy.ExitRequest, reason string) {
			h.n.bus.Publish(events.HostDenied, events.HostDeniedData{DeviceID: id.String(), Module: "exit", Reason: reason, Target: net.JoinHostPort(req.Host, strconv.Itoa(int(req.Port)))})
		},
	}
	if err := proxy.ServeExit(ctx, st, opts); err != nil {
		h.n.logger.Debug("exit request ended", "device", id, "err", err)
	}
}

type exitSession struct {
	id  identity.DeviceID
	lan bool // opened while the peer had allowLAN
}

// revokeExits closes exit connections of peers that lost canExit, or lost
// allowLAN while their connection was opened with it.
func (h *host) revokeExits() {
	h.mu.Lock()
	defer h.mu.Unlock()
	for st, s := range h.exits {
		if p := h.n.perms(s.id); !p.CanExit || (s.lan && !p.AllowLAN) {
			st.Close()
			delete(h.exits, st)
		}
	}
}

// DialExit connects to host:port through the selected exit peer.
func (b *proxyBackend) DialExit(ctx context.Context, host string, port uint16) (net.Conn, error) {
	return b.n.dialExit(ctx, host, port)
}

func (n *Node) dialExit(ctx context.Context, host string, port uint16) (net.Conn, error) {
	exit := n.snap.Load().Proxy.Exit
	nw := n.network()
	if exit.IsEmpty() || nw == nil {
		return nil, proxy.ErrNoExit
	}
	c, err := nw.peers.WaitConn(ctx, exit)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", proxy.ErrExitUnreachable, err)
	}
	st, err := c.OpenStream(ctx, transport.ClassExit)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", proxy.ErrExitUnreachable, err)
	}
	return proxy.ExitHandshake(st, host, port, "exit://"+exit.String()+"/"+net.JoinHostPort(host, strconv.Itoa(int(port))))
}

// OpenExitUDP opens a UDP association through the selected exit peer.
func (b *proxyBackend) OpenExitUDP(ctx context.Context) (*proxy.ExitUDPConn, error) {
	return b.n.OpenExitUDP(ctx)
}

// OpenExitUDP opens a UDP association through the selected exit peer:
// datagrams addressed per packet (names are resolved by the exit node),
// subject to the exit node's rules. For embedders and the proxy's SOCKS5
// UDP ASSOCIATE.
func (n *Node) OpenExitUDP(ctx context.Context) (*proxy.ExitUDPConn, error) {
	exit := n.snap.Load().Proxy.Exit
	nw := n.network()
	if exit.IsEmpty() || nw == nil {
		return nil, proxy.ErrNoExit
	}
	c, err := nw.peers.WaitConn(ctx, exit)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", proxy.ErrExitUnreachable, err)
	}
	st, err := c.OpenStream(ctx, transport.ClassExit)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", proxy.ErrExitUnreachable, err)
	}
	return proxy.ExitUDPHandshake(st)
}

// DialExit connects to host:port (a name or IP literal; names are resolved
// by the exit node) through the selected exit peer, for embedders that do
// not go through the loopback proxy.
func (n *Node) DialExit(ctx context.Context, host string, port uint16) (net.Conn, error) {
	return n.dialExit(ctx, host, port)
}

// ExitUseParams selects the exit peer.
type ExitUseParams struct {
	Peer string `json:"peer" desc:"Peer DeviceID, short ID or name; \"off\" or empty to stop using an exit node."`
	ConfigCAS
}

// ExitUseResult is the result of v1.exit.use.
type ExitUseResult struct {
	ExitStatus
	ConfigVersioned
}

// ExitStatus is the result of v1.exit.use and v1.exit.status.
type ExitStatus struct {
	Peer      string   `json:"peer,omitempty" desc:"Selected exit peer."`
	Name      string   `json:"name,omitempty"`
	Offered   bool     `json:"offered" desc:"The selected peer currently offers its exit node to this device."`
	Available []string `json:"available" desc:"Connected peers that offer this device an exit node."`
	Proxy     string   `json:"proxy,omitempty" desc:"Bound proxy address that carries exit traffic, when running."`
	Compiled  bool     `json:"compiled" desc:"This build has the proxy (and exit node) support."`
}

func (n *Node) exitStatus() ExitStatus {
	cfg := n.snap.Load()
	st := ExitStatus{Available: []string{}, Compiled: exitCompiled()}
	nw := n.network()
	if nw != nil {
		for id, o := range nw.host.Offers() {
			if o.Exit {
				st.Available = append(st.Available, id.String())
			}
		}
		if nw.proxy != nil {
			st.Proxy = nw.proxy.Addr()
		}
	}
	if e := cfg.Proxy.Exit; !e.IsEmpty() {
		p, _ := cfg.Peer(e)
		st.Peer, st.Name = e.String(), p.Name
		if nw != nil {
			st.Offered = nw.host.Offers()[e].Exit
		}
	}
	return st
}

func exitMethods(n *Node) []control.Method {
	return []control.Method{
		control.Typed("v1.exit.use", "Send proxy traffic for destinations outside the mesh through a peer's exit node (persisted as proxy.exit), or stop with \"off\".", func(ctx context.Context, p ExitUseParams) (ExitUseResult, error) {
			var id identity.DeviceID
			if p.Peer != "" && p.Peer != "off" {
				var err error
				if id, err = n.peerRef(p.Peer); err != nil {
					return ExitUseResult{}, err
				}
			}
			version, err := n.editTyped(ctx, p.IfVersion, func(c *config.Config) (*config.Config, error) {
				out := c.Clone()
				out.Proxy.Exit = id
				return out, out.Validate()
			})
			if err != nil {
				return ExitUseResult{}, err
			}
			return ExitUseResult{ExitStatus: n.exitStatus(), ConfigVersioned: ConfigVersioned{ConfigVersion: version}}, nil
		}),
		control.Typed("v1.exit.status", "The selected exit peer and the peers offering one.", func(context.Context, struct{}) (ExitStatus, error) {
			return n.exitStatus(), nil
		}),
	}
}
