// Copyright (C) 2026 The lapis-p2p Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package node

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"slices"
	"sync"
	"time"

	"github.com/omgitsyasir/lapis-p2p/pkg/config"
	"github.com/omgitsyasir/lapis-p2p/pkg/control"
	"github.com/omgitsyasir/lapis-p2p/pkg/events"
	"github.com/omgitsyasir/lapis-p2p/pkg/identity"
	"github.com/omgitsyasir/lapis-p2p/pkg/peers"
	"github.com/omgitsyasir/lapis-p2p/pkg/transport"
)

// ---- roles and permissions ----

// perms returns id's effective permissions under the running config. It
// takes no lock, so services may call it while a config change is applied.
func (n *Node) perms(id identity.DeviceID) config.Permissions {
	return n.snap.Load().Permissions(id)
}

// Permissions returns what a peer may use on this device.
func (n *Node) Permissions(id identity.DeviceID) config.Permissions { return n.perms(id) }

type remoteCallerKey struct{}

// withRemoteCaller marks ctx as a request from an admin peer.
func withRemoteCaller(ctx context.Context, id identity.DeviceID) context.Context {
	return context.WithValue(ctx, remoteCallerKey{}, id)
}

// remoteCaller returns the admin peer a request came from, if any.
func remoteCaller(ctx context.Context) (identity.DeviceID, bool) {
	id, ok := ctx.Value(remoteCallerKey{}).(identity.DeviceID)
	return id, ok
}

func errAdminLocalOnly(caller identity.DeviceID) error {
	return control.Errorf(control.CodeForbidden, "admin roles can only be granted or revoked through this device's local control socket (request from remote admin %s)", caller.Short())
}

// PeerRoleParams sets a peer's role.
type PeerRoleParams struct {
	Peer string `json:"peer" desc:"Peer DeviceID, short ID or name."`
	Role string `json:"role" enum:"restricted,full,admin"`
}

// PeerSetParams changes a peer's settings; absent fields stay as they are.
type PeerSetParams struct {
	Peer       string           `json:"peer" desc:"Peer DeviceID, short ID or name."`
	Name       *string          `json:"name,omitempty"`
	Introducer *bool            `json:"introducer,omitempty"`
	AutoAccept *bool            `json:"autoAccept,omitempty"`
	Overrides  map[string]*bool `json:"overrides,omitempty" desc:"canDiscover, canRelay, canExit, allowLAN, autoAcceptTransfers: true or false sets the override, null removes it (back to the role default)."`
}

// PeerRefParams names a peer by DeviceID, short ID or name.
type PeerRefParams struct {
	Peer string `json:"peer" desc:"Peer DeviceID, short ID or name."`
}

// PeerCallParams are the parameters of v1.peer.call: a control method to run on a
// peer that gave this device the admin role.
type PeerCallParams struct {
	Peer   string          `json:"peer" desc:"Peer DeviceID, short ID or name; it must have given this device the admin role."`
	Method string          `json:"method" desc:"Control method to run there, e.g. v1.status."`
	Params json.RawMessage `json:"params,omitempty"`
}

func (n *Node) peerRef(ref string) (identity.DeviceID, error) {
	id, ok := n.resolvePeer(ref)
	if !ok {
		return id, control.Errorf(control.CodeInvalidParams, "unknown or ambiguous peer %q", ref)
	}
	return id, nil
}

func peerMethods(n *Node) []control.Method {
	return []control.Method{
		control.Typed("v1.peer.role", "Set a peer's role (restricted, full or admin). Admin can be granted or revoked only through the local control socket.", func(ctx context.Context, p PeerRoleParams) (peers.Status, error) {
			id, err := n.peerRef(p.Peer)
			if err != nil {
				return peers.Status{}, err
			}
			if !slices.Contains(config.Roles, p.Role) {
				return peers.Status{}, control.Errorf(control.CodeInvalidParams, "role must be one of %v", config.Roles)
			}
			if caller, remote := remoteCaller(ctx); remote && (p.Role == config.RoleAdmin || n.perms(id).Admin) {
				return peers.Status{}, errAdminLocalOnly(caller)
			}
			err = n.editConfig(ctx, "rpc", func(c *config.Config) (*config.Config, error) {
				return c.UpdatePeer(id, func(pc *config.PeerConfig) error {
					pc.Role = p.Role
					pc.IntroducedBy = identity.DeviceID{} // edited here: pinned
					return nil
				})
			})
			if err != nil {
				return peers.Status{}, rpcErr(err)
			}
			return n.peerStatus(id), nil
		}),
		control.Typed("v1.peer.set", "Change a peer's name, introducer flag, autoAccept or capability overrides.", func(ctx context.Context, p PeerSetParams) (peers.Status, error) {
			id, err := n.peerRef(p.Peer)
			if err != nil {
				return peers.Status{}, err
			}
			err = n.editConfig(ctx, "rpc", func(c *config.Config) (*config.Config, error) {
				return c.UpdatePeer(id, func(pc *config.PeerConfig) error {
					pc.IntroducedBy = identity.DeviceID{} // edited here: pinned
					if p.Name != nil {
						pc.Name = *p.Name
					}
					if p.Introducer != nil {
						pc.Introducer = *p.Introducer
					}
					if p.AutoAccept != nil {
						pc.AutoAccept = *p.AutoAccept
					}
					if len(p.Overrides) > 0 && pc.Overrides == nil {
						pc.Overrides = &config.PeerOverrides{}
					}
					for k, v := range p.Overrides {
						f, err := pc.Overrides.Field(k)
						if err != nil {
							return err
						}
						*f = v
					}
					return nil
				})
			})
			if err != nil {
				return peers.Status{}, rpcErr(err)
			}
			return n.peerStatus(id), nil
		}),
		control.Typed("v1.peer.permissions", "What a peer may use on this device: its role and overrides combined with the enabled host modules.", func(ctx context.Context, p PeerRefParams) (config.Permissions, error) {
			id, err := n.peerRef(p.Peer)
			if err != nil {
				return config.Permissions{}, err
			}
			return n.perms(id), nil
		}),
		control.Typed("v1.peer.call", "Run a control method on a peer that made this device an admin, over the peer connection.", func(ctx context.Context, p PeerCallParams) (json.RawMessage, error) {
			if caller, remote := remoteCaller(ctx); remote {
				return nil, control.Errorf(control.CodeForbidden, "remote admin %s may not chain calls to other peers", caller.Short())
			}
			id, err := n.peerRef(p.Peer)
			if err != nil {
				return nil, err
			}
			if p.Method == "" {
				return nil, control.Errorf(control.CodeInvalidParams, "method is required")
			}
			cl, err := n.RemoteClient(ctx, id)
			if err != nil {
				return nil, control.Errorf(control.CodeUnavailable, "%v", err)
			}
			defer cl.Close()
			var params any
			if len(p.Params) > 0 {
				params = p.Params
			}
			var out json.RawMessage
			if err := cl.Call(ctx, p.Method, params, &out); err != nil {
				return nil, err
			}
			if out == nil {
				out = json.RawMessage("null")
			}
			return out, nil
		}),
	}
}

// rpcErr keeps *control.Error values and reports anything else as invalid params.
func rpcErr(err error) error {
	var re *control.Error
	if errors.As(err, &re) {
		return re
	}
	return invalid(err)
}

// ---- remote administration ----

// RemoteClient opens a JSON-RPC session with a peer that made this device an
// admin, over a dedicated stream of the peer connection (dialing on demand).
// The peer checks the role on every request. Close the client when done.
func (n *Node) RemoteClient(ctx context.Context, id identity.DeviceID) (*control.Client, error) {
	m := n.Peers()
	if m == nil {
		return nil, errors.New("networking is not running")
	}
	wctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	c, err := m.WaitConn(wctx, id)
	cancel()
	if err != nil {
		return nil, err
	}
	st, err := c.OpenStream(ctx, transport.ClassAdmin)
	if err != nil {
		return nil, err
	}
	return control.NewClient(transport.NetConn(st, "admin://"+id.String())), nil
}

// admin serves remote JSON-RPC to admin peers.
type admin struct {
	n    *Node
	once sync.Once
	srv  *control.Server

	mu       sync.Mutex
	sessions map[transport.Stream]identity.DeviceID
}

// server builds, on first use, a server over a copy of the node's methods
// that re-checks the caller's role on every request, refuses v1.peer.call
// and records an admin.request event.
func (a *admin) server() *control.Server {
	a.once.Do(func() {
		a.n.controlServer() // make sure built-in methods exist on the node's mux
		mux := control.NewMux()
		for _, m := range a.n.mux.Methods() {
			switch m.Name {
			case "v1.methods", "v1.events.subscribe", "v1.events.unsubscribe":
				continue // NewServer registers its own
			}
			h := m.Handler
			name := m.Name
			m.Handler = func(ctx context.Context, raw json.RawMessage) (any, error) {
				id, _ := remoteCaller(ctx)
				if !a.n.perms(id).Admin {
					err := control.Errorf(control.CodeForbidden, "%s is not an admin of this device", id.Short())
					a.n.bus.Publish(events.AdminRequest, events.AdminRequestData{DeviceID: id.String(), Method: name, Error: err.Message})
					return nil, err
				}
				a.n.bus.Publish(events.AdminRequest, events.AdminRequestData{DeviceID: id.String(), Method: name, Allowed: true})
				return h(ctx, raw)
			}
			mux.Register(m)
		}
		a.srv = control.NewServer(mux, a.n.bus, a.n.logger.With("component", "admin"))
	})
	return a.srv
}

// serve handles one admin stream from c's peer.
func (a *admin) serve(ctx context.Context, c *transport.Conn, st transport.Stream) {
	id := c.RemoteID()
	if !a.n.perms(id).Admin {
		a.n.bus.Publish(events.HostDenied, events.HostDeniedData{DeviceID: id.String(), Module: "admin", Reason: "not an admin"})
		refuseRPC(st, control.Errorf(control.CodeForbidden, "%s is not an admin of this device", id.Short()))
		return
	}
	a.mu.Lock()
	a.sessions[st] = id
	a.mu.Unlock()
	defer func() {
		a.mu.Lock()
		delete(a.sessions, st)
		a.mu.Unlock()
	}()
	a.server().ServeConn(withRemoteCaller(ctx, id), transport.NetConn(st, "admin://"+id.String()))
}

// revoke closes sessions of peers that are no longer admins (role changed
// or peer removed), which also ends their event subscriptions.
func (a *admin) revoke() {
	a.mu.Lock()
	defer a.mu.Unlock()
	for st, id := range a.sessions {
		if !a.n.perms(id).Admin {
			st.Close()
			delete(a.sessions, st)
		}
	}
}

// refuseRPC answers every request on st with err until the peer closes it.
func refuseRPC(st transport.Stream, err *control.Error) {
	defer st.Close()
	st.SetDeadline(time.Now().Add(30 * time.Second))
	sc := bufio.NewScanner(st)
	sc.Buffer(make([]byte, 0, 4096), control.MaxMessageSize)
	enc := json.NewEncoder(st)
	for sc.Scan() {
		var req struct {
			ID json.RawMessage `json:"id"`
		}
		if json.Unmarshal(sc.Bytes(), &req) != nil || len(req.ID) == 0 {
			continue
		}
		if enc.Encode(control.Response{JSONRPC: control.JSONRPCVersion, ID: req.ID, Error: err}) != nil {
			return
		}
	}
}
