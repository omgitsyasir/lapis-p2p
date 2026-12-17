// Copyright (C) 2026 The lapis-p2p Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package node

import (
	"cmp"
	"context"
	"fmt"
	"slices"

	"github.com/omgitsyasir/lapis-p2p/pkg/config"
	"github.com/omgitsyasir/lapis-p2p/pkg/control"
	"github.com/omgitsyasir/lapis-p2p/pkg/events"
	"github.com/omgitsyasir/lapis-p2p/pkg/services"
)

// editConfig applies f to a copy of the config and saves it, serialised
// with other node-initiated edits.
func (n *Node) editConfig(ctx context.Context, source string, f func(*config.Config) (*config.Config, error)) error {
	n.pairMu.Lock()
	defer n.pairMu.Unlock()
	c, err := f(n.Config())
	if err != nil {
		return err
	}
	return n.setConfig(ctx, c, source)
}

// editRPC is editConfig for RPC handlers: an error from f (the edit itself
// is invalid) is an invalid-params error. Every read-modify-write of the
// config goes through editConfig, so concurrent edits (RPC, pairing,
// introducers) never overwrite each other.
func (n *Node) editRPC(ctx context.Context, f func(*config.Config) (*config.Config, error)) error {
	var editErr error
	err := n.editConfig(ctx, "rpc", func(c *config.Config) (*config.Config, error) {
		next, err := f(c)
		editErr = err
		return next, err
	})
	if editErr != nil {
		return fail(editErr, control.ReasonInvalid)
	}
	return fail(err, "")
}

func (n *Node) servicesList() ServicesList {
	cfg := n.Config()
	out := ServicesList{Exposed: cfg.Services, Available: []RemoteServices{}, Forwards: []services.ForwardStatus{}}
	nw := n.network()
	if nw == nil {
		return out
	}
	for id, s := range nw.services.RemoteAll() {
		p, _ := cfg.Peer(id)
		out.Available = append(out.Available, RemoteServices{DeviceID: id.String(), Name: p.Name, Services: s})
	}
	slices.SortFunc(out.Available, func(a, b RemoteServices) int {
		if a.DeviceID < b.DeviceID {
			return -1
		}
		return 1
	})
	out.Forwards = nw.services.Forwards()
	return out
}

func (n *Node) connectForward(ctx context.Context, p ConnectParams) (services.ForwardStatus, error) {
	nw := n.network()
	if nw == nil {
		return services.ForwardStatus{}, errNotRunning()
	}
	id, ok := n.resolvePeer(p.Peer)
	if !ok {
		return services.ForwardStatus{}, errUnknownPeer(p.Peer)
	}
	f := config.ForwardConfig{Peer: id, Service: p.Service, Protocols: p.Protocols, Listen: p.Listen, ConnectTimeoutSeconds: p.ConnectTimeoutSeconds, Mode: p.Mode}
	var entry *events.ServiceEntry
	if entries, ok := nw.services.Remote(id); ok {
		if i := slices.IndexFunc(entries, func(e events.ServiceEntry) bool { return e.Name == p.Service }); i >= 0 {
			entry = &entries[i]
		}
	}
	if len(f.Protocols) == 0 {
		f.Protocols = []string{"tcp"}
		if entry != nil {
			f.Protocols = entry.Protocols
		}
	}
	if f.Listen == "" {
		if entry == nil {
			return services.ForwardStatus{}, errInvalid("%s has not announced service %q to this device (yet); pass listen explicitly", id.Short(), p.Service)
		}
		f.Listen = fmt.Sprintf("127.0.0.1:%d", entry.Port)
		if entry.Count > 1 {
			f.Listen += fmt.Sprintf("-%d", int(entry.Port)+entry.Count-1)
		}
	}
	probe := config.Default()
	probe.Forwards = []config.ForwardConfig{f}
	if err := probe.Validate(); err != nil {
		return services.ForwardStatus{}, fail(err, control.ReasonInvalid)
	}
	if !p.Persist {
		st, err := nw.services.Connect(f)
		if err != nil {
			return st, fail(err, services.BindFailureReason(err))
		}
		return st, nil
	}
	if _, first, _, _ := config.ParsePortRange(f.Listen); first == 0 {
		return services.ForwardStatus{}, errInvalid("persisted forwards need a fixed port")
	}
	if err := n.editConfig(ctx, "rpc", func(c *config.Config) (*config.Config, error) {
		c = c.Clone()
		c.Forwards = append(c.Forwards, f)
		return c, nil
	}); err != nil {
		return services.ForwardStatus{}, fail(err, control.ReasonInvalid)
	}
	st, ok := nw.services.PersistedStatus(f)
	if !ok {
		return st, control.ReasonError(control.ReasonInternal, "forward saved but not found")
	}
	if st.Error != "" {
		return st, control.ReasonError(cmp.Or(st.ErrorReason, control.ReasonBindFailed), "saved, but not bound yet (retried every 30s): %s", st.Error)
	}
	return st, nil
}

func (n *Node) disconnectForward(ctx context.Context, id string) (OK, error) {
	nw := n.network()
	if nw == nil {
		return OK{}, errNotRunning()
	}
	if cfg, persisted, ok := nw.services.Lookup(id); ok && persisted {
		err := n.editConfig(ctx, "rpc", func(c *config.Config) (*config.Config, error) {
			c = c.Clone()
			c.Forwards = slices.DeleteFunc(c.Forwards, func(f config.ForwardConfig) bool { return services.SameForward(f, cfg) })
			return c, nil
		})
		return OK{err == nil}, fail(err, "")
	}
	if _, _, err := nw.services.Disconnect(id); err != nil {
		return OK{}, fail(err, control.ReasonNotFound)
	}
	return OK{true}, nil
}
