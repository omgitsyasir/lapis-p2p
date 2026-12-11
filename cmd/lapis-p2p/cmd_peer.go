// Copyright (C) 2026 The lapis-p2p Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"strconv"
	"strings"

	"github.com/omgitsyasir/lapis-p2p/pkg/config"
	"github.com/omgitsyasir/lapis-p2p/pkg/identity"
	"github.com/omgitsyasir/lapis-p2p/pkg/node"
	"github.com/omgitsyasir/lapis-p2p/pkg/peers"
)

// PeerCmd manages one peer's role, capabilities and remote administration.
type PeerCmd struct {
	Role        PeerRoleCmd        `cmd:"" help:"Set a peer's role: restricted (default), full or admin. Admin is only accepted from this device."`
	Set         PeerSetCmd         `cmd:"" help:"Change a peer's name, introducer flag, auto-accept or capability overrides."`
	Permissions PeerPermissionsCmd `cmd:"" help:"Show what a peer may use on this device."`
	Call        PeerCallCmd        `cmd:"" help:"Run a control method on a peer that made this device an admin."`
}

type PeerRoleCmd struct {
	Peer string `arg:"" help:"Peer DeviceID, short ID or name."`
	Role string `arg:"" enum:"restricted,full,admin" help:"restricted, full or admin."`
}

func (c *PeerRoleCmd) Run(app *App) error {
	var st peers.Status
	err := peersEdit(app, "v1.peer.role", node.PeerRoleParams{Peer: c.Peer, Role: c.Role}, &st, func(cfg *config.Config) (*config.Config, error) {
		id, err := findPeer(cfg, c.Peer)
		if err != nil {
			return nil, err
		}
		out, err := cfg.UpdatePeer(id, func(p *config.PeerConfig) error { p.Role = c.Role; return nil })
		if err == nil {
			p, _ := out.Peer(id)
			st = peers.StatusFromConfig(p)
		}
		return out, err
	})
	if err != nil {
		return err
	}
	return app.output(st, func(w io.Writer) { fmt.Fprintf(w, "%s is now %s\n", peerLabel(st), st.Role) })
}

type PeerSetCmd struct {
	Peer       string   `arg:"" help:"Peer DeviceID, short ID or name."`
	Name       *string  `help:"New display name."`
	Introducer *bool    `help:"Add the peers this one introduces (as restricted); --introducer=false to stop." negatable:""`
	AutoAccept *bool    `help:"Accept transfers from this peer without asking." negatable:""`
	Override   []string `help:"Capability override name=true|false|default (canDiscover, canRelay, canExit, allowLAN, autoAcceptTransfers); repeatable." placeholder:"NAME=VALUE"`
}

func (c *PeerSetCmd) Run(app *App) error {
	ov := map[string]*bool{}
	for _, o := range c.Override {
		k, v, ok := strings.Cut(o, "=")
		if !ok {
			return &exitErr{code: ExitUsage, kind: "usage", err: fmt.Errorf("--override %q: want name=true|false|default", o)}
		}
		switch v {
		case "default", "":
			ov[k] = nil
		default:
			b, err := strconv.ParseBool(v)
			if err != nil {
				return &exitErr{code: ExitUsage, kind: "usage", err: fmt.Errorf("--override %q: want name=true|false|default", o)}
			}
			ov[k] = &b
		}
	}
	params := node.PeerSetParams{Peer: c.Peer, Name: c.Name, Introducer: c.Introducer, AutoAccept: c.AutoAccept}
	if len(ov) > 0 {
		params.Overrides = ov
	}
	var st peers.Status
	err := peersEdit(app, "v1.peer.set", params, &st, func(cfg *config.Config) (*config.Config, error) {
		id, err := findPeer(cfg, c.Peer)
		if err != nil {
			return nil, err
		}
		out, err := cfg.UpdatePeer(id, func(p *config.PeerConfig) error {
			if c.Name != nil {
				p.Name = *c.Name
			}
			if c.Introducer != nil {
				p.Introducer = *c.Introducer
			}
			if c.AutoAccept != nil {
				p.AutoAccept = *c.AutoAccept
			}
			if len(ov) > 0 && p.Overrides == nil {
				p.Overrides = &config.PeerOverrides{}
			}
			for k, v := range ov {
				f, err := p.Overrides.Field(k)
				if err != nil {
					return err
				}
				*f = v
			}
			return nil
		})
		if err == nil {
			p, _ := out.Peer(id)
			st = peers.StatusFromConfig(p)
		}
		return out, err
	})
	if err != nil {
		return err
	}
	return app.output(st, func(w io.Writer) { fmt.Fprintf(w, "Updated %s\n", peerLabel(st)) })
}

type PeerPermissionsCmd struct {
	Peer string `arg:"" help:"Peer DeviceID, short ID or name."`
}

func (c *PeerPermissionsCmd) Run(app *App) error {
	var p config.Permissions
	ctx := context.Background()
	if cl, err := app.dial(ctx); err == nil {
		defer cl.Close()
		if err := cl.Call(ctx, "v1.peer.permissions", node.PeerRefParams{Peer: c.Peer}, &p); err != nil {
			return err
		}
	} else {
		cfg, err := loadProfileConfig(app)
		if err != nil {
			return err
		}
		id, err := findPeer(cfg, c.Peer)
		if err != nil {
			return &exitErr{code: ExitInvalidConfig, kind: "invalid", err: err}
		}
		p = cfg.Permissions(id)
	}
	return app.output(p, func(w io.Writer) {
		yn := func(b bool) string {
			if b {
				return "yes"
			}
			return "no"
		}
		fmt.Fprintf(w, "Peer:                  %s\nRole:                  %s\n", p.DeviceID, p.Role)
		fmt.Fprintf(w, "All services/shares:   %s\nDiscovery server:      %s\nRelay server:          %s\n", yn(p.AllServices), yn(p.CanDiscover), yn(p.CanRelay))
		fmt.Fprintf(w, "Exit node:             %s\nExit to LAN:           %s\nAuto-accept transfers: %s\nRemote admin:          %s\n", yn(p.CanExit), yn(p.AllowLAN), yn(p.AutoAcceptTransfers), yn(p.Admin))
	})
}

type PeerCallCmd struct {
	Peer   string `arg:"" help:"Peer DeviceID, short ID or name; it must have given this device the admin role."`
	Method string `arg:"" help:"Control method, e.g. v1.status."`
	Params string `arg:"" optional:"" help:"Params as a JSON object."`
}

func (c *PeerCallCmd) Run(app *App) error {
	ctx := context.Background()
	cl, err := app.dial(ctx)
	if err != nil {
		return err
	}
	defer cl.Close()
	params := node.PeerCallParams{Peer: c.Peer, Method: c.Method}
	if c.Params != "" {
		if !json.Valid([]byte(c.Params)) {
			return &exitErr{code: ExitUsage, kind: "usage", err: fmt.Errorf("params must be JSON")}
		}
		params.Params = json.RawMessage(c.Params)
	}
	var out json.RawMessage
	if err := cl.Call(ctx, "v1.peer.call", params, &out); err != nil {
		return err
	}
	if app.JSON {
		_, err := fmt.Fprintf(app.stdout, "%s\n", out)
		return err
	}
	var v any
	json.Unmarshal(out, &v)
	b, _ := json.MarshalIndent(v, "", "  ")
	_, err = fmt.Fprintf(app.stdout, "%s\n", b)
	return err
}

// ExitCmd selects the exit peer for the proxy (needs the daemon).
type ExitCmd struct {
	Use    ExitUseCmd    `cmd:"" help:"Send proxy traffic outside the mesh through a peer's exit node, or 'off'."`
	Status ExitStatusCmd `cmd:"" default:"withargs" help:"Show the selected exit peer and peers offering one."`
}

type ExitUseCmd struct {
	Peer string `arg:"" help:"Peer DeviceID, short ID or name, or off."`
}

func (c *ExitUseCmd) Run(app *App) error {
	return exitCall(app, "v1.exit.use", node.ExitUseParams{Peer: c.Peer})
}

type ExitStatusCmd struct{}

func (c *ExitStatusCmd) Run(app *App) error { return exitCall(app, "v1.exit.status", nil) }

func exitCall(app *App, method string, params any) error {
	ctx := context.Background()
	cl, err := app.dial(ctx)
	if err != nil {
		return err
	}
	defer cl.Close()
	var st node.ExitStatus
	if err := cl.Call(ctx, method, params, &st); err != nil {
		return err
	}
	return app.output(st, func(w io.Writer) {
		switch {
		case st.Peer == "":
			fmt.Fprintln(w, "Exit node: off (destinations outside the mesh are refused)")
		case st.Offered:
			fmt.Fprintf(w, "Exit node: %s (%s), available\n", dash(st.Name), st.Peer)
		default:
			fmt.Fprintf(w, "Exit node: %s (%s), not offered to this device right now\n", dash(st.Name), st.Peer)
		}
		if !st.Compiled {
			fmt.Fprintln(w, "This build has no proxy support (build tag proxy).")
		}
		if st.Proxy != "" {
			fmt.Fprintf(w, "Proxy: %s\n", st.Proxy)
		}
		fmt.Fprintf(w, "Peers offering an exit node: %d\n", len(st.Available))
		for _, a := range st.Available {
			fmt.Fprintf(w, "  %s\n", a)
		}
	})
}

// findPeer resolves a DeviceID, short ID or name (case-insensitive) offline.
func findPeer(cfg *config.Config, ref string) (identity.DeviceID, error) {
	if id, err := identity.ParseDeviceID(ref); err == nil {
		if _, ok := cfg.Peer(id); ok {
			return id, nil
		}
		return id, fmt.Errorf("%w: %s", config.ErrPeerNotFound, id)
	}
	var found []identity.DeviceID
	for _, p := range cfg.Peers {
		if strings.EqualFold(p.Name, ref) || strings.EqualFold(p.DeviceID.Short().String(), ref) {
			found = append(found, p.DeviceID)
		}
	}
	if len(found) != 1 {
		return identity.DeviceID{}, fmt.Errorf("unknown or ambiguous peer %q", ref)
	}
	return found[0], nil
}

func peerLabel(st peers.Status) string {
	if st.Name != "" {
		return st.Name
	}
	return st.DeviceID
}
