// Copyright (C) 2026 The lapis-p2p Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"text/tabwriter"

	"github.com/omgitsyasir/lapis-p2p/internal/lockfile"
	"github.com/omgitsyasir/lapis-p2p/pkg/config"
	"github.com/omgitsyasir/lapis-p2p/pkg/identity"
	"github.com/omgitsyasir/lapis-p2p/pkg/node"
	"github.com/omgitsyasir/lapis-p2p/pkg/peers"
)

// PeersCmd manages trusted peers. With a running daemon, changes go through
// it and apply live; otherwise the config file is edited under the profile lock.
type PeersCmd struct {
	List   PeersListCmd   `cmd:"" default:"withargs" help:"List trusted peers and their connection state."`
	Add    PeersAddCmd    `cmd:"" help:"Trust a peer by DeviceID."`
	Remove PeersRemoveCmd `cmd:"" help:"Stop trusting a peer and drop its connection."`
}

type PeersListCmd struct{}

func (c *PeersListCmd) Run(app *App) error {
	ctx := context.Background()
	list := []peers.Status{}
	if cl, err := app.dial(ctx); err == nil {
		defer cl.Close()
		if err := cl.Call(ctx, "v1.peers.list", nil, &list); err != nil {
			return err
		}
	} else {
		cfg, err := loadProfileConfig(app)
		if err != nil {
			return err
		}
		for _, p := range cfg.Peers {
			list = append(list, peers.StatusFromConfig(p))
		}
		peers.SortStatuses(list)
	}
	return app.output(list, func(w io.Writer) {
		if len(list) == 0 {
			fmt.Fprintln(w, "No trusted peers. Add one with: lapis-p2p peers add <device-id>")
			return
		}
		tw := tabwriter.NewWriter(w, 0, 4, 2, ' ', 0)
		fmt.Fprintln(tw, "NAME\tDEVICE ID\tSTATE\tTRANSPORT\tREMOTE\tRTT")
		for _, s := range list {
			id, _ := identity.ParseDeviceID(s.DeviceID)
			rtt := "-"
			if s.RTTMillis != nil {
				rtt = fmt.Sprintf("%.1fms", *s.RTTMillis)
			}
			fmt.Fprintf(tw, "%s\t%s\t%s\t%s\t%s\t%s\n", dash(s.Name), id.Short(), s.State, dash(s.Transport), dash(s.RemoteAddress), rtt)
		}
		tw.Flush()
	})
}

func dash(s string) string {
	if s == "" {
		return "-"
	}
	return s
}

type PeersAddCmd struct {
	DeviceID    string   `arg:"" name:"device-id"`
	Name        string   `help:"Display name."`
	Addr        []string `help:"Static address to dial (quic://host:port, tcp://host:port); repeatable."`
	NoDiscovery bool     `help:"Only use --addr addresses; do not look the peer up on the LAN."`
	AutoAccept  bool     `help:"Accept offers from this peer without asking (used by later phases)."`
}

func (c *PeersAddCmd) Run(app *App) error {
	id, err := parseDeviceIDArg(c.DeviceID)
	if err != nil {
		return err
	}
	var addrs []string
	if !c.NoDiscovery {
		addrs = append(addrs, "dynamic")
	}
	addrs = append(addrs, c.Addr...)
	if len(addrs) == 0 {
		return &exitErr{code: ExitUsage, kind: "usage", err: errors.New("--no-discovery needs at least one --addr")}
	}
	params := node.PeerAddParams{DeviceID: id, Name: c.Name, Addresses: addrs, AutoAccept: c.AutoAccept}
	var st peers.Status
	err = peersEdit(app, "v1.peers.add", params, &st, func(cfg *config.Config) (*config.Config, error) {
		if id == selfID(app) {
			return nil, errors.New("cannot add this device as its own peer")
		}
		out, err := cfg.AddPeer(config.PeerConfig{DeviceID: id, Name: c.Name, Addresses: addrs, AutoAccept: c.AutoAccept})
		if err == nil {
			p, _ := out.Peer(id)
			st = peers.StatusFromConfig(p)
		}
		return out, err
	})
	if err != nil {
		return err
	}
	return app.output(st, func(w io.Writer) { fmt.Fprintf(w, "Added peer %s\n", id) })
}

type PeersRemoveCmd struct {
	DeviceID string `arg:"" name:"device-id"`
}

func (c *PeersRemoveCmd) Run(app *App) error {
	id, err := parseDeviceIDArg(c.DeviceID)
	if err != nil {
		return err
	}
	err = peersEdit(app, "v1.peers.remove", node.PeerParams{DeviceID: id}, nil, func(cfg *config.Config) (*config.Config, error) {
		return cfg.RemovePeer(id)
	})
	if err != nil {
		return err
	}
	return app.output(map[string]bool{"ok": true}, func(w io.Writer) { fmt.Fprintf(w, "Removed peer %s\n", id) })
}

func parseDeviceIDArg(s string) (identity.DeviceID, error) {
	id, err := identity.ParseDeviceID(s)
	if err != nil {
		return id, &exitErr{code: ExitUsage, kind: "usage", err: fmt.Errorf("invalid device ID: %w", err)}
	}
	return id, nil
}

// selfID returns this profile's DeviceID, or the zero ID if it can't be read.
func selfID(app *App) identity.DeviceID {
	p, err := app.paths()
	if err != nil {
		return identity.DeviceID{}
	}
	id, err := identity.Load(p.CertFile, p.KeyFile)
	if err != nil {
		return identity.DeviceID{}
	}
	return id.DeviceID()
}

// peersEdit is configEdit with a typed RPC result and invalid-input errors
// mapped to exit code 8 in both the online and offline paths.
func peersEdit(app *App, method string, params, result any, edit func(*config.Config) (*config.Config, error)) error {
	p, err := app.paths()
	if err != nil {
		return err
	}
	lock, err := lockfile.Acquire(p.LockFile)
	switch {
	case errors.Is(err, lockfile.ErrLocked):
		ctx := context.Background()
		cl, err := app.dial(ctx)
		if err != nil {
			return err
		}
		defer cl.Close()
		return cl.Call(ctx, method, params, result)
	case err != nil:
		return err
	}
	defer lock.Release()
	cfg, err := loadProfileConfig(app)
	if err != nil {
		return err
	}
	out, err := edit(cfg)
	if err != nil {
		return &exitErr{code: ExitInvalidConfig, kind: "invalid", err: err}
	}
	return config.Save(p.ConfigFile, out)
}
