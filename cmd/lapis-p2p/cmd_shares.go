// Copyright (C) 2026 The lapis-p2p Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package main

import (
	"context"
	"fmt"
	"io"
	"text/tabwriter"

	"github.com/omgitsyasir/lapis-p2p/pkg/config"
	"github.com/omgitsyasir/lapis-p2p/pkg/identity"
	"github.com/omgitsyasir/lapis-p2p/pkg/node"
)

// SharesCmd manages shares. With a running daemon, changes go through it and
// apply live; otherwise the config file is edited under the profile lock.
type SharesCmd struct {
	List   SharesListCmd   `cmd:"" default:"withargs" help:"List shares."`
	Add    SharesAddCmd    `cmd:"" help:"Share a file or directory with allowed peers."`
	Remove SharesRemoveCmd `cmd:"" help:"Stop sharing."`
	Allow  SharesAllowCmd  `cmd:"" help:"Add peers to and remove peers from a share's allow list."`
}

// SharesListCmd lists shares.
type SharesListCmd struct{}

// Run executes the command.
func (c *SharesListCmd) Run(app *App) error {
	ctx := context.Background()
	var list []config.ShareConfig
	if cl, err := app.dial(ctx); err == nil {
		defer cl.Close()
		if err := cl.Call(ctx, "v1.shares.list", nil, &list); err != nil {
			return err
		}
	} else {
		cfg, err := loadProfileConfig(app)
		if err != nil {
			return err
		}
		list = cfg.Shares
	}
	if list == nil {
		list = []config.ShareConfig{}
	}
	return app.output(list, func(w io.Writer) {
		if len(list) == 0 {
			fmt.Fprintln(w, "No shares. Add one with: lapis-p2p shares add <name> <absolute path> --allow <device-id>")
			return
		}
		tw := tabwriter.NewWriter(w, 0, 4, 2, ' ', 0)
		fmt.Fprintln(tw, "NAME\tPATH\tALLOWED")
		for _, s := range list {
			fmt.Fprintf(tw, "%s\t%s\t%s\n", s.Name, s.Path, allowedBy(s.Allow, s.AllowAllTrusted))
		}
		tw.Flush()
	})
}

// allowedBy describes an allow list for human output.
func allowedBy(allow []identity.DeviceID, allTrusted bool) string {
	if allTrusted {
		return "all trusted"
	}
	return fmt.Sprintf("%d peer(s)", len(allow))
}

func parseDeviceIDArgs(args []string) ([]identity.DeviceID, error) {
	ids := []identity.DeviceID{}
	for _, a := range args {
		id, err := parseDeviceIDArg(a)
		if err != nil {
			return nil, err
		}
		ids = append(ids, id)
	}
	return ids, nil
}

// SharesAddCmd adds or replaces a share.
type SharesAddCmd struct {
	Name       string   `arg:"" help:"Share name (a-z, 0-9, '-')."`
	Path       string   `arg:"" help:"Absolute path of the file or directory."`
	Allow      []string `help:"DeviceID allowed to pull; repeatable."`
	AllTrusted bool     `help:"Allow every trusted peer."`
	Replace    bool     `help:"Overwrite a share of the same name."`
	CASFlags
}

// Run executes the command.
func (c *SharesAddCmd) Run(app *App) error {
	allow, err := parseDeviceIDArgs(c.Allow)
	if err != nil {
		return err
	}
	if err := node.CheckName(c.Name); err != nil {
		return err
	}
	s := config.ShareConfig{Name: c.Name, Path: c.Path, Allow: allow, AllowAllTrusted: c.AllTrusted}
	params := node.ShareAddParams{Name: s.Name, Path: s.Path, Allow: s.Allow, AllowAllTrusted: s.AllowAllTrusted, Replace: c.Replace, ConfigCAS: c.cas()}
	var out node.ShareEditResult
	version, err := editProfile(app, "v1.shares.add", params, &out, c.IfVersion, rejected, func(cfg *config.Config) (*config.Config, error) {
		out.ShareConfig = s
		return cfg.AddShare(s, c.Replace)
	})
	if err != nil {
		return err
	}
	if version != "" {
		out.ConfigVersion = version
	}
	return app.output(out, func(w io.Writer) {
		fmt.Fprintf(w, "Sharing %s (%s) with %s.\n", out.Name, out.Path, allowedBy(out.Allow, out.AllowAllTrusted))
	})
}

// SharesRemoveCmd removes a share.
type SharesRemoveCmd struct {
	Name string `arg:"" help:"Share name."`
	CASFlags
}

// Run executes the command.
func (c *SharesRemoveCmd) Run(app *App) error {
	if err := node.CheckName(c.Name); err != nil {
		return err
	}
	res := node.EditOK{OK: true}
	params := node.ShareNameParams{Name: c.Name, ConfigCAS: c.cas()}
	version, err := editProfile(app, "v1.shares.remove", params, &res, c.IfVersion, rejected, func(cfg *config.Config) (*config.Config, error) {
		return cfg.RemoveShare(c.Name)
	})
	if err != nil {
		return err
	}
	if version != "" {
		res.ConfigVersion = version
	}
	return app.output(res, func(w io.Writer) { fmt.Fprintf(w, "Stopped sharing %s.\n", c.Name) })
}

// AllowEditFlags are the arguments of 'shares allow' and 'services allow'.
type AllowEditFlags struct {
	Name   string   `arg:"" help:"Name."`
	Add    []string `help:"DeviceID to allow; repeatable."`
	Remove []string `help:"DeviceID to stop allowing; repeatable."`
	CASFlags
}

// params parses the flags and validates them as the daemon does.
func (f AllowEditFlags) params() (node.AllowEditParams, error) {
	p := node.AllowEditParams{Name: f.Name, ConfigCAS: f.cas()}
	var err error
	if p.Add, err = parseDeviceIDArgs(f.Add); err != nil {
		return p, err
	}
	if p.Remove, err = parseDeviceIDArgs(f.Remove); err != nil {
		return p, err
	}
	return p, p.Check()
}

// SharesAllowCmd edits the allow list of a share.
type SharesAllowCmd struct {
	AllowEditFlags
}

// Run executes the command.
func (c *SharesAllowCmd) Run(app *App) error {
	params, err := c.params()
	if err != nil {
		return err
	}
	var out node.ShareEditResult
	version, err := editProfile(app, "v1.shares.allow", params, &out, c.IfVersion, rejected, func(cfg *config.Config) (next *config.Config, err error) {
		next, out.ShareConfig, err = cfg.EditShareAllow(params.Name, params.Add, params.Remove)
		return next, err
	})
	if err != nil {
		return err
	}
	if version != "" {
		out.ConfigVersion = version
	}
	return app.output(out, func(w io.Writer) {
		fmt.Fprintf(w, "Share %s now allows %s.\n", out.Name, allowedBy(out.Allow, out.AllowAllTrusted))
	})
}
