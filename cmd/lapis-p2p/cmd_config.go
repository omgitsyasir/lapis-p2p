// Copyright (C) 2026 The lapis-p2p Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"

	"github.com/omgitsyasir/lapis-p2p/internal/lockfile"
	"github.com/omgitsyasir/lapis-p2p/pkg/config"
	"github.com/omgitsyasir/lapis-p2p/pkg/node"
)

// ConfigCmd groups config subcommands. When a daemon is running, reads and
// writes go through it so it applies and announces changes; otherwise the
// file is edited directly while holding the profile lock.
type ConfigCmd struct {
	Show     ConfigShowCmd     `cmd:"" help:"Print the whole config."`
	Get      ConfigGetCmd      `cmd:"" help:"Print one value (dotted path or /json/pointer)."`
	Set      ConfigSetCmd      `cmd:"" help:"Set one value. VALUE is JSON; anything that is not valid JSON is taken as a string."`
	Unset    ConfigUnsetCmd    `cmd:"" help:"Remove a map key or array element."`
	Path     ConfigPathCmd     `cmd:"" help:"Print the profile's file locations."`
	Validate ConfigValidateCmd `cmd:"" help:"Validate a config file (default: the profile's)."`
}

type ConfigShowCmd struct{}

func (c *ConfigShowCmd) Run(app *App) error { return configGet(app, "") }

type ConfigGetCmd struct {
	Path string `arg:"" help:"e.g. mesh.enabled or /extensions/com.example.app"`
}

func (c *ConfigGetCmd) Run(app *App) error { return configGet(app, c.Path) }

func configGet(app *App, path string) error {
	ctx := context.Background()
	var v any
	if cl, err := app.dial(ctx); err == nil {
		defer cl.Close()
		if err := cl.Call(ctx, "v1.config.get", node.ConfigPathParams{Path: path}, &v); err != nil {
			return err
		}
	} else {
		cfg, err := loadProfileConfig(app)
		if err != nil {
			return err
		}
		if v, err = cfg.Get(path); err != nil {
			return &exitErr{code: ExitUsage, kind: "usage", err: err}
		}
	}
	// Values are JSON either way; --json only changes indentation.
	if app.JSON {
		return app.output(v, nil)
	}
	b, err := json.MarshalIndent(v, "", "  ")
	if err != nil {
		return err
	}
	fmt.Fprintf(app.stdout, "%s\n", b)
	return nil
}

type ConfigSetCmd struct {
	Path  string `arg:""`
	Value string `arg:""`
}

func (c *ConfigSetCmd) Run(app *App) error {
	raw := json.RawMessage(c.Value)
	if !json.Valid(raw) {
		raw, _ = json.Marshal(c.Value)
	}
	return configEdit(app, "v1.config.set", node.ConfigSetParams{Path: c.Path, Value: raw},
		func(cfg *config.Config) (*config.Config, error) { return cfg.Set(c.Path, raw) })
}

type ConfigUnsetCmd struct {
	Path string `arg:""`
}

func (c *ConfigUnsetCmd) Run(app *App) error {
	return configEdit(app, "v1.config.unset", node.ConfigPathParams{Path: c.Path},
		func(cfg *config.Config) (*config.Config, error) { return cfg.Unset(c.Path) })
}

func configEdit(app *App, method string, params any, edit func(*config.Config) (*config.Config, error)) error {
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
		if err := cl.Call(ctx, method, params, nil); err != nil {
			return err
		}
	case err != nil:
		return err
	default:
		defer lock.Release()
		cfg, err := loadProfileConfig(app)
		if err != nil {
			return err
		}
		out, err := edit(cfg)
		if err != nil {
			return err
		}
		if err := config.Save(p.ConfigFile, out); err != nil {
			return err
		}
	}
	return app.output(map[string]bool{"ok": true}, func(io.Writer) {})
}

func loadProfileConfig(app *App) (*config.Config, error) {
	p, err := app.paths()
	if err != nil {
		return nil, err
	}
	cfg, err := config.Load(p.ConfigFile)
	if isNotExist(err) {
		return nil, node.ErrNotInitialized
	}
	return cfg, err
}

type ConfigPathCmd struct{}

func (c *ConfigPathCmd) Run(app *App) error {
	p, err := app.paths()
	if err != nil {
		return err
	}
	return app.output(p, func(w io.Writer) {
		fmt.Fprintf(w, "Config dir:  %s\nState dir:   %s\nConfig file: %s\nControl:     %s\n", p.ConfigDir, p.StateDir, p.ConfigFile, p.ControlAddress)
	})
}

type ConfigValidateCmd struct {
	File string `arg:"" optional:"" type:"path" help:"Config file to check (default: the profile's)."`
}

func (c *ConfigValidateCmd) Run(app *App) error {
	file := c.File
	if file == "" {
		p, err := app.paths()
		if err != nil {
			return err
		}
		file = p.ConfigFile
	}
	if _, err := config.Load(file); err != nil {
		return &exitErr{code: ExitInvalidConfig, kind: "invalid", err: err}
	}
	return app.output(map[string]any{"ok": true, "file": file}, func(w io.Writer) {
		fmt.Fprintf(w, "%s: valid\n", file)
	})
}
