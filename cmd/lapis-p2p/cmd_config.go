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
	"io/fs"
	"os"
	"strings"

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
	Set      ConfigSetCmd      `cmd:"" help:"Set one value. VALUE is JSON; anything that is not valid JSON is taken as a string. Or read it from stdin (--value-stdin) or a file (--value-file) to keep it out of the process arguments."`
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

// maxValueBytes caps a value read from stdin or a file, below the 1 MiB
// JSON-RPC line limit so the daemon path behaves like the offline one.
const maxValueBytes = 1<<20 - 1024

type ConfigSetCmd struct {
	Path       string  `arg:"" help:"e.g. mesh.enabled or /extensions/com.example.app"`
	Value      *string `arg:"" optional:"" help:"JSON, or a plain string. Never trimmed."`
	ValueStdin bool    `name:"value-stdin" help:"Read the value from stdin (one trailing newline is removed) so it stays out of the process arguments."`
	ValueFile  string  `name:"value-file" type:"path" help:"Read the value from this file (one trailing newline is removed) so it stays out of the process arguments."`
}

func (c *ConfigSetCmd) Run(app *App) error {
	// Checked first, before anything is read or locked; the message never
	// repeats a value, so a secret is not echoed.
	n := 0
	if c.Value != nil {
		n++
	}
	if c.ValueStdin {
		n++
	}
	if c.ValueFile != "" {
		n++
	}
	if n != 1 {
		return &exitErr{code: ExitUsage, kind: "usage", err: errors.New("config set: give exactly one of VALUE, --value-stdin or --value-file")}
	}
	value, err := readValueSource(app, c)
	if err != nil {
		return err
	}
	raw := parseConfigValue(value)
	return configEdit(app, "v1.config.set", node.ConfigSetParams{Path: c.Path, Value: raw},
		func(cfg *config.Config) (*config.Config, error) { return cfg.Set(c.Path, raw) })
}

// parseConfigValue returns value as JSON when it is valid JSON, else as a
// JSON string.
func parseConfigValue(value string) json.RawMessage {
	raw := json.RawMessage(value)
	if !json.Valid(raw) {
		raw, _ = json.Marshal(value)
	}
	return raw
}

// readValueSource returns the value from the one source the command names.
// A positional VALUE is used as is. Stdin and file input lose exactly one
// trailing newline, must not be empty (pass ” as VALUE to set an empty
// string) and must fit maxValueBytes.
func readValueSource(app *App, c *ConfigSetCmd) (string, error) {
	var r io.Reader
	switch {
	case c.Value != nil:
		return *c.Value, nil
	case c.ValueStdin:
		r = app.stdin
	default:
		fi, err := os.Stat(c.ValueFile)
		if err == nil && fi.IsDir() {
			err = errors.New("is a directory")
		}
		if err != nil {
			return "", fmt.Errorf("config set: --value-file %s: %w", c.ValueFile, unwrapPathErr(err))
		}
		f, err := os.Open(c.ValueFile)
		if err != nil {
			return "", fmt.Errorf("config set: --value-file %s: %w", c.ValueFile, unwrapPathErr(err))
		}
		defer f.Close()
		r = f
	}
	src := "--value-stdin"
	if c.ValueFile != "" {
		src = "--value-file"
	}
	b, err := io.ReadAll(io.LimitReader(r, maxValueBytes+1))
	if err != nil {
		return "", fmt.Errorf("config set: reading %s: %w", src, unwrapPathErr(err))
	}
	if len(b) > maxValueBytes {
		return "", &exitErr{code: ExitInvalidConfig, kind: "invalid", err: fmt.Errorf("config set: value from %s exceeds %d bytes", src, maxValueBytes)}
	}
	v := trimOneNewline(string(b))
	if v == "" {
		return "", &exitErr{code: ExitInvalidConfig, kind: "invalid",
			err: fmt.Errorf("config set: %s gave an empty value; pass '' as the positional VALUE to set an empty string", src)}
	}
	return v, nil
}

// unwrapPathErr drops the duplicate path from an *fs.PathError.
func unwrapPathErr(err error) error {
	if pe, ok := errors.AsType[*fs.PathError](err); ok {
		return pe.Err
	}
	return err
}

// trimOneNewline removes exactly one trailing "\r\n" or "\n".
func trimOneNewline(s string) string {
	if t, ok := strings.CutSuffix(s, "\r\n"); ok {
		return t
	}
	return strings.TrimSuffix(s, "\n")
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
