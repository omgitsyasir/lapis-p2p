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
	"log/slog"
	"time"

	"github.com/omgitsyasir/lapis-p2p/pkg/capabilities"
	"github.com/omgitsyasir/lapis-p2p/pkg/config"
	"github.com/omgitsyasir/lapis-p2p/pkg/control"
	"github.com/omgitsyasir/lapis-p2p/pkg/node"
)

// Exit codes are a stable contract for embedding applications.
const (
	ExitOK             = 0
	ExitError          = 1
	ExitUsage          = 2
	ExitNotRunning     = 3
	ExitNotCompiled    = 4
	ExitAuth           = 5
	ExitNotInitialized = 6
	ExitAlreadyRunning = 7
	ExitInvalidConfig  = 8
)

// Globals are flags accepted by every command.
type Globals struct {
	Profile  string `short:"p" default:"default" env:"LAPIS_P2P_PROFILE" help:"Profile name (isolated identity, config and socket)."`
	Home     string `type:"path" env:"LAPIS_P2P_HOME" help:"Keep all profile files under this directory instead of the per-user defaults."`
	JSON     bool   `help:"Machine-readable output: one JSON object (or NDJSON for streams) on stdout; logs on stderr."`
	LogLevel string `default:"info" enum:"debug,info,warn,error" help:"Log level (stderr)."`
}

// App carries per-invocation state into commands.
type App struct {
	*Globals
	stdin          io.Reader
	stdout, stderr io.Writer
	logger         *slog.Logger
}

func newApp(g *Globals, stdin io.Reader, stdout, stderr io.Writer) *App {
	var lvl slog.Level
	_ = lvl.UnmarshalText([]byte(g.LogLevel))
	opts := &slog.HandlerOptions{Level: lvl}
	var h slog.Handler = slog.NewTextHandler(stderr, opts)
	if g.JSON {
		h = slog.NewJSONHandler(stderr, opts)
	}
	return &App{Globals: g, stdin: stdin, stdout: stdout, stderr: stderr, logger: slog.New(h)}
}

func (a *App) paths() (*config.Paths, error) {
	if a.Profile == "" { // e.g. LAPIS_P2P_PROFILE exported but empty
		a.Profile = config.DefaultProfile
	}
	p, err := config.ResolvePaths(a.Home, a.Profile)
	if err != nil {
		return nil, &exitErr{code: ExitUsage, kind: "usage", err: err}
	}
	return p, nil
}

// output prints v as one JSON line in --json mode, otherwise calls human.
func (a *App) output(v any, human func(w io.Writer)) error {
	if a.JSON {
		b, err := json.Marshal(v)
		if err != nil {
			return err
		}
		_, err = fmt.Fprintf(a.stdout, "%s\n", b)
		return err
	}
	human(a.stdout)
	return nil
}

// dial connects to the profile's daemon.
func (a *App) dial(ctx context.Context) (*control.Client, error) {
	p, err := a.paths()
	if err != nil {
		return nil, err
	}
	dctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	c, err := control.Dial(dctx, p.ControlAddress)
	if err != nil {
		return nil, &exitErr{code: ExitNotRunning, kind: "daemon_not_running",
			err: fmt.Errorf("no daemon is running for profile %q (%s)", a.Profile, p.ControlAddress)}
	}
	return c, nil
}

// exitErr attaches a stable exit code and machine-readable kind to an error.
type exitErr struct {
	code int
	kind string
	err  error
}

func (e *exitErr) Error() string { return e.err.Error() }
func (e *exitErr) Unwrap() error { return e.err }

// classify maps library errors to exit codes.
func classify(err error) (int, string) {
	var ee *exitErr
	var re *control.Error
	var fe *config.FieldError
	switch {
	case errors.As(err, &ee):
		return ee.code, ee.kind
	case errors.Is(err, node.ErrNotInitialized):
		return ExitNotInitialized, "not_initialized"
	case errors.Is(err, node.ErrAlreadyRunning):
		return ExitAlreadyRunning, "already_running"
	case errors.Is(err, capabilities.ErrNotCompiled):
		return ExitNotCompiled, "not_compiled"
	case errors.As(err, &re) && re.Code == control.CodeNotCompiled:
		return ExitNotCompiled, "not_compiled"
	case errors.As(err, &re) && re.Code == control.CodeAuthFailed:
		return ExitAuth, "auth_failed"
	case errors.As(err, &re) && re.Code == control.CodeForbidden:
		return ExitAuth, "forbidden"
	case errors.As(err, &fe), errors.As(err, &re) && re.Code == control.CodeInvalidParams:
		return ExitInvalidConfig, "invalid"
	default:
		return ExitError, "error"
	}
}

// fail reports err (as JSON on stdout in --json mode, else on stderr) and
// returns the exit code.
func (a *App) fail(err error) int {
	code, kind := classify(err)
	if a.JSON {
		obj := map[string]any{"kind": kind, "exitCode": code, "message": err.Error()}
		if r := control.ReasonOf(err); r != "" {
			obj["reason"] = r
		}
		b, _ := json.Marshal(map[string]any{"error": obj})
		fmt.Fprintf(a.stdout, "%s\n", b)
	} else {
		fmt.Fprintln(a.stderr, "lapis-p2p:", err)
	}
	return code
}
