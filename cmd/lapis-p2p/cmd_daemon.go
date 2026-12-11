// Copyright (C) 2026 The lapis-p2p Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package main

import (
	"context"
	"os"
	"os/signal"
	"syscall"

	"github.com/omgitsyasir/lapis-p2p/pkg/events"
	"github.com/omgitsyasir/lapis-p2p/pkg/node"
)

// DaemonCmd runs the daemon in the foreground.
type DaemonCmd struct {
	Init bool `help:"Initialize the profile first if needed."`
}

// Run executes the command. With --json, every event is written to stdout as
// NDJSON so a parent process can supervise the daemon through its pipe.
func (c *DaemonCmd) Run(app *App) error {
	p, err := app.paths()
	if err != nil {
		return err
	}
	if c.Init {
		if _, err := node.Init(p, node.InitOptions{}); err != nil {
			return err
		}
	}
	n, err := node.Open(node.Options{Paths: p, Logger: app.logger})
	if err != nil {
		return err
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	if app.JSON {
		sub := n.Events().Subscribe(1024)
		enc := events.NewNDJSONEncoder(app.stdout)
		done := make(chan struct{})
		go func() {
			defer close(done)
			for ev := range sub.C() {
				if enc.Encode(ev) != nil {
					return
				}
			}
		}()
		defer func() { sub.Close(); <-done }()
	}
	return n.Run(ctx)
}
