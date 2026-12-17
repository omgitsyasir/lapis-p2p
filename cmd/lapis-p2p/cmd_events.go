// Copyright (C) 2026 The lapis-p2p Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package main

import (
	"context"
	"fmt"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/omgitsyasir/lapis-p2p/pkg/control"
	"github.com/omgitsyasir/lapis-p2p/pkg/events"
)

// EventsCmd streams events from the daemon until interrupted or the daemon stops.
type EventsCmd struct {
	Types  []string `short:"t" sep:"," help:"Event types or prefixes (peer.*) to include; default all."`
	Topics []string `name:"topic" sep:"," help:"App message topics (or prefix.*) to include in app.* events; other event types are unaffected."`
}

// Run executes the command.
func (c *EventsCmd) Run(app *App) error {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	cl, err := app.dial(ctx)
	if err != nil {
		return err
	}
	defer cl.Close()
	evs, err := cl.Subscribe(ctx, control.SubscribeParams{Types: c.Types, Topics: c.Topics})
	if err != nil {
		return err
	}
	enc := events.NewNDJSONEncoder(app.stdout)
	for {
		select {
		case ev, ok := <-evs:
			if !ok {
				return nil // daemon went away
			}
			if app.JSON {
				if err := enc.Encode(ev); err != nil {
					return err
				}
			} else {
				fmt.Fprintf(app.stdout, "%s #%d %s %v\n", ev.Time.Local().Format(time.TimeOnly), ev.Seq, ev.Type, ev.Data)
			}
		case <-ctx.Done():
			return nil
		}
	}
}
