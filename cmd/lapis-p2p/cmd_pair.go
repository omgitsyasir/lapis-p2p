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
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/omgitsyasir/lapis-p2p/pkg/control"
	"github.com/omgitsyasir/lapis-p2p/pkg/events"
	"github.com/omgitsyasir/lapis-p2p/pkg/node"
	"github.com/omgitsyasir/lapis-p2p/pkg/pairing"
	"github.com/omgitsyasir/lapis-p2p/pkg/peers"
)

// PairCmd opens a pairing session on this device and, unless --no-wait,
// waits for the other device to accept it.
type PairCmd struct {
	Invite   bool          `help:"Create a lapis://pair invite (works across the internet) instead of a LAN short code."`
	TTL      time.Duration `name:"ttl" default:"10m" help:"How long the code or invite stays valid."`
	NoWait   bool          `help:"Print the code or invite and return; watch pair.* events for the outcome."`
	MaxBytes int           `name:"max-bytes" help:"With --invite: longest allowed URI in bytes; addresses are dropped to fit."`
}

func (c *PairCmd) Run(app *App) error {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	cl, err := app.dial(ctx)
	if err != nil {
		return err
	}
	defer cl.Close()
	var evs <-chan events.Event
	if !c.NoWait {
		// Subscribe first so the outcome cannot be missed.
		if evs, err = cl.Subscribe(ctx, control.SubscribeParams{Types: []string{"pair.*"}}); err != nil {
			return err
		}
	}
	mode := pairing.ModeCode
	if c.Invite {
		mode = pairing.ModeInvite
	}
	var info pairing.Info
	if err := cl.Call(ctx, "v1.pair.start", node.PairStartParams{Mode: mode, TTLSeconds: int(c.TTL.Seconds()), MaxBytes: c.MaxBytes}, &info); err != nil {
		return err
	}
	if c.NoWait {
		return app.output(info, func(w io.Writer) { printPairInfo(w, info) })
	}
	if app.JSON {
		if err := app.output(info, nil); err != nil {
			return err
		}
	} else {
		printPairInfo(app.stdout, info)
		fmt.Fprintln(app.stdout, "Waiting for the other device… (Ctrl-C cancels)")
	}
	for {
		select {
		case <-ctx.Done():
			cctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			cl.Call(cctx, "v1.pair.cancel", node.PairCancelParams{SessionID: info.SessionID}, nil)
			return &exitErr{code: ExitError, kind: "cancelled", err: errors.New("pairing cancelled")}
		case ev, ok := <-evs:
			if !ok {
				return errors.New("daemon went away")
			}
			switch ev.Type {
			case events.PairSucceeded:
				var d events.PairSucceededData
				if decode(ev.Data, &d) != nil || d.SessionID != info.SessionID {
					continue
				}
				return app.output(d, func(w io.Writer) {
					fmt.Fprintf(w, "Paired with %s (%s).\n", dash(d.Name), d.DeviceID)
				})
			case events.PairFailed:
				var d events.PairFailedData
				if decode(ev.Data, &d) != nil || d.SessionID != info.SessionID {
					continue
				}
				if !d.Final {
					if !app.JSON {
						fmt.Fprintf(app.stderr, "A pairing attempt failed: %s\n", d.Reason)
					}
					continue
				}
				return &exitErr{code: ExitAuth, kind: "auth_failed", err: fmt.Errorf("pairing failed: %s", d.Reason)}
			}
		}
	}
}

func printPairInfo(w io.Writer, info pairing.Info) {
	if info.Code != "" {
		fmt.Fprintf(w, "Pairing code: %s\nOn the other device (same LAN) run: lapis-p2p accept %s\n", info.Code, info.Code)
	} else {
		fmt.Fprintf(w, "Invite (single use):\n  %s\nOn the other device run: lapis-p2p accept '<invite>'\n", info.URI)
	}
	fmt.Fprintf(w, "Valid until %s.\n", info.ExpiresAt.Local().Format(time.DateTime))
}

func decode(data any, v any) error {
	b, err := json.Marshal(data)
	if err != nil {
		return err
	}
	return json.Unmarshal(b, v)
}

// AcceptCmd pairs with a device that showed a code or invite.
type AcceptCmd struct {
	Code string `arg:"" name:"code-or-invite" help:"Short code (1234-ABCD-EFGH) or lapis://pair invite URI."`
	Name string `help:"Name to store for the new peer (default: the name it announces)."`
}

func (c *AcceptCmd) Run(app *App) error {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	cl, err := app.dial(ctx)
	if err != nil {
		return err
	}
	defer cl.Close()
	var st peers.Status
	if err := cl.Call(ctx, "v1.pair.accept", node.PairAcceptParams{Code: c.Code, Name: c.Name}, &st); err != nil {
		return err
	}
	return app.output(st, func(w io.Writer) {
		fmt.Fprintf(w, "Paired with %s (%s). It is now a trusted peer.\n", dash(st.Name), st.DeviceID)
	})
}
