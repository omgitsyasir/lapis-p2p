// Copyright (C) 2026 The lapis-p2p Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package main

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"
	"text/tabwriter"

	"github.com/omgitsyasir/lapis-p2p/pkg/control"
	"github.com/omgitsyasir/lapis-p2p/pkg/events"
	"github.com/omgitsyasir/lapis-p2p/pkg/identity"
	"github.com/omgitsyasir/lapis-p2p/pkg/node"
	"github.com/omgitsyasir/lapis-p2p/pkg/transfer"
)

// SendCmd offers a file or directory to a peer.
type SendCmd struct {
	Peer string `arg:"" help:"Peer name, short ID or DeviceID."`
	Path string `arg:"" type:"path" help:"File or directory to send."`
	Wait bool   `help:"Wait until the peer has received everything (or the transfer ends otherwise)."`
}

func (c *SendCmd) Run(app *App) error {
	abs, err := filepath.Abs(c.Path)
	if err != nil {
		return err
	}
	return runTransfer(app, c.Wait, "v1.transfer.send", node.TransferSendParams{Peer: c.Peer, Path: abs})
}

// PullCmd asks a peer to send something from one of its shares.
type PullCmd struct {
	Peer        string   `arg:"" help:"Peer name, short ID or DeviceID."`
	Share       string   `arg:"" help:"<share> or <share>/<path inside the share>."`
	Dir         string   `type:"path" help:"Destination directory (default: transfer.directory)."`
	Sources     []string `sep:"," help:"Additional peers with identical content to fetch chunks from in parallel: <peer> or <peer>=<share>[/<path>] (comma-separated or repeated)."`
	AutoSources bool     `help:"Also use every connected peer that has the same share reference with identical content."`
	Wait        bool     `help:"Wait until everything has arrived (or the transfer ends otherwise)."`
}

func (c *PullCmd) Run(app *App) error {
	return runTransfer(app, c.Wait, "v1.transfer.pull", node.TransferPullParams{
		Peer: c.Peer, Share: c.Share, Directory: c.Dir, Sources: c.Sources, AutoSources: c.AutoSources,
	})
}

// SourcesCmd adds sources to an incoming transfer.
type SourcesCmd struct {
	ID          string   `arg:"" help:"Transfer ID (see 'transfers')."`
	Sources     []string `arg:"" optional:"" help:"<peer> (the pull's share reference) or <peer>=<share>[/<path>]."`
	AutoSources bool     `name:"auto" help:"Probe every connected peer for the pull's share reference."`
}

func (c *SourcesCmd) Run(app *App) error {
	if len(c.Sources) == 0 && !c.AutoSources {
		return &exitErr{code: ExitUsage, kind: "usage", err: errors.New("name at least one source, or --auto")}
	}
	ctx := context.Background()
	cl, err := app.dial(ctx)
	if err != nil {
		return err
	}
	defer cl.Close()
	var st transfer.Status
	if err := cl.Call(ctx, "v1.transfer.sources", node.TransferSourcesParams{ID: c.ID, Sources: c.Sources, AutoSources: c.AutoSources}, &st); err != nil {
		return err
	}
	return app.output(st, func(w io.Writer) { describeSources(w, st) })
}

func describeSources(w io.Writer, st transfer.Status) {
	if len(st.Sources) == 0 && !st.AutoSources {
		fmt.Fprintf(w, "Transfer %s has no additional sources.\n", st.ID)
		return
	}
	fmt.Fprintf(w, "Sources of transfer %s:\n", st.ID)
	for _, s := range st.Sources {
		id, _ := identity.ParseDeviceID(s.Peer)
		state := cmp.Or(s.State, "pending")
		if s.Error != "" {
			state += ": " + s.Error
		}
		fmt.Fprintf(w, "  %s %s (%s received) %s\n", id.Short(), s.Share, size(s.Bytes), state)
	}
	if st.AutoSources {
		fmt.Fprintln(w, "  + connected peers with the same content (auto)")
	}
}

// runTransfer starts a transfer and optionally follows it to the end.
func runTransfer(app *App, wait bool, method string, params any) error {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	cl, err := app.dial(ctx)
	if err != nil {
		return err
	}
	defer cl.Close()
	var evs <-chan events.Event
	if wait {
		if evs, err = cl.Subscribe(ctx, control.SubscribeParams{Types: []string{"transfer.*"}}); err != nil {
			return err
		}
	}
	var st transfer.Status
	if err := cl.Call(ctx, method, params, &st); err != nil {
		return err
	}
	if !wait {
		return app.output(st, func(w io.Writer) { describeStart(w, st) })
	}
	if app.JSON {
		if err := app.output(st, nil); err != nil {
			return err
		}
	} else {
		describeStart(app.stdout, st)
	}
	for {
		select {
		case <-ctx.Done():
			return &exitErr{code: ExitError, kind: "interrupted", err: errors.New("stopped waiting; the transfer continues (cancel it with 'lapis-p2p cancel " + st.ID + "')")}
		case ev, ok := <-evs:
			if !ok {
				return errors.New("daemon went away")
			}
			switch ev.Type {
			case events.TransferProgress, events.TransferAccepted:
				var d events.TransferData
				if decode(ev.Data, &d) == nil && d.ID == st.ID && !app.JSON {
					fmt.Fprintf(app.stderr, "\r%s / %s", size(d.BytesDone), size(d.BytesTotal))
				}
			case events.TransferCompleted:
				var d events.TransferData
				if decode(ev.Data, &d) != nil || d.ID != st.ID {
					continue
				}
				if !app.JSON {
					fmt.Fprintln(app.stderr)
				}
				return app.output(d, func(w io.Writer) {
					fmt.Fprintf(w, "Done: %s (%s", d.Name, size(d.BytesTotal))
					if d.BytesReused > 0 {
						fmt.Fprintf(w, ", %s already present", size(d.BytesReused))
					}
					fmt.Fprintln(w, ").")
				})
			case events.TransferFailed:
				var d events.TransferFailedData
				if decode(ev.Data, &d) != nil || d.ID != st.ID {
					continue
				}
				return fmt.Errorf("transfer %s: %s", d.State, d.Reason)
			}
		}
	}
}

func describeStart(w io.Writer, st transfer.Status) {
	id, _ := identity.ParseDeviceID(st.Peer)
	if st.Direction == "out" {
		fmt.Fprintf(w, "Offered %s (%d file(s), %s) to %s; transfer %s.\n", st.Name, st.Files, size(st.BytesTotal), id.Short(), st.ID)
		return
	}
	fmt.Fprintf(w, "Asked %s for %s; transfer %s will be saved in %s.\n", id.Short(), st.Name, st.ID, st.Directory)
	if len(st.Sources) > 0 || st.AutoSources {
		describeSources(w, st)
	}
}

func size(n int64) string {
	switch {
	case n >= 1<<30:
		return fmt.Sprintf("%.1f GiB", float64(n)/(1<<30))
	case n >= 1<<20:
		return fmt.Sprintf("%.1f MiB", float64(n)/(1<<20))
	case n >= 1<<10:
		return fmt.Sprintf("%.1f KiB", float64(n)/(1<<10))
	}
	return fmt.Sprintf("%d B", n)
}

// TransfersCmd lists transfers.
type TransfersCmd struct{}

func (c *TransfersCmd) Run(app *App) error {
	ctx := context.Background()
	cl, err := app.dial(ctx)
	if err != nil {
		return err
	}
	defer cl.Close()
	var l []transfer.Status
	if err := cl.Call(ctx, "v1.transfer.list", nil, &l); err != nil {
		return err
	}
	return app.output(l, func(w io.Writer) {
		tw := tabwriter.NewWriter(w, 0, 4, 2, ' ', 0)
		fmt.Fprintln(tw, "ID\tDIR\tPEER\tNAME\tSTATE\tPROGRESS")
		for _, t := range l {
			id, _ := identity.ParseDeviceID(t.Peer)
			state := t.State
			if t.Error != "" {
				state += ": " + t.Error
			}
			peer := id.Short().String()
			if n := len(t.Sources); n > 0 {
				peer += fmt.Sprintf(" (+%d)", n)
			}
			fmt.Fprintf(tw, "%s\t%s\t%s\t%s\t%s\t%s / %s\n", t.ID, t.Direction, peer, t.Name, state, size(t.BytesDone), size(t.BytesTotal))
		}
		tw.Flush()
	})
}

// ApproveCmd accepts a pending incoming transfer.
type ApproveCmd struct {
	ID  string `arg:"" help:"Transfer ID (see 'transfers')."`
	Dir string `type:"path" help:"Destination directory (default: transfer.directory)."`
}

func (c *ApproveCmd) Run(app *App) error {
	return transferVerb(app, "v1.transfer.approve", node.TransferApproveParams{ID: c.ID, Directory: c.Dir}, "Receiving %s into %s.\n")
}

// RejectCmd refuses a pending incoming transfer.
type RejectCmd struct {
	ID string `arg:"" help:"Transfer ID."`
}

func (c *RejectCmd) Run(app *App) error {
	return transferVerb(app, "v1.transfer.reject", node.TransferIDParams{ID: c.ID}, "Rejected %s.\n")
}

// CancelCmd stops a transfer.
type CancelCmd struct {
	ID string `arg:"" help:"Transfer ID."`
}

func (c *CancelCmd) Run(app *App) error {
	return transferVerb(app, "v1.transfer.cancel", node.TransferIDParams{ID: c.ID}, "Cancelled %s.\n")
}

func transferVerb(app *App, method string, params any, human string) error {
	ctx := context.Background()
	cl, err := app.dial(ctx)
	if err != nil {
		return err
	}
	defer cl.Close()
	var st transfer.Status
	if err := cl.Call(ctx, method, params, &st); err != nil {
		return err
	}
	return app.output(st, func(w io.Writer) {
		if st.State == transfer.StateActive {
			fmt.Fprintf(w, human, st.Name, st.Directory)
			return
		}
		fmt.Fprintf(w, human, st.Name)
	})
}
