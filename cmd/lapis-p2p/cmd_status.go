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
	"strings"

	"github.com/omgitsyasir/lapis-p2p/pkg/node"
)

// StatusCmd queries the daemon.
type StatusCmd struct{}

// Run executes the command.
func (c *StatusCmd) Run(app *App) error {
	ctx := context.Background()
	cl, err := app.dial(ctx)
	if err != nil {
		return err
	}
	defer cl.Close()
	var st node.Status
	if err := cl.Call(ctx, "v1.status", nil, &st); err != nil {
		return err
	}
	return app.output(st, func(w io.Writer) { printStatus(w, st) })
}

// printStatus writes the human-readable status.
func printStatus(w io.Writer, st node.Status) {
	fmt.Fprintf(w, "Device:   %s (%s)\n", st.DeviceName, st.DeviceID)
	fmt.Fprintf(w, "Profile:  %s\nVersion:  %s (%s tier)\nUptime:   %ds\n", st.Profile, st.Version, st.Tier, st.UptimeSeconds)
	fmt.Fprintf(w, "Control:  %s\n", st.ControlAddress)
	fmt.Fprintf(w, "Config version: %s\n", st.ConfigVersion)
	if st.HTTPAddress != "" {
		fmt.Fprintf(w, "HTTP API: http://%s\n", st.HTTPAddress)
	}
	if len(st.Listen) == 0 {
		fmt.Fprintf(w, "Listen:   none (outbound-only)\n")
	} else {
		fmt.Fprintf(w, "Listen:   %s\n", strings.Join(st.Listen, ", "))
	}
	for _, e := range st.ListenErrors {
		fmt.Fprintf(w, "Listen error: %s: %s (%s)", e.Address, e.Reason, e.Message)
		if e.Fallback != "" {
			fmt.Fprintf(w, " -> listening on %s", e.Fallback)
		}
		fmt.Fprintln(w)
	}
	fmt.Fprintf(w, "Mesh:     enabled=%v ipv6=%s ipv4=%s\n", st.Mesh.Enabled, st.Mesh.IPv6, st.Mesh.IPv4Candidate)
}
