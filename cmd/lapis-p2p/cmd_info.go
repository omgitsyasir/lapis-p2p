// Copyright (C) 2026 The lapis-p2p Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package main

import (
	"encoding/json"
	"fmt"
	"io"
	"strings"
	"text/tabwriter"

	"github.com/omgitsyasir/lapis-p2p/internal/jsonschema"
	"github.com/omgitsyasir/lapis-p2p/pkg/capabilities"
	"github.com/omgitsyasir/lapis-p2p/pkg/config"
	"github.com/omgitsyasir/lapis-p2p/pkg/events"
	"github.com/omgitsyasir/lapis-p2p/pkg/node"
)

// CapabilitiesCmd prints the build's capability report.
type CapabilitiesCmd struct{}

// Run executes the command.
func (c *CapabilitiesCmd) Run(app *App) error {
	r := capabilities.Get()
	return app.output(r, func(w io.Writer) {
		tags := strings.Join(r.Tags, ",")
		if tags == "" {
			tags = "(none)"
		}
		fmt.Fprintf(w, "lapis-p2p %s  tier=%s  tags=%s  %s/%s  %s\n\n", r.Version, r.Tier, tags, r.OS, r.Arch, r.GoVersion)
		tw := tabwriter.NewWriter(w, 0, 0, 2, ' ', 0)
		fmt.Fprintln(tw, "FEATURE\tSTATUS\tDESCRIPTION")
		for _, f := range r.Features {
			fmt.Fprintf(tw, "%s\t%s\t%s\n", f.Name, f.Status, f.Description)
		}
		tw.Flush()
		fmt.Fprintf(w, "\nALPN %s, control API %s (%s), config v%d, events v%d\n",
			r.Protocols.ALPN, r.Protocols.ControlAPI, r.Protocols.ControlFormat, r.Protocols.ConfigVersion, r.Protocols.EventsSchema)
	})
}

// SchemaCmd prints JSON Schemas. Output is always JSON.
type SchemaCmd struct {
	Which string `arg:"" optional:"" default:"all" enum:"all,config,events,rpc,capabilities" help:"Schema to print: all, config, events, rpc, capabilities."`
}

const capabilitiesSchemaID = "https://github.com/omgitsyasir/lapis-p2p/schema/capabilities.v1.json"

// Run executes the command.
func (c *SchemaCmd) Run(app *App) error {
	schemas := map[string]func() map[string]any{
		"config": config.JSONSchema,
		"events": events.JSONSchema,
		"rpc":    node.RPCSchema,
		"capabilities": func() map[string]any {
			return jsonschema.Document(capabilitiesSchemaID, "lapis-p2p capabilities", capabilities.Report{})
		},
	}
	var v any
	if c.Which == "all" {
		all := map[string]any{}
		for k, f := range schemas {
			all[k] = f()
		}
		v = all
	} else {
		v = schemas[c.Which]()
	}
	var b []byte
	var err error
	if app.JSON {
		b, err = json.Marshal(v)
	} else {
		b, err = json.MarshalIndent(v, "", "  ")
	}
	if err != nil {
		return err
	}
	_, err = fmt.Fprintf(app.stdout, "%s\n", b)
	return err
}

// VersionCmd prints version information.
type VersionCmd struct{}

// Run executes the command.
func (c *VersionCmd) Run(app *App) error {
	r := capabilities.Get()
	v := map[string]any{"version": r.Version, "commit": r.Commit, "buildDate": r.BuildDate, "tier": r.Tier, "goVersion": r.GoVersion, "os": r.OS, "arch": r.Arch}
	return app.output(v, func(w io.Writer) {
		commit := r.Commit
		if len(commit) > 12 {
			commit = commit[:12]
		}
		fmt.Fprintf(w, "lapis-p2p %s (%s tier) %s %s/%s %s\n", r.Version, r.Tier, commit, r.OS, r.Arch, r.GoVersion)
	})
}
