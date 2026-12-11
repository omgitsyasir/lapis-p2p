// Copyright (C) 2026 The lapis-p2p Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package main

import (
	"fmt"
	"io"

	"github.com/omgitsyasir/lapis-p2p/pkg/node"
)

// InitCmd creates or verifies a profile.
type InitCmd struct {
	Name string `help:"Device name shown to peers (default: hostname)."`
}

// Run executes the command.
func (c *InitCmd) Run(app *App) error {
	p, err := app.paths()
	if err != nil {
		return err
	}
	res, err := node.Init(p, node.InitOptions{DeviceName: c.Name})
	if err != nil {
		return err
	}
	return app.output(res, func(w io.Writer) {
		if res.CreatedIdentity || res.CreatedConfig {
			fmt.Fprintf(w, "Initialized profile %q\n", res.Profile)
		} else {
			fmt.Fprintf(w, "Profile %q already initialized\n", res.Profile)
		}
		fmt.Fprintf(w, "Device ID: %s\nConfig:    %s\n", res.DeviceID, p.ConfigFile)
	})
}
