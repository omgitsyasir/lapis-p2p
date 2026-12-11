// Copyright (C) 2026 The lapis-p2p Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package node

import (
	"errors"
	"io/fs"
	"os"

	"github.com/omgitsyasir/lapis-p2p/pkg/config"
	"github.com/omgitsyasir/lapis-p2p/pkg/control"
	"github.com/omgitsyasir/lapis-p2p/pkg/identity"
)

// InitOptions configures Init.
type InitOptions struct {
	DeviceName string // default: hostname
}

// InitResult reports what Init did.
type InitResult struct {
	DeviceID        string        `json:"deviceId"`
	Profile         string        `json:"profile"`
	CreatedIdentity bool          `json:"createdIdentity"`
	CreatedConfig   bool          `json:"createdConfig"`
	Paths           *config.Paths `json:"paths"`
}

// Init prepares a profile: directories, identity, config (with a persisted
// random listen port) and the HTTP API token. It is idempotent: existing
// files are validated and kept, never overwritten.
func Init(paths *config.Paths, opts InitOptions) (*InitResult, error) {
	if err := paths.EnsureDirs(); err != nil {
		return nil, err
	}
	id, createdID, err := identity.LoadOrCreate(paths.CertFile, paths.KeyFile)
	if err != nil {
		return nil, err
	}

	createdCfg := false
	if _, err := config.Load(paths.ConfigFile); errors.Is(err, fs.ErrNotExist) {
		cfg := config.Default()
		cfg.Device.Name = opts.DeviceName
		if cfg.Device.Name == "" {
			cfg.Device.Name = defaultDeviceName()
		}
		port, err := config.PickListenPort()
		if err != nil {
			return nil, err
		}
		cfg.PinEphemeralPorts(port)
		if err := config.Save(paths.ConfigFile, cfg); err != nil {
			return nil, err
		}
		createdCfg = true
	} else if err != nil {
		return nil, err
	}

	if _, err := control.LoadOrCreateToken(paths.TokenFile); err != nil {
		return nil, err
	}
	return &InitResult{
		DeviceID:        id.DeviceID().String(),
		Profile:         paths.Profile,
		CreatedIdentity: createdID,
		CreatedConfig:   createdCfg,
		Paths:           paths,
	}, nil
}

func defaultDeviceName() string {
	h, err := os.Hostname()
	if err != nil || h == "" {
		return "lapis-p2p"
	}
	if r := []rune(h); len(r) > 64 {
		h = string(r[:64])
	}
	return h
}
