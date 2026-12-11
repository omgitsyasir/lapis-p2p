// Copyright (C) 2026 The lapis-p2p Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package config

import (
	"errors"
	"fmt"
)

// ErrNewerVersion means the file was written by a newer lapis-p2p.
var ErrNewerVersion = errors.New("config was written by a newer version of lapis-p2p")

// migrations[n] upgrades a raw config from version n to n+1, in place.
// Never edit an existing migration; append a new one and bump CurrentVersion.
var migrations = map[int]func(raw map[string]any) error{}

// migrate upgrades raw to CurrentVersion and reports whether anything changed.
func migrate(raw map[string]any) (bool, error) {
	vf, ok := raw["version"].(float64)
	if !ok {
		return false, errors.New(`missing or non-numeric "version"`)
	}
	v := int(vf)
	if float64(v) != vf || v < 1 {
		return false, fmt.Errorf("invalid version %v", vf)
	}
	if v > CurrentVersion {
		return false, fmt.Errorf("%w (file version %d, supported %d)", ErrNewerVersion, v, CurrentVersion)
	}
	changed := false
	for ; v < CurrentVersion; v++ {
		m, ok := migrations[v]
		if !ok {
			return false, fmt.Errorf("no migration from version %d", v)
		}
		if err := m(raw); err != nil {
			return false, fmt.Errorf("migrate %d->%d: %w", v, v+1, err)
		}
		raw["version"] = float64(v + 1)
		changed = true
	}
	return changed, nil
}
