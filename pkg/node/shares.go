// Copyright (C) 2026 The lapis-p2p Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package node

import (
	"context"
	"slices"

	"github.com/omgitsyasir/lapis-p2p/pkg/config"
	"github.com/omgitsyasir/lapis-p2p/pkg/control"
	"github.com/omgitsyasir/lapis-p2p/pkg/identity"
)

// ShareAddParams are the parameters of v1.shares.add.
type ShareAddParams struct {
	Name            string              `json:"name" desc:"Share name (a DNS label)."`
	Path            string              `json:"path" desc:"Absolute path of the file or directory on the daemon's machine."`
	Allow           []identity.DeviceID `json:"allow,omitempty" desc:"Peers allowed to pull."`
	AllowAllTrusted bool                `json:"allowAllTrusted,omitempty" desc:"Allow every trusted peer."`
	Replace         bool                `json:"replace,omitempty" desc:"Overwrite a share of the same name instead of failing with exists."`
	ConfigCAS
}

// ShareNameParams are the parameters of v1.shares.remove.
type ShareNameParams struct {
	Name string `json:"name"`
	ConfigCAS
}

// AllowEditParams are the parameters of v1.shares.allow and v1.services.allow.
type AllowEditParams struct {
	Name   string              `json:"name"`
	Add    []identity.DeviceID `json:"add,omitempty" desc:"Peers to add to the allow list (already listed: no change)."`
	Remove []identity.DeviceID `json:"remove,omitempty" desc:"Peers to remove from the allow list (not listed: no change)."`
	ConfigCAS
}

// ShareEditResult is the result of v1.shares.add and v1.shares.allow.
type ShareEditResult struct {
	config.ShareConfig
	ConfigVersioned
}

// ServiceEditResult is the result of v1.services.expose and v1.services.allow.
type ServiceEditResult struct {
	config.ServiceConfig
	ConfigVersioned
}

// CheckName validates the name in a share or allow-list edit as the RPC methods
// do. The CLI's offline edits use it too.
func CheckName(name string) error {
	if !config.ValidName(name) {
		return errInvalid("name must be a DNS label (a-z, 0-9, '-', max 63)")
	}
	return nil
}

// Check validates p as v1.shares.allow and v1.services.allow do.
func (p AllowEditParams) Check() error {
	if err := CheckName(p.Name); err != nil {
		return err
	}
	if len(p.Add) == 0 && len(p.Remove) == 0 {
		return errInvalid("add or remove is required")
	}
	for _, id := range slices.Concat(p.Add, p.Remove) {
		if id.IsEmpty() {
			return errInvalid("empty device ID")
		}
	}
	for _, id := range p.Add {
		if slices.Contains(p.Remove, id) {
			return errInvalid("%s is in both add and remove", id.Short())
		}
	}
	return nil
}

func (n *Node) shareAdd(ctx context.Context, p ShareAddParams) (ShareEditResult, error) {
	if err := CheckName(p.Name); err != nil {
		return ShareEditResult{}, err
	}
	s := config.ShareConfig{Name: p.Name, Path: p.Path, Allow: append([]identity.DeviceID{}, p.Allow...), AllowAllTrusted: p.AllowAllTrusted}
	version, err := n.editTyped(ctx, p.IfVersion, func(c *config.Config) (*config.Config, error) { return c.AddShare(s, p.Replace) })
	if err != nil {
		return ShareEditResult{}, err
	}
	return ShareEditResult{ShareConfig: s, ConfigVersioned: ConfigVersioned{ConfigVersion: version}}, nil
}

func (n *Node) shareAllow(ctx context.Context, p AllowEditParams) (ShareEditResult, error) {
	if err := p.Check(); err != nil {
		return ShareEditResult{}, err
	}
	var s config.ShareConfig
	version, err := n.editTyped(ctx, p.IfVersion, func(c *config.Config) (next *config.Config, err error) {
		next, s, err = c.EditShareAllow(p.Name, p.Add, p.Remove)
		return next, err
	})
	if err != nil {
		return ShareEditResult{}, err
	}
	return ShareEditResult{ShareConfig: s, ConfigVersioned: ConfigVersioned{ConfigVersion: version}}, nil
}

func (n *Node) serviceAllow(ctx context.Context, p AllowEditParams) (ServiceEditResult, error) {
	if err := p.Check(); err != nil {
		return ServiceEditResult{}, err
	}
	var s config.ServiceConfig
	version, err := n.editTyped(ctx, p.IfVersion, func(c *config.Config) (next *config.Config, err error) {
		next, s, err = c.EditServiceAllow(p.Name, p.Add, p.Remove)
		return next, err
	})
	if err != nil {
		return ServiceEditResult{}, err
	}
	return ServiceEditResult{ServiceConfig: s, ConfigVersioned: ConfigVersioned{ConfigVersion: version}}, nil
}

func shareMethods(n *Node) []control.Method {
	return []control.Method{
		control.Typed("v1.shares.list", "Files and directories peers may pull.", func(context.Context, struct{}) ([]config.ShareConfig, error) {
			return append([]config.ShareConfig{}, n.Config().Shares...), nil
		}),
		control.Typed("v1.shares.add", "Share a local file or directory with allowed peers (persisted); fails with exists unless replace is set.", n.shareAdd),
		control.Typed("v1.shares.remove", "Stop sharing.", func(ctx context.Context, p ShareNameParams) (EditOK, error) {
			if err := CheckName(p.Name); err != nil {
				return EditOK{}, err
			}
			return n.editOK(ctx, p.IfVersion, func(c *config.Config) (*config.Config, error) { return c.RemoveShare(p.Name) })
		}),
		control.Typed("v1.shares.allow", "Add peers to and remove peers from a share's allow list.", n.shareAllow),
		control.Typed("v1.services.allow", "Add peers to and remove peers from an exposed service's allow list; connections no longer permitted are closed.", n.serviceAllow),
	}
}
