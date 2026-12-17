// Copyright (C) 2026 The lapis-p2p Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package node

import (
	"context"
	"path/filepath"

	"github.com/omgitsyasir/lapis-p2p/pkg/config"
	"github.com/omgitsyasir/lapis-p2p/pkg/control"
	"github.com/omgitsyasir/lapis-p2p/pkg/identity"
)

// TransferRouteSetParams adds or replaces the receiver route of a tag.
type TransferRouteSetParams struct {
	Tag             string              `json:"tag" desc:"Offer tag the route applies to (a-z, 0-9, '.', '_', '-', max 64)."`
	Directory       string              `json:"directory" desc:"Absolute destination directory, without '..' elements and outside the profile's own files."`
	AutoAccept      bool                `json:"autoAccept,omitempty" desc:"Accept matching offers without asking."`
	FromPeers       []identity.DeviceID `json:"fromPeers,omitempty" desc:"Peers the route applies to; this or allowAllTrusted is required."`
	AllowAllTrusted bool                `json:"allowAllTrusted,omitempty" desc:"Apply to every trusted peer, restricted and introduced ones included."`
	ConfigCAS
}

// TransferRouteRemoveParams are the parameters of v1.transfer.routes.remove.
type TransferRouteRemoveParams struct {
	Tag string `json:"tag"`
	ConfigCAS
}

// TransferRouteEditResult is the stored route and the new config version.
type TransferRouteEditResult struct {
	config.TransferRouteConfig
	ConfigVersioned
}

// Route is the config entry p describes.
func (p TransferRouteSetParams) Route() config.TransferRouteConfig {
	return config.TransferRouteConfig{
		Tag: p.Tag, Directory: p.Directory, AutoAccept: p.AutoAccept,
		FromPeers: append([]identity.DeviceID{}, p.FromPeers...), AllowAllTrusted: p.AllowAllTrusted,
	}
}

// CheckTransferRoute rejects a route that must not be set, for the RPC and
// for the CLI's offline edit of the profile at paths.
func CheckTransferRoute(paths *config.Paths, p TransferRouteSetParams) error {
	switch {
	case !config.ValidTransferTag(p.Tag):
		return errInvalid("invalid tag %q", p.Tag)
	case !filepath.IsAbs(p.Directory):
		return errInvalid("directory must be an absolute path")
	case paths.ProtectedDirectory(p.Directory):
		return errInvalid("directory %q holds the profile's own files", p.Directory)
	case len(p.FromPeers) == 0 && !p.AllowAllTrusted:
		return errInvalid("a route needs fromPeers or allowAllTrusted")
	}
	return nil // config validation checks '..' elements and device IDs
}

func routeMethods(n *Node) []control.Method {
	return []control.Method{
		control.Typed("v1.transfer.routes.list", "Receiver routes of tagged offers.", func(context.Context, struct{}) ([]config.TransferRouteConfig, error) {
			return append([]config.TransferRouteConfig{}, n.Config().Transfer.Routes...), nil
		}),
		control.Typed("v1.transfer.routes.set", "Save tagged offers of the listed peers in a directory; replaces the tag's route.", func(ctx context.Context, p TransferRouteSetParams) (TransferRouteEditResult, error) {
			if err := CheckTransferRoute(n.paths, p); err != nil {
				return TransferRouteEditResult{}, err
			}
			route := p.Route()
			version, err := n.editTyped(ctx, p.IfVersion, func(c *config.Config) (*config.Config, error) { return c.SetTransferRoute(route), nil })
			if err != nil {
				return TransferRouteEditResult{}, err
			}
			return TransferRouteEditResult{TransferRouteConfig: route, ConfigVersioned: ConfigVersioned{ConfigVersion: version}}, nil
		}),
		control.Typed("v1.transfer.routes.remove", "Remove the route of a tag.", func(ctx context.Context, p TransferRouteRemoveParams) (EditOK, error) {
			return n.editOK(ctx, p.IfVersion, func(c *config.Config) (*config.Config, error) { return c.RemoveTransferRoute(p.Tag) })
		}),
	}
}
