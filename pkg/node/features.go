// Copyright (C) 2026 The lapis-p2p Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package node

import (
	"slices"

	"github.com/omgitsyasir/lapis-p2p/pkg/control"
	"github.com/omgitsyasir/lapis-p2p/pkg/identity"
	"github.com/omgitsyasir/lapis-p2p/pkg/transport"
)

// wireFeature is one peer-to-peer feature this node announces in its hello.
type wireFeature struct {
	name string
	on   func(*Node) bool
}

func always(*Node) bool { return true }

// wireFeatures is the registry of announced wire features. Names must equal
// pkg/capabilities feature names (enforced by TestWireFeaturesAreCapabilities).
// Each later item that adds a peer-to-peer feature appends exactly one entry
// here and one to capabilities in the same change. Nothing secret may ever
// become a feature name: the hello is also sent to devices that are pairing.
//
// The baseline names are informational: v0.1.0 peers support them too but
// announce nothing, so only features introduced in v0.2.0 or later may be
// gated on.
var wireFeatures = []wireFeature{
	{"app.messages", always},
	{"transfer", always},
	{"transfer.multisource", always},
	{"transfer.tag", always},
}

// localFeatures is the feature list for this node's outgoing hello.
func (n *Node) localFeatures() []string {
	var out []string
	for _, f := range wireFeatures {
		if f.on(n) && !slices.Contains(n.testDropFeatures, f.name) {
			out = append(out, f.name)
		}
	}
	return transport.CleanFeatures(out)
}

// requirePeerFeature fails at once, instead of timing out, when a peer-to-peer
// RPC targets a peer that is offline or did not announce the feature. The
// error carries reason unknown-peer, peer-not-connected or peer-unsupported
// (with data.feature). It returns the error interface so success is a true nil.
func (n *Node) requirePeerFeature(id identity.DeviceID, feature string) error {
	m := n.Peers()
	if m == nil {
		return errNotRunning()
	}
	return fail(m.RequireFeature(id, feature), control.ReasonPeerNotConnected)
}
