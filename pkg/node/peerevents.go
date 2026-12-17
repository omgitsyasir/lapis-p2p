// Copyright (C) 2026 The lapis-p2p Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package node

import (
	"encoding/json"
	"maps"
	"slices"

	"github.com/omgitsyasir/lapis-p2p/pkg/config"
	"github.com/omgitsyasir/lapis-p2p/pkg/events"
	"github.com/omgitsyasir/lapis-p2p/pkg/identity"
)

type peerEvent struct {
	typ  events.Type
	data any
}

// peerChanges returns the lifecycle events for a change of the peer list from
// old to next: removals (old order), then additions, then updates (next
// order), at most one per peer. Reordering is not a change. A new PeerConfig
// field must be compared in peerUpdate.
func peerChanges(old, next []config.PeerConfig, source string) []peerEvent {
	before := make(map[identity.DeviceID]config.PeerConfig, len(old))
	for _, p := range old {
		before[p.DeviceID] = p
	}
	kept := make(map[identity.DeviceID]bool, len(next))
	for _, p := range next {
		kept[p.DeviceID] = true
	}
	var out, updated []peerEvent
	for _, p := range old {
		if !kept[p.DeviceID] {
			out = append(out, peerEvent{events.PeerRemoved, events.PeerRemovedData{DeviceID: p.DeviceID.String(), Name: p.Name, Source: source}})
		}
	}
	for _, p := range next {
		o, ok := before[p.DeviceID]
		if !ok {
			out = append(out, peerEvent{events.PeerAdded, events.PeerAddedData{DeviceID: p.DeviceID.String(), Name: p.Name, Role: p.EffectiveRole(), Source: source}})
		} else if d, changed := peerUpdate(o, p); changed {
			updated = append(updated, peerEvent{events.PeerUpdated, d})
		}
	}
	return append(out, updated...)
}

// removedPeers returns the IDs that are in old but no longer in next.
func removedPeers(old, next []config.PeerConfig) []identity.DeviceID {
	kept := make(map[identity.DeviceID]bool, len(next))
	for _, p := range next {
		kept[p.DeviceID] = true
	}
	var out []identity.DeviceID
	for _, p := range old {
		if !kept[p.DeviceID] {
			out = append(out, p.DeviceID)
		}
	}
	return out
}

// peerUpdate reports how a peer's settings changed. The payload shares no
// memory with the config, so subscribers cannot modify it.
func peerUpdate(o, p config.PeerConfig) (events.PeerUpdatedData, bool) {
	d := events.PeerUpdatedData{DeviceID: p.DeviceID.String(), Name: p.Name, Role: p.EffectiveRole()}
	if o.Name != p.Name {
		d.Changed = append(d.Changed, "name")
	}
	if !slices.Equal(o.Addresses, p.Addresses) {
		d.Changed = append(d.Changed, "addresses")
		// Events reach parent logs (daemon --json), so relay tokens are hidden.
		v := make([]string, 0, len(p.Addresses))
		for _, a := range p.Addresses {
			v = append(v, config.RedactSecrets(a))
		}
		d.Addresses = &v
	}
	if o.AutoAccept != p.AutoAccept {
		d.Changed = append(d.Changed, "autoAccept")
		d.AutoAccept = new(p.AutoAccept)
	}
	if o.EffectiveRole() != p.EffectiveRole() {
		d.Changed = append(d.Changed, "role")
	}
	if v := overrideMap(p.Overrides); !maps.Equal(overrideMap(o.Overrides), v) {
		d.Changed = append(d.Changed, "overrides")
		d.Overrides = &v
	}
	if o.Introducer != p.Introducer {
		d.Changed = append(d.Changed, "introducer")
		d.Introducer = new(p.Introducer)
	}
	if o.IntroducedBy != p.IntroducedBy {
		d.Changed = append(d.Changed, "introducedBy")
		by := ""
		if !p.IntroducedBy.IsEmpty() {
			by = p.IntroducedBy.String()
		}
		d.IntroducedBy = &by
	}
	return d, len(d.Changed) > 0
}

// overrideMap returns the set overrides by JSON name; never nil.
func overrideMap(o *config.PeerOverrides) map[string]bool {
	m := map[string]bool{}
	if o != nil {
		// A struct of optional bools always round-trips.
		b, _ := json.Marshal(o)
		_ = json.Unmarshal(b, &m)
	}
	return m
}
