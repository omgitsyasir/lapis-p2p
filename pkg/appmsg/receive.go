// Copyright (C) 2026 The lapis-p2p Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package appmsg

import (
	"encoding/json"

	"github.com/omgitsyasir/lapis-p2p/internal/apptopic"
	"github.com/omgitsyasir/lapis-p2p/pkg/events"
	"github.com/omgitsyasir/lapis-p2p/pkg/transport"
)

// handleMessage runs on the connection's control read loop, so it never
// blocks: a token check, a config read, one non-blocking publish and one
// small write. The sender is c.RemoteID(); nothing in the payload names it.
func (m *Manager) handleMessage(c *transport.Conn, msg transport.Message) {
	m.receive(connLink{c}, msg.Data)
}

// receive handles one app.message from the peer on l.
func (m *Manager) receive(c link, raw json.RawMessage) {
	if m.opts.Mute {
		return
	}
	peer := c.RemoteID()
	// The flood check precedes every parse, validation and publish. A limited
	// message yields at most one small nack, and only when its id is valid,
	// so an id is never echoed unchecked.
	if !m.limit.allow(peer, m.opts.RateLimit()) {
		var h struct {
			ID string `json:"id"`
		}
		if json.Unmarshal(raw, &h) == nil && ValidID(h.ID) {
			m.answer(c, h.ID, NackRateLimited)
		}
		return
	}
	var w wireMessage
	if err := json.Unmarshal(raw, &w); err != nil || !ValidID(w.ID) {
		m.answer(c, "", NackInvalid) // never echo an id that failed validation
		return
	}
	data, err := compactData(unescapeHTML(w.Data))
	if err != nil || !apptopic.Valid(w.Topic) {
		m.answer(c, w.ID, NackInvalid)
		return
	}
	if m.opts.Allowed == nil || !m.opts.Allowed(peer, w.Topic) {
		// Identical for unknown and forbidden topics: no enumeration.
		m.opts.Bus.Publish(events.AppDenied, events.AppDeniedData{DeviceID: peer.String(), Topic: w.Topic})
		m.answer(c, w.ID, NackTopicNotAvailable)
		return
	}

	m.rxMu.Lock()
	now := m.opts.Now()
	set := m.seen[peer]
	if set == nil {
		set = newSeenSet()
		m.seen[peer] = set
	}
	if set.has(w.ID, now) {
		m.rxMu.Unlock()
		m.answer(c, w.ID, "") // duplicate: acknowledged, not delivered again
		return
	}
	_, n := m.opts.Bus.PublishCounted(events.AppMessage, events.AppMessageData{
		ID: w.ID, DeviceID: peer.String(), Topic: w.Topic, Data: data, ReceivedAt: now.UTC(),
	})
	if n > 0 {
		set.add(w.ID, now)
	}
	m.rxMu.Unlock()
	if n == 0 {
		m.answer(c, w.ID, NackNoReceiver)
		return
	}
	m.opts.Logger.Debug("app message delivered", "peer", peer.Short(), "topic", w.Topic, "id", w.ID, "bytes", len(data))
	m.answer(c, w.ID, "")
}

// answer sends an ack (empty reason) or a nack.
func (m *Manager) answer(c link, id, nack string) {
	var err error
	if nack == "" {
		err = c.SendMessage(msgAck, wireAck{ID: id})
	} else {
		err = c.SendMessage(msgNack, wireNack{ID: id, Reason: nack})
	}
	if err != nil {
		m.opts.Logger.Debug("app message answer failed", "err", err)
	}
}
