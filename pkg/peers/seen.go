// Copyright (C) 2026 The lapis-p2p Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

// Presence: when and where each configured peer was last seen. It is kept in
// its own file (not the config) and is disposable.

package peers

import (
	"context"
	"encoding/json"
	"errors"
	"io/fs"
	"log/slog"
	"os"
	"time"

	"github.com/omgitsyasir/lapis-p2p/pkg/config"
	"github.com/omgitsyasir/lapis-p2p/pkg/identity"
	"github.com/omgitsyasir/lapis-p2p/pkg/transport"
)

const (
	seenVersion        = 1
	defaultSeenRefresh = 5 * time.Minute
)

type seenRecord struct {
	LastSeenAt  time.Time `json:"lastSeenAt"`
	LastAddress string    `json:"lastAddress,omitempty"`
}

type seenFile struct {
	V     int                   `json:"v"`
	Peers map[string]seenRecord `json:"peers"`
}

// loadSeen reads Options.SeenFile. Only New calls it, so it needs no lock.
func (m *Manager) loadSeen() {
	if m.opts.SeenFile == "" {
		return
	}
	data, err := os.ReadFile(m.opts.SeenFile)
	if errors.Is(err, fs.ErrNotExist) {
		return
	}
	var f seenFile
	if err == nil {
		err = json.Unmarshal(data, &f)
	}
	if err == nil && f.V != seenVersion {
		err = errors.New("unknown version")
	}
	if err != nil {
		m.opts.Logger.Warn("ignoring unreadable presence file", "path", m.opts.SeenFile, "error", err)
		return
	}
	for s, r := range f.Peers {
		id, err := identity.ParseDeviceID(s)
		if err != nil || r.LastSeenAt.IsZero() {
			continue
		}
		r.LastSeenAt = r.LastSeenAt.UTC()
		m.seen[id] = r
	}
}

// markSeen records that c's peer is seen now and returns that time. Caller
// holds m.mu.
func (m *Manager) markSeen(c *transport.Conn) time.Time {
	now := time.Now().UTC().Round(0)
	m.seen[c.RemoteID()] = seenRecord{LastSeenAt: now, LastAddress: c.RemoteAddr().String()}
	m.seenDirty = true
	return now
}

// refreshSeen records every live connection.
func (m *Manager) refreshSeen() {
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, p := range m.peers {
		if p.conn != nil && p.conn.Err() == nil {
			m.markSeen(p.conn)
		}
	}
}

// saveSeen writes the records if they changed. The caller must not hold m.mu.
// The snapshot is taken under seenMu, so an older one never overwrites a newer
// one, and on return every change made before the call is on disk (unless the
// write failed).
func (m *Manager) saveSeen() {
	if m.opts.SeenFile == "" {
		return
	}
	m.seenMu.Lock()
	defer m.seenMu.Unlock()
	m.mu.Lock()
	if !m.seenDirty {
		m.mu.Unlock()
		return
	}
	f := seenFile{V: seenVersion, Peers: make(map[string]seenRecord, len(m.seen))}
	for id, r := range m.seen {
		f.Peers[id.String()] = r
	}
	m.seenDirty = false
	m.mu.Unlock()

	data, err := json.Marshal(f)
	if err == nil {
		err = config.WriteFileAtomic(m.opts.SeenFile, data, 0o600)
	}
	if err != nil {
		m.mu.Lock()
		m.seenDirty = true
		m.mu.Unlock()
		// Every wake of Run retries: warn for the first failure only.
		level := slog.LevelWarn
		if m.seenFailing {
			level = slog.LevelDebug
		}
		m.opts.Logger.Log(context.Background(), level, "saving presence", "path", m.opts.SeenFile, "error", err)
	}
	m.seenFailing = err != nil
}
