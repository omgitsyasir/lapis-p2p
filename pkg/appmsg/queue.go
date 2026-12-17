// Copyright (C) 2026 The lapis-p2p Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package appmsg

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/omgitsyasir/lapis-p2p/internal/apptopic"
	"github.com/omgitsyasir/lapis-p2p/pkg/config"
	"github.com/omgitsyasir/lapis-p2p/pkg/events"
	"github.com/omgitsyasir/lapis-p2p/pkg/identity"
	"github.com/omgitsyasir/lapis-p2p/pkg/peers"
	"github.com/omgitsyasir/lapis-p2p/pkg/transport"
)

// The queue holds messages sent with Queue until the destination peer
// acknowledges them, they expire, are cancelled, the peer refuses the topic or
// the peer is removed (DropPeers).
// There is one file per destination peer in Options.StateDir, rewritten after
// every change. Order is kept per (peer, topic).
//
// Locking: qmu guards the queue and its files and is the only lock held during
// file I/O. mu guards the flusher bookkeeping and is never held during I/O, so
// OnConnected never blocks. Neither is held while publishing. The only call
// into the peer manager under qmu is IsTrusted (lock order qmu, then the peer
// manager), which makes "still a peer" and the append one step.

// Queue defaults.
const (
	DefaultTTL           = 24 * time.Hour
	MaxTTL               = 7 * 24 * time.Hour
	DefaultRetryInterval = time.Minute
	DefaultSweepInterval = time.Second
	// DefaultSendPace separates the sends of a flush, so that a long queue
	// stays under the receiver's default rate limit.
	DefaultSendPace = 25 * time.Millisecond
)

// Reasons of an app.expired event.
const (
	ExpiredTTL               = "expired"
	ExpiredCancelled         = "cancelled"
	ExpiredTopicNotAvailable = NackTopicNotAvailable
	ExpiredPeerRemoved       = "peer removed"
)

const queueVersion = 1

// removedSuffix marks the queue file of a removed peer that could not be
// deleted.
const removedSuffix = ".removed"

// QueueLimits bounds the queue of one destination peer.
type QueueLimits struct {
	Messages int
	Bytes    int // compact data plus topic, summed over the messages
}

// PendingMessage describes one queued message.
type PendingMessage struct {
	ID        string
	Peer      identity.DeviceID
	Topic     string
	Bytes     int
	CreatedAt time.Time
	ExpiresAt time.Time
}

type queued struct {
	ID        string          `json:"id"`
	Topic     string          `json:"topic"`
	Data      json.RawMessage `json:"data"`
	CreatedAt time.Time       `json:"createdAt"`
	ExpiresAt time.Time       `json:"expiresAt"`
}

func (q queued) size() int                  { return len(q.Data) + len(q.Topic) }
func (q queued) expired(now time.Time) bool { return !now.Before(q.ExpiresAt) }

// orphan is a message that is dropped and still needs its app.expired.
type orphan struct {
	peer      identity.DeviceID
	id, topic string
}

type queueFile struct {
	V        int      `json:"v"`
	Peer     string   `json:"peer"`
	Messages []queued `json:"messages"`
}

// OnConnected flushes the peer's queue on its new connection. It never blocks.
func (m *Manager) OnConnected(c *transport.Conn) { m.kick(c.RemoteID()) }

// Pending lists the queued messages for peer (every peer if it is empty),
// oldest first.
func (m *Manager) Pending(peer identity.DeviceID) []PendingMessage {
	now := m.opts.Now()
	out := []PendingMessage{}
	m.qmu.Lock()
	for _, id := range m.queuePeers() {
		if !peer.IsEmpty() && id != peer {
			continue
		}
		for _, q := range m.queue[id] {
			if !q.expired(now) {
				out = append(out, PendingMessage{ID: q.ID, Peer: id, Topic: q.Topic, Bytes: q.size(),
					CreatedAt: q.CreatedAt, ExpiresAt: q.ExpiresAt})
			}
		}
	}
	m.qmu.Unlock()
	slices.SortStableFunc(out, func(a, b PendingMessage) int { return a.CreatedAt.Compare(b.CreatedAt) })
	return out
}

// Cancel removes a queued message and publishes app.expired. A message that is
// being sent at this moment may still be delivered. An unknown, expired or
// already delivered ID is ErrNotFound.
func (m *Manager) Cancel(id string) error {
	now := m.opts.Now()
	m.qmu.Lock()
	if m.ctx.Err() != nil {
		m.qmu.Unlock()
		return ErrNotRunning
	}
	for peer, msgs := range m.queue {
		i := slices.IndexFunc(msgs, func(q queued) bool { return q.ID == id })
		if i < 0 || msgs[i].expired(now) {
			continue
		}
		topic := msgs[i].Topic
		rest := slices.Delete(slices.Clone(msgs), i, i+1)
		if err := m.save(peer, rest); err != nil {
			m.qmu.Unlock()
			return fmt.Errorf("app queue: %w", err)
		}
		m.store(peer, rest)
		m.qmu.Unlock()
		m.publishExpired(peer, id, topic, ExpiredCancelled)
		return nil
	}
	m.qmu.Unlock()
	return fmt.Errorf("%w: no queued message %q", ErrNotFound, id)
}

// DropPeers discards the queued messages of removed peers, from memory and
// disk, and makes sends to them that are still under way fail instead of
// queueing. A message being sent at this moment may still be delivered, but
// gets no app.delivered. The returned function publishes app.expired for the
// dropped messages; call it once, when the removal itself has been announced.
func (m *Manager) DropPeers(ids []identity.DeviceID) (publish func()) {
	if len(ids) == 0 {
		return func() {}
	}
	m.qmu.Lock()
	defer m.qmu.Unlock()
	if m.ctx.Err() != nil {
		return func() {} // the files are dropped at the next load
	}
	var gone []orphan
	for _, peer := range ids {
		m.removals[peer]++
		msgs := m.queue[peer]
		// Even with nothing queued, an earlier failed write may have left a file.
		m.discard(peer)
		delete(m.queue, peer)
		for _, q := range msgs {
			gone = append(gone, orphan{peer, q.ID, q.Topic})
		}
	}
	return func() { m.publishDropped(gone) }
}

func (m *Manager) publishDropped(gone []orphan) {
	for _, g := range gone {
		m.publishExpired(g.peer, g.id, g.topic, ExpiredPeerRemoved)
	}
}

// discard makes sure the queue file of a removed peer is never loaded again:
// it is deleted or, failing that, set aside or emptied. If all of that fails,
// sweep and stop try again until a later save replaces the file. qmu is held.
func (m *Manager) discard(peer identity.DeviceID) {
	if m.opts.StateDir == "" {
		return // no queueing, no files
	}
	err := m.save(peer, nil)
	if err == nil {
		return
	}
	path := m.queuePath(peer)
	if m.renameFile(path, path+removedSuffix) == nil || m.truncateFile(path, 0) == nil {
		delete(m.stale, peer)
		m.opts.Logger.Warn("app queue file not deleted, disabled instead", "peer", peer.Short(), "err", err)
		return
	}
	if !m.stale[peer] {
		m.stale[peer] = true
		m.opts.Logger.Warn("app queue not removed, will retry", "peer", peer.Short(), "err", err)
	}
}

// discardStale retries the files discard could not get rid of. qmu is held.
func (m *Manager) discardStale() {
	for peer := range m.stale {
		m.discard(peer)
	}
}

// removalCount is how often peer has been dropped.
func (m *Manager) removalCount(peer identity.DeviceID) uint64 {
	m.qmu.Lock()
	defer m.qmu.Unlock()
	return m.removals[peer]
}

// enqueue appends a message to the peer's queue and writes it to disk before
// returning. since is the removalCount at the start of the send.
func (m *Manager) enqueue(peer identity.DeviceID, since uint64, id, topic string, data json.RawMessage, ttl time.Duration) error {
	lim := m.queueLimits()
	m.qmu.Lock()
	defer m.qmu.Unlock()
	if m.ctx.Err() != nil {
		return ErrNotRunning
	}
	if m.removals[peer] != since || !m.opts.Peers.IsTrusted(peer) {
		return fmt.Errorf("%w: peer removed", peers.ErrNotTrusted)
	}
	now := m.opts.Now().UTC().Round(0)
	q := queued{ID: id, Topic: topic, Data: data, CreatedAt: now, ExpiresAt: now.Add(ttl)}
	n, size := 1, q.size()
	for _, o := range m.queue[peer] {
		if !o.expired(now) {
			n++
			size += o.size()
		}
	}
	if n > lim.Messages || size > lim.Bytes {
		return fmt.Errorf("%w (%d messages, %d bytes per peer)", ErrQueueFull, lim.Messages, lim.Bytes)
	}
	next := append(slices.Clone(m.queue[peer]), q)
	if err := m.save(peer, next); err != nil {
		return fmt.Errorf("app queue: %w", err)
	}
	m.store(peer, next)
	return nil
}

func (m *Manager) queueLimits() QueueLimits {
	var l QueueLimits
	if m.opts.Config != nil {
		l = m.opts.Config()
	}
	if l.Messages <= 0 {
		l.Messages = config.DefaultAppQueueMaxMessages
	}
	if l.Bytes <= 0 {
		l.Bytes = config.DefaultAppQueueMaxBytes
	}
	return l
}

// hasQueued reports whether a message of topic waits for peer.
func (m *Manager) hasQueued(peer identity.DeviceID, topic string) bool {
	now := m.opts.Now()
	m.qmu.Lock()
	defer m.qmu.Unlock()
	return slices.ContainsFunc(m.queue[peer], func(q queued) bool { return q.Topic == topic && !q.expired(now) })
}

// stillQueued reports whether the message was neither removed nor expired.
func (m *Manager) stillQueued(peer identity.DeviceID, id string) bool {
	now := m.opts.Now()
	m.qmu.Lock()
	defer m.qmu.Unlock()
	return slices.ContainsFunc(m.queue[peer], func(q queued) bool { return q.ID == id && !q.expired(now) })
}

// remove drops a delivered or refused message and reports whether it was
// still queued. A failed write is logged: at worst the message is sent again
// after a restart, and the receiver deduplicates by ID.
func (m *Manager) remove(peer identity.DeviceID, id string) bool {
	m.qmu.Lock()
	defer m.qmu.Unlock()
	msgs := m.queue[peer]
	i := slices.IndexFunc(msgs, func(q queued) bool { return q.ID == id })
	if i < 0 {
		return false
	}
	rest := slices.Delete(slices.Clone(msgs), i, i+1)
	if err := m.save(peer, rest); err != nil {
		m.opts.Logger.Warn("app queue not saved", "peer", peer.Short(), "err", err)
	}
	m.store(peer, rest)
	return true
}

// store replaces the in-memory queue of peer; qmu is held.
func (m *Manager) store(peer identity.DeviceID, msgs []queued) {
	if len(msgs) == 0 {
		delete(m.queue, peer)
		return
	}
	m.queue[peer] = msgs
}

// queuePeers returns the peers with queued messages in a stable order; qmu is
// held.
func (m *Manager) queuePeers() []identity.DeviceID {
	return slices.SortedFunc(maps.Keys(m.queue), func(a, b identity.DeviceID) int { return bytes.Compare(a[:], b[:]) })
}

// sweep expires messages past their TTL and reports those that load dropped.
func (m *Manager) sweep() {
	var expired []orphan
	now := m.opts.Now()
	m.qmu.Lock()
	m.discardStale()
	dropped := m.orphans
	m.orphans = nil
	for _, peer := range m.queuePeers() {
		var rest []queued
		n := len(expired)
		for _, q := range m.queue[peer] {
			if q.expired(now) {
				expired = append(expired, orphan{peer, q.ID, q.Topic})
			} else {
				rest = append(rest, q)
			}
		}
		if len(expired) == n {
			continue
		}
		if err := m.save(peer, rest); err != nil {
			m.opts.Logger.Warn("app queue not saved", "peer", peer.Short(), "err", err)
		}
		m.store(peer, rest)
	}
	m.qmu.Unlock()
	m.publishDropped(dropped)
	for _, g := range expired {
		m.publishExpired(g.peer, g.id, g.topic, ExpiredTTL)
	}
}

// retryAll flushes every connected peer that has queued messages.
func (m *Manager) retryAll() {
	m.qmu.Lock()
	ids := m.queuePeers()
	m.qmu.Unlock()
	for _, id := range ids {
		if m.live(id) != nil {
			m.kick(id)
		}
	}
}

// goTracked starts f unless the manager has stopped; Run waits for it. mu is
// held.
func (m *Manager) goTracked(f func()) bool {
	if m.stopped {
		return false
	}
	m.wg.Go(f)
	return true
}

// kick makes sure a flush pass runs for peer after this call. There is at most
// one flusher per peer; a kick while it runs marks it for one more pass.
func (m *Manager) kick(peer identity.DeviceID) {
	if m.opts.StateDir == "" {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, running := m.flushing[peer]; running {
		m.flushing[peer] = true
		return
	}
	if m.goTracked(func() { m.flush(peer) }) {
		m.flushing[peer] = false
	}
}

func (m *Manager) flush(peer identity.DeviceID) {
	for {
		m.flushPass(peer)
		// Deciding to exit and unregistering are one step, so no kick is lost.
		m.mu.Lock()
		if !m.flushing[peer] || m.stopped {
			delete(m.flushing, peer)
			m.mu.Unlock()
			return
		}
		m.flushing[peer] = false
		m.mu.Unlock()
	}
}

// flushPass sends the peer's queued messages, oldest first, until one of them
// shows that the peer cannot take more now.
func (m *Manager) flushPass(peer identity.DeviceID) {
	m.qmu.Lock()
	msgs := slices.Clone(m.queue[peer])
	m.qmu.Unlock()
	blocked := map[string]bool{} // topics that keep their order for a later pass
	for _, q := range msgs {
		if m.ctx.Err() != nil {
			return
		}
		if blocked[q.Topic] || !m.stillQueued(peer, q.ID) {
			continue
		}
		c := m.live(peer)
		if c == nil || !c.HasFeature(Feature) {
			return
		}
		err := m.transmit(m.ctx, c, q.ID, q.Topic, q.Data)
		switch {
		case err == nil:
			// A message cancelled or expired while in flight already had
			// its app.expired event.
			if m.remove(peer, q.ID) {
				m.publishDelivered(peer, q.ID, q.Topic)
			}
		case errors.Is(err, ErrTopicNotAvailable):
			if m.remove(peer, q.ID) {
				m.publishExpired(peer, q.ID, q.Topic, ExpiredTopicNotAvailable)
			}
		case errors.Is(err, ErrNoReceiver), errors.Is(err, ErrInvalid):
			blocked[q.Topic] = true
		default: // rate limited, no ack, connection lost, shutting down
			return
		}
		if !m.pause(m.ctx, m.opts.SendPace) {
			return
		}
	}
}

func (m *Manager) pause(ctx context.Context, d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
		return true
	case <-ctx.Done():
		return false
	}
}

func (m *Manager) publishDelivered(peer identity.DeviceID, id, topic string) {
	m.opts.Bus.Publish(events.AppDelivered, events.AppDeliveredData{ID: id, DeviceID: peer.String(), Topic: topic})
}

func (m *Manager) publishExpired(peer identity.DeviceID, id, topic, reason string) {
	m.opts.Bus.Publish(events.AppExpired, events.AppExpiredData{ID: id, DeviceID: peer.String(), Topic: topic, Reason: reason})
}

// Queue files.

func (m *Manager) queuePath(peer identity.DeviceID) string {
	return filepath.Join(m.opts.StateDir, peer.String()+".json")
}

// save writes the peer's queue file, or removes it when msgs is empty; qmu is
// held.
func (m *Manager) save(peer identity.DeviceID, msgs []queued) error {
	path := m.queuePath(peer)
	if len(msgs) == 0 {
		if err := m.removeFile(path); err != nil && !errors.Is(err, fs.ErrNotExist) {
			return err
		}
		delete(m.stale, peer)
		return nil
	}
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false) // load undoes the escapes the encoder still adds
	if err := enc.Encode(queueFile{V: queueVersion, Peer: peer.String(), Messages: msgs}); err != nil {
		return err
	}
	if err := config.WriteFileAtomic(path, buf.Bytes(), 0o600); err != nil {
		return err
	}
	delete(m.stale, peer) // the old content is gone
	return nil
}

// load reads the queue directory. Expired messages are kept: the first sweep
// reports them, when subscribers can see it. The file of a peer that is no
// longer configured (removed while the daemon was down) is deleted.
func (m *Manager) load() {
	if m.opts.StateDir == "" {
		return
	}
	entries, err := os.ReadDir(m.opts.StateDir)
	if err != nil {
		if !errors.Is(err, fs.ErrNotExist) {
			m.opts.Logger.Warn("app queue not loaded", "err", err)
		}
		return
	}
	for _, e := range entries {
		name := e.Name()
		if e.IsDir() || strings.HasPrefix(name, ".") || strings.HasSuffix(name, ".corrupt") || strings.HasSuffix(name, removedSuffix) {
			continue // temporary files and files set aside earlier
		}
		stem, ok := strings.CutSuffix(name, ".json")
		peer, err := identity.ParseDeviceID(stem)
		if !ok || err != nil || peer.String() != stem {
			m.opts.Logger.Warn("ignoring a file in the app queue directory", "file", name)
			continue
		}
		path := filepath.Join(m.opts.StateDir, name)
		msgs, err := readQueueFile(path, peer)
		if err != nil {
			// Set it aside: the next enqueue would overwrite it.
			m.opts.Logger.Warn("unreadable app queue file set aside", "file", name+".corrupt", "err", err)
			if err := os.Rename(path, path+".corrupt"); err != nil {
				m.opts.Logger.Warn("app queue file not renamed", "file", name, "err", err)
			}
			continue
		}
		if !m.opts.Peers.IsTrusted(peer) {
			for _, q := range msgs {
				m.orphans = append(m.orphans, orphan{peer, q.ID, q.Topic})
			}
			if err := os.Remove(path); err != nil {
				m.opts.Logger.Warn("app queue not removed", "peer", peer.Short(), "err", err)
			}
			continue
		}
		m.store(peer, msgs)
	}
}

func readQueueFile(path string, peer identity.DeviceID) ([]queued, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var f queueFile
	if err := json.Unmarshal(raw, &f); err != nil {
		return nil, err
	}
	if f.V != queueVersion {
		return nil, fmt.Errorf("unknown version %d", f.V)
	}
	if f.Peer != peer.String() {
		return nil, errors.New("the file names another peer")
	}
	for i := range f.Messages {
		q := &f.Messages[i]
		// Queued data went through Validate, so unescaping restores it.
		data, err := compactData(unescapeHTML(q.Data))
		if err != nil || !ValidID(q.ID) || !apptopic.Valid(q.Topic) {
			return nil, fmt.Errorf("message %d is invalid", i)
		}
		q.Data = data
	}
	return f.Messages, nil
}
