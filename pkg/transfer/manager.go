// Copyright (C) 2026 The lapis-p2p Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

// Package transfer sends files and directories between trusted peers,
// resumably and with delta sync.
//
// Files are cut into content-defined chunks (FastCDC, 64 KiB-1 MiB, about
// 256 KiB on average) identified by BLAKE3. The sender offers a transfer on
// the control stream; the receiver (after consent) fetches the manifest and
// pulls the chunks it lacks over low-priority bulk streams, asking for them
// with a bitmap. Chunks it already has — verified in a partial download, or
// present in the existing copy of the file (an older save game) — are never
// sent. Files are written to "<name>.lapis-tmp", verified as a whole, then
// renamed into place. Progress is persisted under the profile's state
// directory, so a transfer survives disconnects and restarts.
package transfer

import (
	"cmp"
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/omgitsyasir/lapis-p2p/internal/errtag"
	"github.com/omgitsyasir/lapis-p2p/pkg/config"
	"github.com/omgitsyasir/lapis-p2p/pkg/events"
	"github.com/omgitsyasir/lapis-p2p/pkg/identity"
	"github.com/omgitsyasir/lapis-p2p/pkg/peers"
	"github.com/omgitsyasir/lapis-p2p/pkg/transport"
)

// Peers is what the manager needs from the peer manager (*peers.Manager).
type Peers interface {
	Conn(id identity.DeviceID) *transport.Conn
	WaitConn(ctx context.Context, id identity.DeviceID) (*transport.Conn, error)
	IsTrusted(id identity.DeviceID) bool
	Conns() []*transport.Conn
	HandleControl(typ string, h peers.ControlHandler)
}

// Options configures a Manager.
type Options struct {
	Peers    Peers
	Bus      *events.Bus
	Logger   *slog.Logger
	StateDir string // where transfer records and manifests are kept (required)

	// Directory returns the default destination of incoming transfers.
	Directory func() string
	// AutoAccept reports whether offers from a peer are accepted without asking.
	AutoAccept func(identity.DeviceID) bool
	// Shares returns what peers may pull.
	Shares func() []config.ShareConfig
	// FullAccess reports peers that may pull from every share, beyond those
	// whose allow list names them (role full or admin). Optional.
	FullAccess func(identity.DeviceID) bool

	// RateLimit caps the rate at which chunk data is received, in bytes per
	// second (0: unlimited).
	RateLimit int64
	// ProgressInterval is the minimum time between transfer.progress events
	// of one transfer (default 500ms).
	ProgressInterval time.Duration
	// StallTimeout drops a source that sends nothing for this long while
	// other sources could take over (default 30s).
	StallTimeout time.Duration

	// Route returns the destination of a tagged offer from a trusted peer;
	// ok is false when no route applies. It must not block. Optional.
	Route func(peer identity.DeviceID, tag string) (dir string, autoAccept, ok bool)
	// KeepFinished is how long finished transfers are remembered (nil or 0:
	// 168h) and MaxFinished how many at most (nil or 0: 10000).
	KeepFinished func() time.Duration
	MaxFinished  func() int
	// SweepInterval is how often Run forgets old finished transfers (0: 10m).
	SweepInterval time.Duration
}

// Transfer states.
const (
	StateRequested = "requested" // in: pull sent, waiting for the peer's offer
	StateOffered   = "offered"   // out: offer sent, waiting for the receiver
	StatePending   = "pending"   // in: waiting for approval
	StateActive    = "active"    // chunks are moving
	StateWaiting   = "waiting"   // in: interrupted; resumes when the peer is back
	StateCompleted = "completed"
	StateFailed    = "failed"
	StateCancelled = "cancelled"
	StateRejected  = "rejected"
)

func final(state string) bool {
	switch state {
	case StateCompleted, StateFailed, StateCancelled, StateRejected:
		return true
	}
	return false
}

// Status describes one transfer.
type Status struct {
	ID            string    `json:"id"`
	Direction     string    `json:"direction" enum:"in,out"`
	Peer          string    `json:"peer" desc:"The other device's DeviceID."`
	Name          string    `json:"name" desc:"File or directory name."`
	State         string    `json:"state" enum:"requested,offered,pending,active,waiting,completed,failed,cancelled,rejected"`
	Files         int       `json:"files"`
	BytesTotal    int64     `json:"bytesTotal"`
	BytesDone     int64     `json:"bytesDone" desc:"Receiving: verified bytes in place. Sending: chunk bytes sent."`
	BytesReceived int64     `json:"bytesReceived,omitempty" desc:"Chunk bytes read from the network, over all attempts."`
	BytesReused   int64     `json:"bytesReused,omitempty" desc:"Bytes copied from local files with identical chunks (delta sync) instead of the network."`
	Directory     string    `json:"directory,omitempty" desc:"Destination directory (incoming)."`
	Source        string    `json:"source,omitempty" desc:"Sent path (outgoing)."`
	Share         string    `json:"share,omitempty" desc:"Share the transfer was pulled from."`
	Tag           string    `json:"tag,omitempty" desc:"Sender-chosen tag (untrusted metadata); pulls keep it locally."`
	Sources       []Source  `json:"sources,omitempty" desc:"Additional peers chunks are fetched from (incoming)."`
	AutoSources   bool      `json:"autoSources,omitempty" desc:"Connected peers are probed for the same content and used as sources (incoming pulls)."`
	Error         string    `json:"error,omitempty"`
	CreatedAt     time.Time `json:"createdAt"`
	UpdatedAt     time.Time `json:"updatedAt"`
}

// record is the persisted state of a transfer.
type record struct {
	Status
	ManifestHash Hash           `json:"manifestHash"`
	Base         string         `json:"base,omitempty"`     // out: directory manifest paths are relative to
	Pulled       bool           `json:"pulled,omitempty"`   // in: requested by us, accepted automatically
	Ref          string         `json:"ref,omitempty"`      // in: "<share>[/<path>]" of a pull, the default for sources
	Notified     bool           `json:"notified,omitempty"` // in: the peer knows the outcome
	FilesDone    Bitmap         `json:"filesDone,omitempty"`
	Chunks       map[int]Bitmap `json:"chunks,omitempty"` // in: verified chunks of unfinished files
}

// Errors returned by Manager methods.
var (
	ErrNotFound    = errors.New("transfer: no such transfer")
	ErrState       = errors.New("transfer: not possible in the transfer's current state")
	ErrUnknownPeer = errors.New("transfer: not a trusted peer")
	ErrNotRunning  = errors.New("transfer: not running")
	ErrInvalid     = errors.New("transfer: invalid request") // bad share reference, bad source, too many sources, unsendable name or file type
)

// permanentError ends a transfer instead of waiting for the peer to return.
type permanentError struct{ err error }

func (e *permanentError) Error() string { return e.err.Error() }
func (e *permanentError) Unwrap() error { return e.err }

func permanent(format string, args ...any) error {
	return &permanentError{fmt.Errorf(format, args...)}
}

var idRe = regexp.MustCompile(`^[a-z0-9]{8,64}$`)

// Manager runs the transfers of one node.
type Manager struct {
	opts   Options
	ctx    context.Context
	cancel context.CancelFunc

	mu        sync.Mutex
	wg        sync.WaitGroup
	stopped   bool
	recs      map[string]*record
	workers   map[string]*worker
	manifests map[string]*Manifest // loaded manifests by transfer ID
	raw       map[string][]byte    // outgoing manifest bytes
	lastProg  map[string]time.Time
	pulling   map[string]bool // IDs of pull requests being prepared
	nFinal    int             // records of recs in a final state

	seedMu sync.Mutex
	seeds  map[string]*seedEntry // manifests of shared paths served as a source
}

type worker struct {
	cancel context.CancelFunc
	kick   bool // a new connection arrived while running: retry instead of waiting
}

// New loads persisted transfers and registers the control handlers. Call
// Run, and OnConnected for every peer connection.
func New(opts Options) (*Manager, error) {
	if opts.StateDir == "" {
		return nil, errors.New("transfer: StateDir is required")
	}
	if opts.Logger == nil {
		opts.Logger = slog.New(slog.DiscardHandler)
	}
	if opts.Bus == nil {
		opts.Bus = events.NewBus()
	}
	if opts.Directory == nil {
		dir := filepath.Join(opts.StateDir, "received")
		opts.Directory = func() string { return dir }
	}
	if opts.AutoAccept == nil {
		opts.AutoAccept = func(identity.DeviceID) bool { return false }
	}
	if opts.FullAccess == nil {
		opts.FullAccess = func(identity.DeviceID) bool { return false }
	}
	if opts.Shares == nil {
		opts.Shares = func() []config.ShareConfig { return nil }
	}
	opts.ProgressInterval = cmp.Or(opts.ProgressInterval, 500*time.Millisecond)
	opts.SweepInterval = cmp.Or(opts.SweepInterval, 10*time.Minute)
	if opts.KeepFinished == nil {
		opts.KeepFinished = func() time.Duration { return 0 }
	}
	if opts.MaxFinished == nil {
		opts.MaxFinished = func() int { return 0 }
	}
	if err := os.MkdirAll(opts.StateDir, 0o700); err != nil {
		return nil, err
	}
	m := &Manager{
		opts: opts, recs: map[string]*record{}, workers: map[string]*worker{},
		manifests: map[string]*Manifest{}, raw: map[string][]byte{}, lastProg: map[string]time.Time{}, pulling: map[string]bool{},
		seeds: map[string]*seedEntry{},
	}
	m.ctx, m.cancel = context.WithCancel(context.Background())
	m.load()
	m.sweep(time.Now())
	for typ, h := range map[string]peers.ControlHandler{
		msgOffer: m.handleOffer, msgAccept: m.handleAccept, msgReject: m.handleReject,
		msgCancel: m.handleCancel, msgDone: m.handleDone, msgPull: m.handlePull,
	} {
		opts.Peers.HandleControl(typ, h)
	}
	return m, nil
}

// load reads persisted records; interrupted incoming transfers wait for
// their peer.
func (m *Manager) load() {
	ents, _ := os.ReadDir(m.opts.StateDir)
	for _, e := range ents {
		id, ok := strings.CutSuffix(e.Name(), ".json")
		if !ok || !idRe.MatchString(id) {
			continue
		}
		b, err := os.ReadFile(filepath.Join(m.opts.StateDir, e.Name()))
		if err != nil {
			continue
		}
		var r record
		if json.Unmarshal(b, &r) != nil || r.ID != id {
			m.opts.Logger.Warn("ignoring unreadable transfer record", "file", e.Name())
			continue
		}
		if r.Direction == "in" && r.State == StateActive {
			r.State = StateWaiting
		}
		m.recs[id] = &r
		if final(r.State) {
			m.nFinal++
		}
	}
}

// sweep forgets finished transfers older than the retention time, then the
// oldest ones above the maximum. Transfers that are not final, or still have
// a worker, are never touched. A completed, rejected or cancelled incoming
// transfer whose sender has not been told yet only expires by age and does not
// count to the maximum: the record is what answers the sender's next offer.
func (m *Manager) sweep(now time.Time) {
	m.mu.Lock()
	defer m.mu.Unlock()
	keep := cmp.Or(m.opts.KeepFinished(), config.TransferConfig{}.KeepFinished())
	limit := cmp.Or(m.opts.MaxFinished(), config.DefaultMaxFinished)
	var trim []*record
	for id, r := range m.recs {
		switch {
		case !final(r.State) || m.workers[id] != nil:
		case now.Sub(r.UpdatedAt) > keep:
			m.forget(id)
		case r.Direction == "in" && r.State != StateFailed && !r.Notified:
		default:
			trim = append(trim, r)
		}
	}
	excess := len(trim) - limit
	if excess <= 0 {
		return
	}
	slices.SortFunc(trim, func(a, b *record) int {
		return cmp.Or(a.UpdatedAt.Compare(b.UpdatedAt), strings.Compare(a.ID, b.ID))
	})
	for _, r := range trim[:excess] {
		m.forget(r.ID)
	}
}

// forget drops a finished record and its files. Callers hold m.mu, so a new
// record with the same ID cannot race the removal.
func (m *Manager) forget(id string) {
	delete(m.recs, id)
	delete(m.manifests, id)
	delete(m.raw, id)
	delete(m.lastProg, id)
	m.removeFiles(id)
	m.nFinal--
}

func (m *Manager) recordPath(id string) string { return filepath.Join(m.opts.StateDir, id+".json") }
func (m *Manager) manifestPath(id string) string {
	return filepath.Join(m.opts.StateDir, id+".manifest.json")
}

func (m *Manager) removeFiles(id string) {
	os.Remove(m.recordPath(id))
	os.Remove(m.manifestPath(id))
}

// persist writes r. Callers hold m.mu.
func (m *Manager) persist(r *record) {
	if m.recs[r.ID] != r {
		return // forgotten by a sweep: a late writer must not bring it back
	}
	r.UpdatedAt = time.Now().UTC()
	b, err := json.Marshal(r)
	if err == nil {
		err = config.WriteFileAtomic(m.recordPath(r.ID), b, 0o600)
	}
	if err != nil {
		m.opts.Logger.Warn("saving transfer state failed", "id", r.ID, "err", err)
	}
}

// goTracked starts f unless the manager is stopping.
func (m *Manager) goTracked(f func()) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.stopped {
		return false
	}
	m.wg.Go(f)
	return true
}

// Run serves until ctx is done, sweeping finished transfers periodically,
// then stops every worker. Interrupted transfers resume after the next start.
func (m *Manager) Run(ctx context.Context) error {
	tick := time.NewTicker(m.opts.SweepInterval)
	defer tick.Stop()
	for ctx.Err() == nil {
		select {
		case <-ctx.Done():
		case now := <-tick.C:
			m.sweep(now)
		}
	}
	m.mu.Lock()
	m.stopped = true
	for _, w := range m.workers {
		w.cancel()
	}
	m.mu.Unlock()
	m.cancel()
	m.wg.Wait()
	return nil
}

// ---- queries ----

// Filter selects transfers for Query; zero fields match everything.
type Filter struct {
	Since     time.Time // updated at or after
	Peer      string    // the other device's DeviceID
	States    []string  // any of these states
	Direction string    // "in" or "out"
	Tag       string
	Limit     int    // at most this many (0: all)
	Cursor    string // the ID of the previous page's last transfer
}

func (f *Filter) matches(s *Status) bool {
	return (f.Since.IsZero() || !s.UpdatedAt.Before(f.Since)) &&
		(f.Peer == "" || s.Peer == f.Peer) &&
		(len(f.States) == 0 || slices.Contains(f.States, s.State)) &&
		(f.Direction == "" || s.Direction == f.Direction) &&
		(f.Tag == "" || s.Tag == f.Tag)
}

// byAge is the order of transfer lists: creation time, then ID.
func byAge(a, b Status) int {
	return cmp.Or(a.CreatedAt.Compare(b.CreatedAt), strings.Compare(a.ID, b.ID))
}

// List returns every known transfer, oldest first.
func (m *Manager) List() []Status {
	out, _ := m.Query(Filter{}) // only a cursor can fail
	return out
}

// Query returns the matching transfers, oldest first, starting after
// f.Cursor. An unknown cursor (bogus, or forgotten since the previous page)
// is ErrInvalid.
func (m *Manager) Query(f Filter) ([]Status, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	var after *record
	if f.Cursor != "" {
		if after = m.recs[f.Cursor]; after == nil {
			return nil, errtag.Tag(fmt.Errorf("transfer: unknown cursor %q", f.Cursor), ErrInvalid)
		}
	}
	out := []Status{}
	for _, r := range m.recs {
		if (after == nil || byAge(r.Status, after.Status) > 0) && f.matches(&r.Status) {
			out = append(out, r.status())
		}
	}
	slices.SortFunc(out, byAge)
	if f.Limit > 0 && len(out) > f.Limit {
		out = out[:f.Limit]
	}
	return out, nil
}

// Unfinished returns the number of transfers not in a final state.
func (m *Manager) Unfinished() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return len(m.recs) - m.nFinal
}

// Get returns one transfer.
func (m *Manager) Get(id string) (Status, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	r, ok := m.recs[id]
	if !ok {
		return Status{}, false
	}
	return r.status(), true
}

// ---- events ----

// status returns a snapshot of r's status that shares no memory with r.
// Callers hold m.mu.
func (r *record) status() Status {
	s := r.Status
	s.Sources = slices.Clone(s.Sources)
	return s
}

func (r *record) data() events.TransferData {
	return events.TransferData{
		ID: r.ID, Direction: r.Direction, DeviceID: r.Peer, Name: r.Name, BytesTotal: r.BytesTotal,
		BytesDone: r.BytesDone, BytesReceived: r.BytesReceived, BytesReused: r.BytesReused,
		Tag: r.Tag, Directory: r.destination(), Share: r.Share,
	}
}

// destination is the directory of an incoming transfer, "" for outgoing ones.
func (r *record) destination() string {
	if r.Direction != "in" {
		return ""
	}
	return r.Directory
}

// progress publishes transfer.progress at most every ProgressInterval.
// Callers hold m.mu.
func (m *Manager) progress(r *record, force bool) {
	now := time.Now()
	if !force && now.Sub(m.lastProg[r.ID]) < m.opts.ProgressInterval {
		return
	}
	m.lastProg[r.ID] = now
	m.opts.Bus.Publish(events.TransferProgress, r.data())
}

// finish moves r to a final state. Callers hold m.mu.
func (m *Manager) finish(r *record, state, reason string) {
	if final(r.State) {
		return
	}
	r.State, r.Error = state, reason
	if m.recs[r.ID] == r {
		m.nFinal++
	}
	if w := m.workers[r.ID]; w != nil {
		w.cancel()
	}
	delete(m.lastProg, r.ID)
	m.persist(r)
	delete(m.manifests, r.ID)
	delete(m.raw, r.ID)
	os.Remove(m.manifestPath(r.ID))
	if state == StateCompleted {
		m.opts.Bus.Publish(events.TransferCompleted, r.data())
		return
	}
	m.opts.Bus.Publish(events.TransferFailed, events.TransferFailedData{
		ID: r.ID, Direction: r.Direction, DeviceID: r.Peer, Name: r.Name, State: state, Reason: reason,
		Tag: r.Tag, Directory: r.destination(), Share: r.Share,
	})
}

// send sends a control message to the peer if it is connected (best effort;
// offers and pulls are re-sent on reconnect).
func (m *Manager) send(peer string, typ string, v any) {
	id, err := identity.ParseDeviceID(peer)
	if err != nil {
		return
	}
	if c := m.opts.Peers.Conn(id); c != nil {
		m.goTracked(func() { c.Control().SendData(typ, 0, v) })
	}
}

func newID() string { return strings.ToLower(rand.Text())[:16] }

// ---- sending ----

// Send offers a file or directory to a peer. The files are chunked and
// hashed first; the offer is delivered when the peer is (or next becomes)
// connected, and chunks are read from src when the receiver asks for them.
func (m *Manager) Send(peer identity.DeviceID, src string) (Status, error) {
	return m.SendTagged(peer, src, "")
}

// SendTagged is Send with a tag the receiver may route by.
func (m *Manager) SendTagged(peer identity.DeviceID, src, tag string) (Status, error) {
	if !m.opts.Peers.IsTrusted(peer) {
		return Status{}, ErrUnknownPeer
	}
	if err := checkTag(tag); err != nil {
		return Status{}, err
	}
	man, base, err := Build(src)
	if err != nil {
		return Status{}, err
	}
	abs, _ := filepath.Abs(src)
	st, offer, err := m.newOutgoing(newID(), peer, man, base, abs, "", tag)
	if err != nil {
		return Status{}, err
	}
	m.deliver(peer, msgOffer, offer)
	return st, nil
}

// checkTag rejects an invalid tag chosen by a local caller.
func checkTag(tag string) error {
	if tag != "" && !config.ValidTransferTag(tag) {
		return errtag.Tag(fmt.Errorf("transfer: invalid tag %q", tag), ErrInvalid)
	}
	return nil
}

// newOutgoing registers an outgoing transfer and returns snapshots of its
// status and offer taken under m.mu: once the record is in m.recs, control
// handlers and workers may change it concurrently.
func (m *Manager) newOutgoing(id string, peer identity.DeviceID, man *Manifest, base, src, share, tag string) (Status, offerMsg, error) {
	raw, h, err := man.Encode()
	if err != nil {
		return Status{}, offerMsg{}, err
	}
	now := time.Now().UTC()
	r := &record{
		Status: Status{
			ID: id, Direction: "out", Peer: peer.String(), Name: man.Name, State: StateOffered,
			Files: len(man.Files), BytesTotal: man.TotalSize(), Source: src, Share: share, Tag: tag, CreatedAt: now,
		},
		ManifestHash: h, Base: base,
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.stopped {
		return Status{}, offerMsg{}, ErrNotRunning
	}
	// Checked, written and registered under one lock: the manifest file
	// belongs to whoever holds the ID.
	if _, taken := m.recs[id]; taken {
		return Status{}, offerMsg{}, errors.New("transfer: ID in use")
	}
	if err := config.WriteFileAtomic(m.manifestPath(id), raw, 0o600); err != nil {
		return Status{}, offerMsg{}, err
	}
	m.recs[id] = r
	m.manifests[id], m.raw[id] = man, raw
	m.persist(r)
	return r.status(), r.offer(), nil
}

// offer builds the offer message. Callers hold m.mu.
func (r *record) offer() offerMsg {
	return offerMsg{ID: r.ID, Name: r.Name, Files: r.Files, Bytes: r.BytesTotal, Manifest: r.ManifestHash, Share: r.Share, Tag: r.Tag}
}

// deliver sends a message over the connection the peer has at the time of
// sending, dialing it on demand.
func (m *Manager) deliver(peer identity.DeviceID, typ string, v any) {
	m.goTracked(func() {
		ctx, cancel := context.WithTimeout(m.ctx, 30*time.Second)
		defer cancel()
		if c, err := m.opts.Peers.WaitConn(ctx, peer); err == nil {
			c.Control().SendData(typ, 0, v)
		}
	})
}

// ---- receiving: consent ----

// Approve accepts a pending incoming transfer into dir (default: the
// configured directory).
func (m *Manager) Approve(id, dir string) (Status, error) {
	return m.accept(id, dir, true)
}

func (m *Manager) accept(id, dir string, explicit bool) (Status, error) {
	m.mu.Lock()
	r, ok := m.recs[id]
	switch {
	case !ok || r.Direction != "in":
		m.mu.Unlock()
		return Status{}, ErrNotFound
	case r.State != StatePending:
		m.mu.Unlock()
		return r.status(), fmt.Errorf("%w (%s)", ErrState, r.State)
	}
	if dir != "" || r.Directory == "" {
		d := cmp.Or(dir, m.opts.Directory())
		abs, err := filepath.Abs(d)
		if err != nil {
			m.mu.Unlock()
			return r.status(), err
		}
		r.Directory = abs
	}
	if err := os.MkdirAll(r.Directory, 0o755); err != nil {
		m.mu.Unlock()
		return r.status(), err
	}
	r.State = StateActive
	m.persist(r)
	st := r.status()
	m.opts.Bus.Publish(events.TransferAccepted, r.data())
	m.mu.Unlock()
	m.send(st.Peer, msgAccept, idMsg{ID: id})
	m.opts.Logger.Info("receiving transfer", "id", id, "name", st.Name, "directory", st.Directory, "explicit", explicit)
	m.startWorker(id)
	return st, nil
}

// Reject refuses a pending incoming transfer.
func (m *Manager) Reject(id string) (Status, error) {
	m.mu.Lock()
	r, ok := m.recs[id]
	if !ok || r.Direction != "in" {
		m.mu.Unlock()
		return Status{}, ErrNotFound
	}
	if r.State != StatePending {
		m.mu.Unlock()
		return r.status(), fmt.Errorf("%w (%s)", ErrState, r.State)
	}
	m.finish(r, StateRejected, "rejected by this device")
	st := r.status()
	m.mu.Unlock()
	if peer, err := identity.ParseDeviceID(st.Peer); err == nil {
		m.tell(peer, msgReject, idMsg{ID: id, Reason: "rejected"})
	}
	return st, nil
}

// Cancel stops a transfer in either direction and tells the peer. Partial
// files of an incoming transfer are deleted.
func (m *Manager) Cancel(id string) (Status, error) {
	m.mu.Lock()
	r, ok := m.recs[id]
	if !ok {
		m.mu.Unlock()
		return Status{}, ErrNotFound
	}
	if final(r.State) {
		m.mu.Unlock()
		return r.status(), fmt.Errorf("%w (%s)", ErrState, r.State)
	}
	man := m.cachedManifest(id)
	m.finish(r, StateCancelled, "cancelled by this device")
	st, filesDone, dir := r.status(), r.FilesDone, r.Directory
	m.mu.Unlock()
	if peer, err := identity.ParseDeviceID(st.Peer); err == nil {
		m.tell(peer, msgCancel, idMsg{ID: id, Reason: "cancelled"})
	}
	if st.Direction == "in" {
		removeStaging(man, dir, filesDone)
	}
	return st, nil
}

// removeStaging deletes the partial files of unfinished files, leaving alone
// anything reached through a link.
func removeStaging(man *Manifest, dir string, done Bitmap) {
	if man == nil || dir == "" {
		return
	}
	t, err := openDest(dir, false)
	if err != nil || t == nil {
		return
	}
	defer t.Close()
	for i, f := range man.Files {
		if done.Has(i) {
			continue
		}
		p, err := t.dir(path.Dir(f.Path), false)
		if err != nil || p == nil {
			continue
		}
		tmp := path.Base(f.Path) + TempSuffix
		if fi, err := t.entry(p, tmp, f.Path+TempSuffix); err == nil && fi != nil {
			p.Remove(tmp)
		}
	}
}

// Pull asks a peer to send a file or directory from one of its shares:
// ref is "<share>" or "<share>/<path inside>". The transfer is accepted
// automatically into dir (default: the configured directory) when the
// peer's offer arrives.
func (m *Manager) Pull(peer identity.DeviceID, ref, dir string) (Status, error) {
	return m.PullFrom(peer, ref, dir, nil, false)
}

// PullFrom is Pull with additional sources: peers holding the same content
// (the same manifest hash) in a share this device may pull from. Each
// source's Share defaults to ref. With auto, every connected trusted peer
// is probed for ref and used if it holds the same content.
func (m *Manager) PullFrom(peer identity.DeviceID, ref, dir string, sources []Source, auto bool) (Status, error) {
	return m.PullTagged(peer, ref, dir, sources, auto, "")
}

// PullTagged is PullFrom with a tag kept on this device's record; it is not
// sent to the sharer and no route applies to a pull.
func (m *Manager) PullTagged(peer identity.DeviceID, ref, dir string, sources []Source, auto bool, tag string) (Status, error) {
	if !m.opts.Peers.IsTrusted(peer) {
		return Status{}, ErrUnknownPeer
	}
	if err := checkTag(tag); err != nil {
		return Status{}, err
	}
	share, _, _ := strings.Cut(ref, "/")
	if !ValidShareRef(ref) {
		return Status{}, errtag.Tag(fmt.Errorf("transfer: invalid share reference %q", ref), ErrInvalid)
	}
	srcs, err := m.checkSources(peer.String(), sources)
	if err != nil {
		return Status{}, err
	}
	d, err := filepath.Abs(cmp.Or(dir, m.opts.Directory()))
	if err != nil {
		return Status{}, err
	}
	now := time.Now().UTC()
	r := &record{
		Status: Status{
			ID: newID(), Direction: "in", Peer: peer.String(), Name: ref, State: StateRequested, Directory: d, Share: share, Tag: tag,
			Sources: srcs, AutoSources: auto, CreatedAt: now,
		},
		Pulled: true, Ref: ref,
	}
	m.mu.Lock()
	if m.stopped {
		m.mu.Unlock()
		return Status{}, ErrNotRunning
	}
	m.recs[r.ID] = r
	m.persist(r)
	st, msg := r.status(), r.pull()
	m.mu.Unlock()
	m.deliver(peer, msgPull, msg)
	return st, nil
}

// pull builds the pull request of a requested transfer, whose Name is the
// share reference until the offer arrives. Callers hold m.mu.
func (r *record) pull() pullMsg {
	share, sub, _ := strings.Cut(r.Name, "/")
	return pullMsg{ID: r.ID, Share: share, Path: sub}
}

// ---- connections ----

// OnConnected serves the bulk streams a peer opens, re-sends pending offers
// and pulls, and resumes interrupted incoming transfers. Wire it to
// peers.Options.OnConnected.
func (m *Manager) OnConnected(c *transport.Conn) {
	peer := c.RemoteID().String()
	m.goTracked(func() {
		for {
			st, err := c.AcceptBulk(m.ctx)
			if err != nil {
				return
			}
			if !m.goTracked(func() { m.serveBulk(c, st) }) {
				st.Close()
				return
			}
		}
	})
	var offers []offerMsg
	var pulls []pullMsg
	var resume, done, failed []string
	m.mu.Lock()
	for _, r := range m.recs {
		if r.Peer != peer {
			continue
		}
		switch {
		case r.Direction == "in" && r.State == StateCompleted && !r.Notified:
			done = append(done, r.ID)
		case r.Direction == "in" && r.State == StateFailed && !r.Notified:
			failed = append(failed, r.ID)
		case r.Direction == "out" && r.State == StateOffered:
			offers = append(offers, r.offer())
		case r.Direction == "in" && r.State == StateRequested:
			pulls = append(pulls, r.pull())
		case r.Direction == "in" && (r.State == StateActive || r.State == StateWaiting):
			resume = append(resume, r.ID)
		}
	}
	m.mu.Unlock()
	for _, o := range offers {
		m.deliver(c.RemoteID(), msgOffer, o)
	}
	for _, p := range pulls {
		m.deliver(c.RemoteID(), msgPull, p)
	}
	for _, id := range resume {
		m.startWorker(id)
	}
	for _, id := range done {
		m.tell(c.RemoteID(), msgDone, idMsg{ID: id})
	}
	for _, id := range failed {
		m.tell(c.RemoteID(), msgCancel, idMsg{ID: id, Reason: StateFailed})
	}
}

// tell reports the outcome of a transfer over the peer's current connection
// and remembers that it did. A transfer finished with the help of other
// sources while its own peer was away is reported when the peer is back.
func (m *Manager) tell(peer identity.DeviceID, typ string, msg idMsg) {
	c := m.opts.Peers.Conn(peer)
	if c == nil {
		return
	}
	m.goTracked(func() {
		if c.Control().SendData(typ, 0, msg) == nil {
			m.told(msg.ID)
		}
	})
}

// told records that the sender of an incoming transfer knows its outcome.
func (m *Manager) told(id string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if r := m.recs[id]; r != nil && r.Direction == "in" && !r.Notified {
		r.Notified = true
		m.persist(r)
	}
}

// ---- control handlers (run on the peer's control loop: never block) ----

func parse[T any](msg transport.Message) (T, bool) {
	var v T
	err := json.Unmarshal(msg.Data, &v)
	return v, err == nil
}

func (m *Manager) handleOffer(c *transport.Conn, msg transport.Message) {
	o, ok := parse[offerMsg](msg)
	if !ok || !idRe.MatchString(o.ID) || !ValidPath(o.Name) || strings.Contains(o.Name, "/") || o.Files < 0 || o.Bytes < 0 {
		return
	}
	peer := c.RemoteID()
	tag := o.Tag
	if tag != "" && !config.ValidTransferTag(tag) {
		m.opts.Logger.Debug("ignoring invalid offer tag", "id", o.ID, "device", peer)
		tag = ""
	}
	// Routes are evaluated outside m.mu and used only for a new push.
	var routeDir string
	var routeAuto, routed bool
	if tag != "" && m.opts.Route != nil && m.opts.Peers.IsTrusted(peer) {
		routeDir, routeAuto, routed = m.opts.Route(peer, tag)
	}
	m.mu.Lock()
	r := m.recs[o.ID]
	auto := false
	switch {
	case r == nil:
		r = &record{Status: Status{
			ID: o.ID, Direction: "in", Peer: peer.String(), State: StatePending, CreatedAt: time.Now().UTC(),
		}}
		m.recs[o.ID] = r
		r.Tag = tag
		auto = m.opts.AutoAccept(peer) || (routed && routeAuto)
		if routed {
			r.Directory = routeDir
		}
	case r.Direction != "in" || r.Peer != peer.String():
		m.mu.Unlock()
		return // ID clash with another transfer: ignore
	case r.State == StateRequested:
		r.State = StatePending
		auto = true // we asked for it
	case r.State == StateCompleted:
		m.mu.Unlock()
		if c.Control().SendData(msgDone, 0, idMsg{ID: o.ID}) == nil {
			m.told(o.ID)
		}
		return
	case r.State == StateActive || r.State == StateWaiting:
		m.mu.Unlock()
		c.Control().SendData(msgAccept, 0, idMsg{ID: o.ID})
		m.startWorker(o.ID)
		return
	case r.State == StateCancelled || r.State == StateRejected || r.State == StateFailed:
		state := r.State
		m.mu.Unlock()
		if c.Control().SendData(msgCancel, 0, idMsg{ID: o.ID, Reason: state}) == nil {
			m.told(o.ID)
		}
		return
	default: // already pending
		m.mu.Unlock()
		return
	}
	r.Name, r.Files, r.BytesTotal, r.ManifestHash = o.Name, o.Files, o.Bytes, o.Manifest
	if r.Directory == "" {
		r.Directory, _ = filepath.Abs(m.opts.Directory())
	}
	m.persist(r)
	m.opts.Bus.Publish(events.TransferOffered, events.TransferOfferedData{
		ID: o.ID, DeviceID: peer.String(), Name: o.Name, Files: o.Files, Bytes: o.Bytes, Share: r.Share, AutoAccept: auto, Tag: r.Tag, Directory: r.Directory,
	})
	m.mu.Unlock()
	m.opts.Logger.Info("transfer offered", "id", o.ID, "device", peer, "name", o.Name, "bytes", o.Bytes, "autoAccept", auto)
	if auto {
		m.goTracked(func() {
			if _, err := m.accept(o.ID, "", false); err != nil {
				m.opts.Logger.Warn("accepting transfer failed", "id", o.ID, "err", err)
			}
		})
	}
}

// peerRecord returns the record id if it belongs to c's peer. Callers hold m.mu.
func (m *Manager) peerRecord(c *transport.Conn, id string) *record {
	r := m.recs[id]
	if r == nil || r.Peer != c.RemoteID().String() {
		return nil
	}
	return r
}

func (m *Manager) handleAccept(c *transport.Conn, msg transport.Message) {
	v, ok := parse[idMsg](msg)
	if !ok {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if r := m.peerRecord(c, v.ID); r != nil && r.Direction == "out" && r.State == StateOffered {
		r.State = StateActive
		m.persist(r)
		m.opts.Bus.Publish(events.TransferAccepted, r.data())
	}
}

func (m *Manager) handleReject(c *transport.Conn, msg transport.Message) {
	m.handleEnd(c, msg, StateRejected)
}

func (m *Manager) handleCancel(c *transport.Conn, msg transport.Message) {
	m.handleEnd(c, msg, StateCancelled)
}

func (m *Manager) handleEnd(c *transport.Conn, msg transport.Message, state string) {
	v, ok := parse[idMsg](msg)
	if !ok {
		return
	}
	m.mu.Lock()
	r := m.peerRecord(c, v.ID)
	if r == nil || final(r.State) {
		m.mu.Unlock()
		return
	}
	man := m.cachedManifest(v.ID)
	reason := "by the peer"
	if v.Reason != "" {
		reason = v.Reason + " by the peer"
	}
	r.Notified = r.Direction == "in" // the peer ended it, so it knows
	m.finish(r, state, reason)
	dir, done, in := r.Directory, r.FilesDone, r.Direction == "in"
	m.mu.Unlock()
	if in {
		m.goTracked(func() { removeStaging(man, dir, done) })
	}
}

func (m *Manager) handleDone(c *transport.Conn, msg transport.Message) {
	v, ok := parse[idMsg](msg)
	if !ok {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if r := m.peerRecord(c, v.ID); r != nil && r.Direction == "out" && !final(r.State) {
		m.finish(r, StateCompleted, "")
		m.opts.Logger.Info("transfer delivered", "id", r.ID, "name", r.Name, "device", r.Peer)
	}
}

func (m *Manager) handlePull(c *transport.Conn, msg transport.Message) {
	p, ok := parse[pullMsg](msg)
	if !ok || !idRe.MatchString(p.ID) {
		return
	}
	peer := c.RemoteID()
	// A requested pull is sent again when the connection comes up, so it can
	// arrive twice, also on two connections at once: the duplicate check and
	// the mark are one step. A duplicate of a prepared pull gets the offer
	// again, because the first one may have been lost with its connection.
	m.mu.Lock()
	if m.pulling[p.ID] {
		m.mu.Unlock()
		return // answered over the connection current when it is ready
	}
	if r := m.recs[p.ID]; r != nil && r.Direction == "out" && r.Peer == peer.String() && r.Share == p.Share && !final(r.State) {
		offered, offer := r.State == StateOffered, r.offer()
		m.mu.Unlock()
		if offered {
			c.Control().SendData(msgOffer, 0, offer)
		}
		return
	}
	m.pulling[p.ID] = true
	m.mu.Unlock()
	// answer frees the ID and replies; it is called exactly once.
	answer := func(typ string, v any) {
		m.mu.Lock()
		delete(m.pulling, p.ID)
		m.mu.Unlock()
		m.deliver(peer, typ, v)
	}
	refuse := func(reason string) {
		m.opts.Logger.Info("refused pull", "device", peer, "share", p.Share, "path", p.Path, "reason", reason)
		answer(msgReject, idMsg{ID: p.ID, Reason: reason})
	}
	src, err := m.resolveShare(peer, p.Share, p.Path)
	if err != nil {
		refuse(err.Error())
		return
	}
	m.goTracked(func() {
		man, base, err := Build(src)
		if err != nil {
			refuse("cannot read the shared path")
			return
		}
		_, offer, err := m.newOutgoing(p.ID, peer, man, base, src, p.Share, "")
		if err != nil {
			refuse(err.Error())
			return
		}
		m.opts.Logger.Info("sending pulled share", "id", p.ID, "device", peer, "share", p.Share, "path", p.Path)
		answer(msgOffer, offer)
	})
}

// errShareUnavailable is the answer for unknown and forbidden shares alike.
var errShareUnavailable = errors.New("share not available")

// resolveShare maps a pull request to a local path inside the share.
func (m *Manager) resolveShare(peer identity.DeviceID, name, sub string) (string, error) {
	if !m.opts.Peers.IsTrusted(peer) {
		return "", errShareUnavailable
	}
	shares := m.opts.Shares()
	i := slices.IndexFunc(shares, func(s config.ShareConfig) bool { return s.Name == name })
	if i < 0 || !(shares[i].Allows(peer) || m.opts.FullAccess(peer)) {
		return "", errShareUnavailable
	}
	root := shares[i].Path
	if sub == "" {
		return root, nil
	}
	if !ValidPath(sub) {
		return "", errShareUnavailable
	}
	p := filepath.Join(root, filepath.FromSlash(sub))
	// Symlinks inside the share must not lead out of it.
	realRoot, err1 := filepath.EvalSymlinks(root)
	realP, err2 := filepath.EvalSymlinks(p)
	if err1 != nil || err2 != nil {
		return "", errShareUnavailable
	}
	if rel, err := filepath.Rel(realRoot, realP); err != nil || !filepath.IsLocal(rel) {
		return "", errShareUnavailable
	}
	return p, nil
}
