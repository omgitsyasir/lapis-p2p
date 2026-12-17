// Copyright (C) 2026 The lapis-p2p Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package transfer

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/omgitsyasir/lapis-p2p/internal/errtag"
	"github.com/omgitsyasir/lapis-p2p/pkg/config"
	"github.com/omgitsyasir/lapis-p2p/pkg/events"
	"github.com/omgitsyasir/lapis-p2p/pkg/identity"
	"github.com/omgitsyasir/lapis-p2p/pkg/transport"
)

// Multi-source transfers.
//
// An incoming transfer may name additional sources: peers holding content
// whose manifest has the very hash of the transfer's manifest, in a share
// this device may pull from. Before a source is used it is probed: the
// source checks the share permissions exactly as for a pull, builds (or
// reuses) the manifest of the shared path and answers only if the hashes
// are equal; the receiver checks the returned hash too. The missing chunks
// of each file are then split into non-overlapping batches handed to idle
// sources (the transfer's own peer included); a source that disconnects,
// stalls or sends bad data is dropped and its unfinished batch goes back to
// the queue for the others. Every chunk is verified against the manifest
// whatever its source, so a source can slow a transfer down but never
// corrupt it.

// Source is another peer an incoming transfer fetches chunks from.
type Source struct {
	Peer  string `json:"peer" desc:"DeviceID of the source."`
	Share string `json:"share,omitempty" desc:"<share>[/<path>] holding the same content on the source; default: the share reference of the pull."`
	Auto  bool   `json:"auto,omitempty" desc:"Found by probing connected peers (autoSources)."`
	State string `json:"state,omitempty" enum:"active,unavailable,mismatch,refused,failed" desc:"active: in use; unavailable: not connected, or the connection failed or stalled; mismatch: holds different content; refused: share not available; failed: sent bad data."`
	Bytes int64  `json:"bytes,omitempty" desc:"Chunk bytes received from this source."`
	Error string `json:"error,omitempty"`
}

// Source states.
const (
	SourceActive      = "active"
	SourceUnavailable = "unavailable"
	SourceMismatch    = "mismatch"
	SourceRefused     = "refused"
	SourceFailed      = "failed"
)

// MaxSources limits the additional sources of one transfer.
const MaxSources = 16

const (
	defaultStall = 30 * time.Second
	probeTimeout = 10 * time.Second
	maxBatch     = 32 // chunks per request when several sources share a file
	seedRecheck  = 5 * time.Second
	maxSeedCache = 32
)

var (
	errDifferentContent = "different content"
	errNoSource         = errors.New("transfer: no source available")
)

// localError is a failure on this device (a disk error): it ends the
// transfer whichever source the data came from.
type localError struct{ err error }

func (e *localError) Error() string { return e.err.Error() }
func (e *localError) Unwrap() error { return e.err }

// refusedError is a seed request the source answered with an error.
type refusedError struct{ msg string }

func (e *refusedError) Error() string { return "transfer: source: " + e.msg }

// ValidShareRef reports whether ref is "<share>" or "<share>/<path>".
func ValidShareRef(ref string) bool {
	share, sub, _ := strings.Cut(ref, "/")
	return config.ValidName(share) && (sub == "" || ValidPath(sub))
}

// checkSources validates additional sources of a transfer from primary.
func (m *Manager) checkSources(primary string, in []Source) ([]Source, error) {
	var out []Source
	for _, s := range in {
		id, err := identity.ParseDeviceID(s.Peer)
		if err != nil {
			return nil, errtag.Tag(fmt.Errorf("transfer: invalid source %q", s.Peer), ErrInvalid)
		}
		if !m.opts.Peers.IsTrusted(id) {
			return nil, fmt.Errorf("%w: source %s", ErrUnknownPeer, id.Short())
		}
		if id.String() == primary {
			continue // already the transfer's own peer
		}
		if s.Share != "" && !ValidShareRef(s.Share) {
			return nil, errtag.Tag(fmt.Errorf("transfer: invalid share reference %q", s.Share), ErrInvalid)
		}
		src := Source{Peer: id.String(), Share: s.Share}
		if i := slices.IndexFunc(out, func(o Source) bool { return o.Peer == src.Peer }); i >= 0 {
			out[i] = src
		} else {
			out = append(out, src)
		}
	}
	if len(out) > MaxSources {
		return nil, errtag.Tag(fmt.Errorf("transfer: at most %d sources", MaxSources), ErrInvalid)
	}
	return out, nil
}

// AddSources adds sources to an incoming transfer that has not finished
// (and turns on automatic source discovery when auto is set). A running
// transfer uses them from its next file on.
func (m *Manager) AddSources(id string, sources []Source, auto bool) (Status, error) {
	m.mu.Lock()
	r, ok := m.recs[id]
	if !ok || r.Direction != "in" {
		m.mu.Unlock()
		return Status{}, ErrNotFound
	}
	if final(r.State) {
		st := r.status()
		m.mu.Unlock()
		return st, fmt.Errorf("%w (%s)", ErrState, r.State)
	}
	primary := r.Peer
	m.mu.Unlock()
	add, err := m.checkSources(primary, sources)
	if err != nil {
		return Status{}, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if final(r.State) {
		return r.status(), fmt.Errorf("%w (%s)", ErrState, r.State)
	}
	for _, s := range add {
		if i := slices.IndexFunc(r.Sources, func(o Source) bool { return o.Peer == s.Peer }); i >= 0 {
			r.Sources[i].Share, r.Sources[i].Auto = s.Share, false
			if r.Sources[i].State != SourceActive {
				r.Sources[i].State, r.Sources[i].Error = "", ""
			}
			continue
		}
		r.Sources = append(r.Sources, s)
	}
	if len(r.Sources) > MaxSources {
		r.Sources = r.Sources[:MaxSources]
	}
	r.AutoSources = r.AutoSources || auto
	m.persist(r)
	return r.status(), nil
}

// ---- serving as a source ----

type seedEntry struct {
	mu      sync.Mutex
	man     *Manifest
	base    string
	hash    Hash
	checked time.Time
	used    time.Time // guarded by Manager.seedMu
}

// seedManifest returns the manifest of a shared path, reusing an earlier
// build while the files it lists are unchanged. Served chunks are
// re-hashed anyway, so the cache can only cost a refusal, never bad data.
func (m *Manager) seedManifest(src string) (*Manifest, string, Hash, error) {
	m.seedMu.Lock()
	e := m.seeds[src]
	if e == nil {
		if len(m.seeds) >= maxSeedCache {
			var oldest string
			for k, v := range m.seeds {
				if oldest == "" || v.used.Before(m.seeds[oldest].used) {
					oldest = k
				}
			}
			delete(m.seeds, oldest)
		}
		e = &seedEntry{}
		m.seeds[src] = e
	}
	e.used = time.Now()
	m.seedMu.Unlock()

	e.mu.Lock()
	defer e.mu.Unlock()
	if e.man != nil && (time.Since(e.checked) < seedRecheck || unchanged(e.man, e.base)) {
		e.checked = time.Now()
		return e.man, e.base, e.hash, nil
	}
	e.man = nil
	man, base, err := Build(src)
	if err != nil {
		return nil, "", Hash{}, err
	}
	_, h, err := man.Encode()
	if err != nil {
		return nil, "", Hash{}, err
	}
	e.man, e.base, e.hash, e.checked = man, base, h, time.Now()
	return man, base, h, nil
}

// unchanged reports whether every file of man still has its size and
// modification time.
func unchanged(man *Manifest, base string) bool {
	for _, f := range man.Files {
		fi, err := os.Lstat(filepath.Join(base, filepath.FromSlash(f.Path)))
		if err != nil || !fi.Mode().IsRegular() || fi.Size() != f.Size || !modTime(fi.ModTime()).Equal(f.ModTime) {
			return false
		}
	}
	return true
}

// serveSeed answers a seed request (probe or chunks) for a shared path.
// The share permissions are checked on every request, exactly as for a
// pull, and unknown, forbidden and unreadable shares get the same answer.
func (m *Manager) serveSeed(c *transport.Conn, st transport.Stream, req bulkRequest) {
	refuse := func(msg string) { writeJSON(st, bulkResponse{Error: msg}) }
	if req.V != bulkVersion || req.Manifest == nil || (req.Op != opProbe && req.Op != opChunks) {
		refuse("bad request")
		return
	}
	peer := c.RemoteID()
	share, sub, _ := strings.Cut(req.Share, "/")
	src, err := m.resolveShare(peer, share, sub)
	if err != nil {
		m.opts.Logger.Debug("refused seed request", "device", peer, "share", req.Share, "reason", err)
		refuse(errShareUnavailable.Error())
		return
	}
	man, base, h, err := m.seedManifest(src)
	if err != nil {
		m.opts.Logger.Debug("seed manifest failed", "device", peer, "share", req.Share, "err", err)
		refuse(errShareUnavailable.Error())
		return
	}
	if h != *req.Manifest {
		writeJSON(st, bulkResponse{Error: errDifferentContent, Manifest: &h})
		return
	}
	if req.Op == opProbe {
		writeJSON(st, bulkResponse{Manifest: &h})
		return
	}
	if req.File < 0 || req.File >= len(man.Files) || !req.Want.fits(len(man.Files[req.File].Chunks)) {
		refuse("bad request")
		return
	}
	if writeJSON(st, bulkResponse{Manifest: &h}) != nil {
		return
	}
	fe := &man.Files[req.File]
	m.sendChunks(st, nil, fe, filepath.Join(base, filepath.FromSlash(fe.Path)), req.Want)
}

// ---- receiving from several sources ----

// endpoint is one source of a running transfer.
type endpoint struct {
	peer    identity.DeviceID
	conn    *transport.Conn
	ref     string // "": the transfer's own peer (requests by transfer ID)
	primary bool
}

// swarm tracks the sources of one run of an incoming transfer. It is used
// by the run's goroutine only, except for the fields noted.
type swarm struct {
	m       *Manager
	r       *record
	hash    Hash
	primary *endpoint
	down    bool  // the primary failed in this run
	primErr error // why
	active  []*endpoint
	tried   map[string]*transport.Conn // source → connection a failed probe or fetch used
	banned  map[string]bool            // sent bad data: not used again in this run
}

func (m *Manager) newSwarm(c *transport.Conn, r *record) *swarm {
	m.mu.Lock()
	h := r.ManifestHash
	m.mu.Unlock()
	return &swarm{
		m: m, r: r, hash: h, primary: &endpoint{peer: c.RemoteID(), conn: c, primary: true},
		tried: map[string]*transport.Conn{}, banned: map[string]bool{},
	}
}

// endpoints returns the usable sources: the primary unless it failed, then
// the active additional sources.
func (sw *swarm) endpoints() []*endpoint {
	var out []*endpoint
	if !sw.down {
		out = append(out, sw.primary)
	}
	return append(out, sw.active...)
}

func (sw *swarm) err() error {
	return cmp.Or(sw.primErr, errNoSource)
}

// setSource records a source's state (adding automatically found sources
// that turned out usable) and publishes transfer.source on changes.
func (sw *swarm) setSource(peer, ref string, auto bool, state string, err error) {
	m, r := sw.m, sw.r
	msg := ""
	if err != nil {
		msg = err.Error()
	}
	m.mu.Lock()
	i := slices.IndexFunc(r.Sources, func(s Source) bool { return s.Peer == peer })
	if i < 0 {
		if !auto || state != SourceActive || len(r.Sources) >= MaxSources {
			m.mu.Unlock()
			return
		}
		r.Sources = append(r.Sources, Source{Peer: peer, Auto: true})
		i = len(r.Sources) - 1
	}
	s := &r.Sources[i]
	changed := s.State != state || s.Error != msg
	s.State, s.Error = state, msg
	if changed {
		m.persist(r)
	}
	id, tag := r.ID, r.Tag
	m.mu.Unlock()
	if changed {
		m.opts.Bus.Publish(events.TransferSource, events.TransferSourceData{
			ID: id, DeviceID: peer, Share: ref, State: state, Reason: msg, Tag: tag,
		})
	}
}

// refresh re-attaches a reconnected primary and probes sources that are
// configured (or, with autoSources, connected) but not yet in use. Sources
// already tried on their current connection are not probed again.
func (sw *swarm) refresh(ctx context.Context) {
	m, r := sw.m, sw.r
	if sw.down {
		if c := m.opts.Peers.Conn(sw.primary.peer); c != nil && c != sw.primary.conn && c.Err() == nil {
			sw.primary.conn, sw.down, sw.primErr = c, false, nil
		}
	}
	m.mu.Lock()
	ref, auto := r.Ref, r.AutoSources
	configured := slices.Clone(r.Sources)
	m.mu.Unlock()

	type cand struct {
		peer identity.DeviceID
		conn *transport.Conn
		ref  string
		auto bool
	}
	var cands []cand
	inUse := func(p string) bool {
		return slices.ContainsFunc(sw.active, func(e *endpoint) bool { return e.peer.String() == p })
	}
	for _, s := range configured {
		if inUse(s.Peer) || sw.banned[s.Peer] {
			continue
		}
		id, err := identity.ParseDeviceID(s.Peer)
		if err != nil {
			continue
		}
		sref := cmp.Or(s.Share, ref)
		switch c := m.opts.Peers.Conn(id); {
		case !m.opts.Peers.IsTrusted(id):
			sw.setSource(s.Peer, sref, false, SourceRefused, ErrUnknownPeer)
		case sref == "":
			sw.setSource(s.Peer, sref, false, SourceRefused, errors.New("no share reference for this source"))
		case c == nil || c.Err() != nil:
			sw.setSource(s.Peer, sref, false, SourceUnavailable, errors.New("not connected"))
		case sw.tried[s.Peer] != c:
			cands = append(cands, cand{id, c, sref, s.Auto})
		}
	}
	if auto && ref != "" {
		for _, c := range m.opts.Peers.Conns() {
			id := c.RemoteID()
			p := id.String()
			if id == sw.primary.peer || inUse(p) || sw.banned[p] || sw.tried[p] == c || c.Err() != nil ||
				!m.opts.Peers.IsTrusted(id) || slices.ContainsFunc(configured, func(s Source) bool { return s.Peer == p }) {
				continue
			}
			cands = append(cands, cand{id, c, ref, true})
		}
	}
	if len(cands) == 0 {
		return
	}
	type result struct {
		cand
		state string
		err   error
	}
	results := make([]result, len(cands))
	var wg sync.WaitGroup
	for i, cd := range cands {
		wg.Go(func() {
			state, err := sw.probe(ctx, cd.conn, cd.ref)
			results[i] = result{cd, state, err}
		})
	}
	wg.Wait()
	for _, res := range results {
		p := res.peer.String()
		if res.state == SourceActive {
			sw.active = append(sw.active, &endpoint{peer: res.peer, conn: res.conn, ref: res.ref})
			m.opts.Logger.Info("transfer source added", "id", sw.r.ID, "device", res.peer, "share", res.ref)
		} else {
			sw.tried[p] = res.conn
		}
		// Automatically found peers that cannot help are not listed.
		sw.setSource(p, res.ref, res.auto, res.state, res.err)
	}
}

// probe asks a source whether it serves the transfer's manifest.
func (sw *swarm) probe(ctx context.Context, c *transport.Conn, ref string) (string, error) {
	ctx, cancel := context.WithTimeout(ctx, probeTimeout)
	defer cancel()
	st, err := c.OpenBulk(ctx)
	if err != nil {
		return SourceUnavailable, err
	}
	defer st.Close()
	stop := context.AfterFunc(ctx, func() { st.Close() })
	defer stop()
	h := sw.hash
	if err := writeJSON(st, bulkRequest{V: bulkVersion, Op: opProbe, Share: ref, Manifest: &h}); err != nil {
		return SourceUnavailable, err
	}
	var resp bulkResponse
	if err := readJSON(st, &resp); err != nil {
		return SourceUnavailable, err
	}
	switch {
	case resp.Error == errDifferentContent || (resp.Error == "" && (resp.Manifest == nil || *resp.Manifest != sw.hash)):
		return SourceMismatch, errors.New("the source holds different content")
	case resp.Error != "":
		return SourceRefused, &refusedError{resp.Error}
	}
	return SourceActive, nil
}

// drop takes a failed source out of this run.
func (sw *swarm) drop(ep *endpoint, err error) {
	if ep.primary {
		sw.down, sw.primErr = true, err
		return
	}
	sw.active = slices.DeleteFunc(sw.active, func(e *endpoint) bool { return e == ep })
	p := ep.peer.String()
	state := SourceUnavailable
	var perm *permanentError
	var ref *refusedError
	switch {
	case errors.As(err, &ref):
		state = SourceRefused
		sw.tried[p] = ep.conn
	case errors.As(err, &perm):
		state = SourceFailed
		sw.banned[p] = true
	default:
		sw.tried[p] = ep.conn
	}
	sw.m.opts.Logger.Info("transfer source dropped", "id", sw.r.ID, "device", ep.peer, "state", state, "err", err)
	sw.setSource(p, ep.ref, false, state, err)
}

// batches splits the missing chunks into one batch per request.
func batches(missing []int, sources int) [][]int {
	if sources <= 1 {
		return [][]int{missing}
	}
	size := min(max(len(missing)/(4*sources), 1), maxBatch)
	var out [][]int
	for len(missing) > 0 {
		n := min(size, len(missing))
		out = append(out, missing[:n:n])
		missing = missing[n:]
	}
	return out
}

// fetchChunks pulls the chunks of file i missing from have, spreading them
// over every usable source, and writes them into f.
func (m *Manager) fetchChunks(ctx context.Context, sw *swarm, man *Manifest, i int, f *os.File, have Bitmap) error {
	fe := &man.Files[i]
	var missing []int
	for k := range fe.Chunks {
		if !have.Has(k) {
			missing = append(missing, k)
		}
	}
	eps := sw.endpoints()
	if len(eps) == 0 {
		return sw.err()
	}
	queue := batches(missing, len(eps))
	stall := time.Duration(0)
	if len(eps) > 1 {
		// Only with someone to fail over to: a single source is waited for
		// as long as its connection lives.
		stall = cmp.Or(m.opts.StallTimeout, defaultStall)
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	var hmu sync.Mutex // guards have; taken before m.mu
	type result struct {
		ep   *endpoint
		left []int
		err  error
	}
	results := make(chan result)
	idle := eps
	inflight := 0
	var fatal error
	for {
		for fatal == nil && len(idle) > 0 && len(queue) > 0 {
			ep, b := idle[0], queue[0]
			idle, queue = idle[1:], queue[1:]
			inflight++
			go func() {
				left, err := m.fetchBatch(ctx, sw, ep, man, i, f, b, have, &hmu, stall)
				results <- result{ep, left, err}
			}()
		}
		if inflight == 0 {
			break
		}
		res := <-results
		inflight--
		if res.err == nil {
			idle = append(idle, res.ep)
			continue
		}
		if len(res.left) > 0 {
			queue = append(queue, res.left)
		}
		var perm *permanentError
		var local *localError
		if fatal == nil && (errors.As(res.err, &local) || (res.ep.primary && errors.As(res.err, &perm))) {
			fatal = res.err
			cancel()
		}
		switch {
		case local != nil:
		case res.ep.primary || ctx.Err() == nil:
			sw.drop(res.ep, res.err)
		default:
			idle = append(idle, res.ep) // cancelled because another source failed for good
		}
	}
	if fatal != nil {
		return fatal
	}
	hmu.Lock()
	complete := have.Count() == len(fe.Chunks)
	hmu.Unlock()
	switch {
	case complete:
		return nil
	case ctx.Err() != nil:
		return ctx.Err()
	}
	return sw.err()
}

// fetchBatch requests one batch of chunks of file i from ep. On error,
// left lists the chunks of the batch that did not arrive.
func (m *Manager) fetchBatch(ctx context.Context, sw *swarm, ep *endpoint, man *Manifest, i int, f *os.File, batch []int, have Bitmap, hmu *sync.Mutex, stall time.Duration) (left []int, err error) {
	r := sw.r
	fe := &man.Files[i]
	n := len(fe.Chunks)
	offs := fe.Offsets()
	want, got := NewBitmap(n), NewBitmap(n)
	for _, k := range batch {
		want.Set(k)
	}
	defer func() {
		if err != nil {
			for _, k := range batch {
				if !got.Has(k) {
					left = append(left, k)
				}
			}
		}
	}()
	st, err := ep.conn.OpenBulk(ctx)
	if err != nil {
		return nil, err
	}
	defer st.Close()
	stop := context.AfterFunc(ctx, func() { st.Close() })
	defer stop()
	deadline := func() {
		if stall > 0 {
			st.SetReadDeadline(time.Now().Add(stall))
		}
	}
	req := bulkRequest{V: bulkVersion, Op: opChunks, File: i, Want: want}
	if ep.primary {
		req.ID = r.ID
	} else {
		h := sw.hash
		req.Share, req.Manifest = ep.ref, &h
	}
	if err := writeJSON(st, req); err != nil {
		return nil, err
	}
	deadline()
	var resp bulkResponse
	if err := readJSON(st, &resp); err != nil {
		return nil, err
	}
	if resp.Error != "" {
		if ep.primary {
			return nil, permanent("transfer: sender: %s", resp.Error)
		}
		return nil, &refusedError{resp.Error}
	}
	if !ep.primary && (resp.Manifest == nil || *resp.Manifest != sw.hash) {
		return nil, permanent("transfer: source answered for a different manifest")
	}

	peer := ep.peer.String()
	lim := limiter{rate: m.opts.RateLimit}
	lastSave := time.Now()
	save := func(force bool) {
		hmu.Lock()
		snap := slices.Clone(have)
		hmu.Unlock()
		m.mu.Lock()
		defer m.mu.Unlock()
		if r.Chunks == nil || final(r.State) {
			return
		}
		r.Chunks[i] = snap
		m.recount(r, man)
		if force || time.Since(lastSave) >= persistEvery {
			m.persist(r)
			lastSave = time.Now()
		}
		m.progress(r, false)
	}
	defer save(true)
	buf := make([]byte, MaxChunk)
	for {
		deadline()
		idx, err := readU32(st)
		if err != nil {
			return nil, err
		}
		switch idx {
		case endOfChunks:
			for _, k := range batch {
				if !got.Has(k) {
					return nil, permanent("transfer: source skipped chunks of %s", fe.Path)
				}
			}
			return nil, nil
		case chunkError:
			msg, _ := readBlob(st, 4096)
			return nil, permanent("transfer: source: %s", msg)
		}
		size, err := readU32(st)
		if err != nil {
			return nil, err
		}
		k := int(idx)
		if k >= n || !want.Has(k) || got.Has(k) || size != uint32(fe.Chunks[k].Size) {
			return nil, permanent("transfer: protocol error: unexpected chunk %d of %s", k, fe.Path)
		}
		b := buf[:size]
		for p := 0; p < len(b); {
			q := min(readPiece, len(b)-p)
			deadline()
			if _, err := io.ReadFull(st, b[p:p+q]); err != nil {
				return nil, err
			}
			p += q
			m.mu.Lock()
			r.BytesReceived += int64(q)
			if !ep.primary {
				if s := r.source(peer); s != nil {
					s.Bytes += int64(q)
				}
			}
			m.mu.Unlock()
			lim.wait(ctx, q)
		}
		if HashOf(b) != fe.Chunks[k].Hash {
			return nil, permanent("transfer: chunk %d of %s does not match its hash", k, fe.Path)
		}
		if _, err := f.WriteAt(b, offs[k]); err != nil {
			// A local disk error ends the transfer whoever the source is.
			return nil, &localError{permanent("transfer: %w", err)}
		}
		got.Set(k)
		hmu.Lock()
		have.Set(k)
		hmu.Unlock()
		save(false)
	}
}

// source returns the additional source peer of r. Callers hold m.mu.
func (r *record) source(peer string) *Source {
	for i := range r.Sources {
		if r.Sources[i].Peer == peer {
			return &r.Sources[i]
		}
	}
	return nil
}
