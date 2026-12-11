// Copyright (C) 2026 The lapis-p2p Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package transfer

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"slices"
	"time"

	"lukechampine.com/blake3"

	"github.com/omgitsyasir/lapis-p2p/pkg/config"
	"github.com/omgitsyasir/lapis-p2p/pkg/identity"
	"github.com/omgitsyasir/lapis-p2p/pkg/transport"
)

var errPeerOffline = errors.New("transfer: peer not connected")

const (
	readPiece    = 64 << 10
	persistEvery = time.Second
)

// startWorker runs (or nudges) the receive loop of an incoming transfer.
func (m *Manager) startWorker(id string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.stopped {
		return
	}
	if r := m.recs[id]; r == nil || r.Direction != "in" || (r.State != StateActive && r.State != StateWaiting) {
		return
	}
	if w := m.workers[id]; w != nil {
		w.kick = true
		return
	}
	ctx, cancel := context.WithCancel(m.ctx)
	w := &worker{cancel: cancel}
	m.workers[id] = w
	m.wg.Go(func() { m.runWorker(ctx, id, w) })
}

func (m *Manager) runWorker(ctx context.Context, id string, w *worker) {
	defer w.cancel()
	for {
		m.mu.Lock()
		r := m.recs[id]
		peer, _ := identity.ParseDeviceID(r.Peer)
		w.kick = false
		m.mu.Unlock()
		c := m.opts.Peers.Conn(peer)
		err := errPeerOffline
		if c != nil {
			err = m.receive(ctx, c, id)
		}
		m.mu.Lock()
		if err == nil || ctx.Err() != nil || final(r.State) {
			if m.workers[id] == w {
				delete(m.workers, id)
			}
			m.mu.Unlock()
			return
		}
		var perm *permanentError
		if errors.As(err, &perm) {
			man := m.cachedManifest(id)
			if m.workers[id] == w {
				delete(m.workers, id)
			}
			m.finish(r, StateFailed, err.Error())
			dir, done := r.Directory, r.FilesDone
			m.mu.Unlock()
			m.opts.Logger.Warn("transfer failed", "id", id, "err", err)
			removeStaging(man, dir, done)
			return
		}
		// Transient: retry at once if a new connection arrived meanwhile,
		// otherwise wait for OnConnected.
		if c2 := m.opts.Peers.Conn(peer); w.kick || (c2 != nil && c2 != c && c2.Err() == nil) {
			m.mu.Unlock()
			continue
		}
		if r.State == StateActive {
			r.State = StateWaiting
			m.persist(r)
			m.progress(r, true)
		}
		if m.workers[id] == w {
			delete(m.workers, id)
		}
		m.mu.Unlock()
		m.opts.Logger.Info("transfer interrupted; resumes when the peer is back", "id", id, "err", err)
		return
	}
}

// receive fetches whatever is still missing of an incoming transfer.
func (m *Manager) receive(ctx context.Context, c *transport.Conn, id string) error {
	man, err := m.incomingManifest(ctx, c, id)
	if err != nil {
		return err
	}
	m.mu.Lock()
	r := m.recs[id]
	if final(r.State) {
		m.mu.Unlock()
		return nil
	}
	if !r.FilesDone.fits(len(man.Files)) {
		r.FilesDone = NewBitmap(len(man.Files))
	}
	if r.Chunks == nil {
		r.Chunks = map[int]Bitmap{}
	}
	r.State = StateActive
	r.BytesTotal, r.Files = man.TotalSize(), len(man.Files)
	m.recount(r, man)
	m.persist(r)
	dir := r.Directory
	m.mu.Unlock()

	for _, d := range man.Dirs {
		if err := os.MkdirAll(filepath.Join(dir, filepath.FromSlash(d)), 0o755); err != nil {
			return permanent("transfer: %w", err)
		}
	}
	for i := range man.Files {
		m.mu.Lock()
		done := r.FilesDone.Has(i)
		m.mu.Unlock()
		if done {
			continue
		}
		if err := m.receiveFile(ctx, c, r, man, dir, i); err != nil {
			return err
		}
		m.mu.Lock()
		r.FilesDone.Set(i)
		delete(r.Chunks, i)
		m.recount(r, man)
		m.persist(r)
		m.progress(r, false)
		m.mu.Unlock()
	}

	m.mu.Lock()
	r.Chunks = nil
	m.recount(r, man)
	m.progress(r, true)
	m.finish(r, StateCompleted, "")
	name, received, reused := r.Name, r.BytesReceived, r.BytesReused
	m.mu.Unlock()
	m.opts.Logger.Info("transfer complete", "id", id, "name", name, "directory", dir, "received", received, "reused", reused)
	c.Control().SendData(msgDone, 0, idMsg{ID: id})
	return nil
}

// recount recomputes BytesDone from the finished files and verified chunks.
// Callers hold m.mu.
func (m *Manager) recount(r *record, man *Manifest) {
	var n int64
	for i, f := range man.Files {
		if r.FilesDone.Has(i) {
			n += f.Size
			continue
		}
		have := r.Chunks[i]
		for k, ch := range f.Chunks {
			if have.Has(k) {
				n += int64(ch.Size)
			}
		}
	}
	r.BytesDone = n
}

// incomingManifest returns the manifest of an incoming transfer: from
// memory, from the state directory, or fetched from the sender.
func (m *Manager) incomingManifest(ctx context.Context, c *transport.Conn, id string) (*Manifest, error) {
	m.mu.Lock()
	r := m.recs[id]
	want := r.ManifestHash
	if man := m.manifests[id]; man != nil {
		m.mu.Unlock()
		return man, nil
	}
	m.mu.Unlock()

	raw, err := os.ReadFile(m.manifestPath(id))
	if err != nil || HashOf(raw) != want {
		raw, err = m.fetchManifest(ctx, c, id)
		if err != nil {
			return nil, err
		}
		if HashOf(raw) != want {
			return nil, permanent("transfer: manifest does not match the offer")
		}
		if err := config.WriteFileAtomic(m.manifestPath(id), raw, 0o600); err != nil {
			return nil, permanent("transfer: %w", err)
		}
	}
	man := new(Manifest)
	if err := json.Unmarshal(raw, man); err != nil {
		return nil, permanent("transfer: bad manifest: %w", err)
	}
	if err := man.Validate(); err != nil {
		return nil, permanent("%w", err)
	}
	m.mu.Lock()
	m.manifests[id] = man
	m.mu.Unlock()
	return man, nil
}

func (m *Manager) fetchManifest(ctx context.Context, c *transport.Conn, id string) ([]byte, error) {
	st, err := c.OpenBulk(ctx)
	if err != nil {
		return nil, err
	}
	defer st.Close()
	stop := context.AfterFunc(ctx, func() { st.Close() })
	defer stop()
	if err := writeJSON(st, bulkRequest{V: bulkVersion, Op: opManifest, ID: id}); err != nil {
		return nil, err
	}
	var resp bulkResponse
	if err := readJSON(st, &resp); err != nil {
		return nil, err
	}
	if resp.Error != "" {
		return nil, permanent("transfer: sender: %s", resp.Error)
	}
	return readBlob(st, maxManifestSize)
}

// limiter paces reads to a byte rate.
type limiter struct {
	rate  int64
	start time.Time
	n     int64
}

func (l *limiter) wait(ctx context.Context, n int) {
	if l.rate <= 0 {
		return
	}
	if l.start.IsZero() {
		l.start = time.Now()
	}
	l.n += int64(n)
	due := l.start.Add(time.Duration(float64(l.n) / float64(l.rate) * float64(time.Second)))
	if d := time.Until(due); d > 0 {
		t := time.NewTimer(d)
		defer t.Stop()
		select {
		case <-t.C:
		case <-ctx.Done():
		}
	}
}

// receiveFile completes one file: verify what a previous attempt left,
// reuse chunks of the existing local copy, pull the rest, check the whole
// file and rename it into place.
func (m *Manager) receiveFile(ctx context.Context, c *transport.Conn, r *record, man *Manifest, dir string, i int) error {
	fe := &man.Files[i]
	n := len(fe.Chunks)
	dst := filepath.Join(dir, filepath.FromSlash(fe.Path))
	tmp := dst + TempSuffix
	if err := os.MkdirAll(filepath.Dir(dst), 0o755); err != nil {
		return permanent("transfer: %w", err)
	}
	f, err := os.OpenFile(tmp, os.O_RDWR|os.O_CREATE, 0o644)
	if err != nil {
		return permanent("transfer: %w", err)
	}
	closed := false
	defer func() {
		if !closed {
			f.Close()
		}
	}()
	if fi, err := f.Stat(); err != nil {
		return permanent("transfer: %w", err)
	} else if fi.Size() != fe.Size {
		if err := f.Truncate(fe.Size); err != nil {
			return permanent("transfer: %w", err)
		}
	}
	offs := fe.Offsets()
	buf := make([]byte, MaxChunk)

	m.mu.Lock()
	have := slices.Clone(r.Chunks[i])
	m.mu.Unlock()
	if !have.fits(n) {
		have = NewBitmap(n)
	}
	// Chunks marked by an earlier attempt are verified again: the bitmap
	// may have been saved before the data reached the disk.
	for k := range n {
		if have.Has(k) {
			b := buf[:fe.Chunks[k].Size]
			if _, err := f.ReadAt(b, offs[k]); err != nil || HashOf(b) != fe.Chunks[k].Hash {
				have.Clear(k)
			}
		}
	}
	// Delta sync: chunks the old copy of the file already has.
	var reused int64
	if have.Count() < n {
		local := localChunks(dst)
		if len(local) > 0 {
			if old, err := os.Open(dst); err == nil {
				for k, ch := range fe.Chunks {
					lc, ok := local[ch.Hash]
					if have.Has(k) || !ok || lc.Size != int(ch.Size) {
						continue
					}
					b := buf[:ch.Size]
					if _, err := old.ReadAt(b, lc.Offset); err != nil || HashOf(b) != ch.Hash {
						continue
					}
					if _, err := f.WriteAt(b, offs[k]); err != nil {
						old.Close()
						return permanent("transfer: %w", err)
					}
					have.Set(k)
					reused += int64(ch.Size)
				}
				old.Close()
			}
		}
	}
	m.mu.Lock()
	r.Chunks[i] = slices.Clone(have)
	r.BytesReused += reused
	m.recount(r, man)
	m.persist(r)
	m.progress(r, false)
	m.mu.Unlock()

	if have.Count() < n {
		if err := m.pullChunks(ctx, c, r, man, i, f, have, buf); err != nil {
			return err
		}
	}

	// Whole-file check, then into place.
	if _, err := f.Seek(0, io.SeekStart); err != nil {
		return permanent("transfer: %w", err)
	}
	h := blake3.New(32, nil)
	if _, err := io.Copy(h, f); err != nil {
		return permanent("transfer: %w", err)
	}
	var got Hash
	h.Sum(got[:0])
	if got != fe.Hash {
		m.mu.Lock()
		delete(r.Chunks, i)
		m.persist(r)
		m.mu.Unlock()
		return permanent("transfer: %s does not match its hash after assembly", fe.Path)
	}
	if err := f.Sync(); err != nil {
		return permanent("transfer: %w", err)
	}
	f.Close()
	closed = true
	if err := os.Rename(tmp, dst); err != nil {
		return permanent("transfer: %w", err)
	}
	if !fe.ModTime.IsZero() {
		os.Chtimes(dst, fe.ModTime, fe.ModTime)
	}
	if fe.Exec {
		os.Chmod(dst, 0o755)
	}
	return nil
}

// pullChunks asks the sender for the chunks of file i not in have and
// writes them into f as they arrive.
func (m *Manager) pullChunks(ctx context.Context, c *transport.Conn, r *record, man *Manifest, i int, f *os.File, have Bitmap, buf []byte) error {
	fe := &man.Files[i]
	n := len(fe.Chunks)
	offs := fe.Offsets()
	want := NewBitmap(n)
	for k := range n {
		if !have.Has(k) {
			want.Set(k)
		}
	}
	st, err := c.OpenBulk(ctx)
	if err != nil {
		return err
	}
	defer st.Close()
	stop := context.AfterFunc(ctx, func() { st.Close() })
	defer stop()
	if err := writeJSON(st, bulkRequest{V: bulkVersion, Op: opChunks, ID: r.ID, File: i, Want: want}); err != nil {
		return err
	}
	var resp bulkResponse
	if err := readJSON(st, &resp); err != nil {
		return err
	}
	if resp.Error != "" {
		return permanent("transfer: sender: %s", resp.Error)
	}

	lim := limiter{rate: m.opts.RateLimit}
	lastSave := time.Now()
	save := func(force bool) {
		m.mu.Lock()
		defer m.mu.Unlock()
		r.Chunks[i] = slices.Clone(have)
		m.recount(r, man)
		if force || time.Since(lastSave) >= persistEvery {
			m.persist(r)
			lastSave = time.Now()
		}
		m.progress(r, false)
	}
	defer save(true)
	for {
		idx, err := readU32(st)
		if err != nil {
			return err
		}
		switch idx {
		case endOfChunks:
			if have.Count() != n {
				return permanent("transfer: sender skipped chunks of %s", fe.Path)
			}
			return nil
		case chunkError:
			msg, _ := readBlob(st, 4096)
			return permanent("transfer: sender: %s", msg)
		}
		size, err := readU32(st)
		if err != nil {
			return err
		}
		k := int(idx)
		if k >= n || !want.Has(k) || have.Has(k) || size != uint32(fe.Chunks[k].Size) {
			return permanent("transfer: protocol error: unexpected chunk %d of %s", k, fe.Path)
		}
		b := buf[:size]
		for p := 0; p < len(b); {
			q := min(readPiece, len(b)-p)
			if _, err := io.ReadFull(st, b[p:p+q]); err != nil {
				return err
			}
			p += q
			m.mu.Lock()
			r.BytesReceived += int64(q)
			m.mu.Unlock()
			lim.wait(ctx, q)
		}
		if HashOf(b) != fe.Chunks[k].Hash {
			return permanent("transfer: chunk %d of %s does not match its hash", k, fe.Path)
		}
		if _, err := f.WriteAt(b, offs[k]); err != nil {
			return permanent("transfer: %w", err)
		}
		have.Set(k)
		save(false)
	}
}

// cachedManifest returns a loaded or stored manifest without fetching.
// Callers hold m.mu.
func (m *Manager) cachedManifest(id string) *Manifest {
	if man := m.manifests[id]; man != nil {
		return man
	}
	raw, err := os.ReadFile(m.manifestPath(id))
	if err != nil {
		return nil
	}
	man := new(Manifest)
	if json.Unmarshal(raw, man) != nil || man.Validate() != nil {
		return nil
	}
	return man
}
