// Copyright (C) 2026 The lapis-p2p Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package transfer

import (
	"encoding/binary"
	"encoding/json"
	"os"
	"path/filepath"
	"time"

	"github.com/omgitsyasir/lapis-p2p/pkg/events"
	"github.com/omgitsyasir/lapis-p2p/pkg/transport"
)

// outgoingManifest returns the manifest of an outgoing transfer and its
// bytes. Callers hold m.mu.
func (m *Manager) outgoingManifest(id string) (*Manifest, []byte) {
	if man, raw := m.manifests[id], m.raw[id]; man != nil && raw != nil {
		return man, raw
	}
	raw, err := os.ReadFile(m.manifestPath(id))
	if err != nil {
		return nil, nil
	}
	man := new(Manifest)
	if json.Unmarshal(raw, man) != nil {
		return nil, nil
	}
	m.manifests[id], m.raw[id] = man, raw
	return man, raw
}

// serveBulk answers one bulk stream opened by a receiver.
func (m *Manager) serveBulk(c *transport.Conn, st transport.Stream) {
	defer st.Close()
	stop := make(chan struct{})
	defer close(stop)
	go func() {
		select {
		case <-m.ctx.Done():
			st.Close()
		case <-stop:
		}
	}()
	st.SetReadDeadline(time.Now().Add(30 * time.Second))
	var req bulkRequest
	if err := readJSON(st, &req); err != nil {
		return
	}
	st.SetReadDeadline(time.Time{})
	if req.ID == "" && req.Share != "" {
		m.serveSeed(c, st, req)
		return
	}

	m.mu.Lock()
	r := m.peerRecord(c, req.ID)
	var man *Manifest
	var raw []byte
	var base string
	if r != nil && r.Direction == "out" && !final(r.State) {
		man, raw = m.outgoingManifest(req.ID)
		base = r.Base
	}
	m.mu.Unlock()
	if man == nil || req.V != bulkVersion {
		writeJSON(st, bulkResponse{Error: "unknown transfer"})
		return
	}

	switch req.Op {
	case opManifest:
		if writeJSON(st, bulkResponse{}) == nil {
			b := binary.BigEndian.AppendUint32(nil, uint32(len(raw)))
			st.Write(append(b, raw...))
		}
	case opChunks:
		if req.File < 0 || req.File >= len(man.Files) || !req.Want.fits(len(man.Files[req.File].Chunks)) {
			writeJSON(st, bulkResponse{Error: "bad request"})
			return
		}
		m.mu.Lock()
		if r.State == StateOffered { // the accept message may still be on its way
			r.State = StateActive
			m.persist(r)
			m.opts.Bus.Publish(events.TransferAccepted, r.data())
		}
		m.mu.Unlock()
		if writeJSON(st, bulkResponse{}) != nil {
			return
		}
		m.sendChunks(st, r, &man.Files[req.File], filepath.Join(base, filepath.FromSlash(man.Files[req.File].Path)), req.Want)
	default:
		writeJSON(st, bulkResponse{Error: "bad request"})
	}
}

// sendChunks streams the wanted chunks of one file, checking each against
// the manifest so a file changed since the offer is never sent as if it
// were the offered one. r is nil when serving as an additional source.
func (m *Manager) sendChunks(st transport.Stream, r *record, fe *FileEntry, src string, want Bitmap) {
	fail := func(msg string) {
		b := binary.BigEndian.AppendUint32(nil, chunkError)
		b = binary.BigEndian.AppendUint32(b, uint32(len(msg)))
		st.Write(append(b, msg...))
	}
	f, err := os.Open(src)
	if err != nil {
		fail("source file unavailable: " + fe.Path)
		return
	}
	defer f.Close()
	offs := fe.Offsets()
	buf := make([]byte, 8+MaxChunk)
	for k, ch := range fe.Chunks {
		if !want.Has(k) {
			continue
		}
		data := buf[8 : 8+ch.Size]
		if _, err := f.ReadAt(data, offs[k]); err != nil || HashOf(data) != ch.Hash {
			fail("source file changed since it was offered: " + fe.Path)
			return
		}
		binary.BigEndian.PutUint32(buf[0:], uint32(k))
		binary.BigEndian.PutUint32(buf[4:], uint32(ch.Size))
		if _, err := st.Write(buf[:8+ch.Size]); err != nil {
			return
		}
		if r != nil {
			m.mu.Lock()
			r.BytesDone += int64(ch.Size)
			m.progress(r, false)
			m.mu.Unlock()
		}
	}
	st.Write(binary.BigEndian.AppendUint32(nil, endOfChunks))
	if r != nil {
		m.mu.Lock()
		m.persist(r)
		m.mu.Unlock()
	}
}
