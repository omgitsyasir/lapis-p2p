// Copyright (C) 2026 The lapis-p2p Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package transfer

import (
	"encoding/binary"
	"encoding/json"
	"errors"
	"io"
	"math/bits"
)

// Control messages (JSON on the peer control stream).
const (
	msgOffer  = "transfer.offer"  // sender → receiver: a transfer is ready (offerMsg)
	msgAccept = "transfer.accept" // receiver → sender: accepted, chunks will be pulled (idMsg)
	msgReject = "transfer.reject" // receiver → sender, or sharer → puller: refused (idMsg)
	msgCancel = "transfer.cancel" // either way: stopped (idMsg)
	msgDone   = "transfer.done"   // receiver → sender: every file verified and in place (idMsg)
	msgPull   = "transfer.pull"   // puller → sharer: please send this (pullMsg)
)

type offerMsg struct {
	ID       string `json:"id"`
	Name     string `json:"name"`
	Files    int    `json:"files"`
	Bytes    int64  `json:"bytes"`
	Manifest Hash   `json:"manifest"` // BLAKE3 of the manifest bytes
	Share    string `json:"share,omitempty"`
	Tag      string `json:"tag,omitempty"` // sender-chosen; older receivers ignore it
}

type idMsg struct {
	ID     string `json:"id"`
	Reason string `json:"reason,omitempty"`
}

type pullMsg struct {
	ID    string `json:"id"`
	Share string `json:"share"`
	Path  string `json:"path,omitempty"`
}

// Bulk streams (transport.ClassBulk): after the class byte the receiver
// sends a request and the sender answers.
//
//	→ uint32 length + JSON bulkRequest
//	← uint32 length + JSON bulkResponse
//	op "manifest": ← uint32 length + manifest bytes
//	op "chunks":   ← for each wanted chunk, in order:
//	                  uint32 index, uint32 size, data
//	               then uint32 endOfChunks, or uint32 chunkError +
//	               uint32 length + message (the source changed).
//	op "probe":    nothing more (seed requests only, see below)
//
// Seed requests (multi-source transfers) name no transfer ID. Instead they
// carry "share" (a "<share>[/<path>]" reference on the source) and
// "manifest" (the BLAKE3 hash of the manifest the receiver is assembling).
// The source applies the same share permissions as a pull, builds (or
// reuses) the manifest of the shared path and serves "probe" and "chunks"
// only when its hash is the requested one; a probe's response carries the
// source's own manifest hash. Peers without seed support answer
// "unknown transfer".
const (
	bulkVersion = 1
	opManifest  = "manifest"
	opChunks    = "chunks"
	opProbe     = "probe"

	endOfChunks = 0xffffffff
	chunkError  = 0xfffffffe
	maxHeader   = 64 << 20 // want bitmaps of very large files
)

type bulkRequest struct {
	V    int    `json:"v"`
	Op   string `json:"op"`
	ID   string `json:"id"`
	File int    `json:"file,omitempty"`
	Want Bitmap `json:"want,omitempty"` // chunks the receiver still needs

	Share    string `json:"share,omitempty"`    // seed requests: share reference on the source
	Manifest *Hash  `json:"manifest,omitempty"` // seed requests: wanted manifest hash
}

type bulkResponse struct {
	Error    string `json:"error,omitempty"`
	Manifest *Hash  `json:"manifest,omitempty"` // seed probes: the source's manifest hash
}

func writeJSON(w io.Writer, v any) error {
	b, err := json.Marshal(v)
	if err != nil {
		return err
	}
	if len(b) > maxHeader {
		return errors.New("transfer: header too large")
	}
	_, err = w.Write(binary.BigEndian.AppendUint32(make([]byte, 0, 4+len(b)), uint32(len(b))))
	if err == nil {
		_, err = w.Write(b)
	}
	return err
}

func readJSON(r io.Reader, v any) error {
	b, err := readBlob(r, maxHeader)
	if err != nil {
		return err
	}
	return json.Unmarshal(b, v)
}

func readU32(r io.Reader) (uint32, error) {
	var b [4]byte
	if _, err := io.ReadFull(r, b[:]); err != nil {
		return 0, err
	}
	return binary.BigEndian.Uint32(b[:]), nil
}

func readBlob(r io.Reader, limit int) ([]byte, error) {
	n, err := readU32(r)
	if err != nil {
		return nil, err
	}
	if int64(n) > int64(limit) {
		return nil, errors.New("transfer: message too large")
	}
	b := make([]byte, n)
	_, err = io.ReadFull(r, b)
	return b, err
}

// Bitmap is a set of chunk (or file) indexes; base64 in JSON.
type Bitmap []byte

// NewBitmap returns an empty bitmap for n entries.
func NewBitmap(n int) Bitmap { return make(Bitmap, (n+7)/8) }

// Has reports whether i is set.
func (b Bitmap) Has(i int) bool { return i >= 0 && i/8 < len(b) && b[i/8]&(1<<(i%8)) != 0 }

// Set adds i.
func (b Bitmap) Set(i int) { b[i/8] |= 1 << (i % 8) }

// Clear removes i.
func (b Bitmap) Clear(i int) { b[i/8] &^= 1 << (i % 8) }

// Count returns the number of set entries.
func (b Bitmap) Count() int {
	n := 0
	for _, x := range b {
		n += bits.OnesCount8(x)
	}
	return n
}

// fits reports whether b is the right length for n entries.
func (b Bitmap) fits(n int) bool { return len(b) == (n+7)/8 }
