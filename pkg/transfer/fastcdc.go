// Copyright (C) 2026 The lapis-p2p Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package transfer

import (
	"encoding/hex"
	"errors"
	"io"

	"lukechampine.com/blake3"
)

// Chunk sizes. FastCDC with normalized chunking (level 2) cuts content into
// chunks of MinChunk..MaxChunk bytes, most of them near AvgChunk. Boundaries
// depend only on nearby content, so an edit moves at most the chunks around
// it and unchanged chunks keep their BLAKE3 IDs (delta sync).
//
// The sizes, the gear table seed and the masks are part of the protocol:
// both sides chunk independently and must agree. Never change them within
// manifest version 1.
const (
	MinChunk = 64 << 10
	AvgChunk = 256 << 10
	MaxChunk = 1 << 20
)

const (
	gearSeed = 0x6c617069732d7032 // "lapis-p2"
	avgBits  = 18                 // log2(AvgChunk)
	maskS    = uint64(1<<(avgBits+2)-1) << (64 - avgBits - 2)
	maskL    = uint64(1<<(avgBits-2)-1) << (64 - avgBits + 2)
)

var gear = func() (t [256]uint64) {
	x := uint64(gearSeed)
	for i := range t {
		// splitmix64
		x += 0x9e3779b97f4a7c15
		z := x
		z = (z ^ z>>30) * 0xbf58476d1ce4e5b9
		z = (z ^ z>>27) * 0x94d049bb133111eb
		t[i] = z ^ z>>31
	}
	return t
}()

// cut returns the length of the first chunk of b. b holds everything up to
// MaxChunk bytes of the remaining input (all of it when less remains).
func cut(b []byte) int {
	n := len(b)
	if n <= MinChunk {
		return n
	}
	n = min(n, MaxChunk)
	normal := min(n, AvgChunk)
	var fp uint64
	i := MinChunk
	for ; i < normal; i++ {
		fp = fp<<1 + gear[b[i]]
		if fp&maskS == 0 {
			return i + 1
		}
	}
	for ; i < n; i++ {
		fp = fp<<1 + gear[b[i]]
		if fp&maskL == 0 {
			return i + 1
		}
	}
	return n
}

// Hash is a BLAKE3-256 digest, hex in JSON.
type Hash [32]byte

// HashOf returns the BLAKE3-256 digest of b.
func HashOf(b []byte) Hash { return blake3.Sum256(b) }

func (h Hash) String() string { return hex.EncodeToString(h[:]) }

// MarshalText encodes h as hex.
func (h Hash) MarshalText() ([]byte, error) { return []byte(h.String()), nil }

// UnmarshalText decodes hex.
func (h *Hash) UnmarshalText(b []byte) error {
	if len(b) != 64 {
		return errors.New("transfer: hash must be 64 hex digits")
	}
	_, err := hex.Decode(h[:], b)
	return err
}

// Chunk is one content-defined piece of a file.
type Chunk struct {
	Offset int64
	Size   int
	Hash   Hash
}

// Split cuts r into chunks, calling fn for each with its data (valid only
// during the call), and returns the BLAKE3-256 digest of all of r.
func Split(r io.Reader, fn func(c Chunk, data []byte) error) (Hash, error) {
	whole := blake3.New(32, nil)
	buf := make([]byte, 2*MaxChunk)
	start, end := 0, 0 // pending data is buf[start:end]
	var off int64
	eof := false
	for {
		if !eof && end-start < MaxChunk {
			copy(buf, buf[start:end])
			end -= start
			start = 0
			n, err := io.ReadFull(r, buf[end:])
			end += n
			switch {
			case err == io.EOF || err == io.ErrUnexpectedEOF:
				eof = true
			case err != nil:
				return Hash{}, err
			}
		}
		if start == end {
			break
		}
		n := cut(buf[start:end])
		data := buf[start : start+n]
		whole.Write(data)
		if fn != nil {
			if err := fn(Chunk{Offset: off, Size: n, Hash: HashOf(data)}, data); err != nil {
				return Hash{}, err
			}
		}
		off += int64(n)
		start += n
	}
	var h Hash
	whole.Sum(h[:0])
	return h, nil
}
