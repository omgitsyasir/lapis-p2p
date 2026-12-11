// Copyright (C) 2014 The Syncthing Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.
//
// Adapted from syncthing/lib/protocol/deviceid.go for lapis-p2p, 2026:
// removed protobuf helpers and Syncthing-specific sentinel IDs, rejected the
// legacy check-digit-less format, and added JSON/slog conveniences.

package identity

import (
	"bytes"
	"crypto/sha256"
	"encoding/base32"
	"encoding/binary"
	"errors"
	"fmt"
	"log/slog"
	"strings"
)

const (
	// DeviceIDLength is the size of a DeviceID in bytes.
	DeviceIDLength = 32
	// ShortIDStringLength is the length of the human-friendly short form.
	ShortIDStringLength = 7
)

// DeviceID is the SHA-256 hash of a device's DER-encoded certificate. Its
// string form is Base32 with Luhn-style check characters, grouped in sevens,
// matching the format Syncthing users already know.
type DeviceID [DeviceIDLength]byte

// ShortID is the first 64 bits of a DeviceID, for logs and UIs.
type ShortID uint64

// EmptyDeviceID is the zero value.
var EmptyDeviceID = DeviceID{}

// NewDeviceID returns the DeviceID for a raw (DER) certificate.
func NewDeviceID(rawCert []byte) DeviceID {
	return DeviceID(sha256.Sum256(rawCert))
}

// ParseDeviceID parses the canonical string form (with check characters).
// Dashes, spaces, lower case and the common typos 0/1/8 for O/I/B are accepted.
func ParseDeviceID(s string) (DeviceID, error) {
	var n DeviceID
	err := n.UnmarshalText([]byte(s))
	return n, err
}

// DeviceIDFromBytes converts a 32-byte slice to a DeviceID.
func DeviceIDFromBytes(bs []byte) (DeviceID, error) {
	var n DeviceID
	if len(bs) != len(n) {
		return n, errors.New("incorrect length of byte slice representing device ID")
	}
	copy(n[:], bs)
	return n, nil
}

// String returns the canonical string representation.
func (n DeviceID) String() string {
	if n == EmptyDeviceID {
		return ""
	}
	id := strings.Trim(base32.StdEncoding.EncodeToString(n[:]), "=")
	id, err := luhnify(id)
	if err != nil {
		panic(err) // unreachable: base32 output is always in the alphabet
	}
	return chunkify(id)
}

// IsEmpty reports whether n is the zero DeviceID.
func (n DeviceID) IsEmpty() bool { return n == EmptyDeviceID }

// LogValue implements slog.LogValuer, logging the short form.
func (n DeviceID) LogValue() slog.Value { return slog.StringValue(n.Short().String()) }

// GoString implements fmt.GoStringer.
func (n DeviceID) GoString() string { return n.String() }

// Compare orders DeviceIDs bytewise.
func (n DeviceID) Compare(other DeviceID) int { return bytes.Compare(n[:], other[:]) }

// Short returns bits 0-63 of the device ID.
func (n DeviceID) Short() ShortID { return ShortID(binary.BigEndian.Uint64(n[:])) }

// MarshalText implements encoding.TextMarshaler.
func (n DeviceID) MarshalText() ([]byte, error) { return []byte(n.String()), nil }

func (s ShortID) String() string {
	if s == 0 {
		return ""
	}
	var bs [8]byte
	binary.BigEndian.PutUint64(bs[:], uint64(s))
	return base32.StdEncoding.EncodeToString(bs[:])[:ShortIDStringLength]
}

// UnmarshalText implements encoding.TextUnmarshaler.
func (n *DeviceID) UnmarshalText(bs []byte) error {
	id := strings.Trim(string(bs), "=")
	id = strings.ToUpper(id)
	id = untypeoify(id)
	id = unchunkify(id)

	switch len(id) {
	case 0:
		*n = EmptyDeviceID
		return nil
	case 56:
		raw, err := unluhnify(id)
		if err != nil {
			return err
		}
		dec, err := base32.StdEncoding.DecodeString(raw + "====")
		if err != nil {
			return fmt.Errorf("device ID invalid: %w", err)
		}
		copy(n[:], dec)
		return nil
	default:
		return fmt.Errorf("%q: device ID invalid: incorrect length", bs)
	}
}

func luhnify(s string) (string, error) {
	if len(s) != 52 {
		return "", fmt.Errorf("unsupported string length %d", len(s))
	}
	res := make([]byte, 4*(13+1))
	for i := range 4 {
		p := s[i*13 : (i+1)*13]
		copy(res[i*(13+1):], p)
		l, err := luhn32(p)
		if err != nil {
			return "", err
		}
		res[(i+1)*13+i] = byte(l)
	}
	return string(res), nil
}

func unluhnify(s string) (string, error) {
	if len(s) != 56 {
		return "", fmt.Errorf("%q: unsupported string length %d", s, len(s))
	}
	res := make([]byte, 52)
	for i := range 4 {
		p := s[i*(13+1) : (i+1)*(13+1)-1]
		copy(res[i*13:], p)
		l, err := luhn32(p)
		if err != nil {
			return "", err
		}
		if s[(i+1)*14-1] != byte(l) {
			return "", fmt.Errorf("%q: check digit incorrect", s)
		}
	}
	return string(res), nil
}

func chunkify(s string) string {
	chunks := len(s) / 7
	res := make([]byte, chunks*(7+1)-1)
	for i := range chunks {
		if i > 0 {
			res[i*(7+1)-1] = '-'
		}
		copy(res[i*(7+1):], s[i*7:(i+1)*7])
	}
	return string(res)
}

func unchunkify(s string) string {
	s = strings.ReplaceAll(s, "-", "")
	return strings.ReplaceAll(s, " ", "")
}

func untypeoify(s string) string {
	s = strings.ReplaceAll(s, "0", "O")
	s = strings.ReplaceAll(s, "1", "I")
	return strings.ReplaceAll(s, "8", "B")
}
