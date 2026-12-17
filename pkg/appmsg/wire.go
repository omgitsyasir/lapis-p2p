// Copyright (C) 2026 The lapis-p2p Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package appmsg

import (
	"bytes"
	"encoding/json"
	"fmt"
	"regexp"
	"strings"

	"github.com/omgitsyasir/lapis-p2p/internal/apptopic"
)

// Control message types.
const (
	msgMessage = "app.message"
	msgAck     = "app.ack"
	msgNack    = "app.nack"
)

// Nack reasons on the wire.
const (
	NackTopicNotAvailable = "topic not available"
	NackNoReceiver        = "no receiver"
	NackRateLimited       = "rate limited"
	NackInvalid           = "invalid message"
)

// wireMessage is the data of an "app.message" control message.
type wireMessage struct {
	ID    string          `json:"id"`
	Topic string          `json:"topic"`
	Data  json.RawMessage `json:"data"`
}

// wireAck is the data of "app.ack".
type wireAck struct {
	ID string `json:"id"`
}

// wireNack is the data of "app.nack".
type wireNack struct {
	ID     string `json:"id"`
	Reason string `json:"reason"`
}

var idPattern = regexp.MustCompile(`^[A-Za-z0-9_-]{1,64}$`)

// ValidID reports whether s is an acceptable message ID.
func ValidID(s string) bool { return idPattern.MatchString(s) }

// Validate checks a topic and data for sending and returns the data in
// compact form. data may be any JSON value (null included) but must be
// present; its compact encoding is limited to MaxDataBytes.
func Validate(topic string, data json.RawMessage) (json.RawMessage, error) {
	if !apptopic.Valid(topic) {
		return nil, fmt.Errorf("%w: topic must match ^[a-z0-9][a-z0-9.-]{0,63}$", ErrInvalid)
	}
	// Go clients HTML-escape raw messages when they frame a request; measure
	// the value they meant.
	return compactData(unescapeHTML(data))
}

func compactData(data []byte) (json.RawMessage, error) {
	if len(bytes.TrimSpace(data)) == 0 {
		return nil, fmt.Errorf("%w: data is required (use null for no value)", ErrInvalid)
	}
	var buf bytes.Buffer
	if err := json.Compact(&buf, data); err != nil {
		return nil, fmt.Errorf("%w: data is not valid JSON: %v", ErrInvalid, err)
	}
	if buf.Len() > MaxDataBytes {
		return nil, fmt.Errorf("%w: data is %d bytes compact; the limit is %d", ErrInvalid, buf.Len(), MaxDataBytes)
	}
	return buf.Bytes(), nil
}

// unescapeHTML undoes the `\u003c`, `\u003e`, `\u0026`, `\u2028` and `\u2029` escapes
// that encoding/json adds to raw messages when it frames them, so the receiver
// measures and delivers the sender's compact bytes. Backslash pairs are
// skipped as units, so an escaped backslash followed by "u003c" is untouched.
func unescapeHTML(b []byte) []byte {
	if !bytes.Contains(b, []byte(`\u`)) {
		return b
	}
	out := make([]byte, 0, len(b))
	for i := 0; i < len(b); i++ {
		if b[i] != '\\' || i+1 >= len(b) {
			out = append(out, b[i])
			continue
		}
		if b[i+1] == 'u' && i+6 <= len(b) {
			switch strings.ToLower(string(b[i+2 : i+6])) {
			case "003c":
				out = append(out, '<')
			case "003e":
				out = append(out, '>')
			case "0026":
				out = append(out, '&')
			case "2028":
				out = append(out, "\u2028"...)
			case "2029":
				out = append(out, "\u2029"...)
			default:
				out = append(out, b[i:i+6]...)
			}
			i += 5
			continue
		}
		out = append(out, b[i], b[i+1])
		i++
	}
	return out
}
