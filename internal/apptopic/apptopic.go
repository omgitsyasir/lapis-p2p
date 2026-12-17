// Copyright (C) 2026 The lapis-p2p Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

// Package apptopic holds the syntax and matching rules of app message topics,
// shared by the event bus, the control server, the config and pkg/appmsg.
package apptopic

import "strings"

// MaxLen is the longest topic.
const MaxLen = 64

// Valid reports whether s is a topic: ^[a-z0-9][a-z0-9.-]{0,63}$.
func Valid(s string) bool {
	if len(s) == 0 || len(s) > MaxLen {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		switch {
		case c >= 'a' && c <= 'z', c >= '0' && c <= '9':
		case i > 0 && (c == '.' || c == '-'):
		default:
			return false
		}
	}
	return true
}

// ValidFilter reports whether f is a topic filter: a valid topic, or a valid
// topic followed by ".*" (every topic below it).
func ValidFilter(f string) bool {
	if prefix, ok := strings.CutSuffix(f, ".*"); ok {
		return Valid(prefix)
	}
	return Valid(f)
}

// Match reports whether topic is selected by any filter. An entry ending in
// ".*" matches topics that start with the prefix and a dot, never the bare
// prefix; other entries match exactly. No filters match nothing.
func Match(filters []string, topic string) bool {
	for _, f := range filters {
		if prefix, ok := strings.CutSuffix(f, ".*"); ok {
			if strings.HasPrefix(topic, prefix+".") {
				return true
			}
		} else if f == topic {
			return true
		}
	}
	return false
}
