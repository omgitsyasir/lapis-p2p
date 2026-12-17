// Copyright (C) 2026 The lapis-p2p Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package apptopic

import (
	"strings"
	"testing"
)

func TestValidTopic(t *testing.T) {
	for _, s := range []string{"a", "a1", "com.example.app", "a-b.c", strings.Repeat("a", 64)} {
		if !Valid(s) {
			t.Errorf("Valid(%q) = false", s)
		}
	}
	for _, s := range []string{"", strings.Repeat("a", 65), "Abc", ".a", "-a", "a_b", "a b", "*", "a*"} {
		if Valid(s) {
			t.Errorf("Valid(%q) = true", s)
		}
	}
}

func TestValidFilter(t *testing.T) {
	for _, s := range []string{"a", "com.example.app", "com.example.*", "a.*"} {
		if !ValidFilter(s) {
			t.Errorf("ValidFilter(%q) = false", s)
		}
	}
	for _, s := range []string{"*", ".*", "x*", "x.*.y", "x.**", "X.*", ""} {
		if ValidFilter(s) {
			t.Errorf("ValidFilter(%q) = true", s)
		}
	}
}

func TestMatchPrefixSemantics(t *testing.T) {
	p := []string{"p.*"}
	for topic, want := range map[string]bool{"p.a": true, "p.a.b": true, "p": false, "pq.a": false} {
		if got := Match(p, topic); got != want {
			t.Errorf("Match(p.*, %q) = %v", topic, got)
		}
	}
	if !Match([]string{"p"}, "p") || Match([]string{"p"}, "p.a") {
		t.Error("exact filter must match only itself")
	}
	both := []string{"com.example.friends", "com.example.friends.*"}
	if !Match(both, "com.example.friends") || !Match(both, "com.example.friends.own") {
		t.Error("two-entry filter must match both topics")
	}
	if Match(nil, "p") {
		t.Error("empty filters must match nothing")
	}
}
