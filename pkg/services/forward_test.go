// Copyright (C) 2026 The lapis-p2p Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package services

import (
	"slices"
	"testing"
)

func TestBindPortZeroAlternatesPicker(t *testing.T) {
	protos := []string{"tcp", "udp"}
	for attempt := range bindAttempts {
		want := []string{"udp", "tcp"}
		if attempt%2 == 1 {
			want = []string{"tcp", "udp"}
		}
		if got := pickOrder(protos, attempt); !slices.Equal(got, want) {
			t.Fatalf("attempt %d: %v, want %v", attempt, got, want)
		}
	}
	if !slices.Equal(protos, []string{"tcp", "udp"}) {
		t.Fatalf("input changed: %v", protos)
	}
	if got := pickOrder([]string{"udp"}, 1); !slices.Equal(got, []string{"udp"}) {
		t.Fatalf("single protocol: %v", got)
	}
}
