// Copyright (C) 2026 The lapis-p2p Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package node

import (
	"bytes"
	"io"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/omgitsyasir/lapis-p2p/pkg/identity"
)

// TestRelayRateAggregate: maxBytesPerSec is shared by all circuits of one
// requesting peer, so three circuits together move at the cap, not at three
// times the cap; another peer has a limiter of its own.
func TestRelayRateAggregate(t *testing.T) {
	const bps, each = 512 << 10, 256 << 10
	h := &host{relayUp: map[identity.DeviceID]*rateLimiter{}, relayDown: map[identity.DeviceID]*rateLimiter{}}
	alice, _ := identity.Generate()
	bob, _ := identity.Generate()
	var releases []func()
	var ups []*rateLimiter
	for range 3 {
		up, _, release := h.relayLimiters(alice.DeviceID())
		ups, releases = append(ups, up), append(releases, release)
	}
	if ups[0] != ups[1] || ups[1] != ups[2] {
		t.Fatal("circuits of one peer do not share a limiter")
	}
	other, _, releaseOther := h.relayLimiters(bob.DeviceID())
	if other == ups[0] {
		t.Fatal("two peers share a limiter")
	}

	var n atomic.Int64
	done := make(chan struct{})
	rate := func() int64 { return bps }
	start := time.Now()
	var wg sync.WaitGroup
	for i := range 3 {
		wg.Go(func() {
			copyLimited(io.Discard, bytes.NewReader(make([]byte, each)), &n, done, limited{ups[i], rate})
		})
	}
	wg.Wait()
	took := time.Since(start)
	t.Logf("3 × %d KiB at an aggregate %d KiB/s took %v", each>>10, bps>>10, took)
	if n.Load() != 3*each {
		t.Fatalf("copied %d bytes", n.Load())
	}
	// Per-circuit caps would finish in about 0.5s; the aggregate needs 1.5s.
	if took < 1200*time.Millisecond {
		t.Fatalf("aggregate cap not enforced: %v", took)
	}

	// Closing a circuit wakes a copy waiting on the limiter.
	close(done)
	start = time.Now()
	ups[0].wait(10*bps, bps, done)
	if time.Since(start) > time.Second {
		t.Fatal("wait ignored done")
	}

	for _, r := range releases {
		r()
	}
	releaseOther()
	if len(h.relayUp) != 0 || len(h.relayDown) != 0 {
		t.Fatalf("limiters leaked: %d up, %d down", len(h.relayUp), len(h.relayDown))
	}
}
