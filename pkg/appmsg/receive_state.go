// Copyright (C) 2026 The lapis-p2p Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package appmsg

import (
	"sync"
	"time"

	"github.com/omgitsyasir/lapis-p2p/pkg/identity"
)

// limiter is a token bucket per peer. The rate is read at every call, so a
// config change applies to the next message.
type limiter struct {
	now func() time.Time
	mu  sync.Mutex
	b   map[identity.DeviceID]*bucket
}

type bucket struct {
	tokens float64
	last   time.Time
}

func newLimiter(now func() time.Time) *limiter {
	return &limiter{now: now, b: map[identity.DeviceID]*bucket{}}
}

// allow takes one token from id's bucket (rate tokens per second, burst of
// rate, at least 1).
func (l *limiter) allow(id identity.DeviceID, rate int) bool {
	if rate < 1 {
		rate = 1
	}
	now := l.now()
	l.mu.Lock()
	defer l.mu.Unlock()
	b, ok := l.b[id]
	if !ok {
		b = &bucket{tokens: float64(rate), last: now}
		l.b[id] = b
	}
	if el := now.Sub(b.last); el > 0 {
		b.tokens += el.Seconds() * float64(rate)
		b.last = now
	}
	if b.tokens > float64(rate) {
		b.tokens = float64(rate)
	}
	if b.tokens < 1 {
		return false
	}
	b.tokens--
	return true
}

// seenSet remembers the recent message IDs of one peer: at most SeenIDs of
// them and none older than SeenAge. Entries are in time order.
type seenSet struct {
	ids   map[string]struct{}
	order []seenEntry
}

type seenEntry struct {
	id string
	at time.Time
}

func newSeenSet() *seenSet { return &seenSet{ids: map[string]struct{}{}} }

func (s *seenSet) prune(now time.Time) {
	i := 0
	for i < len(s.order) && (now.Sub(s.order[i].at) > SeenAge || len(s.order)-i > SeenIDs) {
		delete(s.ids, s.order[i].id)
		i++
	}
	if i > 0 {
		s.order = append(s.order[:0], s.order[i:]...)
	}
}

func (s *seenSet) has(id string, now time.Time) bool {
	s.prune(now)
	_, ok := s.ids[id]
	return ok
}

func (s *seenSet) add(id string, now time.Time) {
	s.prune(now)
	if _, ok := s.ids[id]; ok {
		return
	}
	s.ids[id] = struct{}{}
	s.order = append(s.order, seenEntry{id, now})
	s.prune(now)
}
