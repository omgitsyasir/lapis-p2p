// Copyright (C) 2026 The lapis-p2p Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package events

import (
	"strings"
	"sync"
	"time"
)

// Bus fans events out to subscribers. Publish never blocks: a subscriber whose
// buffer is full misses events and later receives an EventsDropped notice.
type Bus struct {
	mu   sync.Mutex
	seq  uint64
	subs map[*Subscription]struct{}
	now  func() time.Time
}

// NewBus returns an empty bus.
func NewBus() *Bus {
	return &Bus{subs: map[*Subscription]struct{}{}, now: time.Now}
}

// Subscription receives events matching its filter on C.
type Subscription struct {
	bus     *Bus
	ch      chan Event
	filters []string
	dropped uint64 // guarded by bus.mu
	closed  bool   // guarded by bus.mu
}

// Subscribe returns a subscription with the given buffer size (minimum 1).
// Each filter is an exact type ("peer.connected") or a prefix ending in ".*"
// ("peer.*"). No filters means all events.
func (b *Bus) Subscribe(buffer int, filters ...string) *Subscription {
	if buffer < 1 {
		buffer = 1
	}
	s := &Subscription{bus: b, ch: make(chan Event, buffer), filters: filters}
	b.mu.Lock()
	b.subs[s] = struct{}{}
	b.mu.Unlock()
	return s
}

// C returns the event channel. It is closed by Close.
func (s *Subscription) C() <-chan Event { return s.ch }

// Close unsubscribes and closes C. It is safe to call more than once.
func (s *Subscription) Close() {
	s.bus.mu.Lock()
	defer s.bus.mu.Unlock()
	if s.closed {
		return
	}
	s.closed = true
	delete(s.bus.subs, s)
	close(s.ch)
}

func (s *Subscription) matches(t Type) bool {
	if len(s.filters) == 0 {
		return true
	}
	for _, f := range s.filters {
		if prefix, ok := strings.CutSuffix(f, ".*"); ok {
			if strings.HasPrefix(string(t), prefix+".") {
				return true
			}
		} else if string(t) == f {
			return true
		}
	}
	return false
}

// Publish stamps and delivers an event and returns it.
func (b *Bus) Publish(t Type, data any) Event {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.seq++
	ev := Event{Seq: b.seq, Time: b.now().UTC(), Type: t, Data: data}
	for s := range b.subs {
		if !s.matches(t) {
			continue
		}
		if s.dropped > 0 {
			notice := Event{Time: ev.Time, Type: EventsDropped, Data: EventsDroppedData{Count: s.dropped}}
			select {
			case s.ch <- notice:
				s.dropped = 0
			default:
				s.dropped++
				continue
			}
		}
		select {
		case s.ch <- ev:
		default:
			s.dropped++
		}
	}
	return ev
}
