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

	"github.com/omgitsyasir/lapis-p2p/internal/apptopic"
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
	topics  []string // only constrains events that implement TopicEvent
	dropped uint64   // guarded by bus.mu
	closed  bool     // guarded by bus.mu
}

// Subscribe returns a subscription with the given buffer size (minimum 1).
// Each filter is an exact type ("peer.connected") or a prefix ending in ".*"
// ("peer.*"). No filters means all events.
func (b *Bus) Subscribe(buffer int, filters ...string) *Subscription {
	return b.SubscribeWith(SubscribeOptions{Buffer: buffer, Types: filters})
}

// SubscribeOptions configures SubscribeWith.
type SubscribeOptions struct {
	Buffer int // minimum 1
	// Types are exact event types or "prefix.*" patterns; empty means all (or
	// "app.*" when Topics is set).
	Types []string
	// Topics are exact app topics or "prefix.*" patterns. They constrain only
	// events that carry a topic (TopicEvent); other types are unaffected.
	Topics []string
}

// SubscribeWith is Subscribe with topic filtering.
func (b *Bus) SubscribeWith(o SubscribeOptions) *Subscription {
	if o.Buffer < 1 {
		o.Buffer = 1
	}
	types := o.Types
	if len(o.Topics) > 0 && len(types) == 0 {
		types = []string{"app.*"}
	}
	s := &Subscription{bus: b, ch: make(chan Event, o.Buffer), filters: types, topics: o.Topics}
	b.mu.Lock()
	b.subs[s] = struct{}{}
	b.mu.Unlock()
	return s
}

// Subscribers returns the number of open subscriptions.
func (b *Bus) Subscribers() int {
	b.mu.Lock()
	defer b.mu.Unlock()
	return len(b.subs)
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

func (s *Subscription) matches(t Type, data any) bool {
	if !s.matchesType(t) {
		return false
	}
	if len(s.topics) > 0 {
		if te, ok := data.(TopicEvent); ok {
			return apptopic.Match(s.topics, te.EventTopic())
		}
	}
	return true
}

func (s *Subscription) matchesType(t Type) bool {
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
	ev, _ := b.PublishCounted(t, data)
	return ev
}

// PublishCounted is Publish that also returns how many subscriptions matched
// the event (type and topic) and accepted it into their buffer. A subscriber
// whose buffer is full misses the event and is not counted.
func (b *Bus) PublishCounted(t Type, data any) (Event, int) {
	count := 0
	b.mu.Lock()
	defer b.mu.Unlock()
	b.seq++
	ev := Event{Seq: b.seq, Time: b.now().UTC(), Type: t, Data: data}
	for s := range b.subs {
		if !s.matches(t, data) {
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
			count++
		default:
			s.dropped++
		}
	}
	return ev, count
}
