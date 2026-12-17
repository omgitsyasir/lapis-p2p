// Copyright (C) 2026 The lapis-p2p Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package config

import (
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/omgitsyasir/lapis-p2p/internal/apptopic"
	"github.com/omgitsyasir/lapis-p2p/pkg/identity"
)

// DefaultAppRateLimitPerPeer is the default number of app messages per second
// accepted from one peer.
const DefaultAppRateLimitPerPeer = 50

// Default limits of the outgoing app message queue of one peer.
const (
	DefaultAppQueueMaxMessages = 256
	DefaultAppQueueMaxBytes    = 4 << 20
)

// AppConfig configures app messages (v1.app.*).
type AppConfig struct {
	Topics           []AppTopicConfig `json:"topics" desc:"Topics this device accepts app messages on, and from whom. A topic that is not listed is refused."`
	RateLimitPerPeer int              `json:"rateLimitPerPeer" desc:"App messages accepted per second from one peer (1-10000, default 50); excess messages are refused with rate-limited."`
	Queue            AppQueueConfig   `json:"queue" desc:"Limits of this device's own queue of messages waiting for a peer (sends with queue: true)."`
}

// AppQueueConfig bounds the outgoing queue of one destination peer.
type AppQueueConfig struct {
	MaxMessagesPerPeer int `json:"maxMessagesPerPeer" desc:"Queued messages per destination peer (1-10000, default 256); beyond it a send fails with queue-full."`
	MaxBytesPerPeer    int `json:"maxBytesPerPeer" desc:"Queued bytes (data and topic) per destination peer (65536-268435456, default 4194304)."`
}

// AppTopicConfig is one accepted app message topic.
type AppTopicConfig struct {
	Topic           string              `json:"topic" desc:"Topic name: lower case letters, digits, '.' and '-', starting with a letter or digit, at most 64 characters."`
	Allow           []identity.DeviceID `json:"allow" desc:"Peers allowed to send on this topic."`
	AllowAllTrusted bool                `json:"allowAllTrusted,omitempty" desc:"Allow every trusted peer."`
	Roles           []string            `json:"roles,omitempty" desc:"Allow every trusted peer whose current role is listed (restricted, full, admin; admin is a role of its own)."`
}

// Allows reports whether a trusted peer with the given ID and role may send
// on the topic.
func (t AppTopicConfig) Allows(id identity.DeviceID, role string) bool {
	return t.AllowAllTrusted || slices.Contains(t.Allow, id) || slices.Contains(t.Roles, role)
}

// AppTopicAllows reports whether the peer id may send app messages on topic.
// The peer must be trusted (a role never admits an unpaired or removed
// device) and its current effective role is used.
func (c *Config) AppTopicAllows(topic string, id identity.DeviceID) bool {
	i := slices.IndexFunc(c.App.Topics, func(t AppTopicConfig) bool { return t.Topic == topic })
	if i < 0 {
		return false
	}
	perm := c.Permissions(id)
	if !perm.Trusted {
		return false
	}
	return c.App.Topics[i].Allows(id, perm.Role)
}

// ErrAppTopicNotFound is returned when removing a topic that is not configured.
var ErrAppTopicNotFound = errors.New("no such app topic")

// SetAppTopic adds or replaces the entry of t.Topic; it returns a copy.
func (c *Config) SetAppTopic(t AppTopicConfig) *Config {
	out := c.Clone()
	if i := slices.IndexFunc(out.App.Topics, func(o AppTopicConfig) bool { return o.Topic == t.Topic }); i >= 0 {
		out.App.Topics[i] = t
	} else {
		out.App.Topics = append(out.App.Topics, t)
	}
	out.normalize()
	return out
}

// RemoveAppTopic removes a topic; it returns a copy.
func (c *Config) RemoveAppTopic(topic string) (*Config, error) {
	out := c.Clone()
	i := slices.IndexFunc(out.App.Topics, func(o AppTopicConfig) bool { return o.Topic == topic })
	if i < 0 {
		return nil, fmt.Errorf("%w: %q", ErrAppTopicNotFound, topic)
	}
	out.App.Topics = slices.Delete(out.App.Topics, i, i+1)
	return out, nil
}

func (c *Config) normalizeApp() {
	if c.App.Topics == nil {
		c.App.Topics = []AppTopicConfig{}
	}
	for i := range c.App.Topics {
		if c.App.Topics[i].Allow == nil {
			c.App.Topics[i].Allow = []identity.DeviceID{}
		}
	}
	if c.App.RateLimitPerPeer == 0 {
		c.App.RateLimitPerPeer = DefaultAppRateLimitPerPeer
	}
	if c.App.Queue.MaxMessagesPerPeer == 0 {
		c.App.Queue.MaxMessagesPerPeer = DefaultAppQueueMaxMessages
	}
	if c.App.Queue.MaxBytesPerPeer == 0 {
		c.App.Queue.MaxBytesPerPeer = DefaultAppQueueMaxBytes
	}
}

func (v *validator) app(a AppConfig) {
	seen := map[string]bool{}
	for i, t := range a.Topics {
		path := fmt.Sprintf("app.topics[%d]", i)
		switch {
		case !apptopic.Valid(t.Topic):
			v.add(path+".topic", "must match ^[a-z0-9][a-z0-9.-]{0,63}$")
		case seen[t.Topic]:
			v.add(path+".topic", "duplicate topic %q", t.Topic)
		}
		seen[t.Topic] = true
		for j, id := range t.Allow {
			if id.IsEmpty() {
				v.add(fmt.Sprintf("%s.allow[%d]", path, j), "empty device ID")
			}
		}
		rs := map[string]bool{}
		for j, r := range t.Roles {
			rp := fmt.Sprintf("%s.roles[%d]", path, j)
			switch {
			case !slices.Contains(Roles, r):
				v.add(rp, "must be one of %s", strings.Join(Roles, ", "))
			case rs[r]:
				v.add(rp, "duplicate role %q", r)
			}
			rs[r] = true
		}
	}
	if a.RateLimitPerPeer < 1 || a.RateLimitPerPeer > 10000 {
		v.add("app.rateLimitPerPeer", "must be between 1 and 10000")
	}
	if n := a.Queue.MaxMessagesPerPeer; n < 1 || n > 10000 {
		v.add("app.queue.maxMessagesPerPeer", "must be between 1 and 10000")
	}
	// The lower bound lets one message of maximum size fit.
	if n := a.Queue.MaxBytesPerPeer; n < 64<<10 || n > 256<<20 {
		v.add("app.queue.maxBytesPerPeer", "must be between 65536 and 268435456")
	}
}
