// Copyright (C) 2026 The lapis-p2p Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package node

import (
	"context"
	"encoding/json"
	"slices"
	"time"

	"github.com/omgitsyasir/lapis-p2p/internal/apptopic"
	"github.com/omgitsyasir/lapis-p2p/pkg/appmsg"
	"github.com/omgitsyasir/lapis-p2p/pkg/config"
	"github.com/omgitsyasir/lapis-p2p/pkg/control"
	"github.com/omgitsyasir/lapis-p2p/pkg/identity"
)

// defaultAppConnectTimeout is how long v1.app.send waits for a connection
// when connectTimeoutSeconds is absent.
const defaultAppConnectTimeout = 30 * time.Second

// AppSendParams sends one app message to a peer.
type AppSendParams struct {
	Peer                  string          `json:"peer" desc:"Peer DeviceID, short ID or name."`
	Topic                 string          `json:"topic" desc:"Topic: ^[a-z0-9][a-z0-9.-]{0,63}$. The peer must allow it for this device (app.topics)."`
	Data                  json.RawMessage `json:"data" desc:"Any JSON value (null included); required. Its compact encoding may be at most 65536 bytes. Opaque to lapis-p2p."`
	ConnectTimeoutSeconds *int            `json:"connectTimeoutSeconds,omitempty" desc:"How long to wait for a connection to the peer (0-3600; default 30). 0 does not wait (without queue it does not wake the dialer either); a positive value dials the peer on demand."`
	Queue                 bool            `json:"queue,omitempty" desc:"Keep the message on disk and send it later when it cannot be delivered now (peer offline, no receiver, rate limited, no ack)."`
	TTLSeconds            int             `json:"ttlSeconds,omitempty" desc:"How long a queued message is kept (1-604800; 0 or absent: 86400). Only used when the message is queued."`
}

// AppSendResult is the result of v1.app.send.
type AppSendResult struct {
	ID    string `json:"id" desc:"Message ID, the same one the receiver's app.message event carries."`
	State string `json:"state" enum:"delivered,queued" desc:"delivered: the peer handed the message to a live subscription. queued (only with queue): stored, sent later; app.delivered or app.expired follows."`
}

// AppPendingParams filters v1.app.pending.
type AppPendingParams struct {
	Peer string `json:"peer,omitempty" desc:"Only this peer (DeviceID, short ID or name); absent: every peer."`
}

// AppPendingMessage describes one queued app message.
type AppPendingMessage struct {
	ID        string            `json:"id" desc:"Message ID."`
	Peer      identity.DeviceID `json:"peer" desc:"Destination peer."`
	Topic     string            `json:"topic" desc:"Topic."`
	Bytes     int               `json:"bytes" desc:"Compact data plus topic, what counts against app.queue.maxBytesPerPeer."`
	CreatedAt time.Time         `json:"createdAt" desc:"When the message was queued."`
	ExpiresAt time.Time         `json:"expiresAt" desc:"When it is dropped undelivered."`
}

// AppCancelParams names a queued message.
type AppCancelParams struct {
	ID string `json:"id" desc:"ID of a queued message."`
}

// AppTopicSetParams adds or replaces an accepted topic.
type AppTopicSetParams struct {
	Topic           string              `json:"topic" desc:"Topic: ^[a-z0-9][a-z0-9.-]{0,63}$."`
	Allow           []identity.DeviceID `json:"allow,omitempty" desc:"Peers allowed to send on the topic."`
	AllowAllTrusted bool                `json:"allowAllTrusted,omitempty" desc:"Allow every trusted peer."`
	Roles           []string            `json:"roles,omitempty" desc:"Allow every trusted peer with one of these current roles (restricted, full, admin)."`
	ConfigCAS
}

// AppTopicRemoveParams are the parameters of v1.app.topics.remove.
type AppTopicRemoveParams struct {
	Topic string `json:"topic"`
	ConfigCAS
}

// AppTopicEditResult is the result of v1.app.topics.set.
type AppTopicEditResult struct {
	config.AppTopicConfig
	ConfigVersioned
}

// AppTopicParams names a topic.
type AppTopicParams struct {
	Topic string `json:"topic"`
}

// AppMessages returns the app message manager of a running node, or nil.
func (n *Node) AppMessages() *appmsg.Manager {
	if nw := n.network(); nw != nil {
		return nw.appmsg
	}
	return nil
}

// appTopicAllowed is the receiver-side permission check. It reads the config
// snapshot, never n.Config().
func (n *Node) appTopicAllowed(id identity.DeviceID, topic string) bool {
	return n.snap.Load().AppTopicAllows(topic, id)
}

func (n *Node) appSend(ctx context.Context, p AppSendParams) (AppSendResult, error) {
	m := n.AppMessages()
	if m == nil {
		return AppSendResult{}, errNotRunning()
	}
	id, ok := n.resolvePeer(p.Peer)
	if !ok {
		return AppSendResult{}, errUnknownPeer(p.Peer)
	}
	data, err := appmsg.Validate(p.Topic, p.Data)
	if err != nil {
		return AppSendResult{}, fail(err, "")
	}
	timeout := defaultAppConnectTimeout
	if s := p.ConnectTimeoutSeconds; s != nil {
		if *s < 0 || *s > 3600 {
			return AppSendResult{}, errInvalid("connectTimeoutSeconds must be between 0 and 3600")
		}
		timeout = time.Duration(*s) * time.Second
	}
	// Checked before the multiplication, which a huge value would overflow.
	if p.TTLSeconds < 0 || p.TTLSeconds > int(appmsg.MaxTTL/time.Second) {
		return AppSendResult{}, errInvalid("ttlSeconds must be between 1 and %d (0 means the default)", int(appmsg.MaxTTL/time.Second))
	}
	res, err := m.Send(ctx, id, appmsg.SendRequest{Topic: p.Topic, Data: data, ConnectTimeout: timeout,
		Queue: p.Queue, TTL: time.Duration(p.TTLSeconds) * time.Second})
	if err != nil {
		return AppSendResult{}, fail(err, "")
	}
	return AppSendResult{ID: res.ID, State: res.State}, nil
}

func (n *Node) appPending(_ context.Context, p AppPendingParams) ([]AppPendingMessage, error) {
	m := n.AppMessages()
	if m == nil {
		return nil, errNotRunning()
	}
	var id identity.DeviceID
	if p.Peer != "" {
		var ok bool
		if id, ok = n.resolvePeer(p.Peer); !ok {
			return nil, errUnknownPeer(p.Peer)
		}
	}
	out := []AppPendingMessage{}
	for _, q := range m.Pending(id) {
		out = append(out, AppPendingMessage{ID: q.ID, Peer: q.Peer, Topic: q.Topic, Bytes: q.Bytes,
			CreatedAt: q.CreatedAt, ExpiresAt: q.ExpiresAt})
	}
	return out, nil
}

func (n *Node) appCancel(_ context.Context, p AppCancelParams) (OK, error) {
	m := n.AppMessages()
	if m == nil {
		return OK{}, errNotRunning()
	}
	if err := m.Cancel(p.ID); err != nil {
		return OK{}, fail(err, "")
	}
	return OK{true}, nil
}

func (n *Node) appTopicSet(ctx context.Context, p AppTopicSetParams) (AppTopicEditResult, error) {
	if !apptopic.Valid(p.Topic) {
		return AppTopicEditResult{}, errInvalid("topic must match ^[a-z0-9][a-z0-9.-]{0,63}$")
	}
	if len(p.Allow) == 0 && !p.AllowAllTrusted && len(p.Roles) == 0 {
		return AppTopicEditResult{}, errInvalid("a topic must allow someone (allow, allowAllTrusted or roles); use v1.app.topics.remove to revoke it")
	}
	t := config.AppTopicConfig{Topic: p.Topic, Allow: slices.Clone(p.Allow), AllowAllTrusted: p.AllowAllTrusted, Roles: slices.Clone(p.Roles)}
	if t.Allow == nil {
		t.Allow = []identity.DeviceID{}
	}
	version, err := n.editTyped(ctx, p.IfVersion, func(c *config.Config) (*config.Config, error) { return c.SetAppTopic(t), nil })
	if err != nil {
		return AppTopicEditResult{}, err
	}
	return AppTopicEditResult{AppTopicConfig: t, ConfigVersioned: ConfigVersioned{ConfigVersion: version}}, nil
}

func appMethods(n *Node) []control.Method {
	return []control.Method{
		control.Typed("v1.app.send", "Send a JSON app message to a peer on a topic and wait until it is acknowledged (delivered to a live subscription on the peer); with queue, store it when it cannot be delivered now.", n.appSend),
		control.Typed("v1.app.pending", "Queued app messages, oldest first.", n.appPending),
		control.Typed("v1.app.cancel", "Remove a queued app message (one being sent right now may still arrive).", n.appCancel),
		control.Typed("v1.app.topics.set", "Accept app messages on a topic from the listed peers and roles; replaces the topic's entry.", n.appTopicSet),
		control.Typed("v1.app.topics.remove", "Stop accepting app messages on a topic.", func(ctx context.Context, p AppTopicRemoveParams) (EditOK, error) {
			return n.editOK(ctx, p.IfVersion, func(c *config.Config) (*config.Config, error) { return c.RemoveAppTopic(p.Topic) })
		}),
		control.Typed("v1.app.topics.list", "Topics this device accepts app messages on.", func(context.Context, struct{}) ([]config.AppTopicConfig, error) {
			return slices.Clone(n.Config().App.Topics), nil
		}),
	}
}
