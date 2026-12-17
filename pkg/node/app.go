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
	ConnectTimeoutSeconds *int            `json:"connectTimeoutSeconds,omitempty" desc:"How long to wait for a connection to the peer (0-3600; default 30). 0 does not wait and does not wake the dialer; a positive value dials the peer on demand."`
}

// AppSendResult is the result of v1.app.send.
type AppSendResult struct {
	ID    string `json:"id" desc:"Message ID, the same one the receiver's app.message event carries."`
	State string `json:"state" enum:"delivered" desc:"delivered: the peer handed the message to a live subscription."`
}

// AppTopicSetParams adds or replaces an accepted topic.
type AppTopicSetParams struct {
	Topic           string              `json:"topic" desc:"Topic: ^[a-z0-9][a-z0-9.-]{0,63}$."`
	Allow           []identity.DeviceID `json:"allow,omitempty" desc:"Peers allowed to send on the topic."`
	AllowAllTrusted bool                `json:"allowAllTrusted,omitempty" desc:"Allow every trusted peer."`
	Roles           []string            `json:"roles,omitempty" desc:"Allow every trusted peer with one of these current roles (restricted, full, admin)."`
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
	res, err := m.Send(ctx, id, appmsg.SendRequest{Topic: p.Topic, Data: data, ConnectTimeout: timeout})
	if err != nil {
		return AppSendResult{}, fail(err, "")
	}
	return AppSendResult{ID: res.ID, State: res.State}, nil
}

func (n *Node) appTopicSet(ctx context.Context, p AppTopicSetParams) (config.AppTopicConfig, error) {
	if !apptopic.Valid(p.Topic) {
		return config.AppTopicConfig{}, errInvalid("topic must match ^[a-z0-9][a-z0-9.-]{0,63}$")
	}
	if len(p.Allow) == 0 && !p.AllowAllTrusted && len(p.Roles) == 0 {
		return config.AppTopicConfig{}, errInvalid("a topic must allow someone (allow, allowAllTrusted or roles); use v1.app.topics.remove to revoke it")
	}
	t := config.AppTopicConfig{Topic: p.Topic, Allow: slices.Clone(p.Allow), AllowAllTrusted: p.AllowAllTrusted, Roles: slices.Clone(p.Roles)}
	if t.Allow == nil {
		t.Allow = []identity.DeviceID{}
	}
	err := n.editRPC(ctx, func(c *config.Config) (*config.Config, error) { return c.SetAppTopic(t), nil })
	return t, err
}

func appMethods(n *Node) []control.Method {
	return []control.Method{
		control.Typed("v1.app.send", "Send a JSON app message to a connected peer on a topic and wait until it is acknowledged (delivered to a live subscription on the peer).", n.appSend),
		control.Typed("v1.app.topics.set", "Accept app messages on a topic from the listed peers and roles; replaces the topic's entry.", n.appTopicSet),
		control.Typed("v1.app.topics.remove", "Stop accepting app messages on a topic.", func(ctx context.Context, p AppTopicParams) (OK, error) {
			err := n.editRPC(ctx, func(c *config.Config) (*config.Config, error) { return c.RemoveAppTopic(p.Topic) })
			return OK{err == nil}, err
		}),
		control.Typed("v1.app.topics.list", "Topics this device accepts app messages on.", func(context.Context, struct{}) ([]config.AppTopicConfig, error) {
			return slices.Clone(n.Config().App.Topics), nil
		}),
	}
}
