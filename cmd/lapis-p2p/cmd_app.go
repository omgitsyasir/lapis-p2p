// Copyright (C) 2026 The lapis-p2p Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strings"
	"text/tabwriter"
	"time"

	"github.com/omgitsyasir/lapis-p2p/pkg/appmsg"
	"github.com/omgitsyasir/lapis-p2p/pkg/config"
	"github.com/omgitsyasir/lapis-p2p/pkg/identity"
	"github.com/omgitsyasir/lapis-p2p/pkg/node"
)

// AppMsgCmd sends app messages to peers and manages the topics this device
// accepts them on.
type AppMsgCmd struct {
	Send    AppSendCmd    `cmd:"" help:"Send a JSON message to a peer on a topic and wait for its acknowledgement, or queue it (--queue)."`
	Pending AppPendingCmd `cmd:"" help:"List queued messages."`
	Cancel  AppCancelCmd  `cmd:"" help:"Remove a queued message."`
	Topics  AppTopicsCmd  `cmd:"" help:"List, set and remove the topics this device accepts app messages on."`
}

// AppSendCmd sends one app message.
type AppSendCmd struct {
	Peer    string        `arg:"" help:"Peer name, short ID or DeviceID."`
	Topic   string        `arg:"" help:"Topic (a-z, 0-9, '.', '-'); the peer must allow it for this device."`
	Data    string        `arg:"" help:"Any JSON value, e.g. '{\"seq\":1}' (max 64 KiB compact)."`
	Timeout time.Duration `default:"30s" help:"How long to wait for a connection to the peer; 0 does not wait."`
	Queue   bool          `help:"Store the message and send it later when it cannot be delivered now."`
	TTL     time.Duration `name:"ttl" default:"24h" help:"How long a queued message is kept (1s to 168h)."`
}

func (c *AppSendCmd) Run(app *App) error {
	if !json.Valid([]byte(c.Data)) {
		return &exitErr{code: ExitInvalidConfig, kind: "invalid", err: errors.New("data is not valid JSON")}
	}
	if c.TTL < time.Second || c.TTL > appmsg.MaxTTL {
		return &exitErr{code: ExitInvalidConfig, kind: "invalid", err: errors.New("--ttl must be between 1s and 168h")}
	}
	ctx := context.Background()
	cl, err := app.dial(ctx)
	if err != nil {
		return err
	}
	defer cl.Close()
	secs := int(c.Timeout / time.Second)
	if secs < 0 {
		return &exitErr{code: ExitUsage, kind: "usage", err: errors.New("--timeout must not be negative")}
	}
	var res node.AppSendResult
	p := node.AppSendParams{Peer: c.Peer, Topic: c.Topic, Data: json.RawMessage(c.Data), ConnectTimeoutSeconds: &secs}
	if c.Queue {
		p.Queue, p.TTLSeconds = true, int((c.TTL+time.Second-1)/time.Second)
	}
	if err := cl.Call(ctx, "v1.app.send", p, &res); err != nil {
		return err
	}
	return app.output(res, func(w io.Writer) {
		if res.State == appmsg.StateQueued {
			fmt.Fprintf(w, "Queued %s.\n", res.ID)
			return
		}
		fmt.Fprintf(w, "Delivered %s.\n", res.ID)
	})
}

// AppPendingCmd lists queued app messages.
type AppPendingCmd struct {
	Peer string `arg:"" optional:"" help:"Only this peer (name, short ID or DeviceID)."`
}

func (c *AppPendingCmd) Run(app *App) error {
	ctx := context.Background()
	cl, err := app.dial(ctx)
	if err != nil {
		return err
	}
	defer cl.Close()
	list := []node.AppPendingMessage{}
	if err := cl.Call(ctx, "v1.app.pending", node.AppPendingParams{Peer: c.Peer}, &list); err != nil {
		return err
	}
	return app.output(list, func(w io.Writer) {
		if len(list) == 0 {
			fmt.Fprintln(w, "No queued messages.")
			return
		}
		tw := tabwriter.NewWriter(w, 0, 4, 2, ' ', 0)
		fmt.Fprintln(tw, "ID\tPEER\tTOPIC\tBYTES\tEXPIRES")
		for _, m := range list {
			fmt.Fprintf(tw, "%s\t%s\t%s\t%d\t%s\n", m.ID, m.Peer.Short(), m.Topic, m.Bytes, m.ExpiresAt.Local().Format(time.RFC3339))
		}
		tw.Flush()
	})
}

// AppCancelCmd removes one queued app message.
type AppCancelCmd struct {
	ID string `arg:"" name:"id" help:"ID of a queued message."`
}

func (c *AppCancelCmd) Run(app *App) error {
	ctx := context.Background()
	cl, err := app.dial(ctx)
	if err != nil {
		return err
	}
	defer cl.Close()
	if err := cl.Call(ctx, "v1.app.cancel", node.AppCancelParams{ID: c.ID}, nil); err != nil {
		return err
	}
	return app.output(map[string]bool{"ok": true}, func(w io.Writer) { fmt.Fprintf(w, "Cancelled %s.\n", c.ID) })
}

// AppTopicsCmd manages accepted topics. With a running daemon, changes go
// through it and apply live; otherwise the config file is edited under the
// profile lock.
type AppTopicsCmd struct {
	List   AppTopicsListCmd   `cmd:"" default:"withargs" help:"List accepted topics."`
	Set    AppTopicsSetCmd    `cmd:"" help:"Accept a topic from the listed peers and roles (replaces the topic's entry)."`
	Remove AppTopicsRemoveCmd `cmd:"" help:"Stop accepting a topic."`
}

type AppTopicsListCmd struct{}

func (c *AppTopicsListCmd) Run(app *App) error {
	ctx := context.Background()
	var list []config.AppTopicConfig
	if cl, err := app.dial(ctx); err == nil {
		defer cl.Close()
		if err := cl.Call(ctx, "v1.app.topics.list", nil, &list); err != nil {
			return err
		}
	} else {
		cfg, err := loadProfileConfig(app)
		if err != nil {
			return err
		}
		list = cfg.App.Topics
	}
	if list == nil {
		list = []config.AppTopicConfig{}
	}
	return app.output(list, func(w io.Writer) {
		if len(list) == 0 {
			fmt.Fprintln(w, "No accepted topics. Add one with: lapis-p2p app topics set <topic> --all-trusted")
			return
		}
		tw := tabwriter.NewWriter(w, 0, 4, 2, ' ', 0)
		fmt.Fprintln(tw, "TOPIC\tALLOWED")
		for _, t := range list {
			var who []string
			if t.AllowAllTrusted {
				who = append(who, "all trusted")
			}
			if len(t.Roles) > 0 {
				who = append(who, "roles "+strings.Join(t.Roles, "+"))
			}
			if len(t.Allow) > 0 {
				who = append(who, fmt.Sprintf("%d peer(s)", len(t.Allow)))
			}
			fmt.Fprintf(tw, "%s\t%s\n", t.Topic, dash(strings.Join(who, ", ")))
		}
		tw.Flush()
	})
}

type AppTopicsSetCmd struct {
	Topic      string   `arg:"" help:"Topic (a-z, 0-9, '.', '-')."`
	Allow      []string `help:"DeviceID allowed to send on the topic; repeatable."`
	AllTrusted bool     `help:"Allow every trusted peer."`
	Role       []string `sep:"," enum:"restricted,full,admin" help:"Allow trusted peers whose current role is listed (admin is a role of its own); repeatable."`
	CASFlags
}

func (c *AppTopicsSetCmd) Run(app *App) error {
	allow := []identity.DeviceID{}
	for _, a := range c.Allow {
		id, err := parseDeviceIDArg(a)
		if err != nil {
			return err
		}
		allow = append(allow, id)
	}
	if len(allow) == 0 && !c.AllTrusted && len(c.Role) == 0 {
		return &exitErr{code: ExitUsage, kind: "usage", err: errors.New("give --allow <device-id>, --role <role> or --all-trusted")}
	}
	t := config.AppTopicConfig{Topic: c.Topic, Allow: allow, AllowAllTrusted: c.AllTrusted, Roles: c.Role}
	params := node.AppTopicSetParams{Topic: t.Topic, Allow: t.Allow, AllowAllTrusted: t.AllowAllTrusted, Roles: t.Roles, ConfigCAS: c.cas()}
	var out node.AppTopicEditResult
	version, err := editProfile(app, "v1.app.topics.set", params, &out, c.IfVersion, rejected, func(cfg *config.Config) (*config.Config, error) {
		out.AppTopicConfig = t
		next := cfg.SetAppTopic(t)
		return next, next.Validate()
	})
	if err != nil {
		return err
	}
	if version != "" {
		out.ConfigVersion = version
	}
	return app.output(out, func(w io.Writer) { fmt.Fprintf(w, "Accepting app messages on %s.\n", out.Topic) })
}

type AppTopicsRemoveCmd struct {
	Topic string `arg:"" help:"Topic."`
	CASFlags
}

func (c *AppTopicsRemoveCmd) Run(app *App) error {
	res := node.EditOK{OK: true}
	params := node.AppTopicRemoveParams{Topic: c.Topic, ConfigCAS: c.cas()}
	version, err := editProfile(app, "v1.app.topics.remove", params, &res, c.IfVersion, rejected, func(cfg *config.Config) (*config.Config, error) {
		return cfg.RemoveAppTopic(c.Topic)
	})
	if err != nil {
		return err
	}
	if version != "" {
		res.ConfigVersion = version
	}
	return app.output(res, func(w io.Writer) { fmt.Fprintf(w, "No longer accepting app messages on %s.\n", c.Topic) })
}
