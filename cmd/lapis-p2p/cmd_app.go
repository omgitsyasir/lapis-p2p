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

	"github.com/omgitsyasir/lapis-p2p/pkg/config"
	"github.com/omgitsyasir/lapis-p2p/pkg/identity"
	"github.com/omgitsyasir/lapis-p2p/pkg/node"
)

// AppMsgCmd sends app messages to peers and manages the topics this device
// accepts them on.
type AppMsgCmd struct {
	Send   AppSendCmd   `cmd:"" help:"Send a JSON message to a connected peer on a topic and wait for its acknowledgement."`
	Topics AppTopicsCmd `cmd:"" help:"List, set and remove the topics this device accepts app messages on."`
}

// AppSendCmd sends one app message.
type AppSendCmd struct {
	Peer    string        `arg:"" help:"Peer name, short ID or DeviceID."`
	Topic   string        `arg:"" help:"Topic (a-z, 0-9, '.', '-'); the peer must allow it for this device."`
	Data    string        `arg:"" help:"Any JSON value, e.g. '{\"seq\":1}' (max 64 KiB compact)."`
	Timeout time.Duration `default:"30s" help:"How long to wait for a connection to the peer; 0 does not wait."`
}

func (c *AppSendCmd) Run(app *App) error {
	if !json.Valid([]byte(c.Data)) {
		return &exitErr{code: ExitInvalidConfig, kind: "invalid", err: errors.New("data is not valid JSON")}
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
	if err := cl.Call(ctx, "v1.app.send", p, &res); err != nil {
		return err
	}
	return app.output(res, func(w io.Writer) { fmt.Fprintf(w, "Delivered %s.\n", res.ID) })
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
	params := node.AppTopicSetParams{Topic: t.Topic, Allow: t.Allow, AllowAllTrusted: t.AllowAllTrusted, Roles: t.Roles}
	var out config.AppTopicConfig
	err := peersEdit(app, "v1.app.topics.set", params, &out, func(cfg *config.Config) (*config.Config, error) {
		out = t
		next := cfg.SetAppTopic(t)
		return next, next.Validate()
	})
	if err != nil {
		return err
	}
	return app.output(out, func(w io.Writer) { fmt.Fprintf(w, "Accepting app messages on %s.\n", out.Topic) })
}

type AppTopicsRemoveCmd struct {
	Topic string `arg:"" help:"Topic."`
}

func (c *AppTopicsRemoveCmd) Run(app *App) error {
	err := peersEdit(app, "v1.app.topics.remove", node.AppTopicParams{Topic: c.Topic}, nil, func(cfg *config.Config) (*config.Config, error) {
		return cfg.RemoveAppTopic(c.Topic)
	})
	if err != nil {
		return err
	}
	return app.output(map[string]bool{"ok": true}, func(w io.Writer) { fmt.Fprintf(w, "No longer accepting app messages on %s.\n", c.Topic) })
}
