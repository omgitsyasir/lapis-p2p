// Copyright (C) 2026 The lapis-p2p Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"strings"
	"text/tabwriter"
	"time"

	"github.com/omgitsyasir/lapis-p2p/pkg/config"
	"github.com/omgitsyasir/lapis-p2p/pkg/identity"
	"github.com/omgitsyasir/lapis-p2p/pkg/node"
	"github.com/omgitsyasir/lapis-p2p/pkg/services"
)

// ExposeCmd exposes a local endpoint to peers (persisted in config).
type ExposeCmd struct {
	Name            string   `required:"" help:"Service name (a-z, 0-9, '-'); also reachable as <name>.<this device>.lapis through peers' proxies."`
	Target          string   `required:"" help:"Local endpoint host:port or host:first-last (e.g. 127.0.0.1:2283, 127.0.0.1:47984-48010)."`
	Proto           []string `default:"tcp" sep:"," help:"tcp, udp or tcp,udp."`
	Allow           []string `help:"DeviceID allowed to use the service; repeatable."`
	AllowAllTrusted bool     `help:"Allow every trusted peer."`
	Mode            string   `enum:"stream,datagram," default:"" placeholder:"stream|datagram" help:"UDP delivery announced to peers: stream (reliable, ordered) or datagram (unreliable QUIC datagrams, no head-of-line blocking). Default stream."`
}

func (c *ExposeCmd) Run(app *App) error {
	allow := []identity.DeviceID{}
	for _, a := range c.Allow {
		id, err := parseDeviceIDArg(a)
		if err != nil {
			return err
		}
		allow = append(allow, id)
	}
	if len(allow) == 0 && !c.AllowAllTrusted {
		return &exitErr{code: ExitUsage, kind: "usage", err: errors.New("give --allow <device-id> or --allow-all-trusted")}
	}
	s := config.ServiceConfig{Name: c.Name, Target: c.Target, Protocols: c.Proto, Allow: allow, AllowAllTrusted: c.AllowAllTrusted, Mode: c.Mode}
	params := node.ExposeParams{Name: s.Name, Target: s.Target, Protocols: s.Protocols, Allow: s.Allow, AllowAllTrusted: s.AllowAllTrusted, Mode: s.Mode}
	var out config.ServiceConfig
	err := peersEdit(app, "v1.services.expose", params, &out, func(cfg *config.Config) (*config.Config, error) {
		out = s
		next := cfg.SetService(s)
		return next, next.Validate()
	})
	if err != nil {
		return err
	}
	return app.output(out, func(w io.Writer) {
		who := "every trusted peer"
		if !out.AllowAllTrusted {
			who = fmt.Sprintf("%d peer(s)", len(out.Allow))
		}
		fmt.Fprintf(w, "Exposed %s (%s → %s) to %s.\n", out.Name, strings.Join(out.Protocols, "+"), out.Target, who)
	})
}

// UnexposeCmd stops exposing a service.
type UnexposeCmd struct {
	Name string `arg:"" help:"Service name."`
}

func (c *UnexposeCmd) Run(app *App) error {
	err := peersEdit(app, "v1.services.unexpose", node.ServiceNameParams{Name: c.Name}, nil, func(cfg *config.Config) (*config.Config, error) {
		return cfg.RemoveService(c.Name)
	})
	if err != nil {
		return err
	}
	return app.output(map[string]bool{"ok": true}, func(w io.Writer) { fmt.Fprintf(w, "Stopped exposing %s.\n", c.Name) })
}

// ServicesCmd lists services and forwards and edits allow lists.
type ServicesCmd struct {
	List  ServicesListCmd  `cmd:"" default:"withargs" help:"List exposed services, peers' services and local forwards."`
	Allow ServicesAllowCmd `cmd:"" help:"Add peers to and remove peers from an exposed service's allow list."`
}

// ServicesAllowCmd edits the allow list of an exposed service.
type ServicesAllowCmd struct {
	AllowEditFlags
}

// Run executes the command.
func (c *ServicesAllowCmd) Run(app *App) error {
	params, err := c.params()
	if err != nil {
		return err
	}
	var out node.ServiceEditResult
	version, err := editProfile(app, "v1.services.allow", params, &out, c.IfVersion, rejected, func(cfg *config.Config) (next *config.Config, err error) {
		next, out.ServiceConfig, err = cfg.EditServiceAllow(params.Name, params.Add, params.Remove)
		return next, err
	})
	if err != nil {
		return err
	}
	if version != "" {
		out.ConfigVersion = version
	}
	return app.output(out, func(w io.Writer) {
		fmt.Fprintf(w, "Service %s now allows %s.\n", out.Name, allowedBy(out.Allow, out.AllowAllTrusted))
	})
}

// ServicesListCmd lists exposed services, peers' services and forwards.
type ServicesListCmd struct{}

// Run executes the command.
func (c *ServicesListCmd) Run(app *App) error {
	ctx := context.Background()
	var l node.ServicesList
	if cl, err := app.dial(ctx); err == nil {
		defer cl.Close()
		if err := cl.Call(ctx, "v1.services.list", nil, &l); err != nil {
			return err
		}
	} else {
		cfg, err := loadProfileConfig(app)
		if err != nil {
			return err
		}
		l = node.ServicesList{Exposed: cfg.Services, Available: []node.RemoteServices{}, Forwards: []services.ForwardStatus{}}
	}
	return app.output(l, func(w io.Writer) {
		tw := tabwriter.NewWriter(w, 0, 4, 2, ' ', 0)
		fmt.Fprintln(tw, "EXPOSED\tPROTO\tTARGET\tALLOWED")
		for _, s := range l.Exposed {
			fmt.Fprintf(tw, "%s\t%s\t%s\t%s\n", s.Name, strings.Join(s.Protocols, "+"), s.Target, allowedBy(s.Allow, s.AllowAllTrusted))
		}
		fmt.Fprintln(tw, "\nAVAILABLE\tPROTO\tPEER\tPORTS")
		for _, r := range l.Available {
			id, _ := identity.ParseDeviceID(r.DeviceID)
			for _, s := range r.Services {
				ports := fmt.Sprint(s.Port)
				if s.Count > 1 {
					ports += fmt.Sprintf("-%d", int(s.Port)+s.Count-1)
				}
				fmt.Fprintf(tw, "%s\t%s\t%s (%s)\t%s\n", s.Name, strings.Join(s.Protocols, "+"), dash(r.Name), id.Short(), ports)
			}
		}
		fmt.Fprintln(tw, "\nFORWARD\tPROTO\tTO\tACTIVE")
		for _, f := range l.Forwards {
			id, _ := identity.ParseDeviceID(f.Peer)
			state := fmt.Sprint(f.ActiveConnections)
			if f.Error != "" {
				state = "error: " + f.Error
			}
			if f.Persisted {
				state += " (persisted)"
			}
			fmt.Fprintf(tw, "%s\t%s\t%s on %s\t%s\n", f.Listen, strings.Join(f.Protocols, "+"), f.Service, id.Short(), state)
		}
		tw.Flush()
	})
}

// ConnectCmd forwards a local loopback port to a peer's service.
type ConnectCmd struct {
	Peer    string        `arg:"" help:"Peer name, short ID or DeviceID."`
	Service string        `arg:"" help:"Service name."`
	Listen  string        `help:"Local loopback host:port[-last] (default: the service's own ports on 127.0.0.1)."`
	Proto   []string      `sep:"," help:"tcp, udp or tcp,udp (default: what the peer offers)."`
	Persist bool          `help:"Save in config.json and restore at daemon start."`
	Timeout time.Duration `default:"30s" help:"How long a local connection waits for the peer to connect."`
	Mode    string        `enum:"stream,datagram," default:"" placeholder:"stream|datagram" help:"UDP delivery: stream or datagram (falls back to the stream over TCP and relays). Default: what the service announces."`
}

func (c *ConnectCmd) Run(app *App) error {
	ctx := context.Background()
	cl, err := app.dial(ctx)
	if err != nil {
		return err
	}
	defer cl.Close()
	var st services.ForwardStatus
	p := node.ConnectParams{Peer: c.Peer, Service: c.Service, Protocols: c.Proto, Listen: c.Listen, Persist: c.Persist, ConnectTimeoutSeconds: int(c.Timeout.Seconds()), Mode: c.Mode}
	if err := cl.Call(ctx, "v1.services.connect", p, &st); err != nil {
		return err
	}
	return app.output(st, func(w io.Writer) {
		fmt.Fprintf(w, "Forwarding %s (%s) → %s on %s.\n", st.Listen, strings.Join(st.Protocols, "+"), st.Service, c.Peer)
		if !st.Persisted {
			fmt.Fprintln(w, "This forward lasts until the daemon stops; use --persist to keep it.")
		}
	})
}

// DisconnectCmd closes a forward.
type DisconnectCmd struct {
	ID string `arg:"" help:"Forward ID (its listen address, as shown by 'services')."`
}

func (c *DisconnectCmd) Run(app *App) error {
	ctx := context.Background()
	cl, err := app.dial(ctx)
	if err != nil {
		return err
	}
	defer cl.Close()
	if err := cl.Call(ctx, "v1.services.disconnect", node.DisconnectParams{ID: c.ID}, nil); err != nil {
		return err
	}
	return app.output(map[string]bool{"ok": true}, func(w io.Writer) { fmt.Fprintf(w, "Closed forward %s.\n", c.ID) })
}
