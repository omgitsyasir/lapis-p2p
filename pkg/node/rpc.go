// Copyright (C) 2026 The lapis-p2p Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package node

import (
	"context"
	"encoding/json"
	"errors"
	"net/netip"
	"time"

	"github.com/omgitsyasir/lapis-p2p/pkg/capabilities"
	"github.com/omgitsyasir/lapis-p2p/pkg/config"
	"github.com/omgitsyasir/lapis-p2p/pkg/control"
	"github.com/omgitsyasir/lapis-p2p/pkg/mesh"
	"github.com/omgitsyasir/lapis-p2p/pkg/version"
)

// Status is the result of v1.status.
type Status struct {
	DeviceID       string      `json:"deviceId"`
	DeviceName     string      `json:"deviceName"`
	Profile        string      `json:"profile"`
	Version        string      `json:"version"`
	Tier           string      `json:"tier"`
	StartedAt      time.Time   `json:"startedAt"`
	UptimeSeconds  int64       `json:"uptimeSeconds"`
	ControlAddress string      `json:"controlAddress"`
	HTTPAddress    string      `json:"httpAddress,omitempty"`
	Mesh           MeshAddress `json:"mesh"`
}

// MeshAddress shows the addresses this device will use on the mesh.
type MeshAddress struct {
	Enabled       bool   `json:"enabled"`
	IPv6          string `json:"ipv6"`
	IPv4Candidate string `json:"ipv4Candidate" desc:"First-choice IPv4 address; the final one is negotiated with peers."`
}

// ConfigPathParams addresses part of the config by dotted path or JSON Pointer.
type ConfigPathParams struct {
	Path string `json:"path,omitempty" desc:"Dotted path (mesh.enabled) or JSON Pointer (/extensions/com.example); empty means the whole config."`
}

// ConfigSetParams sets a value in the config.
type ConfigSetParams struct {
	Path  string          `json:"path"`
	Value json.RawMessage `json:"value"`
}

// ConfigReplaceParams replaces the whole config.
type ConfigReplaceParams struct {
	Config *config.Config `json:"config"`
}

// OK is a generic acknowledgement.
type OK struct {
	OK bool `json:"ok"`
}

func newMux(n *Node) *control.Mux {
	m := control.NewMux()
	m.Register(
		control.Typed("v1.status", "Daemon and device status.", func(context.Context, struct{}) (Status, error) {
			return n.status(), nil
		}),
		control.Typed("v1.capabilities", "Build tags, tier, protocol versions and features of this binary.", func(context.Context, struct{}) (capabilities.Report, error) {
			return capabilities.Get(), nil
		}),
		control.Typed("v1.config.get", "Read the running config or a value inside it.", func(_ context.Context, p ConfigPathParams) (any, error) {
			v, err := n.Config().Get(p.Path)
			if errors.Is(err, config.ErrPathNotFound) {
				return nil, control.Errorf(control.CodeInvalidParams, "%v", err)
			}
			return v, err
		}),
		control.Typed("v1.config.set", "Set one value; the result is validated and saved atomically.", func(_ context.Context, p ConfigSetParams) (OK, error) {
			if p.Path == "" || len(p.Value) == 0 {
				return OK{}, control.Errorf(control.CodeInvalidParams, "path and value are required")
			}
			c, err := n.Config().Set(p.Path, p.Value)
			if err != nil {
				return OK{}, invalid(err)
			}
			return OK{true}, n.SetConfig(c, "rpc")
		}),
		control.Typed("v1.config.unset", "Remove a map key or array element.", func(_ context.Context, p ConfigPathParams) (OK, error) {
			if p.Path == "" {
				return OK{}, control.Errorf(control.CodeInvalidParams, "path is required")
			}
			c, err := n.Config().Unset(p.Path)
			if err != nil {
				return OK{}, invalid(err)
			}
			return OK{true}, n.SetConfig(c, "rpc")
		}),
		control.Typed("v1.config.replace", "Replace the whole config; it is validated and saved atomically.", func(_ context.Context, p ConfigReplaceParams) (OK, error) {
			if p.Config == nil {
				return OK{}, control.Errorf(control.CodeInvalidParams, "config is required")
			}
			if err := n.SetConfig(p.Config, "rpc"); err != nil {
				return OK{}, invalid(err)
			}
			return OK{true}, nil
		}),
		control.Typed("v1.daemon.shutdown", "Stop the daemon gracefully.", func(context.Context, struct{}) (OK, error) {
			n.Shutdown("rpc")
			return OK{true}, nil
		}),
	)
	return m
}

func invalid(err error) error {
	return &control.Error{Code: control.CodeInvalidParams, Message: err.Error()}
}

func (n *Node) status() Status {
	cfg := n.Config()
	n.mu.RLock()
	started := n.started
	n.mu.RUnlock()
	st := Status{
		DeviceID:       n.DeviceID().String(),
		DeviceName:     cfg.Device.Name,
		Profile:        n.paths.Profile,
		Version:        version.Version,
		Tier:           capabilities.Get().Tier,
		StartedAt:      started.UTC(),
		ControlAddress: n.paths.ControlAddress,
		HTTPAddress:    n.httpAddress(),
		Mesh:           MeshAddress{Enabled: cfg.Mesh.Enabled},
	}
	if !started.IsZero() {
		st.UptimeSeconds = int64(time.Since(started).Seconds())
	}
	if p, err := netip.ParsePrefix(cfg.Mesh.IPv6Prefix); err == nil {
		if a, err := mesh.DeviceIPv6(p, n.DeviceID()); err == nil {
			st.Mesh.IPv6 = a.String()
		}
	}
	if p, err := netip.ParsePrefix(cfg.Mesh.IPv4CIDR); err == nil {
		if a, err := mesh.IPv4Candidate(p, n.DeviceID(), 0); err == nil {
			st.Mesh.IPv4Candidate = a.String()
		}
	}
	return st
}

// RPCSchema returns the JSON Schema of every control method a daemon serves,
// without needing a running node.
func RPCSchema() map[string]any {
	m := newMux(&Node{})
	control.NewServer(m, nil, nil) // registers the built-in methods
	return m.JSONSchema()
}
