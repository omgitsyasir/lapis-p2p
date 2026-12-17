// Copyright (C) 2026 The lapis-p2p Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package config

import (
	"errors"
	"slices"
	"testing"

	"github.com/omgitsyasir/lapis-p2p/pkg/identity"
)

func TestTypedShareAndServiceEdits(t *testing.T) {
	dir := t.TempDir()
	p1, p2 := identity.NewDeviceID([]byte("1")), identity.NewDeviceID([]byte("2"))
	names := func(c *Config) []string {
		out := []string{}
		for _, s := range c.Shares {
			out = append(out, s.Name)
		}
		return out
	}
	empty := Default()

	a, err := empty.AddShare(ShareConfig{Name: "a", Path: dir}, false)
	if err != nil || len(empty.Shares) != 0 || a.Shares[0].Allow == nil {
		t.Fatalf("add: %v, input %v, result %+v", err, names(empty), a.Shares)
	}
	two, _ := a.AddShare(ShareConfig{Name: "b", Path: dir}, false)
	if _, err := two.AddShare(ShareConfig{Name: "a", Path: dir}, false); !errors.Is(err, ErrShareExists) {
		t.Fatalf("add existing: %v", err)
	}
	replaced, err := two.AddShare(ShareConfig{Name: "a", Path: dir, AllowAllTrusted: true}, true)
	if err != nil || !slices.Equal(names(replaced), []string{"a", "b"}) || !replaced.Shares[0].AllowAllTrusted || two.Shares[0].AllowAllTrusted {
		t.Fatalf("replace: %v %+v", err, replaced.Shares)
	}
	added, err := two.AddShare(ShareConfig{Name: "c", Path: dir}, true)
	if err != nil || !slices.Equal(names(added), []string{"a", "b", "c"}) {
		t.Fatalf("replace of a missing share: %v %v", err, names(added))
	}

	if _, err := added.RemoveShare("nope"); !errors.Is(err, ErrShareNotFound) {
		t.Fatalf("remove unknown: %v", err)
	}
	removed, err := added.RemoveShare("b")
	if err != nil || !slices.Equal(names(removed), []string{"a", "c"}) || len(added.Shares) != 3 {
		t.Fatalf("remove: %v %v", err, names(removed))
	}

	type editor func(c *Config, name string, add, remove []identity.DeviceID) (*Config, []identity.DeviceID, error)
	withService := two.SetService(ServiceConfig{Name: "a", Protocols: []string{"tcp"}, Target: "127.0.0.1:1", Allow: []identity.DeviceID{}})
	for _, e := range []struct {
		name     string
		edit     editor
		list     func(*Config) []identity.DeviceID
		notFound error
	}{
		{"share", func(c *Config, name string, add, remove []identity.DeviceID) (*Config, []identity.DeviceID, error) {
			next, s, err := c.EditShareAllow(name, add, remove)
			return next, s.Allow, err
		}, func(c *Config) []identity.DeviceID { return c.Shares[0].Allow }, ErrShareNotFound},
		{"service", func(c *Config, name string, add, remove []identity.DeviceID) (*Config, []identity.DeviceID, error) {
			next, s, err := c.EditServiceAllow(name, add, remove)
			return next, s.Allow, err
		}, func(c *Config) []identity.DeviceID { return c.Services[0].Allow }, ErrServiceNotFound},
	} {
		c, got, err := e.edit(withService, "a", []identity.DeviceID{p1, p2, p1}, nil)
		if err != nil || !slices.Equal(got, []identity.DeviceID{p1, p2}) || !slices.Equal(e.list(c), got) || len(e.list(withService)) != 0 {
			t.Fatalf("%s add: %v %v", e.name, err, got)
		}
		again, got, err := e.edit(c, "a", []identity.DeviceID{p1}, nil)
		if err != nil || !slices.Equal(got, []identity.DeviceID{p1, p2}) {
			t.Fatalf("%s add twice: %v %v", e.name, err, got)
		}
		less, got, err := e.edit(again, "a", nil, []identity.DeviceID{p1})
		if err != nil || !slices.Equal(got, []identity.DeviceID{p2}) || len(e.list(again)) != 2 {
			t.Fatalf("%s remove: %v %v", e.name, err, got)
		}
		if _, got, err = e.edit(less, "a", nil, []identity.DeviceID{p1}); err != nil || !slices.Equal(got, []identity.DeviceID{p2}) {
			t.Fatalf("%s remove absent: %v %v", e.name, err, got)
		}
		if _, _, err := e.edit(less, "nope", []identity.DeviceID{p1}, nil); !errors.Is(err, e.notFound) {
			t.Fatalf("%s unknown: %v", e.name, err)
		}
	}
}
