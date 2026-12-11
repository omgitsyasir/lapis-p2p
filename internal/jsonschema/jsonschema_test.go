// Copyright (C) 2026 The lapis-p2p Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package jsonschema

import (
	"encoding/json"
	"net/netip"
	"reflect"
	"slices"
	"testing"
)

type inner struct {
	N int `json:"n"`
}

type sample struct {
	Name   string            `json:"name" desc:"a name"`
	Mode   string            `json:"mode,omitempty" enum:"a,b"`
	Tags   []string          `json:"tags"`
	Inner  *inner            `json:"inner,omitempty"`
	Extra  map[string]bool   `json:"extra,omitempty"`
	Addr   netip.Addr        `json:"addr"`
	Raw    json.RawMessage   `json:"raw,omitempty"`
	Blob   []byte            `json:"blob,omitempty"`
	hidden int               //nolint:unused
	Skip   string            `json:"-"`
	Ext    map[string]any    `json:"ext,omitempty"`
	Nested map[string]*inner `json:"nested,omitempty"`
}

func TestStruct(t *testing.T) {
	s := Of(reflect.TypeFor[sample]())
	props := s["properties"].(Schema)
	if _, ok := props["Skip"]; ok {
		t.Error("json:\"-\" field was included")
	}
	if _, ok := props["hidden"]; ok {
		t.Error("unexported field was included")
	}
	if props["name"].(Schema)["description"] != "a name" {
		t.Error("desc tag missing")
	}
	if !slices.Equal(props["mode"].(Schema)["enum"].([]string), []string{"a", "b"}) {
		t.Error("enum tag missing")
	}
	if props["addr"].(Schema)["type"] != "string" {
		t.Error("TextMarshaler should map to string")
	}
	if props["inner"].(Schema)["type"] != "object" {
		t.Error("pointer to struct should map to object")
	}
	req := s["required"].([]string)
	if !slices.Equal(req, []string{"name", "tags", "addr"}) {
		t.Errorf("required = %v", req)
	}
	if _, err := json.Marshal(Document("x", "y", sample{})); err != nil {
		t.Fatal(err)
	}
}
