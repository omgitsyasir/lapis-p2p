// Copyright (C) 2026 The lapis-p2p Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

// Package jsonschema generates JSON Schema (draft 2020-12) documents from Go
// types by reflection, so published schemas cannot drift from the structs that
// encoding/json actually uses.
//
// Supported struct tags, besides `json`:
//
//	desc:"..."     description
//	enum:"a,b,c"   allowed string values
package jsonschema

import (
	"encoding"
	"encoding/json"
	"reflect"
	"strings"
	"time"
)

// Draft is the JSON Schema dialect URI emitted by Document.
const Draft = "https://json-schema.org/draft/2020-12/schema"

// Schema is a JSON Schema object.
type Schema = map[string]any

var (
	textMarshaler = reflect.TypeFor[encoding.TextMarshaler]()
	rawMessage    = reflect.TypeFor[json.RawMessage]()
	timeType      = reflect.TypeFor[time.Time]()
	durationType  = reflect.TypeFor[time.Duration]()
)

// Document returns a top-level schema for v's type with $schema, $id and title.
func Document(id, title string, v any) Schema {
	s := Of(reflect.TypeOf(v))
	s["$schema"] = Draft
	if id != "" {
		s["$id"] = id
	}
	if title != "" {
		s["title"] = title
	}
	return s
}

// Of returns the schema for t. A nil type maps to the empty (any) schema.
func Of(t reflect.Type) Schema {
	if t == nil {
		return Schema{}
	}
	return of(t, 0)
}

func of(t reflect.Type, depth int) Schema {
	if depth > 32 {
		return Schema{} // recursive type: give up gracefully
	}
	for t.Kind() == reflect.Pointer {
		t = t.Elem()
	}
	switch {
	case t == rawMessage:
		return Schema{}
	case t == timeType:
		return Schema{"type": "string", "format": "date-time"}
	case t == durationType:
		return Schema{"type": "integer", "description": "nanoseconds"}
	case t.Implements(textMarshaler) || reflect.PointerTo(t).Implements(textMarshaler):
		return Schema{"type": "string"}
	}

	switch t.Kind() {
	case reflect.Bool:
		return Schema{"type": "boolean"}
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		return Schema{"type": "integer"}
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
		return Schema{"type": "integer", "minimum": 0}
	case reflect.Float32, reflect.Float64:
		return Schema{"type": "number"}
	case reflect.String:
		return Schema{"type": "string"}
	case reflect.Slice, reflect.Array:
		if t.Elem().Kind() == reflect.Uint8 {
			return Schema{"type": "string", "contentEncoding": "base64"}
		}
		return Schema{"type": "array", "items": of(t.Elem(), depth+1)}
	case reflect.Map:
		return Schema{"type": "object", "additionalProperties": of(t.Elem(), depth+1)}
	case reflect.Struct:
		return structSchema(t, depth)
	default: // interfaces, funcs, channels
		return Schema{}
	}
}

func structSchema(t reflect.Type, depth int) Schema {
	props := Schema{}
	var required []string
	addFields(t, depth, props, &required)
	s := Schema{
		"type":                 "object",
		"properties":           props,
		"additionalProperties": false,
	}
	if len(required) > 0 {
		s["required"] = required
	}
	return s
}

func addFields(t reflect.Type, depth int, props Schema, required *[]string) {
	for f := range t.Fields() {
		if !f.IsExported() {
			continue
		}
		tag := f.Tag.Get("json")
		if tag == "-" {
			continue
		}
		name, opts, _ := strings.Cut(tag, ",")
		if f.Anonymous && name == "" {
			ft := f.Type
			if ft.Kind() == reflect.Pointer {
				ft = ft.Elem()
			}
			if ft.Kind() == reflect.Struct {
				addFields(ft, depth, props, required)
				continue
			}
		}
		if name == "" {
			name = f.Name
		}
		fs := of(f.Type, depth+1)
		if d := f.Tag.Get("desc"); d != "" {
			fs["description"] = d
		}
		if e := f.Tag.Get("enum"); e != "" {
			fs["enum"] = strings.Split(e, ",")
		}
		props[name] = fs
		if !strings.Contains(opts, "omitempty") && !strings.Contains(opts, "omitzero") {
			*required = append(*required, name)
		}
	}
}
