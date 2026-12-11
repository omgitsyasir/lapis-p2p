// Copyright (C) 2026 The lapis-p2p Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

// Package events defines lapis-p2p's typed event stream: a stable envelope,
// a registry of event types with their payload types, an in-process bus and
// an NDJSON encoder.
//
// Event type names and payload fields are a public contract. Add new types
// and new optional fields freely; never rename or remove them without bumping
// version.EventsSchema.
package events

import (
	"reflect"
	"slices"
	"time"

	"github.com/omgitsyasir/lapis-p2p/internal/jsonschema"
	"github.com/omgitsyasir/lapis-p2p/pkg/version"
)

// Type names an event, as "<area>.<what>".
type Type string

// Event is the envelope for every event, on the bus, over the control socket
// and on NDJSON output.
type Event struct {
	// Seq increases by one per published event. A gap means this subscriber
	// missed events (it was too slow); synthetic events have Seq 0.
	Seq  uint64    `json:"seq"`
	Time time.Time `json:"time"`
	Type Type      `json:"type"`
	Data any       `json:"data,omitempty"`
}

// Event types.
const (
	DaemonStarted  Type = "daemon.started"
	DaemonStopping Type = "daemon.stopping"
	ConfigChanged  Type = "config.changed"
	EventsDropped  Type = "events.dropped"
)

// DaemonStartedData is the payload of DaemonStarted.
type DaemonStartedData struct {
	DeviceID       string `json:"deviceId"`
	Profile        string `json:"profile"`
	Version        string `json:"version"`
	ControlAddress string `json:"controlAddress"`
	HTTPAddress    string `json:"httpAddress,omitempty"`
}

// DaemonStoppingData is the payload of DaemonStopping.
type DaemonStoppingData struct {
	Reason string `json:"reason" enum:"signal,rpc,error"`
}

// ConfigChangedData is the payload of ConfigChanged.
type ConfigChangedData struct {
	Source string `json:"source" enum:"rpc,init"`
}

// EventsDroppedData is the payload of EventsDropped, sent to a subscriber
// that fell behind, before the next event it does receive.
type EventsDroppedData struct {
	Count uint64 `json:"count"`
}

// Descriptor documents one event type.
type Descriptor struct {
	Type        Type
	Description string
	Data        any // zero value of the payload type
}

var descriptors = []Descriptor{
	{DaemonStarted, "The daemon finished starting and is accepting control connections.", DaemonStartedData{}},
	{DaemonStopping, "The daemon is shutting down.", DaemonStoppingData{}},
	{ConfigChanged, "The running configuration was replaced and saved.", ConfigChangedData{}},
	{EventsDropped, "This subscriber was too slow and missed events.", EventsDroppedData{}},
}

// Descriptors lists every event type this build can emit.
func Descriptors() []Descriptor { return slices.Clone(descriptors) }

// SchemaID is the $id of the events JSON Schema.
const SchemaID = "https://github.com/omgitsyasir/lapis-p2p/schema/events.v1.json"

// JSONSchema returns a JSON Schema describing every event as a tagged union
// on "type".
func JSONSchema() map[string]any {
	var variants []any
	for _, d := range descriptors {
		env := jsonschema.Of(reflect.TypeFor[Event]())
		props := env["properties"].(jsonschema.Schema)
		props["type"] = jsonschema.Schema{"const": string(d.Type)}
		props["data"] = jsonschema.Of(reflect.TypeOf(d.Data))
		env["description"] = d.Description
		variants = append(variants, env)
	}
	return map[string]any{
		"$schema":       jsonschema.Draft,
		"$id":           SchemaID,
		"title":         "lapis-p2p events",
		"x-version":     version.EventsSchema,
		"oneOf":         variants,
		"discriminator": map[string]any{"propertyName": "type"},
	}
}
