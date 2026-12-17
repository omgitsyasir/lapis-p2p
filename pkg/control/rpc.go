// Copyright (C) 2026 The lapis-p2p Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

// Package control implements the local control plane: JSON-RPC 2.0 with one
// JSON object per line (NDJSON) over a Unix domain socket (Linux) or a named
// pipe (Windows), plus an optional loopback HTTP transport for the same
// methods.
package control

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"reflect"
	"slices"
	"strings"

	"github.com/omgitsyasir/lapis-p2p/internal/jsonschema"
)

// JSONRPCVersion is the only accepted "jsonrpc" value.
const JSONRPCVersion = "2.0"

// EventNotification is the method name of pushed event notifications.
const EventNotification = "v1.event"

// Standard JSON-RPC and lapis-p2p error codes.
const (
	CodeParseError     = -32700
	CodeInvalidRequest = -32600
	CodeMethodNotFound = -32601
	CodeInvalidParams  = -32602
	CodeInternalError  = -32603

	CodeNotCompiled = -32001 // feature missing from this build tier
	CodeConflict    = -32002 // state conflict (e.g. already subscribed)
	CodeUnavailable = -32003 // not available on this transport
	CodeAuthFailed  = -32004 // authentication or pairing failed
	CodeForbidden   = -32005 // the caller may not do this (e.g. a remote admin changing admin roles)
)

// Request is a JSON-RPC request or notification (no ID).
type Request struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id,omitempty"`
	Method  string          `json:"method"`
	Params  json.RawMessage `json:"params,omitempty"`
}

// Response is a JSON-RPC response.
type Response struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id"`
	Result  json.RawMessage `json:"result,omitempty"`
	Error   *Error          `json:"error,omitempty"`
}

// Notification is a server-to-client message without an ID.
type Notification struct {
	JSONRPC string `json:"jsonrpc"`
	Method  string `json:"method"`
	Params  any    `json:"params"`
}

// Error is a JSON-RPC error object. It implements error.
type Error struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
	Data    any    `json:"data,omitempty"`

	cause error // in-process only, never serialized
}

func (e *Error) Error() string { return fmt.Sprintf("rpc error %d: %s", e.Code, e.Message) }

// Errorf returns an *Error with a formatted message.
func Errorf(code int, format string, args ...any) *Error {
	return &Error{Code: code, Message: fmt.Sprintf(format, args...)}
}

// Handler serves one method. Params is the raw "params" value (may be nil).
type Handler func(ctx context.Context, params json.RawMessage) (any, error)

// Method describes and implements one RPC method.
type Method struct {
	Name        string
	Description string
	Params      reflect.Type // nil means no params
	Result      reflect.Type
	Handler     Handler
}

// Typed builds a Method from a function with typed params and result. Params
// are decoded strictly (unknown fields rejected); absent params decode as the
// zero value of P.
func Typed[P, R any](name, description string, fn func(ctx context.Context, p P) (R, error)) Method {
	pt := reflect.TypeFor[P]()
	if pt == reflect.TypeFor[struct{}]() {
		pt = nil
	}
	return Method{
		Name:        name,
		Description: description,
		Params:      pt,
		Result:      reflect.TypeFor[R](),
		Handler: func(ctx context.Context, raw json.RawMessage) (any, error) {
			var p P
			if len(raw) > 0 && !bytes.Equal(raw, []byte("null")) {
				dec := json.NewDecoder(bytes.NewReader(raw))
				dec.DisallowUnknownFields()
				if err := dec.Decode(&p); err != nil {
					return nil, ReasonError(ReasonInvalid, "invalid params: %v", err)
				}
			}
			return fn(ctx, p)
		},
	}
}

// Mux is a registry of methods.
type Mux struct {
	methods map[string]Method
}

// NewMux returns an empty registry.
func NewMux() *Mux { return &Mux{methods: map[string]Method{}} }

// Register adds a method. It panics on duplicates or names outside the
// versioned "vN." namespace, since both are programming errors.
func (m *Mux) Register(methods ...Method) {
	for _, meth := range methods {
		if !strings.HasPrefix(meth.Name, "v") || !strings.Contains(meth.Name, ".") {
			panic("control: method name must be versioned like v1.area.verb: " + meth.Name)
		}
		if _, dup := m.methods[meth.Name]; dup {
			panic("control: duplicate method " + meth.Name)
		}
		m.methods[meth.Name] = meth
	}
}

// Lookup returns the method by name.
func (m *Mux) Lookup(name string) (Method, bool) {
	meth, ok := m.methods[name]
	return meth, ok
}

// Methods returns all methods sorted by name.
func (m *Mux) Methods() []Method {
	out := make([]Method, 0, len(m.methods))
	for _, meth := range m.methods {
		out = append(out, meth)
	}
	slices.SortFunc(out, func(a, b Method) int { return strings.Compare(a.Name, b.Name) })
	return out
}

// SchemaID is the $id of the RPC JSON Schema.
const SchemaID = "https://github.com/omgitsyasir/lapis-p2p/schema/rpc.v1.json"

// JSONSchema describes every registered method's params and result.
func (m *Mux) JSONSchema() map[string]any {
	methods := map[string]any{}
	for _, meth := range m.Methods() {
		entry := map[string]any{"description": meth.Description, "result": jsonschema.Of(meth.Result)}
		if meth.Params != nil {
			entry["params"] = jsonschema.Of(meth.Params)
		}
		methods[meth.Name] = entry
	}
	return map[string]any{
		"$schema":        jsonschema.Draft,
		"$id":            SchemaID,
		"title":          "lapis-p2p control API",
		"x-transport":    "JSON-RPC 2.0, one JSON object per line; event notifications use method " + EventNotification,
		"x-methods":      methods,
		"x-errorCodes":   map[string]int{"parseError": CodeParseError, "invalidRequest": CodeInvalidRequest, "methodNotFound": CodeMethodNotFound, "invalidParams": CodeInvalidParams, "internalError": CodeInternalError, "notCompiled": CodeNotCompiled, "conflict": CodeConflict, "unavailable": CodeUnavailable, "authFailed": CodeAuthFailed, "forbidden": CodeForbidden},
		"x-errorData":    "error.data is an object {reason, ...extra}: reason is a stable machine-readable string (see x-errorReasons), extra keys are listed per reason; parse, invalid-request and method-not-found errors carry no data.",
		"x-errorReasons": errorReasonsSchema(),
	}
}

func errorReasonsSchema() map[string]any {
	out := map[string]any{}
	for _, r := range Reasons() {
		e := map[string]any{"code": r.Code, "description": r.Description}
		if len(r.Data) > 0 {
			e["data"] = r.Data
		}
		out[r.Reason] = e
	}
	return out
}
