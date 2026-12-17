// Copyright (C) 2026 The lapis-p2p Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package node

import (
	"encoding/json"
	"errors"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"net"
	"os"
	"strings"
	"testing"

	"github.com/omgitsyasir/lapis-p2p/pkg/appmsg"
	"github.com/omgitsyasir/lapis-p2p/pkg/capabilities"
	"github.com/omgitsyasir/lapis-p2p/pkg/config"
	"github.com/omgitsyasir/lapis-p2p/pkg/control"
	"github.com/omgitsyasir/lapis-p2p/pkg/events"
	"github.com/omgitsyasir/lapis-p2p/pkg/pairing"
	"github.com/omgitsyasir/lapis-p2p/pkg/peers"
	"github.com/omgitsyasir/lapis-p2p/pkg/services"
	"github.com/omgitsyasir/lapis-p2p/pkg/transfer"
)

func TestMapError(t *testing.T) {
	field := &config.FieldError{Path: "mesh.mtu", Message: "too small"}
	for _, tc := range []struct {
		name   string
		err    error
		reason string
	}{
		{"transfer not running", transfer.ErrNotRunning, control.ReasonNotRunning},
		{"services not running", services.ErrNotRunning, control.ReasonNotRunning},
		{"transfer state", transfer.ErrState, control.ReasonWrongState},
		{"transfer state wrapped", fmt.Errorf("%w (%s)", transfer.ErrState, "completed"), control.ReasonWrongState},
		{"transfer not found", transfer.ErrNotFound, control.ReasonNotFound},
		{"transfer unknown peer", fmt.Errorf("%w: source abc", transfer.ErrUnknownPeer), control.ReasonUnknownPeer},
		{"transfer invalid", fmt.Errorf("x: %w", transfer.ErrInvalid), control.ReasonInvalid},
		{"peer not trusted", peers.ErrNotTrusted, control.ReasonUnknownPeer},
		{"peer not connected", peers.ErrNotConnected, control.ReasonPeerNotConnected},
		{"pairing wrong code", pairing.ErrWrongCode, control.ReasonWrongCode},
		{"pairing host not found", pairing.ErrNotFound, control.ReasonHostNotFound},
		{"pairing unknown session", pairing.ErrUnknown, control.ReasonNotFound},
		{"pairing no LAN", pairing.ErrNoLAN, control.ReasonLANDisabled},
		{"pairing no addresses", pairing.ErrNoAddresses, control.ReasonNoAddresses},
		{"pairing invalid code", fmt.Errorf("%w: bad", pairing.ErrInvalidCode), control.ReasonInvalid},
		{"pairing invalid mode", pairing.ErrInvalidMode, control.ReasonInvalid},
		{"pairing already paired", pairing.ErrAlreadyPaired, control.ReasonAlreadyPaired},
		{"pairing session open", pairing.ErrSessionOpen, control.ReasonSessionOpen},
		{"pairing unreachable", pairing.ErrUnreachable, control.ReasonHostUnreachable},
		{"forward not found", services.ErrForwardNotFound, control.ReasonNotFound},
		{"peer exists", config.ErrPeerExists, control.ReasonPeerExists},
		{"peer not configured", config.ErrPeerNotFound, control.ReasonNotFound},
		{"service not found", config.ErrServiceNotFound, control.ReasonNotFound},
		{"path not found", fmt.Errorf("x: %w", config.ErrPathNotFound), control.ReasonNotFound},
		{"field error", errors.Join(field), control.ReasonInvalid},
		{"unsupported", &peers.UnsupportedError{Feature: "f"}, control.ReasonPeerUnsupported},
	} {
		re := mapError(tc.err)
		if re == nil {
			t.Errorf("%s: not mapped", tc.name)
			continue
		}
		code, _ := control.ReasonCode(tc.reason)
		if re.Reason() != tc.reason || re.Code != code || re.Message != tc.err.Error() || !errors.Is(re, tc.err) {
			t.Errorf("%s: got %d %q %q, want %d %q %q", tc.name, re.Code, re.Reason(), re.Message, code, tc.reason, tc.err.Error())
		}
	}

	if re := mapError(&peers.UnsupportedError{Feature: "f"}); re == nil {
		t.Fatal("unsupported not mapped")
	} else if v, ok := re.Detail("feature"); !ok || v != "f" {
		t.Errorf("data.feature = %v", v)
	}
	// The same word means different things in different packages.
	if a, b := mapError(pairing.ErrNotFound), mapError(transfer.ErrNotFound); a.Code != control.CodeAuthFailed || b.Code != control.CodeInvalidParams {
		t.Errorf("not-found codes: %d %d", a.Code, b.Code)
	}

	// A real double bind is address-in-use, whatever the fallback.
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	_, bindErr := net.Listen("tcp", l.Addr().String())
	if r := control.ReasonOf(fail(bindErr, control.ReasonBindFailed)); r != control.ReasonAddressInUse {
		t.Errorf("double bind: reason %q", r)
	}
	if r := control.ReasonOf(fail(errors.New("permission denied"), control.ReasonBindFailed)); r != control.ReasonBindFailed {
		t.Errorf("fallback: reason %q", r)
	}

	// fail's contract.
	if err := fail(nil, control.ReasonInvalid); err != nil {
		t.Errorf("fail(nil) = %#v", err)
	}
	existing := control.ReasonError(control.ReasonForbidden, "no")
	if got := fail(existing, control.ReasonInvalid); got != error(existing) {
		t.Errorf("fail replaced an existing *control.Error: %v", got)
	}
	plain := errors.New("plain")
	if got := fail(plain, ""); got != plain {
		t.Errorf("unmatched error with empty fallback changed: %v", got)
	}
	if got := fail(fmt.Errorf("w: %w", capabilities.ErrNotCompiled), control.ReasonInvalid); control.ReasonOf(got) != "" {
		t.Errorf("ErrNotCompiled must be left for control.ToError: %v", got)
	}
}

// TestNodeUsesReasonErrors keeps later items on ReasonError: handlers never
// build reason-less errors, and no function returns *control.Error (a nil
// *control.Error in an error interface is not nil).
func TestNodeUsesReasonErrors(t *testing.T) {
	entries, err := os.ReadDir(".")
	if err != nil {
		t.Fatal(err)
	}
	fset := token.NewFileSet()
	for _, e := range entries {
		name := e.Name()
		if e.IsDir() || !strings.HasSuffix(name, ".go") || strings.HasSuffix(name, "_test.go") {
			continue
		}
		src, err := os.ReadFile(name)
		if err != nil {
			t.Fatal(err)
		}
		lines := strings.Split(string(src), "\n")
		for i, line := range lines {
			if (strings.Contains(line, "control.Errorf(") || strings.Contains(line, "&control.Error{")) &&
				!(i > 0 && strings.Contains(lines[i-1], "reasonless: protocol-level")) && !strings.Contains(line, "reasonless: protocol-level") {
				t.Errorf("%s:%d: use control.ReasonError or fail(), not %q", name, i+1, strings.TrimSpace(line))
			}
		}
		f, err := parser.ParseFile(fset, name, src, 0)
		if err != nil {
			t.Fatal(err)
		}
		for _, d := range f.Decls {
			fd, ok := d.(*ast.FuncDecl)
			if !ok || fd.Type.Results == nil || fd.Name.Name == "mapError" {
				continue // mapError is the one function allowed to return the concrete type
			}
			for _, r := range fd.Type.Results.List {
				if star, ok := r.Type.(*ast.StarExpr); ok {
					if sel, ok := star.X.(*ast.SelectorExpr); ok && sel.Sel.Name == "Error" {
						if x, ok := sel.X.(*ast.Ident); ok && x.Name == "control" {
							t.Errorf("%s: func %s returns *control.Error; return error", name, fd.Name.Name)
						}
					}
				}
			}
		}
	}
}

func TestStatusListenErrorsSchema(t *testing.T) {
	// Round-trip through JSON so the checks see what a client sees.
	norm := func(v any) map[string]any {
		b, err := json.Marshal(v)
		if err != nil {
			t.Fatal(err)
		}
		var m map[string]any
		if err := json.Unmarshal(b, &m); err != nil {
			t.Fatal(err)
		}
		return m
	}
	item := func(schema map[string]any, prop string) map[string]any {
		props := schema["properties"].(map[string]any)
		arr, ok := props[prop].(map[string]any)
		if !ok || arr["type"] != "array" {
			t.Fatalf("%s is not an array: %v", prop, props[prop])
		}
		return arr["items"].(map[string]any)
	}
	check := func(it map[string]any) {
		props := it["properties"].(map[string]any)
		for _, k := range []string{"address", "reason", "message", "fallback"} {
			if _, ok := props[k]; !ok {
				t.Errorf("item missing %q", k)
			}
		}
		enum, _ := props["reason"].(map[string]any)["enum"].([]any)
		if len(enum) != 4 {
			t.Errorf("reason enum = %v", enum)
		}
		for _, r := range it["required"].([]any) {
			if r == "fallback" {
				t.Error("fallback must not be required")
			}
		}
	}
	m := norm(RPCSchema())["x-methods"].(map[string]any)["v1.status"].(map[string]any)
	res := m["result"].(map[string]any)
	if _, ok := res["properties"].(map[string]any)["listen"]; !ok {
		t.Fatal("status lost listen")
	}
	if item(res, "listen")["type"] != "string" {
		t.Error("listen items are not strings")
	}
	check(item(res, "listenErrors"))
	var data map[string]any
	for _, v := range norm(events.JSONSchema())["oneOf"].([]any) {
		p := v.(map[string]any)["properties"].(map[string]any)
		if p["type"].(map[string]any)["const"] == string(events.DaemonStarted) {
			data = p["data"].(map[string]any)
		}
	}
	if data == nil {
		t.Fatal("daemon.started not in the events schema")
	}
	check(item(data, "listenErrors"))
	for _, r := range data["required"].([]any) {
		if r == "listenErrors" {
			t.Error("daemon.started listenErrors must be optional")
		}
	}
}

func TestMapErrorApp(t *testing.T) {
	for _, tc := range []struct {
		err    error
		reason string
	}{
		{appmsg.ErrNoAck, control.ReasonNoAck},
		{appmsg.ErrNoReceiver, control.ReasonNoReceiver},
		{appmsg.ErrTopicNotAvailable, control.ReasonTopicNotAvailable},
		{appmsg.ErrRateLimited, control.ReasonRateLimited},
		{appmsg.ErrInvalid, control.ReasonInvalid},
		{appmsg.ErrNotRunning, control.ReasonNotRunning},
		{appmsg.ErrQueueFull, control.ReasonQueueFull},
		{appmsg.ErrNotFound, control.ReasonNotFound},
		{config.ErrAppTopicNotFound, control.ReasonNotFound},
	} {
		for _, err := range []error{tc.err, fmt.Errorf("wrapped: %w", tc.err)} {
			got := fail(err, "")
			var re *control.Error
			if !errors.As(got, &re) || re.Reason() != tc.reason {
				t.Errorf("%v: reason %q, want %q", err, control.ReasonOf(got), tc.reason)
				continue
			}
			if code, _ := control.ReasonCode(tc.reason); re.Code != code || !errors.Is(got, tc.err) {
				t.Errorf("%v: code %d, want %d (or lost the cause)", err, re.Code, code)
			}
		}
	}
}
