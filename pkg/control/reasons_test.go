// Copyright (C) 2026 The lapis-p2p Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package control

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"io"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/omgitsyasir/lapis-p2p/pkg/capabilities"
	"github.com/omgitsyasir/lapis-p2p/pkg/events"
)

func startReasonServer(t *testing.T) string {
	t.Helper()
	mux := NewMux()
	mux.Register(
		Typed("v1.test.echo", "echo", func(_ context.Context, p echoParams) (echoParams, error) { return p, nil }),
		Typed("v1.test.unsupported", "peer unsupported", func(context.Context, struct{}) (any, error) {
			return nil, ReasonError(ReasonPeerUnsupported, "peer does not support %s", "x").WithData("feature", "x")
		}),
		Typed("v1.test.boom", "plain error", func(context.Context, struct{}) (any, error) {
			return nil, errors.New("boom")
		}),
		Typed("v1.test.missing", "not compiled", func(context.Context, struct{}) (any, error) {
			return nil, fmt.Errorf("wrap: %w", capabilities.ErrNotCompiled)
		}),
		Typed("v1.test.unknown", "unknown reason", func(context.Context, struct{}) (any, error) {
			return nil, ReasonError("no-such-reason", "x")
		}),
	)
	srv := NewServer(mux, events.NewBus(), nil)
	path := socketPath(t)
	ln, err := Listen(path)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { srv.Serve(ctx, ln); close(done) }()
	t.Cleanup(func() { cancel(); <-done })
	return path
}

func TestErrorReasonData(t *testing.T) {
	e := ReasonError(ReasonAddressInUse, "listen %s busy", "x")
	if e.Code != CodeConflict || e.Message != "listen x busy" || e.Reason() != ReasonAddressInUse {
		t.Fatalf("bad error: %+v", e)
	}
	if e.Error() != "rpc error -32002: listen x busy" {
		t.Fatalf("Error() changed: %q", e.Error())
	}
	b, _ := json.Marshal(e)
	if string(b) != `{"code":-32002,"message":"listen x busy","data":{"reason":"address-in-use"}}` {
		t.Fatalf("wire shape: %s", b)
	}
	e.WithData("feature", "app.messages").WithData("reason", "other")
	if e.Reason() != ReasonAddressInUse {
		t.Fatal("WithData overwrote the reason")
	}
	if v, ok := e.Detail("feature"); !ok || v != "app.messages" {
		t.Fatalf("detail: %v %v", v, ok)
	}

	path := startReasonServer(t)
	c, err := Dial(t.Context(), path)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	call := func(method string, params any) *Error {
		t.Helper()
		err := c.Call(t.Context(), method, params, nil)
		var re *Error
		if !errors.As(err, &re) {
			t.Fatalf("%s: want *Error, got %v", method, err)
		}
		return re
	}

	re := call("v1.test.unsupported", nil)
	if re.Code != CodeUnavailable || re.Reason() != ReasonPeerUnsupported {
		t.Fatalf("unsupported: %+v", re)
	}
	if _, ok := re.Data.(map[string]any); !ok {
		t.Fatalf("data after round trip is %T", re.Data)
	}
	if v, ok := re.Detail("feature"); !ok || v != "x" {
		t.Fatalf("feature detail: %v %v", v, ok)
	}
	wrapped := fmt.Errorf("wrap: %w", re)
	if ReasonOf(wrapped) != ReasonPeerUnsupported {
		t.Fatal("ReasonOf through wrapping")
	}
	if v, ok := DetailOf(wrapped, "feature"); !ok || v != "x" {
		t.Fatalf("DetailOf: %v %v", v, ok)
	}
	if ReasonOf(nil) != "" || ReasonOf(errors.New("x")) != "" {
		t.Fatal("ReasonOf of a reasonless error must be empty")
	}

	if re := call("v1.test.boom", nil); re.Code != CodeInternalError || re.Reason() != ReasonInternal || re.Message != "boom" {
		t.Fatalf("boom: %+v", re)
	}
	if re := call("v1.test.missing", nil); re.Code != CodeNotCompiled || re.Reason() != ReasonNotCompiled {
		t.Fatalf("missing: %+v", re)
	}
	if re := call("v1.test.echo", map[string]any{"bogus": 1}); re.Code != CodeInvalidParams || re.Reason() != ReasonInvalid {
		t.Fatalf("strict decode: %+v", re)
	}
	if re := call("v1.test.unknown", nil); re.Code != CodeInternalError || re.Reason() != "no-such-reason" {
		t.Fatalf("unknown reason: %+v", re)
	}

	// Protocol-level errors carry no data.
	conn, err := dialRaw(t.Context(), path)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	conn.SetDeadline(time.Now().Add(5 * time.Second))
	r := bufio.NewReader(conn)
	for _, line := range []string{"not json", `{"jsonrpc":"1.0","id":1,"method":"x"}`, `{"jsonrpc":"2.0","id":1,"method":"v1.nope"}`} {
		fmt.Fprintln(conn, line)
		raw, err := r.ReadBytes('\n')
		if err != nil && err != io.EOF {
			t.Fatal(err)
		}
		var resp Response
		json.Unmarshal(raw, &resp)
		if resp.Error == nil || resp.Error.Data != nil {
			t.Errorf("%q: want error without data, got %s", line, raw)
		}
	}

	cause := ToError(fmt.Errorf("x: %w", io.EOF))
	if !errors.Is(cause, io.EOF) {
		t.Fatal("ToError lost the cause")
	}
	if ToError(nil) != nil {
		t.Fatal("ToError(nil)")
	}
}

func TestSchemaErrorReasons(t *testing.T) {
	srv, _ := newTestServer()
	s := srv.mux.JSONSchema()
	reasons, ok := s["x-errorReasons"].(map[string]any)
	if !ok {
		t.Fatalf("x-errorReasons missing: %T", s["x-errorReasons"])
	}
	codes := s["x-errorCodes"].(map[string]int)
	var valid []int
	for _, c := range codes {
		valid = append(valid, c)
	}
	cat := Reasons()
	if len(reasons) != len(cat) {
		t.Fatalf("schema has %d reasons, catalogue %d", len(reasons), len(cat))
	}
	for _, r := range cat {
		e, ok := reasons[r.Reason].(map[string]any)
		if !ok {
			t.Fatalf("schema missing %s", r.Reason)
		}
		if d, _ := e["description"].(string); d == "" {
			t.Errorf("%s: empty description", r.Reason)
		}
		if !slices.Contains(valid, e["code"].(int)) {
			t.Errorf("%s: code %v not in x-errorCodes", r.Reason, e["code"])
		}
	}
	pu := reasons[ReasonPeerUnsupported].(map[string]any)
	if d, _ := pu["data"].([]string); !slices.Equal(d, []string{"feature"}) {
		t.Errorf("peer-unsupported data: %v", pu["data"])
	}
	if d, _ := s["x-errorData"].(string); d == "" {
		t.Error("x-errorData empty")
	}
	if _, err := json.Marshal(s); err != nil {
		t.Fatal(err)
	}
}

func TestReasonConstantsAreCatalogued(t *testing.T) {
	f, err := parser.ParseFile(token.NewFileSet(), "reasons.go", nil, 0)
	if err != nil {
		t.Fatal(err)
	}
	consts := map[string]string{} // value -> name
	for _, d := range f.Decls {
		gd, ok := d.(*ast.GenDecl)
		if !ok || gd.Tok != token.CONST {
			continue
		}
		for _, sp := range gd.Specs {
			vs := sp.(*ast.ValueSpec)
			for i, name := range vs.Names {
				if !strings.HasPrefix(name.Name, "Reason") || len(vs.Values) <= i {
					continue
				}
				lit, ok := vs.Values[i].(*ast.BasicLit)
				if !ok || lit.Kind != token.STRING {
					continue
				}
				v, _ := strconv.Unquote(lit.Value)
				if prev, dup := consts[v]; dup {
					t.Errorf("value %q used by %s and %s", v, prev, name.Name)
				}
				consts[v] = name.Name
			}
		}
	}
	shape := regexp.MustCompile(`^[a-z][a-z0-9]*(-[a-z0-9]+)*$`)
	codes := []int{CodeInvalidParams, CodeInternalError, CodeNotCompiled, CodeConflict, CodeUnavailable, CodeAuthFailed, CodeForbidden}
	seen := map[string]bool{}
	for _, r := range Reasons() {
		seen[r.Reason] = true
		if _, ok := consts[r.Reason]; !ok {
			t.Errorf("catalogue entry %q has no Reason* constant", r.Reason)
		}
		if !shape.MatchString(r.Reason) {
			t.Errorf("reason %q is not kebab-case", r.Reason)
		}
		if !slices.Contains(codes, r.Code) {
			t.Errorf("%s: unexpected code %d", r.Reason, r.Code)
		}
	}
	for v, name := range consts {
		if !seen[v] {
			t.Errorf("constant %s (%q) is not in the catalogue", name, v)
		}
	}
}

func TestA6ReasonCodes(t *testing.T) {
	for reason, data := range map[string][]string{ReasonVersionMismatch: {"currentVersion"}, ReasonExists: nil} {
		if code, ok := ReasonCode(reason); !ok || code != CodeConflict {
			t.Errorf("ReasonCode(%s) = %d, %v, want %d", reason, code, ok, CodeConflict)
		}
		i := slices.IndexFunc(Reasons(), func(r ReasonInfo) bool { return r.Reason == reason })
		if i < 0 || !slices.Equal(Reasons()[i].Data, data) {
			t.Errorf("%s: not catalogued with data %v", reason, data)
		}
	}
}
