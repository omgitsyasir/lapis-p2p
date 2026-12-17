// Copyright (C) 2026 The lapis-p2p Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

// Package docscheck holds tests that keep docs/ in step with the public
// contracts: every RPC method, event type and top-level config key must be
// named in the user docs.
package docscheck

import (
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/omgitsyasir/lapis-p2p/pkg/config"
	"github.com/omgitsyasir/lapis-p2p/pkg/control"
	"github.com/omgitsyasir/lapis-p2p/pkg/events"
	"github.com/omgitsyasir/lapis-p2p/pkg/node"
)

func readDocs(t *testing.T) string {
	t.Helper()
	files, err := filepath.Glob(filepath.Join("..", "..", "docs", "*.md"))
	if err != nil || len(files) == 0 {
		t.Fatalf("no docs found: %v", err)
	}
	var b strings.Builder
	for _, f := range files {
		data, err := os.ReadFile(f)
		if err != nil {
			t.Fatal(err)
		}
		b.Write(data)
	}
	return b.String()
}

func TestDocsNameEveryRPCMethod(t *testing.T) {
	docs := readDocs(t)
	methods := node.RPCSchema()["x-methods"].(map[string]any)
	for name := range methods {
		if !strings.Contains(docs, name) {
			t.Errorf("RPC method %s is not documented in docs/", name)
		}
	}
}

func TestDocsNameEveryEventType(t *testing.T) {
	docs := readDocs(t)
	for _, d := range events.Descriptors() {
		if !strings.Contains(docs, "`"+string(d.Type)+"`") {
			t.Errorf("event type %s is not documented in docs/ (as `%s`)", d.Type, d.Type)
		}
	}
}

func TestDocsNameEveryConfigKey(t *testing.T) {
	data, err := os.ReadFile(filepath.Join("..", "..", "docs", "configuration.md"))
	if err != nil {
		t.Fatal(err)
	}
	docs := string(data)
	props, _ := config.JSONSchema()["properties"].(map[string]any)
	if len(props) == 0 {
		t.Fatal("config schema has no properties")
	}
	keys := make([]string, 0, len(props))
	for k := range props {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	for _, k := range keys {
		if !strings.Contains(docs, "`"+k) && !strings.Contains(docs, `"`+k+`"`) {
			t.Errorf("config key %s is not documented in docs/configuration.md", k)
		}
	}
}

func TestDocsNameEveryErrorReason(t *testing.T) {
	cli, err := os.ReadFile(filepath.Join("..", "..", "docs", "cli-reference.md"))
	if err != nil {
		t.Fatal(err)
	}
	emb, err := os.ReadFile(filepath.Join("..", "..", "docs", "embedding.md"))
	if err != nil {
		t.Fatal(err)
	}
	for _, r := range control.Reasons() {
		row := "| `" + r.Reason + "` | " + strconv.Itoa(r.Code) + " |"
		if !strings.Contains(string(cli), row) {
			t.Errorf("error reason %s (code %d) is not documented in docs/cli-reference.md as %q", r.Reason, r.Code, row)
		}
	}
	if !strings.Contains(string(cli), "x-errorReasons") {
		t.Error("docs/cli-reference.md does not mention x-errorReasons")
	}
	if !strings.Contains(string(emb), "ReasonOf") {
		t.Error("docs/embedding.md does not mention ReasonOf")
	}
}
