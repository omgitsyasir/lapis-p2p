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
	"encoding/json"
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

// restartKeys are the config keys the daemon reads once at start; every
// other key applies live. Keep this in step with network.apply (the live
// pushes) and the start-time reads in node.startNetwork/Run, and with the
// "What applies when" table in docs/configuration.md.
var restartKeys = []string{
	"listen", "discovery", "nat.upnp", "nat.natpmp", "relays", "control", "mesh", "proxy.enabled", "proxy.address",
}

// appliesRows parses the "What applies when" table: key path -> live|restart.
func appliesRows(t *testing.T) map[string]string {
	t.Helper()
	data, err := os.ReadFile(filepath.Join("..", "..", "docs", "configuration.md"))
	if err != nil {
		t.Fatal(err)
	}
	// Windows checkouts may convert to CRLF; compare with LF only.
	text := strings.ReplaceAll(string(data), "\r\n", "\n")
	_, sec, ok := strings.Cut(text, "\n## What applies when\n")
	if !ok {
		t.Fatal("docs/configuration.md has no '## What applies when' section")
	}
	if i := strings.Index(sec, "\n## "); i >= 0 {
		sec = sec[:i]
	}
	rows := map[string]string{}
	for line := range strings.SplitSeq(sec, "\n") {
		if !strings.HasPrefix(line, "| `") {
			continue
		}
		cells := strings.Split(line, "|")
		if len(cells) < 4 {
			t.Fatalf("bad row %q", line)
		}
		applies := strings.TrimSpace(cells[2])
		if applies != "live" && applies != "restart" {
			t.Fatalf("row %q: applies must be exactly live or restart, got %q", line, applies)
		}
		keys := strings.Split(cells[1], "`")
		for i := 1; i < len(keys); i += 2 {
			if _, dup := rows[keys[i]]; dup {
				t.Fatalf("key %s appears in two rows", keys[i])
			}
			rows[keys[i]] = applies
		}
	}
	return rows
}

// schemaPaths returns every property path of the config schema (parents and
// leaves), following properties maps only.
func schemaPaths(t *testing.T) (all map[string]bool, children map[string][]string) {
	t.Helper()
	b, err := json.Marshal(config.JSONSchema())
	if err != nil {
		t.Fatal(err)
	}
	var doc map[string]any
	if err := json.Unmarshal(b, &doc); err != nil {
		t.Fatal(err)
	}
	all, children = map[string]bool{}, map[string][]string{}
	var walk func(node map[string]any, prefix string)
	walk = func(node map[string]any, prefix string) {
		props, _ := node["properties"].(map[string]any)
		for name, v := range props {
			path := name
			if prefix != "" {
				path = prefix + "." + name
				children[prefix] = append(children[prefix], path)
			}
			all[path] = true
			if m, ok := v.(map[string]any); ok {
				walk(m, path)
			}
		}
	}
	walk(doc, "")
	return all, children
}

func TestDocsConfigAppliesTable(t *testing.T) {
	rows := appliesRows(t)
	all, children := schemaPaths(t)
	if len(all) == 0 {
		t.Fatal("config schema has no properties")
	}
	for k := range rows {
		if !all[k] {
			t.Errorf("table row %s is not a config key", k)
		}
		for a := k; strings.Contains(a, "."); {
			a = a[:strings.LastIndex(a, ".")]
			if _, ok := rows[a]; ok {
				t.Errorf("row %s is covered by the row for its ancestor %s", k, a)
			}
		}
	}
	// Every key is decided by its own row or an ancestor's; a parent without
	// a row is fine as long as every leaf below it has one.
	for path := range all {
		if path == "version" || strings.HasPrefix(path, "version.") {
			continue
		}
		covered := false
		for a := path; a != ""; {
			if _, ok := rows[a]; ok {
				covered = true
				break
			}
			i := strings.LastIndex(a, ".")
			if i < 0 {
				break
			}
			a = a[:i]
		}
		if !covered && len(children[path]) == 0 {
			t.Errorf("config key %s has no live/restart row in docs/configuration.md", path)
		}
	}

	// The restart set is pinned to the code.
	got := map[string]bool{}
	for k, a := range rows {
		if a == "restart" {
			got[k] = true
		}
	}
	for _, k := range restartKeys {
		if !got[k] {
			t.Errorf("%s must be a restart key in the table", k)
		}
		delete(got, k)
	}
	for k := range got {
		t.Errorf("%s is marked restart but is not in the pinned restart set", k)
	}
}
