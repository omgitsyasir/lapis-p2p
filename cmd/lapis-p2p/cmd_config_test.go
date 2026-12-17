// Copyright (C) 2026 The lapis-p2p Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/omgitsyasir/lapis-p2p/pkg/config"
	"github.com/omgitsyasir/lapis-p2p/pkg/identity"
	"github.com/omgitsyasir/lapis-p2p/pkg/lapis"
)

// failReader fails the test if anything reads from it.
type failReader struct{ t *testing.T }

func (f failReader) Read([]byte) (int, error) {
	f.t.Helper()
	f.t.Error("stdin was read")
	return 0, errors.New("unexpected read")
}

// countReader serves an endless stream of 'x' and counts what was read.
type countReader struct{ n int }

func (c *countReader) Read(p []byte) (int, error) {
	for i := range p {
		p[i] = 'x'
	}
	c.n += len(p)
	return len(p), nil
}

// cfgHome points the CLI at a fresh home; init runs when init is true.
func cfgHome(t *testing.T, init bool) string {
	t.Helper()
	home, err := os.MkdirTemp("", "lp2p")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(home) })
	t.Setenv("LAPIS_P2P_HOME", home)
	t.Setenv("LAPIS_P2P_PROFILE", "")
	if init {
		if code, out := runCLI(t, "", "init", "--json"); code != ExitOK {
			t.Fatalf("init: %d %s", code, out)
		}
	}
	return home
}

// runCLI runs the CLI with the given stdin text and returns the exit code and stdout.
func runCLI(t *testing.T, stdin string, args ...string) (int, string) {
	t.Helper()
	return runCLIReader(t, strings.NewReader(stdin), args...)
}

func runCLIReader(t *testing.T, stdin interface{ Read([]byte) (int, error) }, args ...string) (int, string) {
	t.Helper()
	var out, errOut bytes.Buffer
	code := runIO(args, stdin, &out, &errOut)
	return code, out.String()
}

func cfgFile(t *testing.T) string {
	t.Helper()
	p, err := config.ResolvePaths(os.Getenv("LAPIS_P2P_HOME"), "default")
	if err != nil {
		t.Fatal(err)
	}
	return p.ConfigFile
}

// getValue returns `config get path` decoded from JSON.
func getValue(t *testing.T, path string) any {
	t.Helper()
	code, out := runCLI(t, "", "config", "get", path, "--json")
	if code != ExitOK {
		t.Fatalf("config get %s: %d %s", path, code, out)
	}
	var v any
	if err := json.Unmarshal([]byte(out), &v); err != nil {
		t.Fatalf("config get %s: %q: %v", path, out, err)
	}
	return v
}

func errKind(t *testing.T, out string) string {
	t.Helper()
	var v struct {
		Error struct {
			Kind    string `json:"kind"`
			Message string `json:"message"`
		} `json:"error"`
	}
	if err := json.Unmarshal([]byte(out), &v); err != nil {
		t.Fatalf("not a JSON error: %q", out)
	}
	return v.Error.Kind
}

func TestTrimOneNewline(t *testing.T) {
	for in, want := range map[string]string{
		"a\n": "a", "a\r\n": "a", "a\n\n": "a\n", "a\r\n\r\n": "a\r\n",
		"a\r": "a\r", " a \n": " a ", "": "", "\n": "",
	} {
		if got := trimOneNewline(in); got != want {
			t.Errorf("trimOneNewline(%q) = %q, want %q", in, got, want)
		}
	}
}

func TestConfigSetValueStdinOffline(t *testing.T) {
	cfgHome(t, true)
	set := func(stdin string, args ...string) {
		t.Helper()
		full := append(append([]string{"config", "set"}, args...), "--value-stdin", "--json")
		if code, out := runCLI(t, stdin, full...); code != ExitOK {
			t.Fatalf("%v with %q: %d %s", args, stdin, code, out)
		}
	}
	set("Deck Two\n", "device.name")
	if got := getValue(t, "device.name"); got != "Deck Two" {
		t.Fatalf("device.name = %#v", got)
	}
	set("Deck Three\r\n", "device.name")
	if got := getValue(t, "device.name"); got != "Deck Three" {
		t.Fatalf("device.name = %#v", got)
	}
	set("true\n", "mesh.enabled")
	if got := getValue(t, "mesh.enabled"); got != true {
		t.Fatalf("mesh.enabled = %#v", got)
	}
	set("[\"stun.example.net:3478\"]\n", "nat.stunServers")
	if got := getValue(t, "nat.stunServers"); !slices.Equal(anyStrings(got), []string{"stun.example.net:3478"}) {
		t.Fatalf("nat.stunServers = %#v", got)
	}
	id, err := identity.Generate()
	if err != nil {
		t.Fatal(err)
	}
	relayURL := "relay://relay.example.net:22067/?id=" + id.DeviceID().String() + "&token=s3cret"
	set(relayURL+"\n", "relays.-")
	if got := getValue(t, "relays"); !slices.Equal(anyStrings(got), []string{relayURL}) {
		t.Fatalf("relays = %#v", got)
	}
}

func anyStrings(v any) []string {
	var out []string
	for _, e := range v.([]any) {
		out = append(out, e.(string))
	}
	return out
}

func TestConfigSetValueFileOffline(t *testing.T) {
	cfgHome(t, true)
	dir := t.TempDir()
	write := func(content string) string {
		t.Helper()
		p := filepath.Join(dir, "value")
		if err := os.WriteFile(p, []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
		return p
	}
	for _, content := range []string{"Deck Two", "Deck Two\n", "Deck Two\r\n"} {
		p := write(content)
		if code, out := runCLI(t, "", "config", "set", "device.name", "--value-file", p, "--json"); code != ExitOK {
			t.Fatalf("%q: %d %s", content, code, out)
		}
		if got := getValue(t, "device.name"); got != "Deck Two" {
			t.Fatalf("%q: device.name = %#v", content, got)
		}
	}
	if code, out := runCLI(t, "", "config", "set", "mesh.mtu", "--value-file", write("1400\n"), "--json"); code != ExitOK {
		t.Fatalf("mtu: %d %s", code, out)
	}
	if got := getValue(t, "mesh.mtu"); got != float64(1400) {
		t.Fatalf("mesh.mtu = %#v", got)
	}
	// Exactly one newline is removed.
	const path = "/extensions/com.example.test"
	if code, out := runCLI(t, "", "config", "set", path, "--value-file", write("x\n\n"), "--json"); code != ExitOK {
		t.Fatalf("extension: %d %s", code, out)
	}
	if got := getValue(t, path); got != "x\n" {
		t.Fatalf("extension = %#v, want a value ending in one newline", got)
	}
}

func TestConfigSetValueViaDaemon(t *testing.T) {
	home := cfgHome(t, false)
	n, err := lapis.Open(filepath.Join(home, "default"), lapis.WithControlSocket(true), lapis.WithConfig(func(c *lapis.Config) error {
		c.Listen.Addresses = []string{"quic://127.0.0.1:0", "tcp://127.0.0.1:0"}
		c.Discovery.Local.Enabled = false
		c.NAT.UPnP, c.NAT.NATPMP = false, false
		return nil
	}))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { n.Close() })

	if code, out := runCLI(t, "Via Stdin\n", "config", "set", "device.name", "--value-stdin", "--json"); code != ExitOK {
		t.Fatalf("stdin: %d %s", code, out)
	}
	if got := n.Config().Device.Name; got != "Via Stdin" {
		t.Fatalf("device.name = %q", got)
	}
	p := filepath.Join(t.TempDir(), "v")
	if err := os.WriteFile(p, []byte("[\"stun.example.net:3478\"]\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if code, out := runCLI(t, "", "config", "set", "nat.stunServers", "--value-file", p, "--json"); code != ExitOK {
		t.Fatalf("file: %d %s", code, out)
	}
	if got := n.Config().NAT.STUNServers; !slices.Equal(got, []string{"stun.example.net:3478"}) {
		t.Fatalf("stunServers = %v", got)
	}
	code, out := runCLI(t, "10\n", "config", "set", "mesh.mtu", "--value-stdin", "--json")
	if code != ExitInvalidConfig || errKind(t, out) != "invalid" {
		t.Fatalf("bad value via stdin: %d %s", code, out)
	}
	code2, out2 := runCLI(t, "", "config", "set", "mesh.mtu", "10", "--json")
	if code2 != code || errKind(t, out2) != "invalid" {
		t.Fatalf("positional differs: %d %s", code2, out2)
	}
}

func TestConfigSetValueSourceErrors(t *testing.T) {
	cfgHome(t, true)
	before, err := os.ReadFile(cfgFile(t))
	if err != nil {
		t.Fatal(err)
	}
	p := filepath.Join(t.TempDir(), "v")
	if err := os.WriteFile(p, []byte("fromfile"), 0o600); err != nil {
		t.Fatal(err)
	}
	const secret = "topsecretvalue"
	for name, args := range map[string][]string{
		"none":                  {"config", "set", "device.name"},
		"value and stdin":       {"config", "set", "device.name", secret, "--value-stdin"},
		"value and file":        {"config", "set", "device.name", secret, "--value-file", p},
		"stdin and file":        {"config", "set", "device.name", "--value-stdin", "--value-file", p},
		"value, stdin and file": {"config", "set", "device.name", secret, "--value-stdin", "--value-file", p},
	} {
		code, out := runCLIReader(t, failReader{t}, append(args, "--json")...)
		if code != ExitUsage || errKind(t, out) != "usage" {
			t.Errorf("%s: exit %d, %s", name, code, out)
		}
		if strings.Contains(out, secret) {
			t.Errorf("%s: message echoes the value: %s", name, out)
		}
		if after, _ := os.ReadFile(cfgFile(t)); !bytes.Equal(before, after) {
			t.Errorf("%s: config changed", name)
		}
	}
}

func TestConfigSetValueFileMissing(t *testing.T) {
	cfgHome(t, true)
	before, _ := os.ReadFile(cfgFile(t))
	dir := t.TempDir()
	missing := filepath.Join(dir, "nope")
	for name, path := range map[string]string{"missing": missing, "directory": dir} {
		code, out := runCLI(t, "", "config", "set", "device.name", "--value-file", path, "--json")
		if code != ExitError || errKind(t, out) != "error" {
			t.Errorf("%s: exit %d, %s", name, code, out)
		}
		if !strings.Contains(out, filepath.Base(path)) {
			t.Errorf("%s: message does not name the path: %s", name, out)
		}
	}
	if after, _ := os.ReadFile(cfgFile(t)); !bytes.Equal(before, after) {
		t.Error("config changed")
	}
}

func TestConfigSetValueTooLarge(t *testing.T) {
	cfgHome(t, true)
	before, _ := os.ReadFile(cfgFile(t))
	r := &countReader{}
	code, out := runCLIReader(t, r, "config", "set", "/extensions/com.example.test", "--value-stdin", "--json")
	if code != ExitInvalidConfig || errKind(t, out) != "invalid" {
		t.Fatalf("exit %d, %s", code, out)
	}
	if r.n > 2*(maxValueBytes+1)+64*1024 { // LimitReader reads in buffer-sized steps
		t.Fatalf("read %d bytes, cap is %d", r.n, maxValueBytes+1)
	}
	if after, _ := os.ReadFile(cfgFile(t)); !bytes.Equal(before, after) {
		t.Error("config changed")
	}
}

// Empty stdin or file input is refused so a script cannot silently write an
// empty secret; ” as the positional VALUE is the way to set an empty string.
func TestConfigSetValueEmptyRejected(t *testing.T) {
	cfgHome(t, true)
	before, _ := os.ReadFile(cfgFile(t))
	empty := filepath.Join(t.TempDir(), "empty")
	newline := filepath.Join(t.TempDir(), "newline")
	os.WriteFile(empty, nil, 0o600)
	os.WriteFile(newline, []byte("\r\n"), 0o600)
	for name, args := range map[string][]string{
		"empty file":    {"--value-file", empty},
		"newline file":  {"--value-file", newline},
		"empty stdin":   {"--value-stdin"},
		"newline stdin": {"--value-stdin"},
	} {
		stdin := ""
		if name == "newline stdin" {
			stdin = "\n"
		}
		code, out := runCLI(t, stdin, append([]string{"config", "set", "/extensions/com.example.test"}, append(args, "--json")...)...)
		if code != ExitInvalidConfig || errKind(t, out) != "invalid" || !strings.Contains(out, "''") {
			t.Errorf("%s: exit %d, %s", name, code, out)
		}
	}
	if after, _ := os.ReadFile(cfgFile(t)); !bytes.Equal(before, after) {
		t.Error("config changed")
	}
}

func TestConfigSetPositionalUnchanged(t *testing.T) {
	cfgHome(t, true)
	const path = "/extensions/com.example.test"
	for _, tc := range []struct{ value, want string }{
		{"-", "-"},
		{"", ""},
		{"\"abc\\n\"", "abc\n"}, // JSON string with an escaped newline
	} {
		if code, out := runCLIReader(t, failReader{t}, "config", "set", path, tc.value, "--json"); code != ExitOK {
			t.Fatalf("%q: %d %s", tc.value, code, out)
		}
		if got := getValue(t, path); got != tc.want {
			t.Fatalf("%q: stored %#v, want %q", tc.value, got, tc.want)
		}
	}
	// A raw trailing newline in a positional value is kept.
	if code, out := runCLI(t, "", "config", "set", path, "abc\n", "--json"); code != ExitOK {
		t.Fatalf("raw newline: %d %s", code, out)
	}
	if got := getValue(t, path); got != "abc\n" {
		t.Fatalf("stored %#v", got)
	}
}
