// Copyright (C) 2026 The lapis-p2p Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package config

import (
	"bytes"
	"encoding/json"
	"errors"
	"net/netip"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/omgitsyasir/lapis-p2p/pkg/identity"
)

const testPeer = "P56IOI7-MZJNU2Y-IQGDREY-DM2MGTI-MGL3BXN-PQ6W5BM-TBBZ4TJ-XZWICQ2"

func TestDefaultIsValidAndHasNoEndpoints(t *testing.T) {
	c := Default()
	if err := c.Validate(); err != nil {
		t.Fatalf("Default() invalid: %v", err)
	}
	if len(c.Discovery.Global)+len(c.Relays)+len(c.NAT.STUNServers)+len(c.Rendezvous) != 0 {
		t.Fatal("default config must not contain any third-party endpoint")
	}
	if c.Control.HTTP.Enabled {
		t.Fatal("HTTP API must be off by default")
	}
}

func TestDefaultMeshPrefixDerivation(t *testing.T) {
	// fd + first 40 bits of SHA-256("lapis-p2p mesh ula v1") = 9d0fdd06c0.
	p := netip.MustParsePrefix(DefaultMeshIPv6Prefix)
	if p != netip.MustParsePrefix("fd9d:0fdd:06c0::/48") {
		t.Fatalf("unexpected default prefix %s", p)
	}
}

func TestSaveLoadRoundTrip(t *testing.T) {
	path := filepath.Join(t.TempDir(), "config.json")
	c := Default()
	c.Device.Name = "deck"
	c.Extensions = map[string]json.RawMessage{"com.example.launcher": json.RawMessage(`{"a":1}`)}
	if err := Save(path, c); err != nil {
		t.Fatal(err)
	}
	got, err := Load(path)
	if err != nil {
		t.Fatal(err)
	}
	var ext bytes.Buffer
	json.Compact(&ext, got.Extensions["com.example.launcher"])
	if got.Device.Name != "deck" || ext.String() != `{"a":1}` {
		t.Fatalf("round trip lost data: %+v", got)
	}
}

func TestLoadRejectsUnknownFields(t *testing.T) {
	_, err := Parse([]byte(`{"version":1,"bogus":true}`))
	if err == nil || !strings.Contains(err.Error(), "bogus") {
		t.Fatalf("got %v, want unknown field error", err)
	}
}

func TestLoadRejectsNewerVersion(t *testing.T) {
	_, err := Parse([]byte(`{"version":99}`))
	if !errors.Is(err, ErrNewerVersion) {
		t.Fatalf("got %v, want ErrNewerVersion", err)
	}
}

func TestValidateCollectsFieldErrors(t *testing.T) {
	c := Default()
	c.Mesh.IPv6Prefix = "fd7a:115c:a1e0::/48"
	c.Mesh.MTU = 1200
	c.Control.HTTP.Address = "0.0.0.0:8080"
	c.Discovery.Local.IPv4Group = "239.192.152.149:21027"
	c.Relays = []string{"http://example.com"}
	c.Listen.Addresses = []string{"udp://0.0.0.0:1"}

	got := map[string]bool{}
	for _, e := range flatten(c.Validate()) {
		var fe *FieldError
		if errors.As(e, &fe) {
			got[fe.Path] = true
		}
	}
	for _, w := range []string{"mesh.ipv6Prefix", "mesh.mtu", "control.http.address", "discovery.local.ipv4Group", "relays[0]", "listen.addresses[0]"} {
		if !got[w] {
			t.Errorf("missing validation error for %s; got %v", w, got)
		}
	}
}

func flatten(err error) []error {
	if u, ok := err.(interface{ Unwrap() []error }); ok {
		return u.Unwrap()
	}
	if err == nil {
		return nil
	}
	return []error{err}
}

func TestDuplicatePeerRejected(t *testing.T) {
	c := Default()
	c2, err := c.Set("peers.-", json.RawMessage(`{"deviceId":"`+testPeer+`","addresses":["dynamic"]}`))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := c2.Set("peers.-", json.RawMessage(`{"deviceId":"`+testPeer+`","addresses":[]}`)); err == nil {
		t.Fatal("duplicate peer accepted")
	}
}

func TestGetSetUnset(t *testing.T) {
	c := Default()
	c2, err := c.Set("mesh.enabled", json.RawMessage(`true`))
	if err != nil {
		t.Fatal(err)
	}
	if c.Mesh.Enabled {
		t.Fatal("Set modified the receiver")
	}
	if v, _ := c2.Get("mesh.enabled"); v != true {
		t.Fatalf("Get(mesh.enabled) = %v", v)
	}
	// JSON Pointer form for keys containing dots.
	c3, err := c2.Set("/extensions/com.example.launcher", json.RawMessage(`{"x":1}`))
	if err != nil {
		t.Fatal(err)
	}
	if v, err := c3.Get("/extensions/com.example.launcher/x"); err != nil || v != float64(1) {
		t.Fatalf("Get pointer = %v, %v", v, err)
	}
	c4, err := c3.Unset("/extensions/com.example.launcher")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := c4.Get("/extensions/com.example.launcher"); !errors.Is(err, ErrPathNotFound) {
		t.Fatalf("Unset did not remove key: %v", err)
	}
	if _, err := c.Set("mesh.mtu", json.RawMessage(`"big"`)); err == nil {
		t.Fatal("type mismatch accepted")
	}
	if _, err := c.Set("nope.x", json.RawMessage(`1`)); err == nil {
		t.Fatal("unknown field accepted")
	}
	if _, err := c.Get("mesh.nope"); !errors.Is(err, ErrPathNotFound) {
		t.Fatalf("Get unknown = %v", err)
	}
}

func TestPinEphemeralPorts(t *testing.T) {
	c := Default()
	p, err := PickListenPort()
	if err != nil {
		t.Fatal(err)
	}
	if !c.PinEphemeralPorts(p) {
		t.Fatal("nothing pinned")
	}
	for _, a := range c.Listen.Addresses {
		if strings.HasSuffix(a, ":0") {
			t.Fatalf("port not pinned: %s", a)
		}
	}
	if err := c.Validate(); err != nil {
		t.Fatal(err)
	}
	if c.PinEphemeralPorts(p) {
		t.Fatal("second pin reported a change")
	}
}

func TestResolvePaths(t *testing.T) {
	home := t.TempDir()
	p, err := ResolvePaths(home, "test-1")
	if err != nil {
		t.Fatal(err)
	}
	if !strings.HasPrefix(p.ConfigFile, filepath.Join(home, "test-1")) {
		t.Fatalf("config file outside home: %s", p.ConfigFile)
	}
	if err := p.EnsureDirs(); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(p.StateDir); err != nil {
		t.Fatal(err)
	}
	for _, bad := range []string{"", "UPPER", "../x", "a/b", ".hidden", strings.Repeat("a", 65)} {
		if _, err := ResolvePaths(home, bad); err == nil {
			t.Errorf("profile %q accepted", bad)
		}
	}
}

func TestSchemaMentionsAllTopLevelFields(t *testing.T) {
	s := JSONSchema()
	props := s["properties"].(map[string]any)
	for _, k := range []string{"version", "device", "listen", "discovery", "nat", "relays", "rendezvous", "control", "mesh", "peers", "extensions"} {
		if _, ok := props[k]; !ok {
			t.Errorf("schema missing %q", k)
		}
	}
}

func TestAddRemovePeer(t *testing.T) {
	id, _ := identity.ParseDeviceID(testPeer)
	c, err := Default().AddPeer(PeerConfig{DeviceID: id, Name: "deck"})
	if err != nil {
		t.Fatal(err)
	}
	p, ok := c.Peer(id)
	if !ok || !p.HasDynamic() {
		t.Fatalf("peer not added with dynamic default: %+v", p)
	}
	if _, err := c.AddPeer(PeerConfig{DeviceID: id}); !errors.Is(err, ErrPeerExists) {
		t.Fatalf("duplicate add: %v", err)
	}
	if _, err := c.AddPeer(PeerConfig{DeviceID: testID(t), Addresses: []string{"http://x:1"}}); err == nil {
		t.Fatal("invalid address accepted")
	}
	c2, err := c.RemovePeer(id)
	if err != nil || len(c2.Peers) != 0 || len(c.Peers) != 1 {
		t.Fatalf("remove: %v peers=%d original=%d", err, len(c2.Peers), len(c.Peers))
	}
	if _, err := c2.RemovePeer(id); !errors.Is(err, ErrPeerNotFound) {
		t.Fatalf("remove missing: %v", err)
	}
}

func testID(t *testing.T) identity.DeviceID {
	t.Helper()
	id, err := identity.Generate()
	if err != nil {
		t.Fatal(err)
	}
	return id.DeviceID()
}

func TestServicesValidation(t *testing.T) {
	id, _ := identity.Generate()
	ok := Default()
	ok.Services = []ServiceConfig{{Name: "immich", Protocols: []string{"tcp"}, Target: "127.0.0.1:2283", Allow: []identity.DeviceID{id.DeviceID()}},
		{Name: "moonlight", Protocols: []string{"tcp", "udp"}, Target: "127.0.0.1:47984-48010", AllowAllTrusted: true}}
	ok.Forwards = []ForwardConfig{{Peer: id.DeviceID(), Service: "immich", Protocols: []string{"tcp"}, Listen: "127.0.0.1:2283"},
		{Peer: id.DeviceID(), Service: "moonlight", Protocols: []string{"tcp", "udp"}, Listen: "localhost:47984-48010"}}
	ok.Bridges = []BridgeConfig{{Name: "minecraft", Port: 4445, Group: "224.0.2.60"}}
	if err := ok.Validate(); err != nil {
		t.Fatal(err)
	}
	for name, mod := range map[string]func(*Config){
		"dup service":      func(c *Config) { c.Services = append(c.Services, c.Services[0]) },
		"bad name":         func(c *Config) { c.Services[0].Name = "Immich" },
		"no protocol":      func(c *Config) { c.Services[0].Protocols = nil },
		"range too big":    func(c *Config) { c.Services[0].Target = "127.0.0.1:1-1000" },
		"reversed range":   func(c *Config) { c.Services[0].Target = "127.0.0.1:20-10" },
		"lan forward":      func(c *Config) { c.Forwards[0].Listen = "192.168.1.2:2283" },
		"overlap":          func(c *Config) { c.Forwards[0].Listen = "127.0.0.1:47990"; c.Forwards[0].Protocols = []string{"udp"} },
		"no peer":          func(c *Config) { c.Forwards[0].Peer = identity.DeviceID{} },
		"discovery port":   func(c *Config) { c.Bridges[0].Port = 21027 },
		"unicast group":    func(c *Config) { c.Bridges[0].Group = "10.0.0.1" },
		"proxy on the LAN": func(c *Config) { c.Proxy.Address = "0.0.0.0:1080" },
	} {
		c := ok.Clone()
		mod(c)
		if c.Validate() == nil {
			t.Errorf("%s: accepted", name)
		}
	}
	if _, a, b, err := ParsePortRange("[::1]:10-12"); err != nil || a != 10 || b != 12 {
		t.Fatal(a, b, err)
	}
}

func TestListenStrictConfig(t *testing.T) {
	if Default().Listen.Strict {
		t.Fatal("strict must default to false")
	}
	path := filepath.Join(t.TempDir(), "config.json")
	c := Default()
	c.Listen.Strict = true
	if err := Save(path, c); err != nil {
		t.Fatal(err)
	}
	got, err := Load(path)
	if err != nil || !got.Listen.Strict {
		t.Fatalf("round trip: strict=%v err=%v", got.Listen.Strict, err)
	}
	// A file without the key (written by v0.1.0) loads as false.
	raw, _ := os.ReadFile(path)
	raw = bytes.Replace(raw, []byte(`"strict": true`), []byte(`"strict": false`), 1)
	var m map[string]any
	if err := json.Unmarshal(raw, &m); err != nil {
		t.Fatal(err)
	}
	delete(m["listen"].(map[string]any), "strict")
	raw, _ = json.Marshal(m)
	os.WriteFile(path, raw, 0o600)
	if got, err := Load(path); err != nil || got.Listen.Strict {
		t.Fatalf("old file: strict=%v err=%v", got.Listen.Strict, err)
	}
	listen := JSONSchema()["properties"].(map[string]any)["listen"].(map[string]any)
	s, ok := listen["properties"].(map[string]any)["strict"].(map[string]any)
	if !ok || s["type"] != "boolean" || s["description"] == "" {
		t.Fatalf("schema listen.strict = %v", s)
	}
}

// A relay URL carries token=<secret>; validation errors must never echo it.
func TestValidationDoesNotEchoRelayToken(t *testing.T) {
	const secret = "s3cretT0ken"
	for _, bad := range []string{
		"relay://relay.example.net:22067/%zz?id=" + testPeer + "&token=" + secret,
		"relay://relay.example.net:bad/?token=" + secret,
		"relay://[::1/?token=" + secret,
	} {
		c := Default()
		c.Relays = []string{bad}
		err := c.Validate()
		if err == nil {
			t.Fatalf("%q accepted", bad)
		}
		if strings.Contains(err.Error(), secret) {
			t.Errorf("error echoes the token: %v", err)
		}
		c = Default()
		c.Peers = []PeerConfig{{DeviceID: testID(t), Addresses: []string{bad}}}
		if err := c.Validate(); err == nil || strings.Contains(err.Error(), secret) {
			t.Errorf("peer address error: %v", err)
		}
	}
	if got := redactSecrets("x?id=1&token=abc&y=2"); got != "x?id=1&token=REDACTED&y=2" {
		t.Errorf("redactSecrets: %q", got)
	}
}

func TestListenURLErrorRedactsToken(t *testing.T) {
	const secret = "s3cr3t-listen-token"
	for _, bad := range []string{
		"quic://0.0.0.0:bad/?token=" + secret,
		"quic://[::1/?token=" + secret,
		"quic://%zz/?token=" + secret,
		"quic://h/?token=" + secret + "\x7f",
	} {
		c := Default()
		c.Listen.Addresses = []string{bad}
		err := c.Validate()
		if err == nil || !strings.Contains(err.Error(), "listen.addresses[0]") {
			t.Fatalf("%q: %v", bad, err)
		}
		if strings.Contains(err.Error(), secret) {
			t.Errorf("error echoes the token: %v", err)
		}
	}
}
