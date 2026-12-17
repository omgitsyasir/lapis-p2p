// Copyright (C) 2026 The lapis-p2p Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package config

import (
	"cmp"
	"errors"
	"fmt"
	"net"
	"net/netip"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/omgitsyasir/lapis-p2p/pkg/identity"
)

// ServiceConfig is a local endpoint this device exposes to peers.
type ServiceConfig struct {
	Name            string              `json:"name" desc:"Service name: a DNS label (a-z, 0-9, '-'), also used as <service>.<peer>.lapis by the proxy."`
	Protocols       []string            `json:"protocols" desc:"tcp and/or udp."`
	Target          string              `json:"target" desc:"Local endpoint host:port, or host:first-last for a port range (max 256 ports)."`
	Allow           []identity.DeviceID `json:"allow" desc:"Peers allowed to use the service."`
	AllowAllTrusted bool                `json:"allowAllTrusted,omitempty" desc:"Allow every trusted peer (overrides allow)."`
	Mode            string              `json:"mode,omitempty" enum:"stream,datagram" desc:"UDP delivery announced to peers as the default for their forwards: stream (reliable, ordered; the default) or datagram (unreliable QUIC datagrams, no head-of-line blocking)."`
}

// UDP delivery modes of services and forwards.
const (
	ModeStream   = "stream"
	ModeDatagram = "datagram"
)

// Allows reports whether id may use the service. id must be a trusted peer.
func (s ServiceConfig) Allows(id identity.DeviceID) bool {
	return s.AllowAllTrusted || slices.Contains(s.Allow, id)
}

// ForwardConfig is a persisted local port forward to a peer's service
// (lapis-p2p connect --persist).
type ForwardConfig struct {
	Peer                  identity.DeviceID `json:"peer"`
	Service               string            `json:"service"`
	Protocols             []string          `json:"protocols" desc:"tcp and/or udp."`
	Listen                string            `json:"listen" desc:"Loopback host:port or host:first-last; port i forwards to the service's port i."`
	ConnectTimeoutSeconds int               `json:"connectTimeoutSeconds,omitempty" desc:"How long a local connection waits for the peer to connect (on-demand dial); default 30."`
	Mode                  string            `json:"mode,omitempty" enum:"stream,datagram" desc:"UDP delivery: stream (reliable, ordered) or datagram (unreliable QUIC datagrams; falls back to the stream over TCP and relays). Default: what the service announces, else stream."`
}

// BridgeConfig relays UDP broadcast/multicast discovery traffic on one port
// between this device's LAN and peers.
type BridgeConfig struct {
	Name   string              `json:"name" desc:"Bridge name (a DNS label); peers bridge packets between bridges of the same name."`
	Port   int                 `json:"port" desc:"UDP port local apps broadcast to and listen on."`
	Group  string              `json:"group,omitempty" desc:"Optional IPv4 multicast group to join and inject to instead of broadcast."`
	Inject string              `json:"inject,omitempty" desc:"Address remote packets are sent to locally; default 255.255.255.255 (or group)."`
	Peers  []identity.DeviceID `json:"peers" desc:"Peers to bridge with; empty means every connected trusted peer."`
}

// ProxyConfig configures the local SOCKS5 / HTTP CONNECT proxy (proxy build tag).
type ProxyConfig struct {
	Enabled bool   `json:"enabled" desc:"Serve SOCKS5 and HTTP proxy requests for <peer>.lapis names and mesh addresses (requires the proxy build tag)."`
	Address string `json:"address" desc:"Loopback listen address; SOCKS5 and HTTP share the port."`
	// Exit is the active exit peer (lapis-p2p exit use).
	Exit identity.DeviceID `json:"exit,omitzero" desc:"Peer whose exit node carries proxy traffic for destinations outside the mesh (DNS is resolved there). Empty: such destinations are refused."`
}

// ShareConfig is a local file or directory peers may pull.
type ShareConfig struct {
	Name            string              `json:"name" desc:"Share name (a DNS label); peers pull <name> or <name>/<path inside>."`
	Path            string              `json:"path" desc:"Absolute path of the shared file or directory."`
	Allow           []identity.DeviceID `json:"allow" desc:"Peers allowed to pull."`
	AllowAllTrusted bool                `json:"allowAllTrusted,omitempty" desc:"Allow every trusted peer (overrides allow)."`
}

// Allows reports whether id may pull from the share. id must be a trusted peer.
func (s ShareConfig) Allows(id identity.DeviceID) bool {
	return s.AllowAllTrusted || slices.Contains(s.Allow, id)
}

// TransferConfig configures file transfers.
type TransferConfig struct {
	Directory         string                `json:"directory,omitempty" desc:"Where received transfers are written; default <state dir>/received."`
	Routes            []TransferRouteConfig `json:"routes" desc:"Receiver routes: a tagged offer from an admitted trusted peer is saved in the route directory (and accepted without asking with autoAccept). Tags are chosen by the sender; a route only selects a directory."`
	KeepFinishedHours int                   `json:"keepFinishedHours" desc:"How long finished, failed, cancelled and rejected transfers are remembered, in hours (0-87600; 0: 168)."`
	MaxFinished       int                   `json:"maxFinished" desc:"Most finished transfers remembered; the oldest are forgotten first (0-1000000; 0: 10000)."`
}

// Retention defaults and limits of finished transfer records.
const (
	DefaultKeepFinishedHours = 168
	MaxKeepFinishedHours     = 87600
	DefaultMaxFinished       = 10000
	MaxMaxFinished           = 1000000
)

// KeepFinished is how long finished transfer records are kept.
func (t TransferConfig) KeepFinished() time.Duration {
	return time.Duration(cmp.Or(t.KeepFinishedHours, DefaultKeepFinishedHours)) * time.Hour
}

// MaxFinishedRecords is the most finished transfer records kept.
func (t TransferConfig) MaxFinishedRecords() int { return cmp.Or(t.MaxFinished, DefaultMaxFinished) }

// TransferRouteConfig saves tagged offers of the listed peers in one
// directory. It grants nothing else.
type TransferRouteConfig struct {
	Tag             string              `json:"tag" desc:"Offer tag this route applies to (a-z, 0-9, '.', '_', '-', max 64); unique."`
	Directory       string              `json:"directory" desc:"Absolute destination directory, without '..' elements and outside the profile's own files."`
	AutoAccept      bool                `json:"autoAccept,omitempty" desc:"Accept matching offers without asking, unless the peer's overrides.autoAcceptTransfers is false."`
	FromPeers       []identity.DeviceID `json:"fromPeers" desc:"Trusted peers the route applies to."`
	AllowAllTrusted bool                `json:"allowAllTrusted,omitempty" desc:"Apply to every trusted peer, restricted and introduced ones included (overrides fromPeers)."`
}

var transferTagRe = regexp.MustCompile(`^[a-z0-9][a-z0-9._-]{0,63}$`)

// ValidTransferTag reports whether s can tag a transfer.
func ValidTransferTag(s string) bool { return transferTagRe.MatchString(s) }

// ErrTransferRouteNotFound is returned when removing a route that does not exist.
var ErrTransferRouteNotFound = errors.New("no such transfer route")

func (c *Config) transferRouteIndex(tag string) int {
	return slices.IndexFunc(c.Transfer.Routes, func(r TransferRouteConfig) bool { return r.Tag == tag })
}

// SetTransferRoute adds r, or replaces in place the route with r.Tag; it
// returns a copy.
func (c *Config) SetTransferRoute(r TransferRouteConfig) *Config {
	r.FromPeers = append([]identity.DeviceID{}, r.FromPeers...)
	out := c.Clone()
	if i := out.transferRouteIndex(r.Tag); i >= 0 {
		out.Transfer.Routes[i] = r
	} else {
		out.Transfer.Routes = append(out.Transfer.Routes, r)
	}
	return out
}

// RemoveTransferRoute removes a route by tag; it returns a copy.
func (c *Config) RemoveTransferRoute(tag string) (*Config, error) {
	out := c.Clone()
	i := out.transferRouteIndex(tag)
	if i < 0 {
		return nil, fmt.Errorf("%w: %q", ErrTransferRouteNotFound, tag)
	}
	out.Transfer.Routes = slices.Delete(out.Transfer.Routes, i, i+1)
	return out, nil
}

// MatchTransferRoute returns the route for an offer tagged tag from id. ok
// requires a trusted id that the route admits; autoAccept is false when the
// peer's overrides deny auto-accept.
func (c *Config) MatchTransferRoute(tag string, id identity.DeviceID) (route TransferRouteConfig, autoAccept, ok bool) {
	i := c.transferRouteIndex(tag)
	if tag == "" || i < 0 || !c.Permissions(id).Trusted {
		return TransferRouteConfig{}, false, false
	}
	route = c.Transfer.Routes[i]
	if !route.AllowAllTrusted && !slices.Contains(route.FromPeers, id) {
		return TransferRouteConfig{}, false, false
	}
	autoAccept = route.AutoAccept
	if p, found := c.Peer(id); found && p.Overrides != nil && p.Overrides.AutoAcceptTransfers != nil && !*p.Overrides.AutoAcceptTransfers {
		autoAccept = false
	}
	return route, autoAccept, true
}

// DefaultProxyAddress is below the transport's random port range [20000,60000).
const DefaultProxyAddress = "127.0.0.1:19080"

var labelRe = regexp.MustCompile(`^[a-z0-9]([a-z0-9-]{0,61}[a-z0-9])?$`)

// ValidName reports whether s can name a service or bridge.
func ValidName(s string) bool { return labelRe.MatchString(s) }

// MaxPortRange is the largest number of ports one service or forward spans.
const MaxPortRange = 256

// ParsePortRange parses host:port or host:first-last.
func ParsePortRange(s string) (host string, first, last uint16, err error) {
	h, p, err := net.SplitHostPort(s)
	if err != nil {
		return "", 0, 0, fmt.Errorf("invalid host:port %q", s)
	}
	lo, hi, isRange := strings.Cut(p, "-")
	a, err1 := strconv.Atoi(lo)
	b := a
	var err2 error
	if isRange {
		b, err2 = strconv.Atoi(hi)
	}
	if err1 != nil || err2 != nil || a < 0 || b > 65535 || b < a || (isRange && a == 0) {
		return "", 0, 0, fmt.Errorf("invalid port or range in %q", s)
	}
	if b-a+1 > MaxPortRange {
		return "", 0, 0, fmt.Errorf("port range in %q spans more than %d ports", s, MaxPortRange)
	}
	return h, uint16(a), uint16(b), nil
}

func isLoopbackHost(h string) bool {
	if h == "localhost" {
		return true
	}
	ip, err := netip.ParseAddr(h)
	return err == nil && ip.IsLoopback()
}

func (v *validator) protocols(path string, ps []string) {
	if len(ps) == 0 {
		v.add(path, "at least one of tcp, udp")
	}
	for i, p := range ps {
		if p != "tcp" && p != "udp" {
			v.add(fmt.Sprintf("%s[%d]", path, i), "must be tcp or udp")
		} else if slices.Index(ps, p) != i {
			v.add(fmt.Sprintf("%s[%d]", path, i), "duplicate")
		}
	}
}

func (v *validator) mode(path, mode string, protos []string) {
	switch mode {
	case "", ModeStream:
	case ModeDatagram:
		if !slices.Contains(protos, "udp") {
			v.add(path, "datagram mode needs udp")
		}
	default:
		v.add(path, "must be stream or datagram")
	}
}

func (v *validator) services(c *Config) {
	names := map[string]bool{}
	for i, s := range c.Services {
		path := fmt.Sprintf("services[%d]", i)
		if !ValidName(s.Name) {
			v.add(path+".name", "must be a DNS label (a-z, 0-9, '-', max 63)")
		} else if names[s.Name] {
			v.add(path+".name", "duplicate service %q", s.Name)
		}
		names[s.Name] = true
		v.protocols(path+".protocols", s.Protocols)
		v.mode(path+".mode", s.Mode, s.Protocols)
		if _, first, _, err := ParsePortRange(s.Target); err != nil {
			v.add(path+".target", "%v", err)
		} else if first == 0 {
			v.add(path+".target", "port 0 is not a target")
		}
		for j, id := range s.Allow {
			if id.IsEmpty() {
				v.add(fmt.Sprintf("%s.allow[%d]", path, j), "empty device ID")
			}
		}
	}

	type bound struct {
		proto string
		port  uint16
	}
	used := map[bound]string{}
	for i, f := range c.Forwards {
		path := fmt.Sprintf("forwards[%d]", i)
		if f.Peer.IsEmpty() {
			v.add(path+".peer", "required")
		}
		if !ValidName(f.Service) {
			v.add(path+".service", "must be a DNS label")
		}
		v.protocols(path+".protocols", f.Protocols)
		v.mode(path+".mode", f.Mode, f.Protocols)
		host, first, last, err := ParsePortRange(f.Listen)
		switch {
		case err != nil:
			v.add(path+".listen", "%v", err)
		case !isLoopbackHost(host):
			v.add(path+".listen", "must be a loopback address, got %q", host)
		case first == 0 && last != 0:
			v.add(path+".listen", "port 0 cannot start a range")
		case first == 0:
			// ephemeral port: cannot collide
		default:
			for p := int(first); p <= int(last); p++ {
				for _, proto := range f.Protocols {
					b := bound{proto, uint16(p)}
					if other, ok := used[b]; ok {
						v.add(path+".listen", "%s port %d already used by %s", proto, p, other)
					}
					used[b] = path
				}
			}
		}
		if f.ConnectTimeoutSeconds < 0 || f.ConnectTimeoutSeconds > 3600 {
			v.add(path+".connectTimeoutSeconds", "must be between 0 and 3600")
		}
	}

	bnames := map[string]bool{}
	for i, b := range c.Bridges {
		path := fmt.Sprintf("bridges[%d]", i)
		if !ValidName(b.Name) {
			v.add(path+".name", "must be a DNS label")
		} else if bnames[b.Name] {
			v.add(path+".name", "duplicate bridge %q", b.Name)
		}
		bnames[b.Name] = true
		if b.Port < 1 || b.Port > 65535 {
			v.add(path+".port", "must be 1-65535")
		} else if b.Port == syncthingDiscoveryPort || b.Port == 24827 {
			v.add(path+".port", "port %d is used by peer discovery", b.Port)
		}
		if b.Group != "" {
			if ip, err := netip.ParseAddr(b.Group); err != nil || !ip.Is4() || !ip.IsMulticast() {
				v.add(path+".group", "must be an IPv4 multicast address")
			}
		}
		if b.Inject != "" {
			if _, err := netip.ParseAddr(b.Inject); err != nil {
				v.add(path+".inject", "must be an IP address")
			}
		}
	}

	snames := map[string]bool{}
	for i, s := range c.Shares {
		path := fmt.Sprintf("shares[%d]", i)
		if !ValidName(s.Name) {
			v.add(path+".name", "must be a DNS label")
		} else if snames[s.Name] {
			v.add(path+".name", "duplicate share %q", s.Name)
		}
		snames[s.Name] = true
		if !filepath.IsAbs(s.Path) {
			v.add(path+".path", "must be an absolute path")
		}
		for j, id := range s.Allow {
			if id.IsEmpty() {
				v.add(fmt.Sprintf("%s.allow[%d]", path, j), "empty device ID")
			}
		}
	}
	v.transfer(c.Transfer)

	if c.Proxy.Address == "" {
		return // normalized to DefaultProxyAddress
	}
	host, _, err := splitHostPort(c.Proxy.Address, true)
	switch {
	case err != nil:
		v.add("proxy.address", "%v", err)
	case !isLoopbackHost(host):
		v.add("proxy.address", "must be a loopback address, got %q", host)
	}
}

func (v *validator) transfer(t TransferConfig) {
	if t.Directory != "" && !filepath.IsAbs(t.Directory) {
		v.add("transfer.directory", "must be an absolute path")
	}
	tags := map[string]bool{}
	for i, r := range t.Routes {
		path := fmt.Sprintf("transfer.routes[%d]", i)
		if !ValidTransferTag(r.Tag) {
			v.add(path+".tag", "must be a-z, 0-9, '.', '_' or '-', starting with a letter or digit, max 64")
		} else if tags[r.Tag] {
			v.add(path+".tag", "duplicate route %q", r.Tag)
		}
		tags[r.Tag] = true
		switch {
		case !filepath.IsAbs(r.Directory):
			v.add(path+".directory", "must be an absolute path")
		case slices.Contains(strings.Split(filepath.ToSlash(r.Directory), "/"), ".."):
			v.add(path+".directory", "must not contain '..'")
		}
		for j, id := range r.FromPeers {
			if id.IsEmpty() {
				v.add(fmt.Sprintf("%s.fromPeers[%d]", path, j), "empty device ID")
			}
		}
	}
	if t.KeepFinishedHours < 0 || t.KeepFinishedHours > MaxKeepFinishedHours {
		v.add("transfer.keepFinishedHours", "must be between 0 and %d", MaxKeepFinishedHours)
	}
	if t.MaxFinished < 0 || t.MaxFinished > MaxMaxFinished {
		v.add("transfer.maxFinished", "must be between 0 and %d", MaxMaxFinished)
	}
}

// ErrServiceNotFound is returned when editing a service that does not exist.
var ErrServiceNotFound = errors.New("no such service")

// SetService adds or replaces the service with s.Name; it returns a copy.
func (c *Config) SetService(s ServiceConfig) *Config {
	out := c.Clone()
	if i := slices.IndexFunc(out.Services, func(o ServiceConfig) bool { return o.Name == s.Name }); i >= 0 {
		out.Services[i] = s
	} else {
		out.Services = append(out.Services, s)
	}
	return out
}

// RemoveService removes a service by name; it returns a copy.
func (c *Config) RemoveService(name string) (*Config, error) {
	out := c.Clone()
	i := slices.IndexFunc(out.Services, func(o ServiceConfig) bool { return o.Name == name })
	if i < 0 {
		return nil, fmt.Errorf("%w: %q", ErrServiceNotFound, name)
	}
	out.Services = slices.Delete(out.Services, i, i+1)
	return out, nil
}

// Share errors returned by the typed share edits.
var (
	ErrShareExists   = errors.New("share already exists")
	ErrShareNotFound = errors.New("no such share")
)

func (c *Config) shareIndex(name string) int {
	return slices.IndexFunc(c.Shares, func(s ShareConfig) bool { return s.Name == name })
}

// AddShare adds s and returns a copy. A share of the same name is an
// ErrShareExists unless replace is set, which overwrites it in place.
func (c *Config) AddShare(s ShareConfig, replace bool) (*Config, error) {
	s.Allow = append([]identity.DeviceID{}, s.Allow...)
	out := c.Clone()
	switch i := out.shareIndex(s.Name); {
	case i < 0:
		out.Shares = append(out.Shares, s)
	case replace:
		out.Shares[i] = s
	default:
		return nil, fmt.Errorf("%w: %q", ErrShareExists, s.Name)
	}
	return out, nil
}

// RemoveShare removes a share by name; it returns a copy.
func (c *Config) RemoveShare(name string) (*Config, error) {
	out := c.Clone()
	i := out.shareIndex(name)
	if i < 0 {
		return nil, fmt.Errorf("%w: %q", ErrShareNotFound, name)
	}
	out.Shares = slices.Delete(out.Shares, i, i+1)
	return out, nil
}

// EditShareAllow adds peers to and removes peers from a share's allow list.
// Adding a listed peer and removing an unlisted one do nothing. It returns a
// copy of the config and the edited share.
func (c *Config) EditShareAllow(name string, add, remove []identity.DeviceID) (*Config, ShareConfig, error) {
	out := c.Clone()
	i := out.shareIndex(name)
	if i < 0 {
		return nil, ShareConfig{}, fmt.Errorf("%w: %q", ErrShareNotFound, name)
	}
	out.Shares[i].Allow = editAllow(out.Shares[i].Allow, add, remove)
	return out, out.Shares[i], nil
}

// EditServiceAllow is EditShareAllow for an exposed service.
func (c *Config) EditServiceAllow(name string, add, remove []identity.DeviceID) (*Config, ServiceConfig, error) {
	out := c.Clone()
	i := slices.IndexFunc(out.Services, func(s ServiceConfig) bool { return s.Name == name })
	if i < 0 {
		return nil, ServiceConfig{}, fmt.Errorf("%w: %q", ErrServiceNotFound, name)
	}
	out.Services[i].Allow = editAllow(out.Services[i].Allow, add, remove)
	return out, out.Services[i], nil
}

// editAllow returns a new, non-nil list: list without remove, then the
// entries of add it does not hold yet.
func editAllow(list, add, remove []identity.DeviceID) []identity.DeviceID {
	out := []identity.DeviceID{}
	for _, id := range list {
		if !slices.Contains(remove, id) {
			out = append(out, id)
		}
	}
	for _, id := range add {
		if !slices.Contains(out, id) {
			out = append(out, id)
		}
	}
	return out
}
