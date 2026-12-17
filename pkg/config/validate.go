// Copyright (C) 2026 The lapis-p2p Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package config

import (
	"errors"
	"fmt"
	"net"
	"net/netip"
	"net/url"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/omgitsyasir/lapis-p2p/pkg/identity"
)

// FieldError is a validation problem at a JSON path such as "mesh.mtu".
type FieldError struct {
	Path    string `json:"path"`
	Message string `json:"message"`
}

func (e *FieldError) Error() string { return e.Path + ": " + e.Message }

// Validate reports every problem found, joined with errors.Join. Each wrapped
// error is a *FieldError.
func (c *Config) Validate() error {
	v := &validator{}
	if c.Version != CurrentVersion {
		v.add("version", "must be %d, got %d", CurrentVersion, c.Version)
	}
	if utf8.RuneCountInString(c.Device.Name) > 64 {
		v.add("device.name", "longer than 64 characters")
	}
	for i, a := range c.Listen.Addresses {
		v.listenURL(fmt.Sprintf("listen.addresses[%d]", i), a)
	}

	l := c.Discovery.Local
	v.multicast("discovery.local.ipv4Group", l.IPv4Group, false)
	v.multicast("discovery.local.ipv6Group", l.IPv6Group, true)
	if l.IntervalSeconds < 5 || l.IntervalSeconds > 3600 {
		v.add("discovery.local.intervalSeconds", "must be between 5 and 3600")
	}
	for i, s := range c.Discovery.Global {
		v.urlScheme(fmt.Sprintf("discovery.global[%d]", i), s, "https")
	}
	for i, s := range c.NAT.STUNServers {
		if _, _, err := splitHostPort(s, false); err != nil {
			v.add(fmt.Sprintf("nat.stunServers[%d]", i), "%v", err)
		}
	}
	for i, s := range c.Relays {
		v.urlScheme(fmt.Sprintf("relays[%d]", i), s, "relay", "dynamic+https")
	}
	for i, s := range c.Rendezvous {
		v.urlScheme(fmt.Sprintf("rendezvous[%d]", i), s, "https", "wss", "tcp", "quic")
	}

	v.httpAPI(c.Control.HTTP)
	v.mesh(c.Mesh)
	v.services(c)
	v.app(c.App)

	seen := map[identity.DeviceID]bool{}
	for i, p := range c.Peers {
		path := fmt.Sprintf("peers[%d]", i)
		if p.DeviceID.IsEmpty() {
			v.add(path+".deviceId", "required")
		} else if seen[p.DeviceID] {
			v.add(path+".deviceId", "duplicate peer %s", p.DeviceID)
		}
		seen[p.DeviceID] = true
		if utf8.RuneCountInString(p.Name) > 64 {
			v.add(path+".name", "longer than 64 characters")
		}
		for j, a := range p.Addresses {
			if a == "dynamic" {
				continue
			}
			v.urlScheme(fmt.Sprintf("%s.addresses[%d]", path, j), a, "quic", "tcp", "relay", "circuit")
		}
		if p.Role != "" && !slices.Contains(Roles, p.Role) {
			v.add(path+".role", "must be one of %s", strings.Join(Roles, ", "))
		}
		if p.IntroducedBy == p.DeviceID && !p.DeviceID.IsEmpty() {
			v.add(path+".introducedBy", "a peer cannot introduce itself")
		}
	}
	if !c.Proxy.Exit.IsEmpty() && !seen[c.Proxy.Exit] {
		v.add("proxy.exit", "%s is not a configured peer", c.Proxy.Exit)
	}
	if r := c.RelayServer; r.MaxCircuitsPerPeer < 1 || r.MaxCircuitsPerPeer > 1024 {
		v.add("relayServer.maxCircuitsPerPeer", "must be between 1 and 1024")
	}
	if c.RelayServer.MaxBytesPerSec < 0 {
		v.add("relayServer.maxBytesPerSec", "must not be negative")
	}
	return errors.Join(v.errs...)
}

type validator struct{ errs []error }

func (v *validator) add(path, format string, args ...any) {
	v.errs = append(v.errs, &FieldError{Path: path, Message: fmt.Sprintf(format, args...)})
}

func (v *validator) listenURL(path, s string) {
	u, err := url.Parse(s)
	if err != nil {
		v.add(path, "invalid URL: %s", urlParseReason(err))
		return
	}
	if u.Scheme != "quic" && u.Scheme != "tcp" {
		v.add(path, "scheme must be quic or tcp, got %q", u.Scheme)
		return
	}
	if _, _, err := splitHostPort(u.Host, true); err != nil {
		v.add(path, "%s", redactSecrets(err.Error()))
	}
}

// urlParseReason is the printable part of a url.Parse error: a *url.Error
// quotes the whole URL, so only its reason is kept, with tokens redacted.
func urlParseReason(err error) string {
	if ue, ok := errors.AsType[*url.Error](err); ok {
		err = ue.Err
	}
	return redactSecrets(err.Error())
}

// tokenParam matches a token=<secret> query parameter (relay URLs carry one).
var tokenParam = regexp.MustCompile(`(?i)([?&;]token=)[^&;\s"]*`)

// RedactSecrets hides relay token values, for text that may reach logs.
func RedactSecrets(s string) string { return redactSecrets(s) }

// redactSecrets hides token values so validation errors never echo them.
func redactSecrets(s string) string { return tokenParam.ReplaceAllString(s, "${1}REDACTED") }

func (v *validator) urlScheme(path, s string, schemes ...string) {
	u, err := url.Parse(s)
	if err != nil {
		v.add(path, "invalid URL: %s", urlParseReason(err))
		return
	}
	for _, sc := range schemes {
		if u.Scheme == sc {
			if u.Host == "" {
				v.add(path, "missing host")
			}
			return
		}
	}
	v.add(path, "scheme must be one of %s, got %q", strings.Join(schemes, ", "), u.Scheme)
}

func (v *validator) multicast(path, s string, want6 bool) {
	host, port, err := splitHostPort(s, false)
	if err != nil {
		v.add(path, "%v", err)
		return
	}
	ip, err := netip.ParseAddr(host)
	if err != nil {
		v.add(path, "invalid IP %q", host)
		return
	}
	switch {
	case !ip.IsMulticast():
		v.add(path, "%s is not a multicast address", ip)
	case want6 != ip.Is6():
		v.add(path, "wrong address family")
	}
	if port == syncthingDiscoveryPort {
		v.add(path, "port %d is Syncthing's local discovery port", port)
	}
}

func (v *validator) httpAPI(h HTTPAPIConfig) {
	host, _, err := splitHostPort(h.Address, true)
	if err != nil {
		v.add("control.http.address", "%v", err)
		return
	}
	if host == "localhost" {
		return
	}
	ip, err := netip.ParseAddr(host)
	if err != nil || !ip.IsLoopback() {
		v.add("control.http.address", "must be a loopback address, got %q", host)
	}
}

func (v *validator) mesh(m MeshConfig) {
	p6, err := netip.ParsePrefix(m.IPv6Prefix)
	switch {
	case err != nil:
		v.add("mesh.ipv6Prefix", "%v", err)
	case !p6.Addr().Is6() || p6.Addr().Is4In6():
		v.add("mesh.ipv6Prefix", "must be an IPv6 prefix")
	case p6.Bits() != 48:
		v.add("mesh.ipv6Prefix", "must be a /48")
	case p6 != p6.Masked():
		v.add("mesh.ipv6Prefix", "host bits set; did you mean %s?", p6.Masked())
	case !netip.MustParsePrefix("fc00::/7").Contains(p6.Addr()):
		v.add("mesh.ipv6Prefix", "must be a unique local address (fc00::/7)")
	case p6.Overlaps(netip.MustParsePrefix(tailscaleULAPrefix)):
		v.add("mesh.ipv6Prefix", "overlaps Tailscale's %s", tailscaleULAPrefix)
	}

	p4, err := netip.ParsePrefix(m.IPv4CIDR)
	switch {
	case err != nil:
		v.add("mesh.ipv4Cidr", "%v", err)
	case !p4.Addr().Is4():
		v.add("mesh.ipv4Cidr", "must be an IPv4 prefix")
	case p4.Bits() < 8 || p4.Bits() > 24:
		v.add("mesh.ipv4Cidr", "prefix length must be between 8 and 24")
	case p4 != p4.Masked():
		v.add("mesh.ipv4Cidr", "host bits set; did you mean %s?", p4.Masked())
	}

	if m.MTU < 1280 || m.MTU > 9000 {
		v.add("mesh.mtu", "must be between 1280 (IPv6 minimum) and 9000")
	}
}

// splitHostPort splits host:port. allowZero permits port 0 (ephemeral).
func splitHostPort(s string, allowZero bool) (host string, port int, err error) {
	h, p, err := net.SplitHostPort(s)
	if err != nil {
		return "", 0, fmt.Errorf("invalid host:port %q", s)
	}
	n, err := strconv.Atoi(p)
	if err != nil || n < 0 || n > 65535 || (n == 0 && !allowZero) {
		return "", 0, fmt.Errorf("invalid port in %q", s)
	}
	return h, n, nil
}
