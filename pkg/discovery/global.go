// Copyright (C) 2015 The Syncthing Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.
//
// Adapted from syncthing/lib/discover/global.go for lapis-p2p, 2026: server
// identity (?id=) is verified during the TLS handshake instead of after the
// response, lookups are asynchronous with a per-device cache, announced and
// returned addresses are filtered for routability, and no events/suture deps.

package discovery

import (
	"bytes"
	"cmp"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"slices"
	"strconv"
	"sync"
	"time"

	"github.com/omgitsyasir/lapis-p2p/pkg/events"
	"github.com/omgitsyasir/lapis-p2p/pkg/identity"
	"github.com/omgitsyasir/lapis-p2p/pkg/transport"
)

const (
	defaultReannounce   = 30 * time.Minute
	announceErrorRetry  = 5 * time.Minute
	addressPollInterval = 30 * time.Second
	minAnnounceGap      = 10 * time.Second
	requestTimeout      = 30 * time.Second
	positiveCacheTime   = 5 * time.Minute
	negativeCacheTime   = time.Minute
	maxLookupBody       = 64 << 10
)

// GlobalOptions configures global discovery.
type GlobalOptions struct {
	// Servers are stdiscosrv URLs: https://host[:port]/[?id=<DeviceID>]
	// [&insecure][&noannounce][&nolookup]. id pins the server certificate.
	Servers []string
	Cert    tls.Certificate // our identity: the server derives our DeviceID from it
	// Addresses returns candidate addresses to announce; non-routable ones
	// are filtered out here.
	Addresses func() []string
	// OnDiscovered is called when a lookup returns new addresses. Optional.
	OnDiscovered func(id identity.DeviceID, addrs []string)
	IsTrusted    func(identity.DeviceID) bool
	Bus          *events.Bus
	Logger       *slog.Logger

	// AllowLoopback announces and accepts loopback addresses. Only for tests
	// and single-host setups; never enable it against a real server.
	AllowLoopback bool

	// Test hooks.
	rootCAs      *x509.CertPool
	pollInterval time.Duration
}

type globalServer struct {
	url        string // without options
	id         identity.DeviceID
	insecure   bool
	noAnnounce bool
	noLookup   bool
	client     *http.Client

	mu           sync.Mutex
	lastErr      string
	lastAnnounce time.Time
}

type cacheEntry struct {
	addrs   []string
	expires time.Time // refresh after this
	retryAt time.Time // no lookups before this (Retry-After / errors)
	running bool
}

// Global announces this device to, and looks devices up in,
// stdiscosrv-compatible servers. With no servers it does nothing.
type Global struct {
	opts    GlobalOptions
	servers []*globalServer

	mu    sync.Mutex
	ctx   context.Context
	wg    *sync.WaitGroup
	cache map[identity.DeviceID]*cacheEntry
}

// ParseServer validates a global discovery server URL.
func ParseServer(raw string) (u string, id identity.DeviceID, insecure, noAnnounce, noLookup bool, err error) {
	p, err := url.Parse(raw)
	if err != nil {
		return "", id, false, false, false, err
	}
	q := p.Query()
	if s := q.Get("id"); s != "" {
		if id, err = identity.ParseDeviceID(s); err != nil {
			return "", id, false, false, false, fmt.Errorf("discovery: bad id in %s: %w", raw, err)
		}
	}
	insecure = queryBool(q, "insecure")
	noAnnounce, noLookup = queryBool(q, "noannounce"), queryBool(q, "nolookup")
	if p.Scheme != "https" {
		return "", id, false, false, false, fmt.Errorf("discovery: %s: only https is supported", raw)
	}
	p.RawQuery = ""
	return p.String(), id, insecure, noAnnounce, noLookup, nil
}

func queryBool(q url.Values, key string) bool {
	if _, ok := q[key]; !ok {
		return false
	}
	v := q.Get(key)
	return v == "" || v == "1" || v == "true" || v == "yes"
}

// NewGlobal validates the servers. It never contacts them; Run does.
func NewGlobal(opts GlobalOptions) (*Global, error) {
	if opts.Logger == nil {
		opts.Logger = slog.New(slog.DiscardHandler)
	}
	if opts.Addresses == nil {
		opts.Addresses = func() []string { return nil }
	}
	if opts.IsTrusted == nil {
		opts.IsTrusted = func(identity.DeviceID) bool { return false }
	}
	opts.pollInterval = cmp.Or(opts.pollInterval, addressPollInterval)
	g := &Global{opts: opts, cache: map[identity.DeviceID]*cacheEntry{}}
	for _, raw := range opts.Servers {
		u, id, insecure, noAnn, noLook, err := ParseServer(raw)
		if err != nil {
			return nil, err
		}
		s := &globalServer{url: u, id: id, insecure: insecure, noAnnounce: noAnn, noLookup: noLook}
		s.client = &http.Client{
			Timeout: requestTimeout,
			Transport: &http.Transport{
				Proxy:             http.ProxyFromEnvironment,
				DisableKeepAlives: true, // announcements and lookups are rare
				ForceAttemptHTTP2: true,
				TLSClientConfig:   g.tlsConfig(s),
			},
		}
		g.servers = append(g.servers, s)
	}
	return g, nil
}

func (g *Global) tlsConfig(s *globalServer) *tls.Config {
	cfg := &tls.Config{
		Certificates: []tls.Certificate{g.opts.Cert},
		MinVersion:   tls.VersionTLS12,
		RootCAs:      g.opts.rootCAs,
	}
	switch {
	case !s.id.IsEmpty():
		// Pinned: verify the server's DeviceID before anything is sent.
		cfg.InsecureSkipVerify = true
		cfg.VerifyPeerCertificate = func(raw [][]byte, _ [][]*x509.Certificate) error {
			if len(raw) == 0 {
				return errors.New("discovery: server presented no certificate")
			}
			if got := identity.NewDeviceID(raw[0]); got != s.id {
				return fmt.Errorf("discovery: server id mismatch: expected %s, got %s", s.id, got)
			}
			return nil
		}
	case s.insecure:
		cfg.InsecureSkipVerify = true
	}
	return cfg
}

// Run announces until ctx is done and enables background lookups.
func (g *Global) Run(ctx context.Context) error {
	var wg sync.WaitGroup
	g.mu.Lock()
	g.ctx, g.wg = ctx, &wg
	// Lookups requested before Run started are served now.
	for id, e := range g.cache {
		if !e.running && time.Now().After(e.expires) && time.Now().After(e.retryAt) {
			e.running = true
			wg.Go(func() { g.refresh(ctx, id) })
		}
	}
	g.mu.Unlock()
	defer func() {
		g.mu.Lock()
		g.ctx = nil
		g.mu.Unlock()
		wg.Wait()
	}()
	for _, s := range g.servers {
		if !s.noAnnounce {
			wg.Go(func() { g.announceLoop(ctx, s) })
		}
	}
	<-ctx.Done()
	return nil
}

func (g *Global) announceLoop(ctx context.Context, s *globalServer) {
	var last []byte
	var reannounceAt, retryAt, lastSent time.Time
	poll := time.NewTicker(g.opts.pollInterval)
	defer poll.Stop()
	wait := time.After(time.Second) // first announcement shortly after start
	for {
		select {
		case <-ctx.Done():
			return
		case <-wait:
		case <-poll.C:
		}
		wait = nil
		addrs := g.AnnounceAddresses()
		body, _ := json.Marshal(map[string][]string{"addresses": addrs})
		now := time.Now()
		switch {
		case len(addrs) == 0:
			continue // nothing reachable to announce
		case now.Before(retryAt):
			continue
		case bytes.Equal(body, last) && now.Before(reannounceAt):
			continue
		case !bytes.Equal(body, last) && now.Sub(lastSent) < minAnnounceGap:
			continue // flip-flopping addresses: next poll
		}
		lastSent = now
		next, retry, err := g.announce(ctx, s, body)
		s.mu.Lock()
		if err != nil {
			s.lastErr = err.Error()
			last = nil
			retryAt = now.Add(retry)
		} else {
			s.lastErr, s.lastAnnounce = "", now
			last, reannounceAt = body, now.Add(next)
		}
		s.mu.Unlock()
		if err != nil {
			g.opts.Logger.Debug("global announcement failed", "server", s.url, "err", err)
		} else {
			g.opts.Logger.Debug("announced", "server", s.url, "addresses", addrs)
		}
	}
}

// announce POSTs body; it returns the reannounce interval on success, or
// the retry interval with the error.
func (g *Global) announce(ctx context.Context, s *globalServer, body []byte) (time.Duration, time.Duration, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, s.url, bytes.NewReader(body))
	if err != nil {
		return 0, announceErrorRetry, err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := s.client.Do(req)
	if err != nil {
		return 0, announceErrorRetry, err
	}
	io.Copy(io.Discard, io.LimitReader(resp.Body, maxLookupBody))
	resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode > 299 {
		return 0, headerSeconds(resp, "Retry-After", announceErrorRetry), errors.New(resp.Status)
	}
	return headerSeconds(resp, "Reannounce-After", defaultReannounce), 0, nil
}

func headerSeconds(resp *http.Response, name string, def time.Duration) time.Duration {
	if secs, err := strconv.Atoi(resp.Header.Get(name)); err == nil && secs > 0 {
		return time.Duration(secs) * time.Second
	}
	return def
}

// AnnounceAddresses returns what would be announced now: candidate
// addresses with unspecified hosts (the server substitutes our public IP)
// or routable IPs, plus relay URLs.
func (g *Global) AnnounceAddresses() []string {
	tunnels := tunnelAddrs()
	var out []string
	for _, s := range g.opts.Addresses() {
		if (announceable(s, tunnels) || (g.opts.AllowLoopback && isLoopbackURL(s))) && !slices.Contains(out, s) {
			out = append(out, s)
		}
	}
	slices.Sort(out)
	return out
}

// announceable filters out addresses no one else could reach: loopback,
// link-local, private and CGNAT ranges, tunnel interfaces (e.g. tailscale0)
// and Tailscale's ULA.
func announceable(s string, tunnels []netip.Addr) bool {
	u, err := url.Parse(s)
	if err != nil {
		return false
	}
	if u.Scheme == "relay" {
		return true
	}
	a, err := transport.ParseAddr(s)
	if err != nil || a.Port == 0 {
		return false
	}
	if a.Host == "" {
		return true
	}
	ip, err := netip.ParseAddr(a.Host)
	if err != nil {
		return false // only literal IPs
	}
	ip = ip.Unmap()
	if ip.IsUnspecified() {
		return true
	}
	return routable(ip) && !slices.Contains(tunnels, ip)
}

var (
	cgnat        = netip.MustParsePrefix("100.64.0.0/10")
	tailscaleULA = netip.MustParsePrefix("fd7a:115c:a1e0::/48")
)

func routable(ip netip.Addr) bool {
	return ip.IsGlobalUnicast() && !ip.IsPrivate() && !cgnat.Contains(ip) && !tailscaleULA.Contains(ip)
}

func isLoopbackURL(s string) bool {
	a, err := transport.ParseAddr(s)
	if err != nil {
		return false
	}
	ip, err := netip.ParseAddr(a.Host)
	return err == nil && ip.IsLoopback()
}

// tunnelAddrs lists addresses on point-to-point interfaces (VPN tunnels).
func tunnelAddrs() []netip.Addr {
	ifs, err := net.Interfaces()
	if err != nil {
		return nil
	}
	var out []netip.Addr
	for _, ifi := range ifs {
		if ifi.Flags&net.FlagPointToPoint == 0 {
			continue
		}
		addrs, _ := ifi.Addrs()
		for _, a := range addrs {
			if p, err := netip.ParsePrefix(a.String()); err == nil {
				out = append(out, p.Addr().Unmap())
			}
		}
	}
	return out
}

// Lookup returns cached addresses for id and, if they are stale, starts a
// background refresh (results arrive via OnDiscovered). It never blocks.
func (g *Global) Lookup(id identity.DeviceID) []string {
	if len(g.servers) == 0 {
		return nil
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	e := g.cache[id]
	if e == nil {
		e = &cacheEntry{}
		g.cache[id] = e
	}
	now := time.Now()
	if g.ctx != nil && !e.running && now.After(e.expires) && now.After(e.retryAt) {
		e.running = true
		ctx, wg := g.ctx, g.wg
		wg.Go(func() { g.refresh(ctx, id) })
	}
	return slices.Clone(e.addrs)
}

func (g *Global) refresh(ctx context.Context, id identity.DeviceID) {
	var all []string
	var retry time.Duration
	found := false
	for _, s := range g.servers {
		if s.noLookup {
			continue
		}
		addrs, after, err := g.lookup(ctx, s, id)
		if err != nil {
			retry = max(retry, after)
			g.opts.Logger.Debug("global lookup failed", "server", s.url, "device", id, "err", err)
			continue
		}
		found = true
		for _, a := range addrs {
			if !slices.Contains(all, a) {
				all = append(all, a)
			}
		}
	}
	slices.Sort(all)
	retry = max(retry, time.Second)
	g.mu.Lock()
	e := g.cache[id]
	changed := found && !slices.Equal(e.addrs, all)
	e.running = false
	if found {
		e.addrs, e.expires = all, time.Now().Add(positiveCacheTime)
	} else {
		e.retryAt = time.Now().Add(retry)
	}
	g.mu.Unlock()
	if !changed || len(all) == 0 {
		return
	}
	if g.opts.Bus != nil {
		g.opts.Bus.Publish(events.PeerDiscovered, events.PeerDiscoveredData{
			DeviceID: id.String(), Addresses: all, Source: "global", Trusted: g.opts.IsTrusted(id),
		})
	}
	if g.opts.OnDiscovered != nil {
		g.opts.OnDiscovered(id, all)
	}
}

// lookup queries one server. On failure it returns how long to wait.
func (g *Global) lookup(ctx context.Context, s *globalServer, id identity.DeviceID) ([]string, time.Duration, error) {
	q, _ := url.Parse(s.url)
	q.RawQuery = url.Values{"device": {id.String()}}.Encode()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, q.String(), nil)
	if err != nil {
		return nil, negativeCacheTime, err
	}
	resp, err := s.client.Do(req)
	if err != nil {
		return nil, negativeCacheTime, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, headerSeconds(resp, "Retry-After", negativeCacheTime), errors.New(resp.Status)
	}
	var body struct {
		Addresses []string `json:"addresses"`
	}
	if err := json.NewDecoder(io.LimitReader(resp.Body, maxLookupBody)).Decode(&body); err != nil {
		return nil, negativeCacheTime, err
	}
	var out []string
	for _, a := range body.Addresses {
		if g.usable(a) {
			out = append(out, a)
		}
		if len(out) == maxAddresses {
			break
		}
	}
	return out, 0, nil
}

// usable filters lookup results: known schemes, literal IPs that are not
// loopback/link-local/unspecified/multicast (servers should not return
// those, but nothing guarantees it), relay URLs with a host.
func (g *Global) usable(s string) bool {
	u, err := url.Parse(s)
	if err != nil {
		return false
	}
	if u.Scheme == "relay" {
		_, _, err := net.SplitHostPort(u.Host)
		return err == nil
	}
	a, err := transport.ParseAddr(s)
	if err != nil || a.Port == 0 {
		return false
	}
	ip, err := netip.ParseAddr(a.Host)
	if err != nil {
		return false
	}
	ip = ip.Unmap()
	if ip.IsLoopback() {
		return g.opts.AllowLoopback
	}
	return !ip.IsUnspecified() && !ip.IsMulticast() && !ip.IsLinkLocalUnicast()
}

// ServerStatus describes one global discovery server.
type ServerStatus struct {
	URL          string     `json:"url"`
	Announce     bool       `json:"announce"`
	Lookup       bool       `json:"lookup"`
	LastAnnounce *time.Time `json:"lastAnnounce,omitempty"`
	Error        string     `json:"error,omitempty"`
}

// Status reports each server's announcement state.
func (g *Global) Status() []ServerStatus {
	out := make([]ServerStatus, 0, len(g.servers))
	for _, s := range g.servers {
		s.mu.Lock()
		st := ServerStatus{URL: s.url, Announce: !s.noAnnounce, Lookup: !s.noLookup, Error: s.lastErr}
		if !s.lastAnnounce.IsZero() {
			t := s.lastAnnounce.UTC()
			st.LastAnnounce = &t
		}
		s.mu.Unlock()
		out = append(out, st)
	}
	return out
}
