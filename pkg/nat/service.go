// Copyright (C) 2026 The lapis-p2p Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package nat

import (
	"cmp"
	"context"
	"log/slog"
	"net"
	"net/netip"
	"slices"
	"sync"
	"time"

	"github.com/omgitsyasir/lapis-p2p/pkg/events"
	"github.com/omgitsyasir/lapis-p2p/pkg/transport"
)

// Sockets is what the service needs from the transport.
type Sockets interface {
	QUICFamilies() []string
	PacketConn(family string) net.PacketConn
	ListenAddrs() []string
}

// Options configures a Service.
type Options struct {
	Sockets     Sockets
	STUNServers []string // host[:port]; initial list, empty disables STUN; change with SetSTUNServers
	UPnP        bool
	NATPMP      bool
	Bus         *events.Bus
	Logger      *slog.Logger

	STUNInterval time.Duration // default 90s (keeps the UDP mapping warm)
	Lease        time.Duration // port-mapping lease, default 1h, renewed at half

	// Test hooks.
	gateway  func() (netip.Addr, error) // default: OS default route
	pmpPort  int                        // default 5351
	ssdpAddr string                     // default the SSDP multicast group
	minRenew time.Duration              // floor for lease renewal, default 30s
}

type mapping struct {
	method   string // stun, upnp, natpmp
	protocol string // udp, tcp
	internal netip.AddrPort
	external netip.AddrPort
	expires  time.Time
}

// Service maintains external addresses. It is safe to call its accessors
// before or while Run runs.
type Service struct {
	opts Options

	mu          sync.Mutex
	stun        map[string]netip.AddrPort // family → mapped address
	stunServers []string                  // current list (see SetSTUNServers)
	stunGen     uint64                    // bumped on every effective list change
	stunChanged chan struct{}             // closed and replaced on every effective list change
	mapped      []mapping                 // UPnP / NAT-PMP
	lastSent    []string

	// pubMu makes computing, comparing and publishing the addresses one step,
	// so the last nat.changed is never stale. Taken before mu.
	pubMu sync.Mutex
}

// New returns a NAT service; call Run to start it.
func New(opts Options) *Service {
	if opts.Logger == nil {
		opts.Logger = slog.New(slog.DiscardHandler)
	}
	opts.STUNInterval = cmp.Or(opts.STUNInterval, 90*time.Second)
	opts.Lease = cmp.Or(opts.Lease, time.Hour)
	if opts.gateway == nil {
		opts.gateway = defaultGateway
	}
	opts.pmpPort = cmp.Or(opts.pmpPort, natpmpPort)
	opts.ssdpAddr = cmp.Or(opts.ssdpAddr, ssdpIPv4)
	opts.minRenew = cmp.Or(opts.minRenew, 30*time.Second)
	servers := slices.Clone(opts.STUNServers)
	opts.STUNServers = nil // the live list is Service.stunServers
	return &Service{opts: opts, stun: map[string]netip.AddrPort{}, stunServers: servers, stunChanged: make(chan struct{})}
}

// Run keeps STUN results and port mappings fresh until ctx is done, then
// removes the port mappings it created.
func (s *Service) Run(ctx context.Context) error {
	var wg sync.WaitGroup
	for _, fam := range s.opts.Sockets.QUICFamilies() {
		pc := s.opts.Sockets.PacketConn(fam)
		if pc == nil {
			continue
		}
		// The loop starts its STUN reader only while servers are
		// configured, so a default daemon runs no reader.
		wg.Go(func() { s.stunLoop(ctx, fam, pc) })
	}
	if s.opts.UPnP || s.opts.NATPMP {
		wg.Go(func() { s.mapLoop(ctx) })
	}
	wg.Wait()
	return nil
}

// SetSTUNServers replaces the STUN server list. Running loops re-query at
// once, an in-flight query of the old list is aborted, and an empty list
// drops the STUN results. An unchanged list is a no-op. It is safe before,
// during and after Run.
func (s *Service) SetSTUNServers(servers []string) {
	s.mu.Lock()
	if slices.Equal(servers, s.stunServers) {
		s.mu.Unlock()
		return
	}
	s.stunServers = slices.Clone(servers)
	s.stunGen++
	close(s.stunChanged)
	s.stunChanged = make(chan struct{})
	emptied := len(servers) == 0
	if emptied {
		clear(s.stun)
	}
	s.mu.Unlock()
	if emptied {
		s.publish()
	}
}

func (s *Service) stunSnapshot() (servers []string, gen uint64, changed <-chan struct{}) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.stunServers), s.stunGen, s.stunChanged
}

func (s *Service) stunLoop(ctx context.Context, fam string, pc net.PacketConn) {
	network := cmp.Or(map[string]string{"4": "udp4", "6": "udp6"}[fam], "udp")
	var (
		client     *STUNClient
		readerStop context.CancelFunc
		readerDone chan struct{}
	)
	startReader := func() {
		if client != nil {
			return
		}
		client = NewSTUNClient(pc, network)
		var rctx context.Context
		rctx, readerStop = context.WithCancel(ctx)
		done := make(chan struct{})
		readerDone = done
		go func(c *STUNClient) {
			defer close(done)
			c.Run(rctx)
		}(client)
	}
	stopReader := func() {
		if client == nil {
			return
		}
		readerStop() // cancel before waiting
		<-readerDone
		client = nil
		pc.SetReadDeadline(time.Time{}) // best effort: drop the reader's stale deadline
	}
	defer stopReader()

	for {
		servers, gen, changed := s.stunSnapshot()
		if len(servers) == 0 {
			stopReader()
			select {
			case <-ctx.Done():
				return
			case <-changed:
			}
			continue
		}
		startReader() // before the first query: quic-go drops non-QUIC packets until a reader ran

		// The walk runs under ictx, which a list change cancels at once.
		ictx, icancel := context.WithCancel(ctx)
		watchDone := make(chan struct{})
		watchExit := make(chan struct{})
		go func() {
			defer close(watchExit)
			select {
			case <-changed:
				icancel()
			case <-watchDone:
			}
		}()
		var got netip.AddrPort
		for _, srv := range servers {
			qctx, cancel := context.WithTimeout(ictx, 5*time.Second)
			ap, err := client.Query(qctx, srv)
			cancel()
			if err == nil {
				got = ap
				break
			}
			if ictx.Err() != nil {
				break
			}
			s.opts.Logger.Debug("STUN query failed", "server", srv, "err", err)
		}
		close(watchDone)
		<-watchExit
		icancel()
		if ctx.Err() != nil {
			return
		}

		s.mu.Lock()
		if s.stunGen != gen {
			s.mu.Unlock() // the list changed meanwhile: discard and start over
			continue
		}
		if got.IsValid() {
			s.stun[fam] = got
		} else {
			delete(s.stun, fam)
		}
		s.mu.Unlock()
		s.publish()

		timer := time.NewTimer(s.opts.STUNInterval)
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-changed:
			timer.Stop()
		case <-timer.C:
		}
	}
}

// portMapper is the common shape of the UPnP and NAT-PMP clients.
type portMapper interface {
	ExternalAddress(ctx context.Context) (netip.Addr, error)
	// mapPort returns the granted external port and lease (0 = permanent).
	mapPort(ctx context.Context, protocol string, internal uint16, lease time.Duration) (uint16, time.Duration, error)
	unmapPort(ctx context.Context, protocol string, internal, external uint16) error
	name() string
}

type pmpMapper struct{ *natPMP }

func (p pmpMapper) mapPort(ctx context.Context, proto string, internal uint16, lease time.Duration) (uint16, time.Duration, error) {
	return p.Map(ctx, proto, internal, internal, lease)
}
func (p pmpMapper) unmapPort(ctx context.Context, proto string, internal, _ uint16) error {
	_, _, err := p.Map(ctx, proto, internal, 0, 0) // RFC 6886 §3.4: lifetime 0 deletes
	return err
}
func (pmpMapper) name() string { return "natpmp" }

type upnpMapper struct{ *igd }

func (u upnpMapper) mapPort(ctx context.Context, proto string, internal uint16, lease time.Duration) (uint16, time.Duration, error) {
	granted, err := u.Map(ctx, proto, internal, internal, lease)
	return internal, granted, err
}
func (u upnpMapper) unmapPort(ctx context.Context, proto string, _, external uint16) error {
	return u.Unmap(ctx, proto, external)
}
func (upnpMapper) name() string { return "upnp" }

// mappableListeners returns IPv4 (or unspecified) non-loopback listen ports
// by protocol: there is nothing to map for loopback-only listeners.
func (s *Service) mappableListeners() map[string]uint16 {
	out := map[string]uint16{}
	for _, raw := range s.opts.Sockets.ListenAddrs() {
		a, err := transport.ParseAddr(raw)
		if err != nil || a.Port == 0 {
			continue
		}
		if a.Host != "" {
			ip, err := netip.ParseAddr(a.Host)
			if err != nil || ip.IsLoopback() || (ip.Is6() && !ip.IsUnspecified()) {
				continue
			}
		}
		proto := "udp"
		if a.Scheme == transport.SchemeTCP {
			proto = "tcp"
		}
		out[proto] = uint16(a.Port)
	}
	return out
}

func (s *Service) findMapper(ctx context.Context) portMapper {
	if s.opts.NATPMP {
		if gw, err := s.opts.gateway(); err == nil {
			m := pmpMapper{newNATPMP(netip.AddrPortFrom(gw, uint16(s.opts.pmpPort)))}
			if _, err := m.ExternalAddress(ctx); err == nil {
				return m
			} else {
				s.opts.Logger.Debug("NAT-PMP unavailable", "gateway", gw, "err", err)
			}
		}
	}
	if s.opts.UPnP {
		igds, err := discoverIGDs(ctx, s.opts.ssdpAddr, 3*time.Second)
		if err != nil {
			s.opts.Logger.Debug("UPnP unavailable", "err", err)
			return nil
		}
		for _, g := range igds {
			if _, err := g.ExternalAddress(ctx); err == nil {
				return upnpMapper{g}
			}
		}
	}
	return nil
}

func (s *Service) mapLoop(ctx context.Context) {
	const retry = 5 * time.Minute
	var mapper portMapper
	defer func() {
		if mapper != nil {
			s.unmapAll(mapper)
		}
	}()
	for {
		wait := retry
		ports := s.mappableListeners()
		if len(ports) > 0 {
			if mapper == nil {
				mapper = s.findMapper(ctx)
			}
			if mapper != nil {
				if renew, ok := s.refresh(ctx, mapper, ports); ok {
					wait = renew
				} else {
					mapper = nil // re-discover next time
				}
			}
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(wait):
		}
	}
}

// refresh (re)creates all mappings and returns when to renew them.
func (s *Service) refresh(ctx context.Context, m portMapper, ports map[string]uint16) (time.Duration, bool) {
	ext, err := m.ExternalAddress(ctx)
	if err != nil {
		s.opts.Logger.Info("port mapping: gateway lost", "method", m.name(), "err", err)
		s.setMappings(nil)
		return 0, false
	}
	var out []mapping
	renew := s.opts.Lease / 2
	for _, proto := range []string{"udp", "tcp"} {
		port, ok := ports[proto]
		if !ok {
			continue
		}
		extPort, granted, err := m.mapPort(ctx, proto, port, s.opts.Lease)
		if err != nil {
			s.opts.Logger.Info("port mapping failed", "method", m.name(), "protocol", proto, "port", port, "err", err)
			continue
		}
		mp := mapping{method: m.name(), protocol: proto,
			internal: netip.AddrPortFrom(netip.IPv4Unspecified(), port), external: netip.AddrPortFrom(ext, extPort)}
		if granted > 0 {
			mp.expires = time.Now().Add(granted)
			renew = min(renew, granted/2)
		}
		out = append(out, mp)
	}
	s.setMappings(out)
	return max(renew, s.opts.minRenew), len(out) > 0
}

func (s *Service) unmapAll(m portMapper) {
	s.mu.Lock()
	maps := s.mapped
	s.mu.Unlock()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	for _, mp := range maps {
		if err := m.unmapPort(ctx, mp.protocol, mp.internal.Port(), mp.external.Port()); err != nil {
			s.opts.Logger.Debug("removing port mapping failed", "method", mp.method, "err", err)
		}
	}
	s.setMappings(nil)
}

func (s *Service) setMappings(m []mapping) {
	s.mu.Lock()
	s.mapped = m
	s.mu.Unlock()
	s.publish()
}

// ExternalAddresses returns dialable public addresses: STUN-mapped QUIC
// addresses and port-mapped QUIC/TCP addresses, sorted.
func (s *Service) ExternalAddresses() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []string
	add := func(scheme string, ap netip.AddrPort) {
		u := transport.Addr{Scheme: scheme, Host: ap.Addr().String(), Port: int(ap.Port())}.String()
		if !slices.Contains(out, u) {
			out = append(out, u)
		}
	}
	for _, ap := range s.stun {
		add(transport.SchemeQUIC, ap)
	}
	for _, m := range s.mapped {
		scheme := transport.SchemeQUIC
		if m.protocol == "tcp" {
			scheme = transport.SchemeTCP
		}
		add(scheme, m.external)
	}
	slices.Sort(out)
	return out
}

// PunchAddrs returns the QUIC subset of ExternalAddresses, the addresses a
// peer should aim at when hole punching.
func (s *Service) PunchAddrs() []string {
	var out []string
	for _, a := range s.ExternalAddresses() {
		if addr, err := transport.ParseAddr(a); err == nil && addr.Scheme == transport.SchemeQUIC {
			out = append(out, a)
		}
	}
	return out
}

// Mappings describes current external endpoints for status output.
func (s *Service) Mappings() []events.NATMapping {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := []events.NATMapping{}
	fams := make([]string, 0, len(s.stun))
	for f := range s.stun {
		fams = append(fams, f)
	}
	slices.Sort(fams)
	for _, f := range fams {
		local := ""
		if pc := s.opts.Sockets.PacketConn(f); pc != nil {
			local = pc.LocalAddr().String()
		}
		out = append(out, events.NATMapping{Method: "stun", Protocol: "udp", Internal: local, External: s.stun[f].String()})
	}
	for _, m := range s.mapped {
		nm := events.NATMapping{Method: m.method, Protocol: m.protocol, Internal: m.internal.String(), External: m.external.String()}
		if !m.expires.IsZero() {
			nm.ExpiresAt = m.expires.UTC().Format(time.RFC3339)
		}
		out = append(out, nm)
	}
	return out
}

// publish emits nat.changed when the external address set changed.
func (s *Service) publish() {
	s.pubMu.Lock()
	defer s.pubMu.Unlock()
	addrs := s.ExternalAddresses()
	s.mu.Lock()
	changed := !slices.Equal(addrs, s.lastSent)
	s.lastSent = addrs
	s.mu.Unlock()
	if !changed {
		return
	}
	s.opts.Logger.Info("external addresses changed", "addresses", addrs)
	if addrs == nil {
		addrs = []string{}
	}
	if s.opts.Bus != nil {
		s.opts.Bus.Publish(events.NATChanged, events.NATChangedData{ExternalAddresses: addrs, Mappings: s.Mappings()})
	}
}
