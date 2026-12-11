// Copyright (C) 2014 The Syncthing Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.
//
// Adapted from syncthing/lib/discover/local.go for lapis-p2p, 2026: our own
// magic and JSON packet format instead of protobuf, multicast on both address
// families, typed events, loopback-address filtering, and expiry events.

// Package discovery finds peers' addresses. Local discovery announces this
// device on LAN multicast groups that are distinct from Syncthing's
// (239.192.152.149:24827 and [ff12::4c50:3250]:24827 by default) with a
// distinct magic, so the two never see each other's packets as valid.
package discovery

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"log/slog"
	"math/rand/v2"
	"net"
	"net/netip"
	"slices"
	"sync"
	"time"

	"github.com/omgitsyasir/lapis-p2p/pkg/events"
	"github.com/omgitsyasir/lapis-p2p/pkg/identity"
	"github.com/omgitsyasir/lapis-p2p/pkg/transport"
)

const (
	// Magic starts every lapis-p2p announcement: "LP2P".
	Magic uint32 = 0x4C503250
	// PacketVersion follows the magic.
	PacketVersion byte = 1

	maxPacket    = 1400
	maxAddresses = 16
	// expiryFactor × interval without an announcement marks a device lost.
	expiryFactor = 3
)

// announcement is the JSON body after magic and version.
type announcement struct {
	ID        identity.DeviceID `json:"id"`
	Addresses []string          `json:"addresses"`
	Instance  int64             `json:"instance"`
	// Pair is the room tag of an open LAN pairing session (pkg/pairing), so
	// a device entering the code can find us. Optional; ignored by older
	// receivers.
	Pair string `json:"pair,omitempty"`
}

// Options configures Local.
type Options struct {
	Self      identity.DeviceID
	IPv4Group string // empty disables IPv4
	IPv6Group string // empty disables IPv6
	Interval  time.Duration
	// Addresses returns our current listen URLs. Unspecified hosts
	// (0.0.0.0, ::) are announced as-is, and receivers substitute the source
	// address of the packet; concrete interface addresses are added too.
	Addresses func() []string
	// IsTrusted marks discovered devices as trusted in events. Optional.
	IsTrusted func(identity.DeviceID) bool
	// OnDiscovered is called for a new or restarted device. Optional.
	OnDiscovered func(id identity.DeviceID, addrs []string)
	Bus          *events.Bus
	Logger       *slog.Logger

	beacons []beacon // injected by tests
}

// Entry is a cached LAN device.
type Entry struct {
	DeviceID   identity.DeviceID `json:"deviceId"`
	Addresses  []string          `json:"addresses"`
	InstanceID int64             `json:"instanceId"`
	LastSeen   time.Time         `json:"lastSeen"`
	PairTag    string            `json:"pairTag,omitempty" desc:"Set while the device has a LAN pairing session open."`
}

// Local runs LAN multicast discovery.
type Local struct {
	opts     Options
	instance int64
	force    chan struct{}

	mu      sync.Mutex
	cache   map[identity.DeviceID]*Entry
	pairTag string
}

// pairInterval is the announcement interval while a pairing session is open.
const pairInterval = 2 * time.Second

// SetPairTag starts (tag != "") or stops advertising a pairing room tag and
// announces immediately.
func (l *Local) SetPairTag(tag string) {
	l.mu.Lock()
	l.pairTag = tag
	l.mu.Unlock()
	select {
	case l.force <- struct{}{}:
	default:
	}
}

// FindPair returns devices currently advertising tag.
func (l *Local) FindPair(tag string) []Entry {
	var out []Entry
	for _, e := range l.Entries() {
		if tag != "" && e.PairTag == tag {
			out = append(out, e)
		}
	}
	return out
}

// NewLocal returns a LAN discovery service. Call Run to start it.
func NewLocal(opts Options) *Local {
	if opts.Interval <= 0 {
		opts.Interval = 30 * time.Second
	}
	if opts.Logger == nil {
		opts.Logger = slog.New(slog.DiscardHandler)
	}
	if opts.Addresses == nil {
		opts.Addresses = func() []string { return nil }
	}
	if opts.IsTrusted == nil {
		opts.IsTrusted = func(identity.DeviceID) bool { return false }
	}
	return &Local{
		opts:     opts,
		instance: rand.Int64(),
		force:    make(chan struct{}, 1),
		cache:    map[identity.DeviceID]*Entry{},
	}
}

// Run announces and listens until ctx is done. Missing multicast support is
// logged, not fatal: the daemon keeps working with static addresses.
func (l *Local) Run(ctx context.Context) error {
	beacons := l.opts.beacons
	if beacons == nil {
		for _, g := range []string{l.opts.IPv4Group, l.opts.IPv6Group} {
			if g == "" {
				continue
			}
			b, err := newMulticast(g)
			if err != nil {
				l.opts.Logger.Warn("LAN discovery unavailable on group", "group", g, "err", err)
				continue
			}
			beacons = append(beacons, b)
		}
	}
	if len(beacons) == 0 {
		<-ctx.Done()
		return nil
	}
	ctx, cancel := context.WithCancel(ctx)
	var wg sync.WaitGroup
	defer func() {
		cancel()
		for _, b := range beacons {
			b.Close()
		}
		wg.Wait()
	}()
	for _, b := range beacons {
		wg.Go(func() { l.recvLoop(ctx, b) })
	}

	timer := time.NewTimer(l.opts.Interval)
	defer timer.Stop()
	for {
		l.announce(beacons)
		l.expire()
		l.mu.Lock()
		wait := l.opts.Interval
		if l.pairTag != "" {
			wait = min(wait, pairInterval)
		}
		l.mu.Unlock()
		timer.Reset(wait)
		select {
		case <-ctx.Done():
			return nil
		case <-timer.C:
		case <-l.force:
		}
	}
}

// Lookup returns the cached addresses of id, freshest-source first.
func (l *Local) Lookup(id identity.DeviceID) []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	if e, ok := l.cache[id]; ok {
		return slices.Clone(e.Addresses)
	}
	return nil
}

// Entries returns all cached devices.
func (l *Local) Entries() []Entry {
	l.mu.Lock()
	defer l.mu.Unlock()
	out := make([]Entry, 0, len(l.cache))
	for _, e := range l.cache {
		c := *e
		c.Addresses = slices.Clone(e.Addresses)
		out = append(out, c)
	}
	return out
}

func (l *Local) announce(beacons []beacon) {
	pkt, ok := l.packet()
	if !ok {
		return
	}
	for _, b := range beacons {
		if err := b.Send(pkt); err != nil {
			l.opts.Logger.Debug("LAN announcement failed", "err", err)
		}
	}
}

func (l *Local) packet() ([]byte, bool) {
	addrs := ExpandAddresses(l.opts.Addresses())
	if len(addrs) == 0 {
		return nil, false
	}
	for {
		l.mu.Lock()
		tag := l.pairTag
		l.mu.Unlock()
		body, err := json.Marshal(announcement{ID: l.opts.Self, Addresses: addrs, Instance: l.instance, Pair: tag})
		if err != nil {
			return nil, false
		}
		if 5+len(body) <= maxPacket || len(addrs) == 1 {
			pkt := make([]byte, 5, 5+len(body))
			binary.BigEndian.PutUint32(pkt, Magic)
			pkt[4] = PacketVersion
			return append(pkt, body...), true
		}
		addrs = addrs[:len(addrs)-1]
	}
}

// ExpandAddresses keeps every listen URL and, for unspecified hosts, adds the
// concrete addresses of active non-loopback interfaces of the same family.
func ExpandAddresses(listen []string) []string {
	var out []string
	add := func(s string) {
		if !slices.Contains(out, s) {
			out = append(out, s)
		}
	}
	local := interfaceAddrs()
	for _, s := range listen {
		a, err := transport.ParseAddr(s)
		if err != nil || a.Port == 0 {
			continue
		}
		add(a.String())
		ip, err := netip.ParseAddr(a.Host)
		if a.Host != "" && (err != nil || !ip.IsUnspecified()) {
			continue
		}
		for _, lip := range local {
			if lip.IsLoopback() || lip.IsLinkLocalUnicast() {
				continue
			}
			if a.Host == "0.0.0.0" && !lip.Is4() {
				continue
			}
			add(transport.Addr{Scheme: a.Scheme, Host: lip.String(), Port: a.Port}.String())
		}
	}
	return out
}

// interfaceAddrs lists IPs on up, non-point-to-point interfaces.
func interfaceAddrs() []netip.Addr {
	var out []netip.Addr
	for _, ifi := range multicastInterfaces() {
		addrs, err := ifi.Addrs()
		if err != nil {
			continue
		}
		for _, a := range addrs {
			if pfx, err := netip.ParsePrefix(a.String()); err == nil {
				out = append(out, pfx.Addr().Unmap())
			}
		}
	}
	return out
}

func isOwnIP(ip netip.Addr) bool {
	if ip.IsLoopback() {
		return true
	}
	addrs, err := net.InterfaceAddrs()
	if err != nil {
		return false
	}
	for _, a := range addrs {
		if pfx, err := netip.ParsePrefix(a.String()); err == nil && pfx.Addr().Unmap() == ip {
			return true
		}
	}
	return false
}

func (l *Local) recvLoop(ctx context.Context, b beacon) {
	for {
		pkt, src, err := b.Recv(ctx)
		if err != nil {
			if ctx.Err() != nil || errors.Is(err, net.ErrClosed) {
				return
			}
			continue
		}
		l.handle(pkt, src)
	}
}

func (l *Local) handle(pkt []byte, src net.Addr) {
	if len(pkt) < 5 || binary.BigEndian.Uint32(pkt) != Magic || pkt[4] != PacketVersion {
		return // Syncthing, an older/newer lapis-p2p, or noise
	}
	var ann announcement
	if err := json.Unmarshal(pkt[5:], &ann); err != nil || ann.ID.IsEmpty() || ann.ID == l.opts.Self {
		return
	}
	srcIP, err := netip.ParseAddrPort(src.String())
	if err != nil {
		return
	}
	addrs := resolveAddresses(ann.Addresses, srcIP.Addr().Unmap())
	if len(addrs) == 0 {
		return
	}

	l.mu.Lock()
	e, ok := l.cache[ann.ID]
	isNew := !ok || e.InstanceID != ann.Instance
	if !ok {
		e = &Entry{DeviceID: ann.ID}
		l.cache[ann.ID] = e
	}
	e.Addresses, e.InstanceID, e.LastSeen, e.PairTag = addrs, ann.Instance, time.Now(), ann.Pair
	l.mu.Unlock()

	if !isNew {
		return
	}
	l.opts.Logger.Debug("discovered LAN device", "device", ann.ID, "addresses", addrs)
	if l.opts.Bus != nil {
		l.opts.Bus.Publish(events.PeerDiscovered, events.PeerDiscoveredData{
			DeviceID: ann.ID.String(), Addresses: addrs, InstanceID: ann.Instance,
			Source: "lan", Trusted: l.opts.IsTrusted(ann.ID),
		})
	}
	if l.opts.OnDiscovered != nil {
		l.opts.OnDiscovered(ann.ID, addrs)
	}
	// Answer a new device right away instead of waiting for the next tick.
	select {
	case l.force <- struct{}{}:
	default:
	}
}

// resolveAddresses validates announced URLs, replaces unspecified hosts with
// the packet's source address, and drops loopback addresses unless the
// announcement came from this machine. Source-derived addresses come first.
func resolveAddresses(announced []string, src netip.Addr) []string {
	var derived, verbatim []string
	srcIsOwn := isOwnIP(src)
	for _, s := range announced {
		if len(derived)+len(verbatim) >= maxAddresses {
			break
		}
		a, err := transport.ParseAddr(s)
		if err != nil || a.Port == 0 {
			continue
		}
		ip, err := netip.ParseAddr(a.Host)
		switch {
		case a.Host == "" || (err == nil && ip.IsUnspecified()):
			if a.Host == "0.0.0.0" && !src.Is4() {
				continue
			}
			a.Host = src.String()
			derived = append(derived, a.String())
		case err != nil:
			continue // hostnames are not accepted from the LAN
		case ip.IsLoopback() && !srcIsOwn:
			continue
		default:
			verbatim = append(verbatim, a.String())
		}
	}
	out := derived
	for _, v := range verbatim {
		if !slices.Contains(out, v) {
			out = append(out, v)
		}
	}
	return out
}

func (l *Local) expire() {
	limit := expiryFactor * l.opts.Interval
	l.mu.Lock()
	var lost []identity.DeviceID
	for id, e := range l.cache {
		if time.Since(e.LastSeen) > limit {
			delete(l.cache, id)
			lost = append(lost, id)
		}
	}
	l.mu.Unlock()
	for _, id := range lost {
		l.opts.Logger.Debug("LAN device lost", "device", id)
		if l.opts.Bus != nil {
			l.opts.Bus.Publish(events.PeerLost, events.PeerLostData{DeviceID: id.String(), Source: "lan"})
		}
	}
}
