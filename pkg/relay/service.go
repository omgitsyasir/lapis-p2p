// Copyright (C) 2026 The lapis-p2p Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package relay

import (
	"cmp"
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math/rand/v2"
	"net"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/omgitsyasir/lapis-p2p/pkg/events"
	"github.com/omgitsyasir/lapis-p2p/pkg/identity"
)

// Options configures a Service.
type Options struct {
	// Relays are relay:// URLs or dynamic+https:// pool URLs returning
	// {"relays":[{"url":"relay://..."}]} (the strelaypoolsrv format).
	Relays []string
	Cert   tls.Certificate
	// Accept receives the raw stream of every session another device opened
	// to us through the joined relay. The receiver runs the TLS server side.
	Accept func(ctx context.Context, raw net.Conn)
	Bus    *events.Bus
	Logger *slog.Logger

	RetryMin time.Duration // default 5s
	RetryMax time.Duration // default 5m
}

// maxPendingSessions bounds concurrent inbound session setups, since anyone
// who knows our DeviceID can ask a relay to invite us.
const maxPendingSessions = 8

// Service keeps this device joined to one relay.
type Service struct {
	opts    Options
	pending chan struct{}

	mu     sync.Mutex
	joined string // public URL of the joined relay, or ""
}

// NewService returns a relay service; Run joins.
func NewService(opts Options) *Service {
	if opts.Logger == nil {
		opts.Logger = slog.New(slog.DiscardHandler)
	}
	opts.RetryMin = cmp.Or(opts.RetryMin, 5*time.Second)
	opts.RetryMax = cmp.Or(opts.RetryMax, 5*time.Minute)
	return &Service{opts: opts, pending: make(chan struct{}, maxPendingSessions)}
}

// URL returns the public relay:// URL this device is reachable at, or "".
func (s *Service) URL() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.joined
}

// Run joins relays in order, moving to the next one (with backoff) whenever
// a join fails or drops, until ctx is done.
func (s *Service) Run(ctx context.Context) error {
	if len(s.opts.Relays) == 0 {
		return nil
	}
	var wg sync.WaitGroup
	defer wg.Wait()
	backoff := s.opts.RetryMin
	for ctx.Err() == nil {
		candidates := s.resolve(ctx)
		for _, raw := range candidates {
			if ctx.Err() != nil {
				break
			}
			u, err := ParseURL(raw)
			if err != nil {
				s.opts.Logger.Warn("ignoring relay", "url", raw, "err", err)
				continue
			}
			start := time.Now()
			err = Join(ctx, u, s.opts.Cert, func() {
				s.setJoined(u.Public())
			}, func(inv SessionInvitation) {
				s.invited(ctx, &wg, inv)
			})
			if s.URL() != "" {
				s.setJoined("")
				reason := "closed"
				if err != nil {
					reason = err.Error()
				}
				s.opts.Logger.Info("left relay", "url", u.Public(), "reason", reason)
				if s.opts.Bus != nil {
					s.opts.Bus.Publish(events.RelayLeft, events.RelayLeftData{URL: u.Public(), Reason: reason})
				}
			} else {
				s.opts.Logger.Debug("relay join failed", "url", u.Public(), "err", err)
			}
			if time.Since(start) > time.Minute {
				backoff = s.opts.RetryMin // it worked for a while
			}
		}
		select {
		case <-ctx.Done():
		case <-time.After(backoff):
		}
		backoff = min(backoff*2, s.opts.RetryMax)
	}
	return nil
}

func (s *Service) setJoined(u string) {
	s.mu.Lock()
	s.joined = u
	s.mu.Unlock()
	if u != "" {
		s.opts.Logger.Info("joined relay", "url", u)
		if s.opts.Bus != nil {
			s.opts.Bus.Publish(events.RelayJoined, events.RelayJoinedData{URL: u})
		}
	}
}

func (s *Service) invited(ctx context.Context, wg *sync.WaitGroup, inv SessionInvitation) {
	select {
	case s.pending <- struct{}{}:
	default:
		s.opts.Logger.Debug("dropping relay invitation: too many pending sessions")
		return
	}
	wg.Go(func() {
		defer func() { <-s.pending }()
		raw, err := JoinSession(ctx, inv)
		if err != nil {
			s.opts.Logger.Debug("joining relay session failed", "err", err)
			return
		}
		s.opts.Accept(ctx, raw)
	})
}

// resolve expands dynamic+https pools into relay URLs (shuffled, as the
// pool has no notion of our location).
func (s *Service) resolve(ctx context.Context) []string {
	var out []string
	for _, r := range s.opts.Relays {
		pool, ok := strings.CutPrefix(r, "dynamic+")
		if !ok {
			out = append(out, r)
			continue
		}
		urls, err := fetchPool(ctx, pool)
		if err != nil {
			s.opts.Logger.Info("relay pool unavailable", "url", pool, "err", err)
			continue
		}
		rand.Shuffle(len(urls), func(i, j int) { urls[i], urls[j] = urls[j], urls[i] })
		out = append(out, urls...)
	}
	return out
}

func fetchPool(ctx context.Context, pool string) ([]string, error) {
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, pool, nil)
	if err != nil {
		return nil, err
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, errors.New(resp.Status)
	}
	var body struct {
		Relays []struct {
			URL string `json:"url"`
		} `json:"relays"`
	}
	if err := json.NewDecoder(io.LimitReader(resp.Body, 4<<20)).Decode(&body); err != nil {
		return nil, err
	}
	var out []string
	for _, r := range body.Relays {
		if strings.HasPrefix(r.URL, "relay://") {
			out = append(out, r.URL)
		}
	}
	return out, nil
}

// Dial opens a session to target through the relay at addr and returns the
// raw stream; the caller runs the TLS client side over it.
func Dial(ctx context.Context, addr string, cert tls.Certificate, target identity.DeviceID) (net.Conn, error) {
	u, err := ParseURL(addr)
	if err != nil {
		return nil, err
	}
	inv, err := RequestInvitation(ctx, u, cert, target)
	if err != nil {
		return nil, fmt.Errorf("relay %s: %w", u.Public(), err)
	}
	if inv.ServerSocket {
		// strelaysrv gives the requesting side ServerSocket=false. Anything
		// else would make both sides wait for a TLS ClientHello.
		return nil, errors.New("relay: unexpected server-side invitation for a dial")
	}
	return JoinSession(ctx, inv)
}
