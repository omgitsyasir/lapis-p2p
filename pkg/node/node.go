// Copyright (C) 2026 The lapis-p2p Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

// Package node is the composition root for one profile: it owns the identity,
// configuration, event bus and control plane, and later the transport,
// discovery and mesh services. The lapis-p2p daemon is a thin wrapper around
// Node.Run; Go programs can embed a Node directly.
package node

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"net"
	"os"
	"sync"
	"time"

	"github.com/omgitsyasir/lapis-p2p/internal/lockfile"
	"github.com/omgitsyasir/lapis-p2p/pkg/config"
	"github.com/omgitsyasir/lapis-p2p/pkg/control"
	"github.com/omgitsyasir/lapis-p2p/pkg/events"
	"github.com/omgitsyasir/lapis-p2p/pkg/identity"
	"github.com/omgitsyasir/lapis-p2p/pkg/version"
)

// ErrNotInitialized means the profile has no config or identity yet.
var ErrNotInitialized = errors.New("profile is not initialized (run 'lapis-p2p init')")

// ErrAlreadyRunning means another daemon holds the profile lock.
var ErrAlreadyRunning = errors.New("a daemon is already running for this profile")

// Options configures Open.
type Options struct {
	Paths  *config.Paths
	Logger *slog.Logger // nil discards logs
	Bus    *events.Bus  // nil creates a new bus
}

// Node is one running profile.
type Node struct {
	paths  *config.Paths
	logger *slog.Logger
	bus    *events.Bus
	id     *identity.Identity
	mux    *control.Mux

	mu       sync.RWMutex
	cfg      *config.Config
	started  time.Time
	httpAddr string
	net      *network
	pairMu   sync.Mutex // serialises config edits from pairing

	// testLoopback lets tests on one host use loopback addresses for hole
	// punching and global discovery. Never set outside tests.
	testLoopback bool
	// testTransferRate caps received chunk data (bytes/s) so tests can
	// interrupt a transfer midway. Never set outside tests.
	testTransferRate int64

	shutdown     chan string
	shutdownOnce sync.Once
}

// Open loads an initialized profile. It does not start any service.
func Open(opts Options) (*Node, error) {
	if opts.Paths == nil {
		return nil, errors.New("node: Paths is required")
	}
	if opts.Logger == nil {
		opts.Logger = slog.New(slog.DiscardHandler)
	}
	if opts.Bus == nil {
		opts.Bus = events.NewBus()
	}
	cfg, err := config.Load(opts.Paths.ConfigFile)
	if errors.Is(err, fs.ErrNotExist) {
		return nil, ErrNotInitialized
	} else if err != nil {
		return nil, err
	}
	id, err := identity.Load(opts.Paths.CertFile, opts.Paths.KeyFile)
	if errors.Is(err, fs.ErrNotExist) {
		return nil, ErrNotInitialized
	} else if err != nil {
		return nil, err
	}
	n := &Node{
		paths:    opts.Paths,
		logger:   opts.Logger,
		bus:      opts.Bus,
		id:       id,
		cfg:      cfg,
		shutdown: make(chan string, 1),
	}
	n.mux = newMux(n)
	return n, nil
}

// DeviceID returns this node's DeviceID.
func (n *Node) DeviceID() identity.DeviceID { return n.id.DeviceID() }

// Identity returns the node's identity.
func (n *Node) Identity() *identity.Identity { return n.id }

// Events returns the node's event bus.
func (n *Node) Events() *events.Bus { return n.bus }

// Mux returns the control method registry. Embedders may register their own
// methods (in their own "vN.<app>." namespace) before calling Run.
func (n *Node) Mux() *control.Mux { return n.mux }

// Paths returns the profile layout.
func (n *Node) Paths() *config.Paths { return n.paths }

// Config returns a copy of the running configuration.
func (n *Node) Config() *config.Config {
	n.mu.RLock()
	defer n.mu.RUnlock()
	return n.cfg.Clone()
}

// SetConfig validates, saves and applies c, then publishes config.changed.
func (n *Node) SetConfig(c *config.Config, source string) error {
	if err := c.Validate(); err != nil {
		return err
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	if err := config.Save(n.paths.ConfigFile, c); err != nil {
		return err
	}
	n.cfg = c.Clone()
	if n.net != nil {
		n.net.apply(n.cfg)
	}
	n.bus.Publish(events.ConfigChanged, events.ConfigChangedData{Source: source})
	return nil
}

// Shutdown asks Run to return. reason is reported in daemon.stopping.
func (n *Node) Shutdown(reason string) {
	n.shutdownOnce.Do(func() { n.shutdown <- reason })
}

// Run takes the profile lock, starts the control plane and blocks until ctx
// is done or Shutdown is called.
func (n *Node) Run(ctx context.Context) error {
	lock, err := lockfile.Acquire(n.paths.LockFile)
	if errors.Is(err, lockfile.ErrLocked) {
		return ErrAlreadyRunning
	} else if err != nil {
		return err
	}
	defer lock.Release()

	ctx, cancel := context.WithCancel(ctx)
	var wg sync.WaitGroup
	defer func() {
		cancel() // stop services first, then wait for them
		wg.Wait()
	}()

	ln, err := control.Listen(n.paths.ControlAddress)
	if errors.Is(err, control.ErrAlreadyRunning) {
		return ErrAlreadyRunning
	} else if err != nil {
		return err
	}
	srv := control.NewServer(n.mux, n.bus, n.logger)
	wg.Go(func() {
		if err := srv.Serve(ctx, ln); err != nil {
			n.logger.Error("control server stopped", "err", err)
			n.Shutdown("error")
		}
	})

	if cfg := n.Config(); cfg.Control.HTTP.Enabled {
		token, err := control.LoadOrCreateToken(n.paths.TokenFile)
		if err != nil {
			return fmt.Errorf("HTTP API token: %w", err)
		}
		hl, err := control.ListenHTTP(cfg.Control.HTTP.Address)
		if err != nil {
			return fmt.Errorf("HTTP API: %w", err)
		}
		n.setHTTPAddr(hl.Addr())
		defer os.Remove(n.paths.HTTPAddressFile)
		if err := config.WriteFileAtomic(n.paths.HTTPAddressFile, []byte(hl.Addr().String()+"\n"), 0o600); err != nil {
			hl.Close()
			return err
		}
		wg.Go(func() {
			if err := control.ServeHTTP(ctx, hl, srv, token); err != nil {
				n.logger.Error("HTTP API stopped", "err", err)
			}
		})
	}

	if _, err := n.startNetwork(ctx, &wg); err != nil {
		return err
	}

	n.mu.Lock()
	n.started = time.Now()
	n.mu.Unlock()
	listen := n.listenAddresses()
	n.bus.Publish(events.DaemonStarted, events.DaemonStartedData{
		DeviceID:        n.DeviceID().String(),
		Profile:         n.paths.Profile,
		Version:         version.Version,
		ControlAddress:  n.paths.ControlAddress,
		HTTPAddress:     n.httpAddress(),
		ListenAddresses: listen,
	})
	n.logger.Info("daemon started", "device", n.DeviceID().String(), "profile", n.paths.Profile, "control", n.paths.ControlAddress, "listen", listen)

	reason := "signal"
	select {
	case <-ctx.Done():
	case reason = <-n.shutdown:
	}
	n.bus.Publish(events.DaemonStopping, events.DaemonStoppingData{Reason: reason})
	n.logger.Info("daemon stopping", "reason", reason)
	// Give event subscribers a moment to receive daemon.stopping.
	time.Sleep(50 * time.Millisecond)
	return nil
}

func (n *Node) setHTTPAddr(a net.Addr) {
	n.mu.Lock()
	n.httpAddr = a.String()
	n.mu.Unlock()
}

func (n *Node) httpAddress() string {
	n.mu.RLock()
	defer n.mu.RUnlock()
	return n.httpAddr
}
