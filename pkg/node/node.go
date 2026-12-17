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
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"net"
	"net/netip"
	"os"
	"sync"
	"sync/atomic"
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
	// NoControlSocket skips the local control socket (and the HTTP API):
	// the node is then driven only in-process, e.g. through pkg/lapis.
	NoControlSocket bool
}

// Node is one running profile.
type Node struct {
	paths  *config.Paths
	logger *slog.Logger
	bus    *events.Bus
	id     *identity.Identity
	mux    *control.Mux

	mu  sync.RWMutex
	cfg *config.Config
	// cfgVersion is the version of the config file that holds cfg.
	cfgVersion string
	started    time.Time
	httpAddr   string
	net        *network
	// editSem is the config edit lock (capacity 1; a channel so that waiting
	// for it honours a context). Every config write holds it, see edit. Lock
	// order: editSem before mu, never the reverse.
	editSem chan struct{}
	ctlSrv  *control.Server
	// snap is the running config for lock-free permission checks (it is
	// replaced, never modified).
	snap atomic.Pointer[config.Config]
	// noControl skips the control socket (embedders, pkg/lapis).
	noControl bool
	// testResolver resolves exit-node destinations in tests. Never set
	// outside tests.
	testResolver func(ctx context.Context, host string) ([]netip.Addr, error)

	// testLoopback lets tests on one host use loopback addresses for hole
	// punching and global discovery. Never set outside tests.
	testLoopback bool
	// testTransferRate caps received chunk data (bytes/s) so tests can
	// interrupt a transfer midway. Never set outside tests.
	testTransferRate int64
	// testTransferKeep and testTransferSweep shorten how long finished
	// transfers are kept and how often they are swept. Never set outside
	// tests.
	testTransferKeep  time.Duration
	testTransferSweep time.Duration
	// testDropFeatures removes these names from the hello this node sends, so
	// tests can emulate an older peer. Never set outside tests.
	testDropFeatures []string
	// testAppAckTimeout shortens the app message ack wait and testAppMute makes
	// the receiver answer nothing. Never set outside tests.
	testAppAckTimeout time.Duration
	testAppMute       bool
	// testAppRetry shortens the app message queue's retry interval. Never set
	// outside tests.
	testAppRetry time.Duration
	// testListenHook is passed to transport.Options.BindHook. Never set
	// outside tests.
	testListenHook func(network, hostPort string) error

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
	cfg, cfgVersion, err := config.LoadVersioned(opts.Paths.ConfigFile)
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

		cfgVersion: cfgVersion,
		editSem:    make(chan struct{}, 1),
	}
	n.noControl = opts.NoControlSocket
	n.snap.Store(cfg)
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

// ConfigVersion returns the version of the running configuration (see
// config.VersionOf).
func (n *Node) ConfigVersion() string {
	n.mu.RLock()
	defer n.mu.RUnlock()
	return n.cfgVersion
}

// configVersioned returns a copy of the running config and its version, read
// together.
func (n *Node) configVersioned() (*config.Config, string) {
	n.mu.RLock()
	defer n.mu.RUnlock()
	return n.cfg.Clone(), n.cfgVersion
}

// SetConfig validates, saves and applies c, then publishes config.changed. It
// replaces the whole config: use EditConfig to change part of it without
// overwriting concurrent edits.
func (n *Node) SetConfig(c *config.Config, source string) error {
	_, err := n.edit(context.Background(), editReq{source: source}, func(*config.Config) (*config.Config, error) { return c, nil })
	return err
}

// EditConfig applies f to a copy of the running config, then validates, saves
// and applies the result as one atomic edit, and returns the new config
// version. f runs under the config edit lock: it must be quick and must not
// edit the config through the node (such a call waits for the lock until its
// context ends, forever without a deadline). An error from f is returned
// unchanged and nothing is saved. ctx bounds the wait for the lock.
func (n *Node) EditConfig(ctx context.Context, f func(*config.Config) error) (string, error) {
	committing := false
	ver, err := n.edit(ctx, editReq{source: events.ConfigSourceRPC}, func(c *config.Config) (*config.Config, error) {
		if err := f(c); err != nil {
			return nil, err
		}
		committing = true
		return c, nil
	})
	if committing {
		err = fail(err, control.ReasonInternal)
	}
	return ver, err
}

// editReq says who makes a config edit and on which version it is based.
type editReq struct {
	source    string // config.changed source
	ifVersion string // fail unless the config still has this version
}

// lockEdit takes the config edit lock, giving up when ctx ends.
func (n *Node) lockEdit(ctx context.Context) error {
	select {
	case n.editSem <- struct{}{}:
		if ctx.Err() == nil {
			return nil
		}
		n.unlockEdit()
	case <-ctx.Done():
	}
	return control.ReasonError(control.ReasonInternal, "waiting to edit the config: %v", ctx.Err()).WithCause(ctx.Err())
}

func (n *Node) unlockEdit() { <-n.editSem }

// edit is the only way the node changes its config: under the edit lock it
// checks req.ifVersion, lets f derive the next config from a copy of the
// current one and commits that. It returns the new version. An error from f
// is returned unchanged.
func (n *Node) edit(ctx context.Context, req editReq, f func(*config.Config) (*config.Config, error)) (string, error) {
	if err := n.lockEdit(ctx); err != nil {
		return "", err
	}
	defer n.unlockEdit()
	cur, ver := n.configVersioned()
	if err := config.CheckVersion(ver, req.ifVersion); err != nil {
		return "", err
	}
	next, err := f(cur)
	if err != nil {
		return "", err
	}
	return n.commit(ctx, next, req.source)
}

// commit validates, saves and applies c and publishes config.changed, then
// peer.added/removed/updated for the differences in the peer list; only
// edit calls it, holding the edit lock. A remote admin (ctx carries the
// caller) may change anything except who is an admin. Appliers and the events
// run under mu so that they see configs in commit order; neither may block or
// edit the config.
func (n *Node) commit(ctx context.Context, c *config.Config, source string) (string, error) {
	if err := c.Validate(); err != nil {
		return "", err
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	if caller, remote := remoteCaller(ctx); remote {
		if !config.SameAdmins(n.cfg, c) {
			return "", errAdminLocalOnly(caller)
		}
		source = events.ConfigSourceRemotePrefix + caller.String()
	}
	version, err := config.SaveVersioned(n.paths.ConfigFile, c)
	if err != nil {
		return "", err
	}
	old := n.cfg.Peers // n.cfg is replaced, never modified in place
	n.cfg, n.cfgVersion = c.Clone(), version
	n.snap.Store(n.cfg)
	dropQueued := func() {}
	if n.net != nil {
		n.net.apply(n.cfg)
		// After apply: the peers are untrusted, so no new message can queue.
		dropQueued = n.net.appmsg.DropPeers(removedPeers(old, n.cfg.Peers))
	}
	n.bus.Publish(events.ConfigChanged, events.ConfigChangedData{Source: source, Version: version})
	for _, e := range peerChanges(old, n.cfg.Peers, source) {
		n.bus.Publish(e.typ, e.data)
	}
	dropQueued()
	return version, nil
}

// reloadConfig adopts the config file as it is now, so that an edit made
// between Open and Run (an offline CLI command) is not overwritten by the next
// commit. Run calls it once, holding the profile lock and before anything
// reads the config for a service.
func (n *Node) reloadConfig() error {
	if err := n.lockEdit(context.Background()); err != nil {
		return err
	}
	defer n.unlockEdit()
	cfg, version, err := config.LoadVersioned(n.paths.ConfigFile)
	if err != nil {
		return err
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	n.cfg, n.cfgVersion = cfg, version
	n.snap.Store(cfg)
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
	// Open read the config before this process owned the profile.
	if err := n.reloadConfig(); err != nil {
		return err
	}

	ctx, cancel := context.WithCancel(ctx)
	var wg sync.WaitGroup
	defer func() {
		cancel() // stop services first, then wait for them
		wg.Wait()
	}()

	srv := n.controlServer()
	if !n.noControl {
		ln, err := control.Listen(n.paths.ControlAddress)
		if errors.Is(err, control.ErrAlreadyRunning) {
			return ErrAlreadyRunning
		} else if err != nil {
			return err
		}
		wg.Go(func() {
			if err := srv.Serve(ctx, ln); err != nil {
				n.logger.Error("control server stopped", "err", err)
				n.Shutdown("error")
			}
		})
	}

	if cfg := n.Config(); cfg.Control.HTTP.Enabled && !n.noControl {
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
	listenErrs := n.ListenErrors()
	n.bus.Publish(events.DaemonStarted, events.DaemonStartedData{
		DeviceID:        n.DeviceID().String(),
		Profile:         n.paths.Profile,
		Version:         version.Version,
		ControlAddress:  n.paths.ControlAddress,
		HTTPAddress:     n.httpAddress(),
		ListenAddresses: listen,
		ListenErrors:    listenErrs,
	})
	n.logger.Info("daemon started", "device", n.DeviceID().String(), "profile", n.paths.Profile, "control", n.paths.ControlAddress, "listen", listen, "listenErrors", len(listenErrs))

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

// controlServer returns the node's JSON-RPC server, creating it (and the
// built-in methods) once.
func (n *Node) controlServer() *control.Server {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.ctlSrv == nil {
		n.ctlSrv = control.NewServer(n.mux, n.bus, n.logger)
	}
	return n.ctlSrv
}

// Call runs a control method in-process, exactly as a local control-socket
// client would (no socket needed). result may be nil.
func (n *Node) Call(ctx context.Context, method string, params, result any) error {
	n.controlServer()
	meth, ok := n.mux.Lookup(method)
	if !ok {
		// reasonless: protocol-level
		return control.Errorf(control.CodeMethodNotFound, "method not found: %s", method)
	}
	var raw json.RawMessage
	if params != nil {
		b, err := json.Marshal(params)
		if err != nil {
			return err
		}
		raw = b
	}
	v, err := meth.Handler(ctx, raw)
	if err != nil {
		return control.ToError(err)
	}
	if result == nil {
		return nil
	}
	b, err := json.Marshal(v)
	if err != nil {
		return err
	}
	return json.Unmarshal(b, result)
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
