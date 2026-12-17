// Copyright (C) 2026 The lapis-p2p Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

// Package lapis embeds a complete lapis-p2p node in a Go program.
//
//	n, err := lapis.Open(filepath.Join(dataDir, "p2p"), lapis.WithDeviceName("my-app"))
//	if err != nil { ... }
//	defer n.Close()
//	invite, _ := n.StartPairing(ctx, lapis.PairInvite, 10*time.Minute)
//
// Open initializes the profile directory on first use (identity, config,
// API token), takes the profile lock and starts networking in the
// background; Close stops it. Everything the daemon offers is available as
// typed methods: pairing, peers and roles, exposing and connecting services,
// transfers, app messages, the exit node and events. Call reaches any other control method
// (the same JSON-RPC API as the daemon's socket, without a socket).
//
// The package makes no application-specific assumptions and adds no
// dependencies beyond lapis-p2p's own packages. A profile directory is the
// same layout the CLI uses with --home <parent> --profile <name>, so the CLI
// can inspect an embedded node's profile while it is stopped (or while it
// runs, with WithControlSocket).
package lapis

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"net"
	"os"
	"path/filepath"
	"time"

	"github.com/omgitsyasir/lapis-p2p/pkg/config"
	"github.com/omgitsyasir/lapis-p2p/pkg/control"
	"github.com/omgitsyasir/lapis-p2p/pkg/events"
	"github.com/omgitsyasir/lapis-p2p/pkg/identity"
	"github.com/omgitsyasir/lapis-p2p/pkg/node"
	"github.com/omgitsyasir/lapis-p2p/pkg/pairing"
	"github.com/omgitsyasir/lapis-p2p/pkg/peers"
	"github.com/omgitsyasir/lapis-p2p/pkg/services"
	"github.com/omgitsyasir/lapis-p2p/pkg/transfer"
)

// Types shared with the daemon's control API.
type (
	DeviceID       = identity.DeviceID
	Config         = config.Config
	PeerConfig     = config.PeerConfig
	Permissions    = config.Permissions
	Service        = config.ServiceConfig
	Share          = config.ShareConfig
	Status         = node.Status
	PeerStatus     = peers.Status
	PairingSession = pairing.Info
	Forward        = services.ForwardStatus
	ConnectOptions = node.ConnectParams
	Transfer       = transfer.Status
	// TransferRoute saves tagged offers of peers in a directory
	// (SetTransferRoute).
	TransferRoute = config.TransferRouteConfig
	// TransferFilter selects transfers in ListTransfers; zero matches all.
	TransferFilter = node.TransferListParams
	// SendOptions and PullOptions are the parameters of SendWith and PullWith.
	SendOptions   = node.TransferSendParams
	PullOptions   = node.TransferPullParams
	Event         = events.Event
	EventType     = events.Type
	ExitStatus    = node.ExitStatus
	AppSendResult = node.AppSendResult
	AppTopic      = config.AppTopicConfig
	AppMessage    = events.AppMessageData

	AppPendingMessage = node.AppPendingMessage
	// RPCError is the error type returned for control-method failures; its
	// Code is one of the control.Code* constants and Reason() (or ReasonOf)
	// the machine-readable data.reason. Call and the typed methods that go through
	// it return an RPCError (errors.As); EditConfig, UpdateConfig, WaitConnected, DialService,
	// DialExit and WaitTransfer return plain errors. The original error stays
	// reachable with errors.Is.
	RPCError = control.Error
)

// Role is a peer's role on this device.
type Role = string

// Roles.
const (
	RoleRestricted Role = config.RoleRestricted
	RoleFull       Role = config.RoleFull
	RoleAdmin      Role = config.RoleAdmin
)

// PairMode chooses how StartPairing is shown to the other device.
type PairMode string

// Pairing modes.
const (
	PairCode   PairMode = "code"   // short code, same LAN
	PairInvite PairMode = "invite" // lapis://pair URI, anywhere
)

// ParseDeviceID parses a DeviceID in its usual dashed form.
func ParseDeviceID(s string) (DeviceID, error) { return identity.ParseDeviceID(s) }

// ErrClosed is returned by calls after Close.
var ErrClosed = errors.New("lapis: node is closed")

// Option configures Open.
type Option func(*options)

type options struct {
	logger     *slog.Logger
	deviceName string
	create     bool
	control    bool
	configure  func(*Config) error
	start      time.Duration
}

// WithLogger sends the node's logs to l (default: discarded).
func WithLogger(l *slog.Logger) Option { return func(o *options) { o.logger = l } }

// WithDeviceName sets the device name used when the profile is created.
func WithDeviceName(name string) Option { return func(o *options) { o.deviceName = name } }

// WithCreate controls whether Open initializes a missing profile (default
// true). With false, Open fails with node.ErrNotInitialized instead.
func WithCreate(create bool) Option { return func(o *options) { o.create = create } }

// WithControlSocket also serves the local control socket, so the lapis-p2p
// CLI (and other processes of the same user) can talk to this node. Off by
// default: an embedded node is driven in-process.
func WithControlSocket(on bool) Option { return func(o *options) { o.control = on } }

// WithConfig edits the profile's config before the node starts; the result
// is validated and saved. Use it for settings read only at start (listen
// addresses, discovery, mesh, proxy).
func WithConfig(f func(*Config) error) Option { return func(o *options) { o.configure = f } }

// Node is a running, embedded lapis-p2p node.
type Node struct {
	n      *node.Node
	cancel context.CancelFunc
	done   chan struct{}
	err    error
}

// Open starts the node whose profile lives in profileDir (created with
// owner-only permissions if missing). The directory's base name is the
// profile name and must match the CLI's profile rules (lower-case letters,
// digits, '.', '_' and '-'). Open returns once the node is running.
func Open(profileDir string, opts ...Option) (*Node, error) {
	o := options{create: true, start: 30 * time.Second}
	for _, f := range opts {
		f(&o)
	}
	abs, err := filepath.Abs(profileDir)
	if err != nil {
		return nil, err
	}
	paths, err := config.ResolvePaths(filepath.Dir(abs), filepath.Base(abs))
	if err != nil {
		return nil, fmt.Errorf("lapis: profile directory %q: %w", profileDir, err)
	}
	if _, err := os.Stat(paths.ConfigFile); errors.Is(err, fs.ErrNotExist) && o.create {
		if _, err := node.Init(paths, node.InitOptions{DeviceName: o.deviceName}); err != nil {
			return nil, err
		}
	}
	if o.configure != nil {
		cfg, err := config.Load(paths.ConfigFile)
		if err != nil {
			if errors.Is(err, fs.ErrNotExist) {
				return nil, node.ErrNotInitialized
			}
			return nil, err
		}
		if err := o.configure(cfg); err != nil {
			return nil, err
		}
		if err := config.Save(paths.ConfigFile, cfg); err != nil {
			return nil, err
		}
	}
	nn, err := node.Open(node.Options{Paths: paths, Logger: o.logger, NoControlSocket: !o.control})
	if err != nil {
		return nil, err
	}
	started := nn.Events().Subscribe(4, string(events.DaemonStarted))
	defer started.Close()
	ctx, cancel := context.WithCancel(context.Background())
	l := &Node{n: nn, cancel: cancel, done: make(chan struct{})}
	go func() {
		l.err = nn.Run(ctx)
		close(l.done)
	}()
	select {
	case <-started.C():
		return l, nil
	case <-l.done:
		cancel()
		return nil, l.err
	case <-time.After(o.start):
		cancel()
		<-l.done
		return nil, errors.New("lapis: node did not start in time")
	}
}

// Close stops the node and waits until it has released the profile.
func (l *Node) Close() error {
	l.cancel()
	<-l.done
	return l.err
}

// Done is closed when the node has stopped (Close, or v1.daemon.shutdown).
func (l *Node) Done() <-chan struct{} { return l.done }

// Node returns the underlying node, for features without a wrapper here.
func (l *Node) Node() *node.Node { return l.n }

// ID returns this device's DeviceID.
func (l *Node) ID() DeviceID { return l.n.DeviceID() }

// Call runs any control method in-process (see 'lapis-p2p schema rpc').
// params and result are JSON-encoded/decoded; result may be nil.
func (l *Node) Call(ctx context.Context, method string, params, result any) error {
	select {
	case <-l.done:
		return ErrClosed
	default:
	}
	return l.n.Call(ctx, method, params, result)
}

// Status returns the node's status.
func (l *Node) Status(ctx context.Context) (Status, error) {
	var st Status
	return st, l.Call(ctx, "v1.status", nil, &st)
}

// Config returns a copy of the running config.
func (l *Node) Config() *Config { return l.n.Config() }

// ConfigVersion returns the version of the running config. It changes
// whenever the saved config does (config.changed carries it too).
func (l *Node) ConfigVersion() string { return l.n.ConfigVersion() }

// EditConfig edits, validates, saves and applies the config as one atomic
// step: no concurrent edit (RPC, pairing, introducer) is lost. f gets a copy;
// if it returns an error, that error is returned unchanged and nothing is
// saved. f runs under the config edit lock, so it must be quick and must not
// edit the config through this node (UpdateConfig, EditConfig, or a method or
// RPC that writes config): such a call waits until its ctx ends. ctx bounds
// the wait for the lock. Sections that are read at start (listen, discovery,
// mesh, proxy address) need a restart.
func (l *Node) EditConfig(ctx context.Context, f func(*Config) error) error {
	select {
	case <-l.done:
		return ErrClosed
	default:
	}
	_, err := l.n.EditConfig(ctx, f)
	return err
}

// UpdateConfig is EditConfig.
func (l *Node) UpdateConfig(ctx context.Context, f func(*Config) error) error {
	return l.EditConfig(ctx, f)
}

// Events streams events of the given types (exact names or "prefix.*"; none
// means all) until ctx is done or the node stops. A slow reader misses
// events (an events.dropped event says how many), it never blocks the node.
func (l *Node) Events(ctx context.Context, types ...string) <-chan Event {
	sub := l.n.Events().Subscribe(256, types...)
	out := make(chan Event)
	go func() {
		defer close(out)
		defer sub.Close()
		for {
			select {
			case ev, ok := <-sub.C():
				if !ok {
					return
				}
				select {
				case out <- ev:
				case <-ctx.Done():
					return
				case <-l.done:
					return
				}
			case <-ctx.Done():
				return
			case <-l.done:
				return
			}
		}
	}()
	return out
}

// ---- peers ----

// PeerSpec describes a peer to trust.
type PeerSpec struct {
	ID        DeviceID
	Name      string
	Addresses []string // default ["dynamic"]
}

// AddPeer trusts a peer (as restricted).
func (l *Node) AddPeer(ctx context.Context, p PeerSpec) (PeerStatus, error) {
	var st PeerStatus
	return st, l.Call(ctx, "v1.peers.add", node.PeerAddParams{DeviceID: p.ID, Name: p.Name, Addresses: p.Addresses}, &st)
}

// RemovePeer stops trusting a peer.
func (l *Node) RemovePeer(ctx context.Context, id DeviceID) error {
	return l.Call(ctx, "v1.peers.remove", node.PeerParams{DeviceID: id}, nil)
}

// RemovePeerIfRole is RemovePeer that fails with reason role-mismatch unless
// the peer's effective role is role (empty: any role).
func (l *Node) RemovePeerIfRole(ctx context.Context, id DeviceID, role Role) error {
	return l.Call(ctx, "v1.peers.remove", node.PeerRemoveParams{DeviceID: id, IfRole: role}, nil)
}

// Peers lists trusted peers with their connection state.
func (l *Node) Peers(ctx context.Context) ([]PeerStatus, error) {
	var out []PeerStatus
	return out, l.Call(ctx, "v1.peers.list", nil, &out)
}

// SetRole sets a peer's role. peer is a DeviceID, short ID or name.
func (l *Node) SetRole(ctx context.Context, peer string, role Role) (PeerStatus, error) {
	var st PeerStatus
	return st, l.Call(ctx, "v1.peer.role", node.PeerRoleParams{Peer: peer, Role: role}, &st)
}

// SetPeer changes a peer's name, introducer flag, autoAccept or overrides.
func (l *Node) SetPeer(ctx context.Context, p node.PeerSetParams) (PeerStatus, error) {
	var st PeerStatus
	return st, l.Call(ctx, "v1.peer.set", p, &st)
}

// Permissions returns what a peer may use on this device.
func (l *Node) Permissions(id DeviceID) Permissions { return l.n.Permissions(id) }

// WaitConnected dials the peer if needed and waits until it is connected.
func (l *Node) WaitConnected(ctx context.Context, id DeviceID) error {
	m := l.n.Peers()
	if m == nil {
		return ErrClosed
	}
	_, err := m.WaitConn(ctx, id)
	return err
}

// Remote opens a JSON-RPC session to a peer that made this device an admin.
func (l *Node) Remote(ctx context.Context, id DeviceID) (*control.Client, error) {
	return l.n.RemoteClient(ctx, id)
}

// ---- pairing ----

// StartPairing opens a single-use pairing session and returns the code or
// invite to show the other device.
func (l *Node) StartPairing(ctx context.Context, mode PairMode, ttl time.Duration) (PairingSession, error) {
	return l.StartPairingLimited(ctx, mode, ttl, 0)
}

// StartPairingLimited is StartPairing with a longest allowed invite URI in
// bytes (0: no limit); addresses are dropped by priority to fit, and reason
// invite-too-large means that not even one does. Code mode ignores maxBytes.
func (l *Node) StartPairingLimited(ctx context.Context, mode PairMode, ttl time.Duration, maxBytes int) (PairingSession, error) {
	var info PairingSession
	return info, l.Call(ctx, "v1.pair.start", node.PairStartParams{Mode: string(mode), TTLSeconds: int(ttl.Seconds()), MaxBytes: maxBytes}, &info)
}

// AcceptPairing pairs with the device that showed code (short code or
// lapis://pair invite). The new peer is restricted.
func (l *Node) AcceptPairing(ctx context.Context, code, name string) (PeerStatus, error) {
	var st PeerStatus
	return st, l.Call(ctx, "v1.pair.accept", node.PairAcceptParams{Code: code, Name: name}, &st)
}

// ---- services ----

// Expose exposes (or replaces) a local service to the peers it allows (and
// to full and admin peers).
func (l *Node) Expose(ctx context.Context, s Service) error {
	return l.Call(ctx, "v1.services.expose", node.ExposeParams{Name: s.Name, Target: s.Target, Protocols: s.Protocols, Allow: s.Allow, AllowAllTrusted: s.AllowAllTrusted, Mode: s.Mode}, nil)
}

// Unexpose stops exposing a service.
func (l *Node) Unexpose(ctx context.Context, name string) error {
	return l.Call(ctx, "v1.services.unexpose", node.ServiceNameParams{Name: name}, nil)
}

// AllowService adds peers to and removes peers from an exposed service's
// allow list and returns the edited service.
func (l *Node) AllowService(ctx context.Context, name string, add, remove []DeviceID) (Service, error) {
	var s Service
	return s, l.Call(ctx, "v1.services.allow", node.AllowEditParams{Name: name, Add: add, Remove: remove}, &s)
}

// Shares returns the files and directories peers may pull.
func (l *Node) Shares(ctx context.Context) ([]Share, error) {
	var s []Share
	return s, l.Call(ctx, "v1.shares.list", nil, &s)
}

// AddShare shares s.Path (absolute) as s.Name. An existing share of that name
// is an error (reason "exists") unless replace is set.
func (l *Node) AddShare(ctx context.Context, s Share, replace bool) (Share, error) {
	var out Share
	return out, l.Call(ctx, "v1.shares.add", node.ShareAddParams{Name: s.Name, Path: s.Path, Allow: s.Allow, AllowAllTrusted: s.AllowAllTrusted, Replace: replace}, &out)
}

// RemoveShare stops sharing name.
func (l *Node) RemoveShare(ctx context.Context, name string) error {
	return l.Call(ctx, "v1.shares.remove", node.ShareNameParams{Name: name}, nil)
}

// AllowShare adds peers to and removes peers from a share's allow list and
// returns the edited share.
func (l *Node) AllowShare(ctx context.Context, name string, add, remove []DeviceID) (Share, error) {
	var s Share
	return s, l.Call(ctx, "v1.shares.allow", node.AllowEditParams{Name: name, Add: add, Remove: remove}, &s)
}

// Connect forwards a local loopback port to a peer's service.
func (l *Node) Connect(ctx context.Context, o ConnectOptions) (Forward, error) {
	var f Forward
	return f, l.Call(ctx, "v1.services.connect", o, &f)
}

// Disconnect closes a forward (by its ID, the listen address).
func (l *Node) Disconnect(ctx context.Context, id string) error {
	return l.Call(ctx, "v1.services.disconnect", node.DisconnectParams{ID: id}, nil)
}

// DialService opens a TCP connection to port index (0 for single-port
// services) of a peer's service, dialing the peer on demand, without a
// local listening port.
func (l *Node) DialService(ctx context.Context, peer DeviceID, service string, index int) (net.Conn, error) {
	m := l.n.Services()
	if m == nil {
		return nil, ErrClosed
	}
	st, err := m.Open(ctx, peer, service, "tcp", index)
	if err != nil {
		return nil, err
	}
	return services.StreamConn(st, peer, service), nil
}

// ---- transfers ----

// Send offers a file or directory (absolute path) to a peer.
func (l *Node) Send(ctx context.Context, peer, path string) (Transfer, error) {
	var t Transfer
	return t, l.Call(ctx, "v1.transfer.send", node.TransferSendParams{Peer: peer, Path: path}, &t)
}

// Pull asks a peer for "<share>[/<path>]" into dir ("" = transfer.directory).
func (l *Node) Pull(ctx context.Context, peer, share, dir string) (Transfer, error) {
	var t Transfer
	return t, l.Call(ctx, "v1.transfer.pull", node.TransferPullParams{Peer: peer, Share: share, Directory: dir}, &t)
}

// PullFrom is Pull from several sources at once: sources are peers holding
// identical content ("<peer>" for the same share reference, or
// "<peer>=<share>[/<path>]"); with auto, connected peers are probed too.
// Chunks are fetched in parallel and fail over between sources.
func (l *Node) PullFrom(ctx context.Context, peer, share, dir string, sources []string, auto bool) (Transfer, error) {
	var t Transfer
	return t, l.Call(ctx, "v1.transfer.pull", node.TransferPullParams{
		Peer: peer, Share: share, Directory: dir, Sources: sources, AutoSources: auto,
	}, &t)
}

// AddSources adds sources to an unfinished incoming transfer.
func (l *Node) AddSources(ctx context.Context, id string, sources []string, auto bool) (Transfer, error) {
	var t Transfer
	return t, l.Call(ctx, "v1.transfer.sources", node.TransferSourcesParams{ID: id, Sources: sources, AutoSources: auto}, &t)
}

// Transfers lists transfers in both directions.
func (l *Node) Transfers(ctx context.Context) ([]Transfer, error) {
	var out []Transfer
	return out, l.Call(ctx, "v1.transfer.list", nil, &out)
}

// SendWith is Send with options (Tag).
func (l *Node) SendWith(ctx context.Context, o SendOptions) (Transfer, error) {
	var t Transfer
	return t, l.Call(ctx, "v1.transfer.send", o, &t)
}

// PullWith is Pull and PullFrom with options (Tag, kept on this device only).
func (l *Node) PullWith(ctx context.Context, o PullOptions) (Transfer, error) {
	var t Transfer
	return t, l.Call(ctx, "v1.transfer.pull", o, &t)
}

// GetTransfer returns one transfer; an unknown (or already pruned) ID is an
// error with reason not-found.
func (l *Node) GetTransfer(ctx context.Context, id string) (Transfer, error) {
	var t Transfer
	return t, l.Call(ctx, "v1.transfer.get", node.TransferIDParams{ID: id}, &t)
}

// ListTransfers lists the transfers f matches, oldest first.
func (l *Node) ListTransfers(ctx context.Context, f TransferFilter) ([]Transfer, error) {
	var out []Transfer
	return out, l.Call(ctx, "v1.transfer.list", f, &out)
}

// TransferRoutes lists the receiver routes of tagged offers.
func (l *Node) TransferRoutes(ctx context.Context) ([]TransferRoute, error) {
	var out []TransferRoute
	return out, l.Call(ctx, "v1.transfer.routes.list", nil, &out)
}

// SetTransferRoute adds the route of r.Tag, or replaces it, and returns the
// stored route. Offer tags are chosen by the sender: a route only selects the
// directory (and, with AutoAccept, accepts without asking) for the peers it
// names.
func (l *Node) SetTransferRoute(ctx context.Context, r TransferRoute) (TransferRoute, error) {
	var res node.TransferRouteEditResult
	err := l.Call(ctx, "v1.transfer.routes.set", node.TransferRouteSetParams{
		Tag: r.Tag, Directory: r.Directory, AutoAccept: r.AutoAccept,
		FromPeers: r.FromPeers, AllowAllTrusted: r.AllowAllTrusted,
	}, &res)
	return res.TransferRouteConfig, err
}

// RemoveTransferRoute removes the route of tag.
func (l *Node) RemoveTransferRoute(ctx context.Context, tag string) error {
	return l.Call(ctx, "v1.transfer.routes.remove", node.TransferRouteRemoveParams{Tag: tag}, nil)
}

// ApproveTransfer accepts a pending incoming transfer into dir ("" = default).
func (l *Node) ApproveTransfer(ctx context.Context, id, dir string) (Transfer, error) {
	var t Transfer
	return t, l.Call(ctx, "v1.transfer.approve", node.TransferApproveParams{ID: id, Directory: dir}, &t)
}

// CancelTransfer stops a transfer in either direction.
func (l *Node) CancelTransfer(ctx context.Context, id string) error {
	return l.Call(ctx, "v1.transfer.cancel", node.TransferIDParams{ID: id}, nil)
}

// WaitTransfer waits until a transfer is completed, failed, cancelled or
// rejected and returns its final status (an error unless completed). An
// unknown (or already pruned) ID is an error with reason not-found.
func (l *Node) WaitTransfer(ctx context.Context, id string) (Transfer, error) {
	evs := l.Events(ctx, "transfer.*")
	tick := time.NewTicker(time.Second)
	defer tick.Stop()
	for {
		t, err := l.GetTransfer(ctx, id)
		switch {
		case err != nil && ReasonOf(err) != control.ReasonNotRunning: // still starting: wait
			return Transfer{}, err
		case t.State == "completed":
			return t, nil
		case t.State == "failed" || t.State == "cancelled" || t.State == "rejected":
			return t, fmt.Errorf("lapis: transfer %s %s: %s", id, t.State, t.Error)
		}
		select {
		case <-ctx.Done():
			return Transfer{}, ctx.Err()
		case <-l.done:
			return Transfer{}, ErrClosed
		case <-evs:
		case <-tick.C:
		}
	}
}

// ---- exit node ----

// UseExit selects the peer whose exit node carries proxy traffic outside the
// mesh ("" or "off" to stop).
func (l *Node) UseExit(ctx context.Context, peer string) (ExitStatus, error) {
	var st ExitStatus
	return st, l.Call(ctx, "v1.exit.use", node.ExitUseParams{Peer: peer}, &st)
}

// DialExit connects to host:port through the selected exit peer; host names
// are resolved by the exit node.
func (l *Node) DialExit(ctx context.Context, host string, port uint16) (net.Conn, error) {
	return l.n.DialExit(ctx, host, port)
}

// ReasonOf returns the error.data.reason of an RPC error (see
// control.Reasons for the catalogue), or "" when err has none. Use
// control.DetailOf for extra data such as "feature".
func ReasonOf(err error) string { return control.ReasonOf(err) }

// ---- app messages ----

// AppSendOption adjusts SendApp.
type AppSendOption func(*node.AppSendParams)

// AppConnectTimeout sets how long SendApp waits for a connection to the peer
// (default 30s). Zero does not wait and does not wake the dialer.
func AppConnectTimeout(d time.Duration) AppSendOption {
	return func(p *node.AppSendParams) {
		s := int(d / time.Second)
		p.ConnectTimeoutSeconds = &s
	}
}

// AppQueue keeps the message on disk when it cannot be delivered now and
// sends it later, for at most ttl (0: 24h; rounded up to whole seconds; more
// than 7 days is invalid). SendApp then returns State "queued" instead of
// peer-not-connected, no-receiver, rate-limited or no-ack; app.delivered or
// app.expired (see Events) reports the end.
func AppQueue(ttl time.Duration) AppSendOption {
	return func(p *node.AppSendParams) {
		p.Queue = true
		s := int(ttl / time.Second)
		if ttl%time.Second > 0 {
			s++
		}
		if ttl < 0 {
			s = -1
		}
		p.TTLSeconds = s
	}
}

// AppPending lists the queued app messages for peer ("" = every peer), oldest
// first.
func (l *Node) AppPending(ctx context.Context, peer string) ([]AppPendingMessage, error) {
	var out []AppPendingMessage
	return out, l.Call(ctx, "v1.app.pending", node.AppPendingParams{Peer: peer}, &out)
}

// CancelApp removes a queued app message. One that is being sent right now may
// still arrive. An unknown, expired or delivered ID has reason "not-found".
func (l *Node) CancelApp(ctx context.Context, id string) error {
	return l.Call(ctx, "v1.app.cancel", node.AppCancelParams{ID: id}, nil)
}

// SendApp sends data (any JSON-encodable value, at most 64 KiB encoded) to a
// peer on a topic and waits until the peer acknowledges that a local
// subscription received it (State "delivered"), or queues it (AppQueue).
// Failures carry a reason (see ReasonOf): peer-not-connected,
// peer-unsupported, no-receiver, no-ack, topic-not-available, rate-limited,
// queue-full, invalid or unknown-peer.
func (l *Node) SendApp(ctx context.Context, peer, topic string, data any, opts ...AppSendOption) (AppSendResult, error) {
	b, err := json.Marshal(data)
	if err != nil {
		return AppSendResult{}, fmt.Errorf("lapis: app message data: %w", err)
	}
	p := node.AppSendParams{Peer: peer, Topic: topic, Data: b}
	for _, o := range opts {
		o(&p)
	}
	var res AppSendResult
	return res, l.Call(ctx, "v1.app.send", p, &res)
}

// SetAppTopic accepts app messages on a topic from the peers, roles or all
// trusted peers it lists, replacing the topic's earlier entry.
func (l *Node) SetAppTopic(ctx context.Context, t AppTopic) (AppTopic, error) {
	var out AppTopic
	return out, l.Call(ctx, "v1.app.topics.set", node.AppTopicSetParams{Topic: t.Topic, Allow: t.Allow, AllowAllTrusted: t.AllowAllTrusted, Roles: t.Roles}, &out)
}

// RemoveAppTopic stops accepting app messages on a topic.
func (l *Node) RemoveAppTopic(ctx context.Context, topic string) error {
	return l.Call(ctx, "v1.app.topics.remove", node.AppTopicParams{Topic: topic}, nil)
}

// AppTopics lists the topics this node accepts app messages on.
func (l *Node) AppTopics(ctx context.Context) ([]AppTopic, error) {
	var out []AppTopic
	return out, l.Call(ctx, "v1.app.topics.list", nil, &out)
}

// AppMessages delivers the app messages received on the given topics (exact
// names or "prefix.*"; "prefix.*" does not match the bare prefix) until ctx
// is done or the node stops. While ctx lives this subscription is a receiver:
// senders get no-receiver only when no subscription listens on the topic. A
// reader that falls behind misses messages, it never blocks the node. Topic
// filters are validated like the socket and HTTP paths do (at most 64, each a
// topic or "prefix.*"): an invalid one returns an error whose ReasonOf is
// "invalid", with no channel and nothing subscribed.
func (l *Node) AppMessages(ctx context.Context, topics ...string) (<-chan AppMessage, error) {
	if err := control.ValidateTopics(topics); err != nil {
		return nil, err
	}
	sub := l.n.Events().SubscribeWith(events.SubscribeOptions{Buffer: 256, Types: []string{string(events.AppMessage)}, Topics: topics})
	out := make(chan AppMessage)
	go func() {
		defer close(out)
		defer sub.Close()
		for {
			select {
			case ev, ok := <-sub.C():
				if !ok {
					return
				}
				m, ok := ev.Data.(events.AppMessageData)
				if !ok {
					continue
				}
				select {
				case out <- m:
				case <-ctx.Done():
					return
				case <-l.done:
					return
				}
			case <-ctx.Done():
				return
			case <-l.done:
				return
			}
		}
	}()
	return out, nil
}
