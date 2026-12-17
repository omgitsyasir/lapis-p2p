// Copyright (C) 2026 The lapis-p2p Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package node

import (
	"context"
	"encoding/json"
	"net/netip"
	"time"

	"github.com/omgitsyasir/lapis-p2p/pkg/bridge"
	"github.com/omgitsyasir/lapis-p2p/pkg/capabilities"
	"github.com/omgitsyasir/lapis-p2p/pkg/config"
	"github.com/omgitsyasir/lapis-p2p/pkg/control"
	"github.com/omgitsyasir/lapis-p2p/pkg/discovery"
	"github.com/omgitsyasir/lapis-p2p/pkg/events"
	"github.com/omgitsyasir/lapis-p2p/pkg/identity"
	"github.com/omgitsyasir/lapis-p2p/pkg/mesh"
	"github.com/omgitsyasir/lapis-p2p/pkg/pairing"
	"github.com/omgitsyasir/lapis-p2p/pkg/peers"
	"github.com/omgitsyasir/lapis-p2p/pkg/services"
	"github.com/omgitsyasir/lapis-p2p/pkg/version"
)

// Status is the result of v1.status.
type Status struct {
	DeviceID       string               `json:"deviceId"`
	DeviceName     string               `json:"deviceName"`
	Profile        string               `json:"profile"`
	Version        string               `json:"version"`
	Tier           string               `json:"tier"`
	StartedAt      time.Time            `json:"startedAt"`
	UptimeSeconds  int64                `json:"uptimeSeconds"`
	ControlAddress string               `json:"controlAddress"`
	HTTPAddress    string               `json:"httpAddress,omitempty"`
	Listen         []string             `json:"listen" desc:"Bound transport URLs with actual ports."`
	ListenErrors   []events.ListenError `json:"listenErrors" desc:"Listeners that could not bind as configured (see reason); an entry with fallback is listening on that URL instead, one without is not running. Empty when all listeners are up."`
	LANDiscovery   bool                 `json:"lanDiscovery"`
	PeersConnected int                  `json:"peersConnected"`
	PeersTotal     int                  `json:"peersTotal"`
	Mesh           MeshAddress          `json:"mesh"`

	ExternalAddresses []string                 `json:"externalAddresses" desc:"Addresses learnt from STUN and port mappings."`
	NATMappings       []events.NATMapping      `json:"natMappings"`
	Relay             string                   `json:"relay,omitempty" desc:"relay:// URL this device is joined to and reachable at."`
	GlobalDiscovery   []discovery.ServerStatus `json:"globalDiscovery"`
	PairingSessions   int                      `json:"pairingSessions"`
	MeshRunning       bool                     `json:"meshRunning" desc:"The mesh netstack and router are running (mesh.enabled and the mesh build tag)."`
	ProxyAddress      string                   `json:"proxyAddress,omitempty" desc:"Bound SOCKS5/HTTP proxy address, when running."`
	Forwards          int                      `json:"forwards"`
	Transfers         int                      `json:"transfers" desc:"Transfers not finished yet (either direction)."`
	ConfigVersion     string                   `json:"configVersion" desc:"Version of the running config (see ifVersion)."`
}

// ExposeParams exposes (or replaces) a local service.
type ExposeParams struct {
	Name            string              `json:"name"`
	Target          string              `json:"target" desc:"host:port or host:first-last."`
	Protocols       []string            `json:"protocols,omitempty" desc:"Default [\"tcp\"]."`
	Allow           []identity.DeviceID `json:"allow,omitempty"`
	AllowAllTrusted bool                `json:"allowAllTrusted,omitempty"`
	Mode            string              `json:"mode,omitempty" enum:"stream,datagram" desc:"Default UDP delivery announced to peers; default stream."`
	ConfigCAS
}

// ServiceNameParams names an exposed service.
type ServiceNameParams struct {
	Name string `json:"name"`
}

// ConnectParams creates a local forward to a peer's service.
type ConnectParams struct {
	Peer                  string   `json:"peer" desc:"Peer DeviceID, short ID or name."`
	Service               string   `json:"service"`
	Protocols             []string `json:"protocols,omitempty" desc:"Default: what the peer's manifest offers, else [\"tcp\"]."`
	Listen                string   `json:"listen,omitempty" desc:"Loopback host:port[-last]; default: the service's own ports on 127.0.0.1 (from the manifest)."`
	Persist               bool     `json:"persist,omitempty" desc:"Store in config.json and restore at start (needs fixed ports)."`
	ConnectTimeoutSeconds int      `json:"connectTimeoutSeconds,omitempty"`
	Mode                  string   `json:"mode,omitempty" enum:"stream,datagram" desc:"UDP delivery; default: what the service announces, else stream."`
}

// DisconnectParams closes a forward.
type DisconnectParams struct {
	ID string `json:"id" desc:"Forward ID (its listen address)."`
}

// RemoteServices is one peer's manifest.
type RemoteServices struct {
	DeviceID string                `json:"deviceId"`
	Name     string                `json:"name,omitempty"`
	Services []events.ServiceEntry `json:"services"`
}

// ServicesList is the result of v1.services.list.
type ServicesList struct {
	Exposed   []config.ServiceConfig   `json:"exposed"`
	Available []RemoteServices         `json:"available" desc:"Services peers offer to this device (last manifest each)."`
	Forwards  []services.ForwardStatus `json:"forwards"`
}

// PairStartParams opens a pairing session on this (host) device.
type PairStartParams struct {
	Mode       string `json:"mode" enum:"code,invite" desc:"code: short code for the LAN; invite: lapis://pair URI usable anywhere."`
	TTLSeconds int    `json:"ttlSeconds,omitempty" desc:"Session lifetime; default 600."`
	MaxBytes   int    `json:"maxBytes,omitempty" desc:"Invite mode: longest allowed URI in bytes; addresses are dropped by priority. 0 = no limit."`
}

// PairAcceptParams pairs with the device that issued a code or invite.
type PairAcceptParams struct {
	Code string `json:"code" desc:"Short code (1234-ABCD-EFGH) or lapis://pair invite URI."`
	Name string `json:"name,omitempty" desc:"Name to store for the new peer; default: the name it announces."`
}

// PairCancelParams ends a pairing session.
type PairCancelParams struct {
	SessionID string `json:"sessionId"`
}

// MeshAddress shows the addresses this device will use on the mesh.
type MeshAddress struct {
	Enabled       bool   `json:"enabled"`
	IPv6          string `json:"ipv6"`
	IPv4Candidate string `json:"ipv4Candidate" desc:"First-choice IPv4 address; the final one is negotiated with peers."`
	IPv4          string `json:"ipv4,omitempty" desc:"IPv4 address in use while the mesh runs (differs from ipv4Candidate after a collision)."`
}

// ConfigPathParams addresses part of the config by dotted path or JSON Pointer.
type ConfigPathParams struct {
	Path string `json:"path,omitempty" desc:"Dotted path (mesh.enabled) or JSON Pointer (/extensions/com.example); empty means the whole config."`
}

// ConfigCAS is embedded in the parameters of config edits that support
// compare-and-swap.
type ConfigCAS struct {
	IfVersion string `json:"ifVersion,omitempty" desc:"Fail with -32002 version-mismatch unless the config version is still this."`
}

// ConfigVersioned is embedded in the result of a config edit.
type ConfigVersioned struct {
	ConfigVersion string `json:"configVersion" desc:"Config version after the edit."`
}

// EditOK acknowledges a config edit.
type EditOK struct {
	OK bool `json:"ok"`
	ConfigVersioned
}

// ConfigGetParams are the parameters of v1.config.get.
type ConfigGetParams struct {
	Path        string `json:"path,omitempty" desc:"Dotted path (mesh.enabled) or JSON Pointer (/extensions/com.example); empty means the whole config."`
	WithVersion bool   `json:"withVersion,omitempty" desc:"Return {version, value} instead of the bare value."`
}

// ConfigGetResult is the result of v1.config.get with withVersion.
type ConfigGetResult struct {
	Version string `json:"version" desc:"Version of the whole config the value was read from."`
	Value   any    `json:"value"`
}

// ConfigSetParams sets a value in the config.
type ConfigSetParams struct {
	Path  string          `json:"path"`
	Value json.RawMessage `json:"value"`
	ConfigCAS
}

// ConfigUnsetParams removes a map key or array element from the config.
type ConfigUnsetParams struct {
	Path string `json:"path" desc:"Dotted path or JSON Pointer."`
	ConfigCAS
}

// ConfigReplaceParams replaces the whole config.
type ConfigReplaceParams struct {
	Config *config.Config `json:"config"`
	ConfigCAS
}

// PeerAddParams adds a trusted peer.
type PeerAddParams struct {
	DeviceID   identity.DeviceID `json:"deviceId"`
	Name       string            `json:"name,omitempty"`
	Addresses  []string          `json:"addresses,omitempty" desc:"Default [\"dynamic\"] (LAN/global discovery)."`
	AutoAccept bool              `json:"autoAccept,omitempty"`
	ConfigCAS
}

// PeerParams names one peer.
type PeerParams struct {
	DeviceID identity.DeviceID `json:"deviceId"`
}

// PeerRemoveParams are the parameters of v1.peers.remove.
type PeerRemoveParams struct {
	DeviceID identity.DeviceID `json:"deviceId"`
	IfRole   string            `json:"ifRole,omitempty" enum:"restricted,full,admin" desc:"Remove only if the peer's effective role is this."`
	ConfigCAS
}

// UnexposeParams are the parameters of v1.services.unexpose.
type UnexposeParams struct {
	Name string `json:"name"`
	ConfigCAS
}

// PeerEditResult is the result of v1.peers.add, v1.peer.role and v1.peer.set.
type PeerEditResult struct {
	peers.Status
	ConfigVersioned
}

// PingResult is the result of v1.peers.ping.
type PingResult struct {
	RTTMillis float64 `json:"rttMillis" desc:"0 means below the clock resolution (coarse on Windows)."`
}

// OK is a generic acknowledgement.
type OK struct {
	OK bool `json:"ok"`
}

func newMux(n *Node) *control.Mux {
	m := control.NewMux()
	m.Register(
		control.Typed("v1.status", "Daemon and device status.", func(context.Context, struct{}) (Status, error) {
			return n.status(), nil
		}),
		control.Typed("v1.capabilities", "Build tags, tier, protocol versions and features of this binary.", func(context.Context, struct{}) (capabilities.Report, error) {
			return capabilities.Get(), nil
		}),
		control.Typed("v1.config.get", "Read the running config or a value inside it; with withVersion, also the config version.", func(ctx context.Context, p ConfigGetParams) (any, error) {
			cfg, version := n.configVersioned()
			v, err := cfg.Get(p.Path)
			if err != nil {
				return nil, fail(err, "")
			}
			if p.WithVersion {
				return ConfigGetResult{Version: version, Value: v}, nil
			}
			return v, nil
		}),
		control.Typed("v1.config.set", "Set one value; the result is validated and saved atomically.", func(ctx context.Context, p ConfigSetParams) (EditOK, error) {
			if p.Path == "" || len(p.Value) == 0 {
				return EditOK{}, errInvalid("path and value are required")
			}
			return n.editOK(ctx, p.IfVersion, func(c *config.Config) (*config.Config, error) { return c.Set(p.Path, p.Value) })
		}),
		control.Typed("v1.config.unset", "Remove a map key or array element.", func(ctx context.Context, p ConfigUnsetParams) (EditOK, error) {
			if p.Path == "" {
				return EditOK{}, errInvalid("path is required")
			}
			return n.editOK(ctx, p.IfVersion, func(c *config.Config) (*config.Config, error) { return c.Unset(p.Path) })
		}),
		control.Typed("v1.config.replace", "Replace the whole config; it is validated and saved atomically.", func(ctx context.Context, p ConfigReplaceParams) (EditOK, error) {
			if p.Config == nil {
				return EditOK{}, errInvalid("config is required")
			}
			return n.editOK(ctx, p.IfVersion, func(*config.Config) (*config.Config, error) { return p.Config, nil })
		}),
		control.Typed("v1.peers.list", "Configured peers with live connection state.", func(context.Context, struct{}) ([]peers.Status, error) {
			return n.peerList(), nil
		}),
		control.Typed("v1.peers.add", "Trust a peer (persisted); it is dialed when discovered or via static addresses.", func(ctx context.Context, p PeerAddParams) (PeerEditResult, error) {
			if p.DeviceID.IsEmpty() {
				return PeerEditResult{}, errInvalid("deviceId is required")
			}
			if p.DeviceID == n.DeviceID() {
				return PeerEditResult{}, errInvalid("cannot add this device as its own peer")
			}
			pc := config.PeerConfig{DeviceID: p.DeviceID, Name: p.Name, Addresses: p.Addresses, AutoAccept: p.AutoAccept}
			version, err := n.editTyped(ctx, p.IfVersion, func(c *config.Config) (*config.Config, error) { return c.AddPeer(pc) })
			if err != nil {
				return PeerEditResult{}, err
			}
			return n.peerEdited(p.DeviceID, version), nil
		}),
		control.Typed("v1.peers.remove", "Stop trusting a peer and drop its connection.", func(ctx context.Context, p PeerRemoveParams) (EditOK, error) {
			return n.editOK(ctx, p.IfVersion, func(c *config.Config) (*config.Config, error) { return c.RemovePeerIfRole(p.DeviceID, p.IfRole) })
		}),
		control.Typed("v1.peers.ping", "Measure round-trip time to a connected peer over its control stream.", func(ctx context.Context, p PeerParams) (PingResult, error) {
			m := n.Peers()
			if m == nil {
				return PingResult{}, errNotRunning()
			}
			rtt, err := m.Ping(ctx, p.DeviceID)
			if err != nil {
				return PingResult{}, fail(err, "")
			}
			return PingResult{RTTMillis: float64(rtt.Microseconds()) / 1000}, nil
		}),
		control.Typed("v1.discovery.lan", "Devices currently announcing themselves on the LAN, trusted or not.", func(context.Context, struct{}) ([]discovery.Entry, error) {
			return n.LANDevices(), nil
		}),
		control.Typed("v1.discovery.global", "State of each global discovery server.", func(context.Context, struct{}) ([]discovery.ServerStatus, error) {
			return n.globalStatus(), nil
		}),
		control.Typed("v1.pair.start", "Open a pairing session (single use; ends after success, expiry or too many wrong attempts).", func(ctx context.Context, p PairStartParams) (pairing.Info, error) {
			m := n.Pairing()
			if m == nil {
				return pairing.Info{}, errNotRunning()
			}
			if p.TTLSeconds < 0 || p.TTLSeconds > 7*24*3600 {
				return pairing.Info{}, errInvalid("ttlSeconds must be between 0 and 604800")
			}
			if p.MaxBytes < 0 {
				return pairing.Info{}, errInvalid("maxBytes must not be negative")
			}
			info, err := m.StartLimited(p.Mode, time.Duration(p.TTLSeconds)*time.Second, p.MaxBytes)
			if err != nil {
				return info, fail(err, control.ReasonInvalid)
			}
			return info, nil
		}),
		control.Typed("v1.pair.accept", "Pair with the device that showed this code or invite; on success both devices trust each other.", func(ctx context.Context, p PairAcceptParams) (peers.Status, error) {
			m := n.Pairing()
			if m == nil {
				return peers.Status{}, errNotRunning()
			}
			pc, err := m.Accept(ctx, p.Code, p.Name)
			if err != nil {
				return peers.Status{}, pairAcceptErr(err)
			}
			return n.peerStatus(pc.DeviceID), nil
		}),
		control.Typed("v1.pair.list", "Open pairing sessions on this device.", func(context.Context, struct{}) ([]pairing.Info, error) {
			if m := n.Pairing(); m != nil {
				return m.Sessions(), nil
			}
			return []pairing.Info{}, nil
		}),
		control.Typed("v1.pair.cancel", "End a pairing session.", func(ctx context.Context, p PairCancelParams) (OK, error) {
			m := n.Pairing()
			if m == nil {
				return OK{}, errNotRunning()
			}
			if err := m.Cancel(p.SessionID); err != nil {
				return OK{}, fail(err, control.ReasonNotFound)
			}
			return OK{true}, nil
		}),
		control.Typed("v1.services.list", "Exposed services, services peers offer to this device, and local forwards.", func(context.Context, struct{}) (ServicesList, error) {
			return n.servicesList(), nil
		}),
		control.Typed("v1.services.expose", "Expose a local TCP/UDP endpoint to allowed peers (persisted; replaces a service of the same name).", func(ctx context.Context, p ExposeParams) (ServiceEditResult, error) {
			s := config.ServiceConfig{Name: p.Name, Target: p.Target, Protocols: p.Protocols, Allow: p.Allow, AllowAllTrusted: p.AllowAllTrusted, Mode: p.Mode}
			if len(s.Protocols) == 0 {
				s.Protocols = []string{"tcp"}
			}
			if s.Allow == nil {
				s.Allow = []identity.DeviceID{}
			}
			version, err := n.editTyped(ctx, p.IfVersion, func(c *config.Config) (*config.Config, error) { return c.SetService(s), nil })
			if err != nil {
				return ServiceEditResult{}, err
			}
			return ServiceEditResult{ServiceConfig: s, ConfigVersioned: ConfigVersioned{ConfigVersion: version}}, nil
		}),
		control.Typed("v1.services.unexpose", "Stop exposing a service; open connections to it are closed.", func(ctx context.Context, p UnexposeParams) (EditOK, error) {
			return n.editOK(ctx, p.IfVersion, func(c *config.Config) (*config.Config, error) { return c.RemoveService(p.Name) })
		}),
		control.Typed("v1.services.connect", "Forward a local loopback port to a peer's service; the peer is dialed on demand.", func(ctx context.Context, p ConnectParams) (services.ForwardStatus, error) {
			return n.connectForward(ctx, p)
		}),
		control.Typed("v1.services.disconnect", "Close a local forward (and remove it from config if persisted).", func(ctx context.Context, p DisconnectParams) (OK, error) {
			return n.disconnectForward(ctx, p.ID)
		}),
		control.Typed("v1.bridges.list", "UDP broadcast bridges and their counters.", func(context.Context, struct{}) ([]bridge.Status, error) {
			if nw := n.network(); nw != nil {
				return nw.bridge.Status(), nil
			}
			return []bridge.Status{}, nil
		}),
		control.Typed("v1.daemon.shutdown", "Stop the daemon gracefully.", func(context.Context, struct{}) (OK, error) {
			n.Shutdown("rpc")
			return OK{true}, nil
		}),
	)
	m.Register(transferMethods(n)...)
	m.Register(appMethods(n)...)
	m.Register(peerMethods(n)...)
	m.Register(exitMethods(n)...)
	m.Register(shareMethods(n)...)
	return m
}

// editOK is editTyped for methods whose result is a bare acknowledgement.
func (n *Node) editOK(ctx context.Context, ifVersion string, f func(*config.Config) (*config.Config, error)) (EditOK, error) {
	version, err := n.editTyped(ctx, ifVersion, f)
	if err != nil {
		return EditOK{}, err
	}
	return EditOK{OK: true, ConfigVersioned: ConfigVersioned{ConfigVersion: version}}, nil
}

// peerEdited is the result of an edit of one peer entry.
func (n *Node) peerEdited(id identity.DeviceID, version string) PeerEditResult {
	return PeerEditResult{Status: n.peerStatus(id), ConfigVersioned: ConfigVersioned{ConfigVersion: version}}
}

func (n *Node) status() Status {
	cfg, cfgVersion := n.configVersioned()
	n.mu.RLock()
	started := n.started
	n.mu.RUnlock()
	st := Status{
		DeviceID:       n.DeviceID().String(),
		DeviceName:     cfg.Device.Name,
		Profile:        n.paths.Profile,
		Version:        version.Version,
		Tier:           capabilities.Get().Tier,
		StartedAt:      started.UTC(),
		ControlAddress: n.paths.ControlAddress,
		HTTPAddress:    n.httpAddress(),
		Listen:         append([]string{}, n.listenAddresses()...),
		ListenErrors:   n.ListenErrors(),
		LANDiscovery:   cfg.Discovery.Local.Enabled,
		Mesh:           MeshAddress{Enabled: cfg.Mesh.Enabled},
		ConfigVersion:  cfgVersion,
	}
	st.ExternalAddresses, st.NATMappings, st.GlobalDiscovery = []string{}, []events.NATMapping{}, n.globalStatus()
	if nw := n.network(); nw != nil {
		if a := nw.nat.ExternalAddresses(); a != nil {
			st.ExternalAddresses = a
		}
		st.NATMappings = nw.nat.Mappings()
		st.Relay = nw.relay.URL()
		st.PairingSessions = len(nw.pairing.Sessions())
		st.MeshRunning = nw.router != nil
		if nw.router != nil {
			if a := nw.router.IPv4(); a.IsValid() {
				st.Mesh.IPv4 = a.String()
			}
		}
		if nw.proxy != nil {
			st.ProxyAddress = nw.proxy.Addr()
		}
		st.Forwards = len(nw.services.Forwards())
		st.Transfers = nw.transfers.Unfinished()
	}
	for _, p := range n.peerList() {
		st.PeersTotal++
		if p.ConnectedAt != nil {
			st.PeersConnected++
		}
	}
	if !started.IsZero() {
		st.UptimeSeconds = int64(time.Since(started).Seconds())
	}
	if p, err := netip.ParsePrefix(cfg.Mesh.IPv6Prefix); err == nil {
		if a, err := mesh.DeviceIPv6(p, n.DeviceID()); err == nil {
			st.Mesh.IPv6 = a.String()
		}
	}
	if p, err := netip.ParsePrefix(cfg.Mesh.IPv4CIDR); err == nil {
		if a, err := mesh.IPv4Candidate(p, n.DeviceID(), 0); err == nil {
			st.Mesh.IPv4Candidate = a.String()
		}
	}
	return st
}

func (n *Node) globalStatus() []discovery.ServerStatus {
	if nw := n.network(); nw != nil {
		return nw.global.Status()
	}
	return []discovery.ServerStatus{}
}

// peerList returns live peer status, or config-only status before networking starts.
func (n *Node) peerList() []peers.Status {
	if m := n.Peers(); m != nil {
		return m.List()
	}
	out := []peers.Status{}
	for _, p := range n.Config().Peers {
		out = append(out, peers.StatusFromConfig(p))
	}
	peers.SortStatuses(out)
	return out
}

func (n *Node) peerStatus(id identity.DeviceID) peers.Status {
	if m := n.Peers(); m != nil {
		if s, ok := m.Get(id); ok {
			return s
		}
	}
	p, _ := n.Config().Peer(id)
	return peers.StatusFromConfig(p)
}

// RPCSchema returns the JSON Schema of every control method a daemon serves,
// without needing a running node.
func RPCSchema() map[string]any {
	m := newMux(&Node{})
	control.NewServer(m, nil, nil) // registers the built-in methods
	return m.JSONSchema()
}
