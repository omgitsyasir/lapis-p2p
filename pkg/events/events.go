// Copyright (C) 2026 The lapis-p2p Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

// Package events defines lapis-p2p's typed event stream: a stable envelope,
// a registry of event types with their payload types, an in-process bus and
// an NDJSON encoder.
//
// Event type names and payload fields are a public contract. Add new types
// and new optional fields freely; never rename or remove them without bumping
// version.EventsSchema.
package events

import (
	"encoding/json"
	"reflect"
	"slices"
	"strings"
	"time"

	"github.com/omgitsyasir/lapis-p2p/internal/jsonschema"
	"github.com/omgitsyasir/lapis-p2p/pkg/identity"
	"github.com/omgitsyasir/lapis-p2p/pkg/version"
)

// Type names an event, as "<area>.<what>".
type Type string

// Event is the envelope for every event, on the bus, over the control socket
// and on NDJSON output.
type Event struct {
	// Seq increases by one per published event. A gap means this subscriber
	// missed events (it was too slow); synthetic events have Seq 0.
	Seq  uint64    `json:"seq"`
	Time time.Time `json:"time"`
	Type Type      `json:"type"`
	Data any       `json:"data,omitempty"`
}

// Event types.
const (
	DaemonStarted  Type = "daemon.started"
	DaemonStopping Type = "daemon.stopping"
	ConfigChanged  Type = "config.changed"
	EventsDropped  Type = "events.dropped"

	PeerDiscovered   Type = "peer.discovered"
	PeerLost         Type = "peer.lost"
	PeerConnected    Type = "peer.connected"
	PeerDisconnected Type = "peer.disconnected"
	PeerRejected     Type = "peer.rejected"

	PeerAdded   Type = "peer.added"
	PeerRemoved Type = "peer.removed"
	PeerUpdated Type = "peer.updated"

	NATChanged  Type = "nat.changed"
	RelayJoined Type = "relay.joined"
	RelayLeft   Type = "relay.left"

	PairStarted   Type = "pair.started"
	PairSucceeded Type = "pair.succeeded"
	PairFailed    Type = "pair.failed"

	ServicesManifest Type = "services.manifest"
	ServiceDenied    Type = "service.denied"
	ForwardFailed    Type = "forward.failed"
	BridgeDropped    Type = "bridge.dropped"

	MeshIPv4Changed Type = "mesh.ipv4.changed"

	TransferOffered   Type = "transfer.offered"
	TransferAccepted  Type = "transfer.accepted"
	TransferProgress  Type = "transfer.progress"
	TransferCompleted Type = "transfer.completed"
	TransferFailed    Type = "transfer.failed"
	TransferSource    Type = "transfer.source"

	PeerIntroduced   Type = "peer.introduced"
	PeerUnintroduced Type = "peer.unintroduced"
	HostDenied       Type = "host.denied"
	AdminRequest     Type = "admin.request"
	CircuitOpened    Type = "circuit.opened"
	CircuitClosed    Type = "circuit.closed"

	AppMessage   Type = "app.message"
	AppDenied    Type = "app.denied"
	AppDelivered Type = "app.delivered"
	AppExpired   Type = "app.expired"
)

// DaemonStartedData is the payload of DaemonStarted.
type DaemonStartedData struct {
	DeviceID       string `json:"deviceId"`
	Profile        string `json:"profile"`
	Version        string `json:"version"`
	ControlAddress string `json:"controlAddress"`
	HTTPAddress    string `json:"httpAddress,omitempty"`
	// ListenAddresses are the bound transport URLs (actual ports).
	ListenAddresses []string `json:"listenAddresses,omitempty"`
	// ListenErrors lists listeners that could not bind as configured.
	ListenErrors []ListenError `json:"listenErrors,omitempty" desc:"Listeners that could not bind as configured; omitted when all are up."`
}

// DaemonStoppingData is the payload of DaemonStopping.
type DaemonStoppingData struct {
	Reason string `json:"reason" enum:"signal,rpc,error"`
}

// ConfigChangedData is the payload of ConfigChanged.
type ConfigChangedData struct {
	Source  string `json:"source" desc:"Who made the change; open string. Known: rpc, init, pairing, introducer, remote:<DeviceID>, expiry (later)."`
	Version string `json:"version" desc:"Config version after the change."`
}

// Values of ConfigChangedData.Source. The set is open: consumers must accept
// values they do not know.
const (
	ConfigSourceRPC          = "rpc"
	ConfigSourceInit         = "init" // reserved: nothing emits it yet
	ConfigSourcePairing      = "pairing"
	ConfigSourceIntroducer   = "introducer"
	ConfigSourceExpiry       = "expiry"  // reserved: nothing emits it yet
	ConfigSourceRemotePrefix = "remote:" // followed by the admin's DeviceID
)

// KnownConfigSource reports whether s is a documented config.changed source.
func KnownConfigSource(s string) bool {
	switch s {
	case ConfigSourceRPC, ConfigSourceInit, ConfigSourcePairing, ConfigSourceIntroducer, ConfigSourceExpiry:
		return true
	}
	id, ok := strings.CutPrefix(s, ConfigSourceRemotePrefix)
	if !ok {
		return false
	}
	d, err := identity.ParseDeviceID(id)
	return err == nil && !d.IsEmpty()
}

// EventsDroppedData is the payload of EventsDropped, sent to a subscriber
// that fell behind, before the next event it does receive.
type EventsDroppedData struct {
	Count uint64 `json:"count"`
}

// PeerDiscoveredData is the payload of PeerDiscovered. It is emitted for any
// device seen on the LAN, trusted or not (pairing UIs list nearby devices).
type PeerDiscoveredData struct {
	DeviceID   string   `json:"deviceId"`
	Addresses  []string `json:"addresses"`
	InstanceID int64    `json:"instanceId" desc:"Random per daemon start; a change means the device restarted."`
	Source     string   `json:"source" enum:"lan,global"`
	Trusted    bool     `json:"trusted"`
}

// PeerLostData is the payload of PeerLost.
type PeerLostData struct {
	DeviceID string `json:"deviceId"`
	Source   string `json:"source" enum:"lan"`
}

// PeerConnectedData is the payload of PeerConnected.
type PeerConnectedData struct {
	DeviceID      string   `json:"deviceId"`
	Name          string   `json:"name,omitempty" desc:"Name the peer announced in its hello."`
	State         string   `json:"state" enum:"connected-lan,connected-wan,relayed"`
	Transport     string   `json:"transport" enum:"quic,tcp,relay"`
	RemoteAddress string   `json:"remoteAddress" desc:"For relayed connections, the relay's address."`
	Outbound      bool     `json:"outbound"`
	Upgrade       bool     `json:"upgrade,omitempty" desc:"This connection replaced a live one on a worse transport (relay→tcp→quic)."`
	Features      []string `json:"features,omitempty" desc:"Wire features the peer announced in its hello; absent for peers that sent none (v0.1.0)."`
}

// PeerDisconnectedData is the payload of PeerDisconnected.
type PeerDisconnectedData struct {
	DeviceID   string    `json:"deviceId"`
	Reason     string    `json:"reason"`
	LastSeenAt time.Time `json:"lastSeenAt" desc:"RFC 3339 UTC time of the disconnect."`
}

// PeerRejectedData is the payload of PeerRejected: a device that is not
// trusted tried to connect, or presented the wrong identity.
type PeerRejectedData struct {
	DeviceID string `json:"deviceId"`
	Inbound  bool   `json:"inbound"`
	Reason   string `json:"reason"`
}

// PeerAddedData is the payload of PeerAdded.
type PeerAddedData struct {
	DeviceID string `json:"deviceId"`
	Name     string `json:"name" desc:"Configured name; may be empty."`
	Role     string `json:"role" desc:"Effective role: restricted, full or admin; open string."`
	Source   string `json:"source" desc:"Who made the change; same vocabulary as config.changed."`
}

// PeerRemovedData is the payload of PeerRemoved.
type PeerRemovedData struct {
	DeviceID string `json:"deviceId"`
	Name     string `json:"name" desc:"Last configured name; may be empty."`
	Source   string `json:"source" desc:"Who made the change; same vocabulary as config.changed."`
}

// PeerUpdatedData is the payload of PeerUpdated. Name and Role are always the
// new values; each optional field is set exactly when Changed names it.
type PeerUpdatedData struct {
	DeviceID     string           `json:"deviceId"`
	Name         string           `json:"name" desc:"Configured name after the change."`
	Role         string           `json:"role" desc:"Effective role after the change; open string."`
	Changed      []string         `json:"changed" desc:"Changed settings. Known: name, addresses, autoAccept, role, overrides, introducer, introducedBy; open set."`
	Addresses    *[]string        `json:"addresses,omitempty" desc:"present when listed in changed; token values are REDACTED"`
	AutoAccept   *bool            `json:"autoAccept,omitempty" desc:"present when listed in changed"`
	Overrides    *map[string]bool `json:"overrides,omitempty" desc:"present when listed in changed"`
	Introducer   *bool            `json:"introducer,omitempty" desc:"present when listed in changed"`
	IntroducedBy *string          `json:"introducedBy,omitempty" desc:"present when listed in changed"`
}

// Descriptor documents one event type.
type Descriptor struct {
	Type        Type
	Description string
	Data        any // zero value of the payload type
}

var descriptors = []Descriptor{
	{DaemonStarted, "The daemon finished starting and is accepting control connections.", DaemonStartedData{}},
	{DaemonStopping, "The daemon is shutting down.", DaemonStoppingData{}},
	{ConfigChanged, "The running configuration was replaced and saved.", ConfigChangedData{}},
	{PeerAdded, "A peer was added to the config (published after config.changed).", PeerAddedData{}},
	{PeerRemoved, "A peer was removed from the config (published after config.changed).", PeerRemovedData{}},
	{PeerUpdated, "A configured peer's settings changed (published after config.changed).", PeerUpdatedData{}},
	{EventsDropped, "This subscriber was too slow and missed events.", EventsDroppedData{}},
	{PeerDiscovered, "A device was seen (or restarted) on the LAN.", PeerDiscoveredData{}},
	{PeerLost, "A LAN device stopped announcing itself.", PeerLostData{}},
	{PeerConnected, "An authenticated connection to a trusted peer is up.", PeerConnectedData{}},
	{PeerDisconnected, "The connection to a peer ended.", PeerDisconnectedData{}},
	{PeerRejected, "A connection was refused during the TLS handshake.", PeerRejectedData{}},
	{NATChanged, "The set of externally reachable addresses (STUN, UPnP, NAT-PMP) changed.", NATChangedData{}},
	{RelayJoined, "This device joined a relay and is reachable through it.", RelayJoinedData{}},
	{RelayLeft, "The connection to a joined relay ended.", RelayLeftData{}},
	{PairStarted, "A pairing session is waiting for the other device.", PairStartedData{}},
	{PairSucceeded, "Pairing completed; the other device is now a trusted peer.", PairSucceededData{}},
	{PairFailed, "A pairing attempt failed (wrong code, timeout, cancelled).", PairFailedData{}},
	{ServicesManifest, "A peer announced the services this device may use.", ServicesManifestData{}},
	{ServiceDenied, "A peer asked for a service it may not use (or that does not exist).", ServiceDeniedData{}},
	{ForwardFailed, "A local connection to a forward could not reach the peer's service.", ForwardFailedData{}},
	{BridgeDropped, "Bridge packets were dropped by the rate limit (reported at most every 10s).", BridgeDroppedData{}},
	{TransferOffered, "A peer offered files to this device; approve or reject unless it was accepted automatically.", TransferOfferedData{}},
	{TransferAccepted, "A transfer was accepted and chunks are moving (either direction).", TransferData{}},
	{TransferProgress, "Transfer progress (at most every 500ms per transfer).", TransferData{}},
	{TransferCompleted, "Every file of a transfer is verified and in place.", TransferData{}},
	{TransferFailed, "A transfer ended without completing: failed, cancelled or rejected (by either side).", TransferFailedData{}},
	{TransferSource, "An additional source of an incoming transfer changed state (added, unavailable, refused, mismatch, failed).", TransferSourceData{}},
	{PeerIntroduced, "An introducer added a peer from its own peer list (always as restricted).", PeerIntroducedData{}},
	{PeerUnintroduced, "An introducer no longer lists a peer it added, and the peer (never pinned here) was removed.", PeerIntroducedData{}},
	{HostDenied, "A peer asked for a host module (discovery, relay, exit, admin) it may not use, or a limit refused it.", HostDeniedData{}},
	{AdminRequest, "An admin peer called a control method remotely (audit trail).", AdminRequestData{}},
	{CircuitOpened, "This device's relay server joined two peers with a circuit.", CircuitData{}},
	{CircuitClosed, "A relay circuit through this device ended.", CircuitData{}},
	{MeshIPv4Changed, "This device moved to another mesh IPv4 address because a peer with a smaller DeviceID claimed the same one.", MeshIPv4ChangedData{}},
	{AppMessage, "A peer sent this device an app message on a topic it allows (data is the sender's JSON, never interpreted).", AppMessageData{}},
	{AppDenied, "A peer sent an app message on a topic that is unknown or not allowed for it.", AppDeniedData{}},
	{AppDelivered, "A peer acknowledged an app message this device sent, directly or from the queue.", AppDeliveredData{}},
	{AppExpired, "A queued app message was dropped without being delivered.", AppExpiredData{}},
}

// NATChangedData is the payload of NATChanged.
type NATChangedData struct {
	ExternalAddresses []string     `json:"externalAddresses" desc:"Addresses other devices can dial, as announced to global discovery."`
	Mappings          []NATMapping `json:"mappings"`
}

// NATMapping describes one discovered or requested external endpoint.
type NATMapping struct {
	Method    string `json:"method" enum:"stun,upnp,natpmp"`
	Protocol  string `json:"protocol" enum:"udp,tcp"`
	Internal  string `json:"internal" desc:"Local listen address (host:port)."`
	External  string `json:"external" desc:"Public address (host:port)."`
	ExpiresAt string `json:"expiresAt,omitempty" desc:"RFC 3339 lease expiry for port mappings."`
}

// RelayJoinedData is the payload of RelayJoined.
type RelayJoinedData struct {
	URL string `json:"url" desc:"relay:// URL announced to peers."`
}

// RelayLeftData is the payload of RelayLeft.
type RelayLeftData struct {
	URL    string `json:"url"`
	Reason string `json:"reason"`
}

// PairStartedData is the payload of PairStarted.
type PairStartedData struct {
	SessionID string `json:"sessionId"`
	Mode      string `json:"mode" enum:"code,invite"`
	ExpiresAt string `json:"expiresAt"`
}

// PairSucceededData is the payload of PairSucceeded.
type PairSucceededData struct {
	SessionID string `json:"sessionId,omitempty" desc:"Set on the device that started the session."`
	DeviceID  string `json:"deviceId"`
	Name      string `json:"name,omitempty"`
	Mode      string `json:"mode" enum:"code,invite"`
	Role      string `json:"role" enum:"host,acceptor"`
}

// PairFailedData is the payload of PairFailed.
type PairFailedData struct {
	SessionID string `json:"sessionId,omitempty"`
	DeviceID  string `json:"deviceId,omitempty" desc:"The other device, if the handshake got that far."`
	Mode      string `json:"mode" enum:"code,invite"`
	Role      string `json:"role" enum:"host,acceptor"`
	Reason    string `json:"reason"`
	Final     bool   `json:"final,omitempty" desc:"The session is over (expired, cancelled, too many attempts, or the acceptor gave up). Host-side attempts that leave the session open are not final."`
}

// Descriptors lists every event type this build can emit.
func Descriptors() []Descriptor { return slices.Clone(descriptors) }

// SchemaID is the $id of the events JSON Schema.
const SchemaID = "https://github.com/omgitsyasir/lapis-p2p/schema/events.v1.json"

// JSONSchema returns a JSON Schema describing every event as a tagged union
// on "type".
func JSONSchema() map[string]any {
	var variants []any
	for _, d := range descriptors {
		env := jsonschema.Of(reflect.TypeFor[Event]())
		props := env["properties"].(jsonschema.Schema)
		props["type"] = jsonschema.Schema{"const": string(d.Type)}
		props["data"] = jsonschema.Of(reflect.TypeOf(d.Data))
		env["description"] = d.Description
		variants = append(variants, env)
	}
	return map[string]any{
		"$schema":       jsonschema.Draft,
		"$id":           SchemaID,
		"title":         "lapis-p2p events",
		"x-version":     version.EventsSchema,
		"oneOf":         variants,
		"discriminator": map[string]any{"propertyName": "type"},
	}
}

// ServiceEntry describes one service in a manifest.
type ServiceEntry struct {
	Name      string   `json:"name"`
	Protocols []string `json:"protocols"`
	Port      uint16   `json:"port" desc:"First target port on the exposing device."`
	Count     int      `json:"count" desc:"Number of consecutive ports."`
	Mode      string   `json:"mode,omitempty" enum:"stream,datagram" desc:"Default UDP delivery for forwards to this service."`
}

// ServicesManifestData is the payload of ServicesManifest.
type ServicesManifestData struct {
	DeviceID string         `json:"deviceId"`
	Services []ServiceEntry `json:"services"`
}

// ServiceDeniedData is the payload of ServiceDenied.
type ServiceDeniedData struct {
	DeviceID string `json:"deviceId" desc:"Empty when a mesh caller's address belongs to no trusted peer."`
	Service  string `json:"service"`
	Proto    string `json:"proto"`
	Mesh     bool   `json:"mesh,omitempty" desc:"The request came over the mesh netstack rather than a service stream."`
}

// ForwardFailedData is the payload of ForwardFailed.
type ForwardFailedData struct {
	Listen   string `json:"listen"`
	DeviceID string `json:"deviceId"`
	Service  string `json:"service"`
	Proto    string `json:"proto"`
	Reason   string `json:"reason"`
}

// BridgeDroppedData is the payload of BridgeDropped.
type BridgeDroppedData struct {
	Bridge string `json:"bridge"`
	Count  int    `json:"count"`
}

// MeshIPv4ChangedData is the payload of MeshIPv4Changed.
type MeshIPv4ChangedData struct {
	Address  string `json:"address"`
	Previous string `json:"previous"`
	DeviceID string `json:"deviceId,omitempty" desc:"The peer whose claim caused the move, when known."`
}

// TransferOfferedData is the payload of TransferOffered.
type TransferOfferedData struct {
	ID         string `json:"id"`
	DeviceID   string `json:"deviceId"`
	Name       string `json:"name"`
	Files      int    `json:"files"`
	Bytes      int64  `json:"bytes"`
	Share      string `json:"share,omitempty" desc:"Set when this device pulled from that share."`
	AutoAccept bool   `json:"autoAccept,omitempty" desc:"Accepted without asking (the peer has autoAccept, a transfer route does, or this device pulled it)."`
	Tag        string `json:"tag,omitempty" desc:"Sender-chosen tag (untrusted metadata)."`
	Directory  string `json:"directory,omitempty" desc:"Destination directory chosen so far."`
}

// TransferData is the payload of TransferAccepted, TransferProgress and TransferCompleted.
type TransferData struct {
	ID            string `json:"id"`
	Direction     string `json:"direction" enum:"in,out"`
	DeviceID      string `json:"deviceId"`
	Name          string `json:"name"`
	BytesTotal    int64  `json:"bytesTotal"`
	BytesDone     int64  `json:"bytesDone" desc:"Receiving: verified bytes in place. Sending: chunk bytes sent."`
	BytesReceived int64  `json:"bytesReceived,omitempty" desc:"Chunk bytes read from the network."`
	BytesReused   int64  `json:"bytesReused,omitempty" desc:"Bytes taken from local files with the same content instead of the network."`
	Tag           string `json:"tag,omitempty" desc:"Sender-chosen tag (untrusted metadata)."`
	Directory     string `json:"directory,omitempty" desc:"Destination directory (incoming)."`
	Share         string `json:"share,omitempty" desc:"Share the transfer was pulled from."`
}

// TransferFailedData is the payload of TransferFailed.
type TransferFailedData struct {
	ID        string `json:"id"`
	Direction string `json:"direction" enum:"in,out"`
	DeviceID  string `json:"deviceId"`
	Name      string `json:"name,omitempty"`
	State     string `json:"state" enum:"failed,cancelled,rejected"`
	Reason    string `json:"reason,omitempty"`
	Tag       string `json:"tag,omitempty" desc:"Sender-chosen tag (untrusted metadata)."`
	Directory string `json:"directory,omitempty" desc:"Destination directory (incoming)."`
	Share     string `json:"share,omitempty" desc:"Share the transfer was pulled from."`
}

// TransferSourceData is the payload of TransferSource.
type TransferSourceData struct {
	ID       string `json:"id" desc:"Incoming transfer."`
	DeviceID string `json:"deviceId" desc:"The source peer."`
	Share    string `json:"share,omitempty" desc:"Share reference used on the source."`
	State    string `json:"state" enum:"active,unavailable,mismatch,refused,failed"`
	Reason   string `json:"reason,omitempty"`
	Tag      string `json:"tag,omitempty" desc:"Sender-chosen tag of the transfer."`
}

// PeerIntroducedData is the payload of PeerIntroduced and PeerUnintroduced.
type PeerIntroducedData struct {
	DeviceID   string `json:"deviceId"`
	Name       string `json:"name,omitempty"`
	Introducer string `json:"introducer"`
}

// HostDeniedData is the payload of HostDenied.
type HostDeniedData struct {
	DeviceID string `json:"deviceId"`
	Module   string `json:"module" enum:"discovery,relay,exit,admin"`
	Reason   string `json:"reason"`
	Target   string `json:"target,omitempty" desc:"Requested peer (discovery, relay) or host:port (exit)."`
}

// AdminRequestData is the payload of AdminRequest.
type AdminRequestData struct {
	DeviceID string `json:"deviceId"`
	Method   string `json:"method"`
	Allowed  bool   `json:"allowed"`
	Error    string `json:"error,omitempty"`
}

// CircuitData is the payload of CircuitOpened and CircuitClosed.
type CircuitData struct {
	From  string `json:"from" desc:"Peer that opened the circuit."`
	To    string `json:"to"`
	Bytes int64  `json:"bytes,omitempty" desc:"Bytes carried in both directions (circuit.closed)."`
}

// Reasons a listener could not bind as configured (ListenError.Reason).
const (
	ListenReasonFamilyUnsupported = "address-family-unsupported"
	ListenReasonAddrInUse         = "address-in-use"
	ListenReasonPermissionDenied  = "permission-denied"
	ListenReasonOther             = "other"
)

// ListenError reports a listener that could not bind as configured.
type ListenError struct {
	Address  string `json:"address" desc:"The configured listen URL."`
	Reason   string `json:"reason" enum:"address-family-unsupported,address-in-use,permission-denied,other" desc:"Why the first bind attempt failed. Clients should key on this, not on message."`
	Message  string `json:"message" desc:"The operating system's error text for the first bind attempt (may be localised)."`
	Fallback string `json:"fallback,omitempty" desc:"Present only when the configured non-zero port could not be bound and the listener is running on an ephemeral port instead: the URL actually listening. An entry without fallback is a listener that is not running."`
}

// TopicEvent is implemented by event payloads that carry an app message
// topic. Subscriptions with topic filters only see matching topics.
type TopicEvent interface{ EventTopic() string }

// AppMessageData is the payload of AppMessage.
type AppMessageData struct {
	ID         string          `json:"id" desc:"Message ID chosen by the sender; a retry of the same message keeps it."`
	DeviceID   string          `json:"deviceId" desc:"The sending peer, from the authenticated connection."`
	Topic      string          `json:"topic"`
	Data       json.RawMessage `json:"data" desc:"The sender's JSON value, compact and uninterpreted."`
	ReceivedAt time.Time       `json:"receivedAt" desc:"RFC 3339, UTC."`
}

// EventTopic implements TopicEvent.
func (d AppMessageData) EventTopic() string { return d.Topic }

// AppDeniedData is the payload of AppDenied.
type AppDeniedData struct {
	DeviceID string `json:"deviceId"`
	Topic    string `json:"topic"`
}

// EventTopic implements TopicEvent.
func (d AppDeniedData) EventTopic() string { return d.Topic }

// AppDeliveredData is the payload of AppDelivered.
type AppDeliveredData struct {
	ID       string `json:"id" desc:"Message ID returned by v1.app.send."`
	DeviceID string `json:"deviceId" desc:"The destination peer."`
	Topic    string `json:"topic"`
}

// EventTopic implements TopicEvent.
func (d AppDeliveredData) EventTopic() string { return d.Topic }

// AppExpiredData is the payload of AppExpired.
type AppExpiredData struct {
	ID       string `json:"id" desc:"Message ID returned by v1.app.send."`
	DeviceID string `json:"deviceId" desc:"The destination peer."`
	Topic    string `json:"topic"`
	Reason   string `json:"reason" desc:"expired, cancelled, 'topic not available' or 'peer removed'; more values may be added."`
}

// EventTopic implements TopicEvent.
func (d AppExpiredData) EventTopic() string { return d.Topic }
