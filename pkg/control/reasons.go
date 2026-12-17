// Copyright (C) 2026 The lapis-p2p Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package control

import (
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/omgitsyasir/lapis-p2p/pkg/capabilities"
)

// Error reasons: a machine-readable refinement of the error code, carried in
// error.data.reason. Clients branch on code + reason, never on message text.
// A reason always has the same code (the catalogue below). Reasons are never
// renamed; unknown reasons must be treated as opaque. To add one: a constant
// here, a row in reasonCatalogue, a row in docs/cli-reference.md and a test.
const (
	// Generic.
	ReasonInvalid              = "invalid"
	ReasonUnknownPeer          = "unknown-peer"
	ReasonNotFound             = "not-found"
	ReasonPeerExists           = "peer-exists"
	ReasonSessionOpen          = "session-open"
	ReasonNotRunning           = "not-running"
	ReasonNotCompiled          = "not-compiled"
	ReasonInternal             = "internal"
	ReasonWrongState           = "wrong-state"
	ReasonUnsupportedTransport = "unsupported-transport"
	ReasonAlreadySubscribed    = "already-subscribed"

	// Config.
	ReasonVersionMismatch = "version-mismatch"
	ReasonExists          = "exists"
	ReasonRoleMismatch    = "role-mismatch"
	ReasonInviteTooLarge  = "invite-too-large"

	// Peers.
	ReasonPeerNotConnected = "peer-not-connected"
	ReasonPeerUnsupported  = "peer-unsupported"

	// Pairing.
	ReasonLANDisabled     = "lan-disabled"
	ReasonNoAddresses     = "no-addresses"
	ReasonAlreadyPaired   = "already-paired"
	ReasonWrongCode       = "wrong-code"
	ReasonHostNotFound    = "host-not-found"
	ReasonHostUnreachable = "host-unreachable"
	ReasonPairingFailed   = "pairing-failed"

	// Services.
	ReasonAddressInUse = "address-in-use"
	ReasonBindFailed   = "bind-failed"

	// Admin.
	ReasonNotAdmin             = "not-admin"
	ReasonAdminChangeForbidden = "admin-change-forbidden"
	ReasonForbidden            = "forbidden"

	// App messages.
	ReasonNoAck             = "no-ack"
	ReasonNoReceiver        = "no-receiver"
	ReasonTopicNotAvailable = "topic-not-available"
	ReasonRateLimited       = "rate-limited"
	ReasonQueueFull         = "queue-full"
)

// ReasonInfo describes one catalogue entry.
type ReasonInfo struct {
	Reason      string   `json:"-"`
	Code        int      `json:"code"`
	Description string   `json:"description"`
	Data        []string `json:"data,omitempty"` // extra error.data keys that may accompany the reason
}

var reasonCatalogue = []ReasonInfo{
	{Reason: ReasonInvalid, Code: CodeInvalidParams, Description: "A parameter or value is malformed or not acceptable."},
	{Reason: ReasonUnknownPeer, Code: CodeInvalidParams, Description: "The peer reference (DeviceID, short ID or name) matches no trusted peer, or matches several."},
	{Reason: ReasonNotFound, Code: CodeInvalidParams, Description: "The named object (transfer, forward, service, peer entry, pairing session, config path, file) does not exist."},
	{Reason: ReasonPeerExists, Code: CodeInvalidParams, Description: "The peer is already configured."},
	{Reason: ReasonSessionOpen, Code: CodeInvalidParams, Description: "A pairing code session is already open; cancel it first."},
	{Reason: ReasonNotRunning, Code: CodeUnavailable, Description: "Networking is not running on this daemon."},
	{Reason: ReasonPeerNotConnected, Code: CodeUnavailable, Description: "The peer is trusted but has no live connection (after any connect wait)."},
	{Reason: ReasonPeerUnsupported, Code: CodeUnavailable, Description: "The connected peer did not announce the wire feature; data.feature names it.", Data: []string{"feature"}},
	{Reason: ReasonLANDisabled, Code: CodeUnavailable, Description: "LAN discovery is disabled, so short codes cannot be used; use an invite."},
	{Reason: ReasonInviteTooLarge, Code: CodeUnavailable, Description: "Not even one address fits into the invite within maxBytes; data.minBytes is the smallest limit that works.", Data: []string{"minBytes"}},
	{Reason: ReasonNoAddresses, Code: CodeUnavailable, Description: "This device has no reachable address to put in an invite."},
	{Reason: ReasonUnsupportedTransport, Code: CodeUnavailable, Description: "The method needs a persistent connection or an event bus that this transport does not have."},
	{Reason: ReasonAddressInUse, Code: CodeConflict, Description: "A socket could not be bound because the address or port is already in use (EADDRINUSE on Unix, WSAEADDRINUSE on Windows)."},
	{Reason: ReasonBindFailed, Code: CodeConflict, Description: "A socket could not be bound for a reason other than the address being in use."},
	{Reason: ReasonWrongState, Code: CodeConflict, Description: "The object exists but its current state does not allow the operation."},
	{Reason: ReasonAlreadyPaired, Code: CodeConflict, Description: "This device already trusts the device that issued the invite."},
	{Reason: ReasonAlreadySubscribed, Code: CodeConflict, Description: "The connection already has an event subscription."},
	{Reason: ReasonVersionMismatch, Code: CodeConflict, Description: "The config changed since the version given in ifVersion; data.currentVersion is the current one.", Data: []string{"currentVersion"}},
	{Reason: ReasonRoleMismatch, Code: CodeConflict, Description: "The peer does not have the role given in ifRole; data.currentRole is its effective role.", Data: []string{"currentRole"}},
	{Reason: ReasonExists, Code: CodeConflict, Description: "An object with this name already exists (use replace to overwrite)."},
	{Reason: ReasonWrongCode, Code: CodeAuthFailed, Description: "The pairing code or invite secret is wrong."},
	{Reason: ReasonHostNotFound, Code: CodeAuthFailed, Description: "No device on the LAN advertises this pairing code."},
	{Reason: ReasonHostUnreachable, Code: CodeAuthFailed, Description: "No address of the pairing host could be reached."},
	{Reason: ReasonPairingFailed, Code: CodeAuthFailed, Description: "The pairing handshake or confirmation failed, or the peer could not be saved."},
	{Reason: ReasonNotAdmin, Code: CodeForbidden, Description: "The calling peer is not (or no longer) an admin of this device."},
	{Reason: ReasonAdminChangeForbidden, Code: CodeForbidden, Description: "Admin roles can only be granted or revoked through the local control socket."},
	{Reason: ReasonForbidden, Code: CodeForbidden, Description: "The caller may not do this."},
	{Reason: ReasonNoAck, Code: CodeUnavailable, Description: "The peer did not acknowledge the app message within 10 seconds."},
	{Reason: ReasonNoReceiver, Code: CodeUnavailable, Description: "The peer allows the topic but no subscription on it is listening right now."},
	{Reason: ReasonTopicNotAvailable, Code: CodeForbidden, Description: "The peer refused the topic (unknown to it or not allowed for this device; the two cases are indistinguishable by design)."},
	{Reason: ReasonRateLimited, Code: CodeConflict, Description: "The peer's per-peer app message rate limit was exceeded."},
	{Reason: ReasonQueueFull, Code: CodeConflict, Description: "The per-peer app message queue limit (app.queue) is reached."},
	{Reason: ReasonNotCompiled, Code: CodeNotCompiled, Description: "The feature is not compiled into this build tier."},
	{Reason: ReasonInternal, Code: CodeInternalError, Description: "Unexpected failure (I/O or an unclassified error)."},
}

// Reasons returns the catalogue sorted by reason.
func Reasons() []ReasonInfo {
	out := make([]ReasonInfo, len(reasonCatalogue))
	for i, r := range reasonCatalogue {
		r.Data = slices.Clone(r.Data)
		out[i] = r
	}
	slices.SortFunc(out, func(a, b ReasonInfo) int { return strings.Compare(a.Reason, b.Reason) })
	return out
}

// ReasonCode returns the error code of a catalogued reason.
func ReasonCode(reason string) (int, bool) {
	for _, r := range reasonCatalogue {
		if r.Reason == reason {
			return r.Code, true
		}
	}
	return 0, false
}

// ErrorData is the error.data object built by the constructors.
type ErrorData map[string]any

// ReasonError returns an *Error for a catalogued reason; the code comes from
// the catalogue. An unknown reason yields -32603 with the reason preserved.
func ReasonError(reason, format string, args ...any) *Error {
	code, ok := ReasonCode(reason)
	if !ok {
		code = CodeInternalError
	}
	return &Error{Code: code, Message: fmt.Sprintf(format, args...), Data: ErrorData{"reason": reason}}
}

func (e *Error) dataMap() map[string]any {
	switch d := e.Data.(type) {
	case ErrorData:
		return d
	case map[string]any:
		return d
	}
	return nil
}

// WithData adds an extra key to error.data and returns e. The reason cannot be
// overwritten.
func (e *Error) WithData(key string, value any) *Error {
	if key == "reason" {
		return e
	}
	d := e.dataMap()
	if d == nil {
		d = ErrorData{}
		e.Data = d
	}
	d[key] = value
	return e
}

// WithReason sets error.data.reason without consulting the catalogue, for
// embedders that register their own methods (use an app-prefixed reason).
func (e *Error) WithReason(reason string) *Error {
	d := e.dataMap()
	if d == nil {
		d = ErrorData{}
		e.Data = d
	}
	d["reason"] = reason
	return e
}

// WithCause attaches the underlying error for in-process errors.Is/As. It is
// never serialized.
func (e *Error) WithCause(cause error) *Error {
	e.cause = cause
	return e
}

// Unwrap returns the in-process cause, if any.
func (e *Error) Unwrap() error { return e.cause }

// Reason returns error.data.reason, or "".
func (e *Error) Reason() string {
	r, _ := e.dataMap()["reason"].(string)
	return r
}

// Detail returns error.data[key].
func (e *Error) Detail(key string) (any, bool) {
	v, ok := e.dataMap()[key]
	return v, ok
}

// ReasonOf returns the reason of the first *Error in err's chain, or "".
func ReasonOf(err error) string {
	var re *Error
	if errors.As(err, &re) {
		return re.Reason()
	}
	return ""
}

// DetailOf returns error.data[key] of the first *Error in err's chain.
func DetailOf(err error, key string) (any, bool) {
	var re *Error
	if errors.As(err, &re) {
		return re.Detail(key)
	}
	return nil, false
}

// ToError maps a handler error to a JSON-RPC error: an *Error stays as it is,
// ErrNotCompiled becomes -32001 and anything else -32603 reason internal. The
// original stays reachable through Unwrap.
func ToError(err error) *Error {
	if err == nil {
		return nil
	}
	var re *Error
	switch {
	case errors.As(err, &re):
		return re
	case errors.Is(err, capabilities.ErrNotCompiled):
		return ReasonError(ReasonNotCompiled, "%s", err.Error()).WithCause(err)
	default:
		return ReasonError(ReasonInternal, "%s", err.Error()).WithCause(err)
	}
}
