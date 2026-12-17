// Copyright (C) 2026 The lapis-p2p Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package node

import (
	"errors"

	"github.com/omgitsyasir/lapis-p2p/internal/netutil"
	"github.com/omgitsyasir/lapis-p2p/pkg/appmsg"
	"github.com/omgitsyasir/lapis-p2p/pkg/capabilities"
	"github.com/omgitsyasir/lapis-p2p/pkg/config"
	"github.com/omgitsyasir/lapis-p2p/pkg/control"
	"github.com/omgitsyasir/lapis-p2p/pkg/pairing"
	"github.com/omgitsyasir/lapis-p2p/pkg/peers"
	"github.com/omgitsyasir/lapis-p2p/pkg/services"
	"github.com/omgitsyasir/lapis-p2p/pkg/transfer"
)

// mapError is the single place where sentinel and typed errors of the lower
// packages become RPC reasons. It returns nil when nothing matches. The
// message is err's text verbatim and err stays reachable through Unwrap.
func mapError(err error) *control.Error {
	var re *control.Error
	if errors.As(err, &re) {
		return re
	}
	var unsupported *peers.UnsupportedError
	var field *config.FieldError
	var stale *config.VersionMismatchError
	var role *config.RoleMismatchError
	var tooLarge *pairing.InviteTooLargeError
	reason := ""
	switch {
	case errors.Is(err, capabilities.ErrNotCompiled):
		return nil // control.ToError maps it
	case errors.Is(err, transfer.ErrNotRunning), errors.Is(err, services.ErrNotRunning):
		reason = control.ReasonNotRunning
	case errors.Is(err, transfer.ErrState):
		reason = control.ReasonWrongState
	case errors.Is(err, appmsg.ErrNotRunning):
		reason = control.ReasonNotRunning
	case errors.Is(err, appmsg.ErrNoAck):
		reason = control.ReasonNoAck
	case errors.Is(err, appmsg.ErrNoReceiver):
		reason = control.ReasonNoReceiver
	case errors.Is(err, appmsg.ErrTopicNotAvailable):
		reason = control.ReasonTopicNotAvailable
	case errors.Is(err, appmsg.ErrRateLimited):
		reason = control.ReasonRateLimited
	case errors.Is(err, appmsg.ErrInvalid):
		reason = control.ReasonInvalid
	case errors.Is(err, appmsg.ErrQueueFull):
		reason = control.ReasonQueueFull
	case errors.Is(err, appmsg.ErrNotFound), errors.Is(err, config.ErrAppTopicNotFound):
		reason = control.ReasonNotFound
	case errors.Is(err, transfer.ErrNotFound):
		reason = control.ReasonNotFound
	case errors.Is(err, transfer.ErrUnknownPeer), errors.Is(err, peers.ErrNotTrusted):
		reason = control.ReasonUnknownPeer
	case errors.Is(err, transfer.ErrInvalid):
		reason = control.ReasonInvalid
	case errors.Is(err, peers.ErrNotConnected):
		reason = control.ReasonPeerNotConnected
	case errors.As(err, &unsupported):
		return control.ReasonError(control.ReasonPeerUnsupported, "%v", err).WithData("feature", unsupported.Feature).WithCause(err)
	case errors.Is(err, pairing.ErrWrongCode):
		reason = control.ReasonWrongCode
	case errors.Is(err, pairing.ErrNotFound):
		reason = control.ReasonHostNotFound
	case errors.Is(err, pairing.ErrUnknown):
		reason = control.ReasonNotFound
	case errors.Is(err, pairing.ErrNoLAN):
		reason = control.ReasonLANDisabled
	case errors.Is(err, pairing.ErrNoAddresses):
		reason = control.ReasonNoAddresses
	case errors.Is(err, pairing.ErrInvalidCode), errors.Is(err, pairing.ErrInvalidMode):
		reason = control.ReasonInvalid
	case errors.Is(err, pairing.ErrAlreadyPaired):
		reason = control.ReasonAlreadyPaired
	case errors.Is(err, pairing.ErrSessionOpen):
		reason = control.ReasonSessionOpen
	case errors.Is(err, pairing.ErrUnreachable):
		reason = control.ReasonHostUnreachable
	case errors.Is(err, services.ErrForwardNotFound):
		reason = control.ReasonNotFound
	case errors.Is(err, config.ErrShareExists):
		reason = control.ReasonExists
	case errors.Is(err, config.ErrShareNotFound):
		reason = control.ReasonNotFound
	case errors.Is(err, config.ErrPeerExists):
		reason = control.ReasonPeerExists
	case errors.Is(err, config.ErrPeerNotFound), errors.Is(err, config.ErrServiceNotFound), errors.Is(err, config.ErrPathNotFound),
		errors.Is(err, config.ErrTransferRouteNotFound):
		reason = control.ReasonNotFound
	case errors.As(err, &stale):
		return control.ReasonError(control.ReasonVersionMismatch, "%v", err).WithData("currentVersion", stale.Current).WithCause(err)
	case errors.As(err, &role):
		return control.ReasonError(control.ReasonRoleMismatch, "%v", err).WithData("currentRole", role.Current).WithCause(err)
	case errors.As(err, &tooLarge):
		return control.ReasonError(control.ReasonInviteTooLarge, "%v", err).WithData("minBytes", tooLarge.MinBytes).WithCause(err)
	case errors.As(err, &field):
		reason = control.ReasonInvalid
	case netutil.IsAddrInUse(err):
		reason = control.ReasonAddressInUse
	default:
		return nil
	}
	return control.ReasonError(reason, "%v", err).WithCause(err)
}

// fail turns err into an RPC error: an existing *control.Error is kept, a
// known sentinel is mapped, anything else becomes fallback (or, when fallback
// is empty, is returned unchanged for control.ToError to report as internal).
// It returns the interface type so a nil error is a true nil.
func fail(err error, fallback string) error {
	if err == nil {
		return nil
	}
	if re := mapError(err); re != nil {
		return re
	}
	if fallback != "" && !errors.Is(err, capabilities.ErrNotCompiled) {
		return control.ReasonError(fallback, "%v", err).WithCause(err)
	}
	return err
}

// EditError maps the error of a config edit made outside the daemon (the CLI's
// offline path) to the RPC error the daemon would return. fallback is the
// reason for an unrecognised error: control.ReasonInvalid for a rejected edit,
// "" (returned unchanged) for version and save errors.
func EditError(err error, fallback string) error { return fail(err, fallback) }

func errNotRunning() error {
	return control.ReasonError(control.ReasonNotRunning, "networking is not running")
}

func errUnknownPeer(ref string) error {
	return control.ReasonError(control.ReasonUnknownPeer, "unknown or ambiguous peer %q", ref)
}

func errInvalid(format string, args ...any) error {
	return control.ReasonError(control.ReasonInvalid, format, args...)
}

// pairAcceptErr maps a pairing.Manager.Accept error. Only pairing's own
// sentinels get specific reasons; everything else (handshake failures, and
// config errors from saving the paired peer such as validation, peer-exists
// or peer-not-found) is pairing-failed, so the code stays -32004.
func pairAcceptErr(err error) error {
	switch {
	case errors.Is(err, pairing.ErrWrongCode), errors.Is(err, pairing.ErrNotFound),
		errors.Is(err, pairing.ErrNoLAN), errors.Is(err, pairing.ErrAlreadyPaired),
		errors.Is(err, pairing.ErrInvalidCode), errors.Is(err, pairing.ErrUnreachable):
		return fail(err, control.ReasonPairingFailed)
	}
	return control.ReasonError(control.ReasonPairingFailed, "%v", err).WithCause(err)
}
