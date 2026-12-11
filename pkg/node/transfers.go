// Copyright (C) 2026 The lapis-p2p Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package node

import (
	"context"
	"errors"
	"io/fs"
	"path/filepath"

	"github.com/omgitsyasir/lapis-p2p/pkg/control"
	"github.com/omgitsyasir/lapis-p2p/pkg/transfer"
)

// TransferSendParams offers a file or directory to a peer.
type TransferSendParams struct {
	Peer string `json:"peer" desc:"Peer DeviceID, short ID or name."`
	Path string `json:"path" desc:"Absolute path of a file or directory on this device."`
}

// TransferPullParams asks a peer to send something from one of its shares.
type TransferPullParams struct {
	Peer      string `json:"peer" desc:"Peer DeviceID, short ID or name."`
	Share     string `json:"share" desc:"<share> or <share>/<path inside the share>."`
	Directory string `json:"directory,omitempty" desc:"Absolute destination directory; default transfer.directory."`
}

// TransferApproveParams accepts a pending incoming transfer.
type TransferApproveParams struct {
	ID        string `json:"id"`
	Directory string `json:"directory,omitempty" desc:"Absolute destination directory; default transfer.directory."`
}

// TransferIDParams names a transfer.
type TransferIDParams struct {
	ID string `json:"id"`
}

func (n *Node) transferManager() (*transfer.Manager, error) {
	if m := n.Transfers(); m != nil {
		return m, nil
	}
	return nil, control.Errorf(control.CodeUnavailable, "networking is not running")
}

// transferErr maps transfer errors to control error codes.
func transferErr(err error) error {
	switch {
	case err == nil:
		return nil
	case errors.Is(err, transfer.ErrState):
		return control.Errorf(control.CodeConflict, "%v", err)
	case errors.Is(err, transfer.ErrNotRunning):
		return control.Errorf(control.CodeUnavailable, "%v", err)
	case errors.Is(err, transfer.ErrNotFound), errors.Is(err, transfer.ErrUnknownPeer), errors.Is(err, fs.ErrNotExist):
		return control.Errorf(control.CodeInvalidParams, "%v", err)
	default:
		return err
	}
}

func absDir(d string) error {
	if d != "" && !filepath.IsAbs(d) {
		return control.Errorf(control.CodeInvalidParams, "directory must be an absolute path")
	}
	return nil
}

func transferMethods(n *Node) []control.Method {
	return []control.Method{
		control.Typed("v1.transfer.send", "Offer a file or directory to a peer; it is chunked and hashed first, and the offer is delivered when the peer is connected.", func(ctx context.Context, p TransferSendParams) (transfer.Status, error) {
			m, err := n.transferManager()
			if err != nil {
				return transfer.Status{}, err
			}
			id, ok := n.resolvePeer(p.Peer)
			if !ok {
				return transfer.Status{}, control.Errorf(control.CodeInvalidParams, "unknown or ambiguous peer %q", p.Peer)
			}
			if !filepath.IsAbs(p.Path) {
				return transfer.Status{}, control.Errorf(control.CodeInvalidParams, "path must be absolute")
			}
			st, err := m.Send(id, p.Path)
			return st, transferErr(err)
		}),
		control.Typed("v1.transfer.pull", "Ask a peer to send a file or directory from one of its shares; accepted automatically when it arrives.", func(ctx context.Context, p TransferPullParams) (transfer.Status, error) {
			m, err := n.transferManager()
			if err != nil {
				return transfer.Status{}, err
			}
			id, ok := n.resolvePeer(p.Peer)
			if !ok {
				return transfer.Status{}, control.Errorf(control.CodeInvalidParams, "unknown or ambiguous peer %q", p.Peer)
			}
			if err := absDir(p.Directory); err != nil {
				return transfer.Status{}, err
			}
			st, err := m.Pull(id, p.Share, p.Directory)
			if err != nil && !errors.Is(err, transfer.ErrUnknownPeer) && !errors.Is(err, transfer.ErrNotRunning) {
				return st, control.Errorf(control.CodeInvalidParams, "%v", err)
			}
			return st, transferErr(err)
		}),
		control.Typed("v1.transfer.list", "Transfers in both directions, including finished ones (kept for a week).", func(context.Context, struct{}) ([]transfer.Status, error) {
			if m := n.Transfers(); m != nil {
				return m.List(), nil
			}
			return []transfer.Status{}, nil
		}),
		control.Typed("v1.transfer.approve", "Accept a pending incoming transfer.", func(ctx context.Context, p TransferApproveParams) (transfer.Status, error) {
			m, err := n.transferManager()
			if err != nil {
				return transfer.Status{}, err
			}
			if err := absDir(p.Directory); err != nil {
				return transfer.Status{}, err
			}
			st, err := m.Approve(p.ID, p.Directory)
			return st, transferErr(err)
		}),
		control.Typed("v1.transfer.reject", "Refuse a pending incoming transfer.", func(ctx context.Context, p TransferIDParams) (transfer.Status, error) {
			m, err := n.transferManager()
			if err != nil {
				return transfer.Status{}, err
			}
			st, err := m.Reject(p.ID)
			return st, transferErr(err)
		}),
		control.Typed("v1.transfer.cancel", "Stop a transfer in either direction; partial files of an incoming one are deleted.", func(ctx context.Context, p TransferIDParams) (transfer.Status, error) {
			m, err := n.transferManager()
			if err != nil {
				return transfer.Status{}, err
			}
			st, err := m.Cancel(p.ID)
			return st, transferErr(err)
		}),
	}
}
