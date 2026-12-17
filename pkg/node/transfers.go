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
	"slices"
	"strings"
	"time"

	"github.com/omgitsyasir/lapis-p2p/pkg/config"
	"github.com/omgitsyasir/lapis-p2p/pkg/control"
	"github.com/omgitsyasir/lapis-p2p/pkg/identity"
	"github.com/omgitsyasir/lapis-p2p/pkg/transfer"
)

// TransferSendParams offers a file or directory to a peer.
type TransferSendParams struct {
	Peer string `json:"peer" desc:"Peer DeviceID, short ID or name."`
	Path string `json:"path" desc:"Absolute path of a file or directory on this device."`
	Tag  string `json:"tag,omitempty" desc:"Label the receiver may route by (a-z, 0-9, '.', '_', '-', max 64); visible to the receiver."`
}

// TransferPullParams asks a peer to send something from one of its shares.
type TransferPullParams struct {
	Peer      string `json:"peer" desc:"Peer DeviceID, short ID or name."`
	Share     string `json:"share" desc:"<share> or <share>/<path inside the share>."`
	Directory string `json:"directory,omitempty" desc:"Absolute destination directory; default transfer.directory."`
	// Sources and AutoSources make it a multi-source transfer.
	Sources     []string `json:"sources,omitempty" desc:"Additional peers holding identical content (same manifest hash): \"<peer>\" (same share reference) or \"<peer>=<share>[/<path>]\"."`
	AutoSources bool     `json:"autoSources,omitempty" desc:"Also probe every connected trusted peer for the same share reference and use those with identical content."`
	Tag         string   `json:"tag,omitempty" desc:"Label kept on this device's record of the pull; not sent to the sharer."`
}

// TransferSourcesParams adds sources to an incoming transfer.
type TransferSourcesParams struct {
	ID          string   `json:"id"`
	Sources     []string `json:"sources,omitempty" desc:"\"<peer>\" (the pull's share reference) or \"<peer>=<share>[/<path>]\" (required for transfers the peer pushed)."`
	AutoSources bool     `json:"autoSources,omitempty" desc:"Probe every connected trusted peer for the pull's share reference."`
}

// TransferApproveParams accepts a pending incoming transfer.
type TransferApproveParams struct {
	ID        string `json:"id"`
	Directory string `json:"directory,omitempty" desc:"Absolute destination directory; default transfer.directory."`
}

// TransferListParams filters v1.transfer.list; absent fields match everything.
type TransferListParams struct {
	Since     time.Time `json:"since,omitzero" desc:"Updated at or after this time (RFC 3339)."`
	Peer      string    `json:"peer,omitempty" desc:"Peer DeviceID (also of a removed peer), short ID or name."`
	State     []string  `json:"state,omitempty" desc:"Any of requested, offered, pending, active, waiting, completed, failed, cancelled, rejected."`
	Direction string    `json:"direction,omitempty" enum:"in,out"`
	Tag       string    `json:"tag,omitempty"`
	Limit     int       `json:"limit,omitempty" desc:"Page size, 1-1000; absent or 0: no limit."`
	Cursor    string    `json:"cursor,omitempty" desc:"ID of the previous page's last transfer."`
}

// maxListLimit is the largest page of v1.transfer.list.
const maxListLimit = 1000

var transferStates = []string{
	transfer.StateRequested, transfer.StateOffered, transfer.StatePending, transfer.StateActive, transfer.StateWaiting,
	transfer.StateCompleted, transfer.StateFailed, transfer.StateCancelled, transfer.StateRejected,
}

// transferFilter validates p and resolves its peer.
func (n *Node) transferFilter(p TransferListParams) (transfer.Filter, error) {
	f := transfer.Filter{Since: p.Since, States: p.State, Direction: p.Direction, Tag: p.Tag, Limit: p.Limit, Cursor: p.Cursor}
	for _, s := range p.State {
		if !slices.Contains(transferStates, s) {
			return f, errInvalid("unknown state %q", s)
		}
	}
	switch {
	case p.Direction != "" && p.Direction != "in" && p.Direction != "out":
		return f, errInvalid("direction must be in or out")
	case p.Tag != "" && !config.ValidTransferTag(p.Tag):
		return f, errInvalid("invalid tag %q", p.Tag)
	case p.Limit < 0 || p.Limit > maxListLimit:
		return f, errInvalid("limit must be between 1 and %d", maxListLimit)
	}
	if p.Peer != "" {
		id, err := identity.ParseDeviceID(p.Peer)
		if err != nil {
			var ok bool
			if id, ok = n.resolvePeer(p.Peer); !ok {
				return f, errUnknownPeer(p.Peer)
			}
		}
		f.Peer = id.String()
	}
	return f, nil
}

// TransferIDParams names a transfer.
type TransferIDParams struct {
	ID string `json:"id"`
}

func (n *Node) transferManager() (*transfer.Manager, error) {
	if m := n.Transfers(); m != nil {
		return m, nil
	}
	return nil, errNotRunning()
}

// transferErr maps errors of transfer.Manager calls to RPC reasons. A missing
// path (transfer.send) is not-found; everything else goes through fail.
func transferErr(err error) error {
	if errors.Is(err, fs.ErrNotExist) {
		return control.ReasonError(control.ReasonNotFound, "%v", err).WithCause(err)
	}
	return fail(err, "")
}

// transferSources resolves "<peer>[=<share>[/<path>]]" source specs.
func (n *Node) transferSources(specs []string) ([]transfer.Source, error) {
	if len(specs) > transfer.MaxSources {
		return nil, errInvalid("at most %d sources", transfer.MaxSources)
	}
	out := make([]transfer.Source, 0, len(specs))
	for _, spec := range specs {
		name, ref, _ := strings.Cut(spec, "=")
		id, ok := n.resolvePeer(name)
		if !ok {
			return nil, errUnknownPeer(name)
		}
		if ref != "" && !transfer.ValidShareRef(ref) {
			return nil, errInvalid("invalid share reference %q", ref)
		}
		out = append(out, transfer.Source{Peer: id.String(), Share: ref})
	}
	return out, nil
}

func absDir(d string) error {
	if d != "" && !filepath.IsAbs(d) {
		return errInvalid("directory must be an absolute path")
	}
	return nil
}

func transferMethods(n *Node) []control.Method {
	return append(routeMethods(n), []control.Method{
		control.Typed("v1.transfer.send", "Offer a file or directory to a peer; it is chunked and hashed first, and the offer is delivered when the peer is connected.", func(ctx context.Context, p TransferSendParams) (transfer.Status, error) {
			m, err := n.transferManager()
			if err != nil {
				return transfer.Status{}, err
			}
			id, ok := n.resolvePeer(p.Peer)
			if !ok {
				return transfer.Status{}, errUnknownPeer(p.Peer)
			}
			if !filepath.IsAbs(p.Path) {
				return transfer.Status{}, errInvalid("path must be absolute")
			}
			st, err := m.SendTagged(id, p.Path, p.Tag)
			return st, transferErr(err)
		}),
		control.Typed("v1.transfer.pull", "Ask a peer to send a file or directory from one of its shares; accepted automatically when it arrives.", func(ctx context.Context, p TransferPullParams) (transfer.Status, error) {
			m, err := n.transferManager()
			if err != nil {
				return transfer.Status{}, err
			}
			id, ok := n.resolvePeer(p.Peer)
			if !ok {
				return transfer.Status{}, errUnknownPeer(p.Peer)
			}
			if err := absDir(p.Directory); err != nil {
				return transfer.Status{}, err
			}
			srcs, err := n.transferSources(p.Sources)
			if err != nil {
				return transfer.Status{}, err
			}
			st, err := m.PullTagged(id, p.Share, p.Directory, srcs, p.AutoSources, p.Tag)
			if err != nil {
				return st, fail(err, control.ReasonInvalid)
			}
			return st, nil
		}),
		control.Typed("v1.transfer.sources", "Add sources (peers holding identical content) to an unfinished incoming transfer; a running transfer uses them from its next file on.", func(ctx context.Context, p TransferSourcesParams) (transfer.Status, error) {
			m, err := n.transferManager()
			if err != nil {
				return transfer.Status{}, err
			}
			srcs, err := n.transferSources(p.Sources)
			if err != nil {
				return transfer.Status{}, err
			}
			st, err := m.AddSources(p.ID, srcs, p.AutoSources)
			if err != nil {
				return st, fail(err, control.ReasonInvalid)
			}
			return st, nil
		}),
		control.Typed("v1.transfer.list", "Transfers in both directions, oldest first, including finished ones (kept for transfer.keepFinishedHours, default a week).", func(_ context.Context, p TransferListParams) ([]transfer.Status, error) {
			f, err := n.transferFilter(p)
			if err != nil {
				return nil, err
			}
			m := n.Transfers()
			if m == nil {
				return []transfer.Status{}, nil
			}
			l, err := m.Query(f)
			return l, transferErr(err)
		}),
		control.Typed("v1.transfer.get", "One transfer by ID.", func(_ context.Context, p TransferIDParams) (transfer.Status, error) {
			m, err := n.transferManager()
			if err != nil {
				return transfer.Status{}, err
			}
			st, ok := m.Get(p.ID)
			if !ok {
				return st, transferErr(transfer.ErrNotFound)
			}
			return st, nil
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
	}...)
}
