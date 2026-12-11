// Copyright (C) 2026 The lapis-p2p Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

//go:build windows

package control

import (
	"context"
	"errors"
	"fmt"
	"net"
	"time"

	"github.com/Microsoft/go-winio"
	"golang.org/x/sys/windows"
)

// Listen creates the named pipe at path. Its DACL grants access only to the
// current user and SYSTEM (the default pipe DACL lets Everyone read), and
// go-winio sets PIPE_REJECT_REMOTE_CLIENTS so the pipe is not reachable over
// SMB. A second listener on the same name fails, which is reported as
// ErrAlreadyRunning when the existing pipe answers.
func Listen(path string) (net.Listener, error) {
	sid, err := currentUserSID()
	if err != nil {
		return nil, fmt.Errorf("control: %w", err)
	}
	ln, err := winio.ListenPipe(path, &winio.PipeConfig{
		SecurityDescriptor: "D:P(A;;GA;;;" + sid + ")(A;;GA;;;SY)",
		InputBufferSize:    64 << 10,
		OutputBufferSize:   64 << 10,
	})
	if err != nil {
		ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
		c, derr := dialRaw(ctx, path)
		cancel()
		if derr == nil {
			c.Close()
			return nil, ErrAlreadyRunning
		}
		return nil, fmt.Errorf("control: listen %s: %w", path, err)
	}
	return ln, nil
}

func currentUserSID() (string, error) {
	tok := windows.GetCurrentProcessToken()
	u, err := tok.GetTokenUser()
	if err != nil {
		return "", err
	}
	if u.User.Sid == nil {
		return "", errors.New("current process token has no user SID")
	}
	return u.User.Sid.String(), nil
}

func dialRaw(ctx context.Context, path string) (net.Conn, error) {
	return winio.DialPipeContext(ctx, path)
}
