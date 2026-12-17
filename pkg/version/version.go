// Copyright (C) 2026 The lapis-p2p Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

// Package version holds build metadata. Release builds set the variables
// with -ldflags "-X github.com/omgitsyasir/lapis-p2p/pkg/version.Version=v1.2.3".
package version

import (
	"runtime"
	"runtime/debug"
)

// Set via -ldflags at build time.
var (
	Version   = "dev"
	Commit    = ""
	BuildDate = ""
)

// Protocol and contract versions. Bump these only with a compatibility note in CLAUDE.md or docs/agents/contracts.md.
const (
	// ALPN is the TLS application protocol negotiated between peers.
	ALPN = "lapis-p2p/1"
	// ControlAPI is the major version of the control-socket JSON-RPC method namespace.
	ControlAPI = "v1"
	// EventsSchema is the version of the event envelope and event payloads.
	EventsSchema = 1
)

// Info describes the running binary.
type Info struct {
	Version   string `json:"version"`
	Commit    string `json:"commit,omitempty"`
	BuildDate string `json:"buildDate,omitempty"`
	GoVersion string `json:"goVersion"`
	OS        string `json:"os"`
	Arch      string `json:"arch"`
}

// Get returns build information, falling back to VCS data embedded by the Go
// toolchain when -ldflags were not used.
func Get() Info {
	info := Info{
		Version:   Version,
		Commit:    Commit,
		BuildDate: BuildDate,
		GoVersion: runtime.Version(),
		OS:        runtime.GOOS,
		Arch:      runtime.GOARCH,
	}
	if info.Commit == "" {
		if bi, ok := debug.ReadBuildInfo(); ok {
			for _, s := range bi.Settings {
				switch s.Key {
				case "vcs.revision":
					info.Commit = s.Value
				case "vcs.time":
					if info.BuildDate == "" {
						info.BuildDate = s.Value
					}
				}
			}
		}
	}
	return info
}
