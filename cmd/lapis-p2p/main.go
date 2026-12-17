// Copyright (C) 2026 The lapis-p2p Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

// Command lapis-p2p is the CLI and daemon for the lapis-p2p networking engine.
// It is a thin layer over the packages in pkg/: parsing, output formatting
// and control-socket calls only.
package main

import (
	"fmt"
	"io"
	"os"
	"slices"

	"github.com/alecthomas/kong"
)

// CLI is the command grammar.
type CLI struct {
	Globals

	Init         InitCmd         `cmd:"" help:"Create (or verify) a profile: identity, config and API token."`
	Daemon       DaemonCmd       `cmd:"" help:"Run the daemon for a profile in the foreground."`
	Status       StatusCmd       `cmd:"" help:"Show the running daemon's status."`
	Config       ConfigCmd       `cmd:"" help:"Read and modify the profile config."`
	Peers        PeersCmd        `cmd:"" help:"List, add and remove trusted peers."`
	Peer         PeerCmd         `cmd:"" help:"Set a peer's role and capabilities, or manage it remotely."`
	Expose       ExposeCmd       `cmd:"" help:"Expose a local TCP/UDP service to peers."`
	Unexpose     UnexposeCmd     `cmd:"" help:"Stop exposing a service."`
	Services     ServicesCmd     `cmd:"" help:"List services and forwards; edit a service's allow list."`
	Shares       SharesCmd       `cmd:"" help:"List, add and remove the files and directories peers may pull."`
	Connect      ConnectCmd      `cmd:"" help:"Forward a local loopback port to a peer's service."`
	Disconnect   DisconnectCmd   `cmd:"" help:"Close a local forward."`
	Pair         PairCmd         `cmd:"" help:"Show a pairing code (or invite) for another device to accept."`
	Accept       AcceptCmd       `cmd:"" help:"Pair with the device that showed a code or invite."`
	Send         SendCmd         `cmd:"" help:"Send a file or directory to a peer (resumable, delta sync)."`
	Pull         PullCmd         `cmd:"" help:"Fetch a file or directory from a peer's share."`
	Transfers    TransfersCmd    `cmd:"" help:"List transfers and manage receiver routes."`
	Sources      SourcesCmd      `cmd:"" help:"Add peers with identical content as sources of an incoming transfer."`
	Approve      ApproveCmd      `cmd:"" help:"Accept an incoming transfer."`
	Reject       RejectCmd       `cmd:"" help:"Refuse an incoming transfer."`
	Cancel       CancelCmd       `cmd:"" help:"Stop a transfer in either direction."`
	Exit         ExitCmd         `cmd:"" help:"Choose the peer whose exit node carries proxy traffic outside the mesh."`
	AppMsg       AppMsgCmd       `cmd:"" name:"app" help:"Send app messages to peers and choose the topics this device accepts."`
	Events       EventsCmd       `cmd:"" help:"Stream daemon events (NDJSON with --json)."`
	Capabilities CapabilitiesCmd `cmd:"" help:"Show what this binary was built with."`
	Schema       SchemaCmd       `cmd:"" help:"Print JSON Schemas for config, events, RPC and capabilities."`
	Version      VersionCmd      `cmd:"" help:"Print version information."`
}

func main() {
	os.Exit(run(os.Args[1:], os.Stdout, os.Stderr))
}

// run is runIO without stdin (reads from the process stdin).
func run(args []string, stdout, stderr io.Writer) int { return runIO(args, os.Stdin, stdout, stderr) }

func runIO(args []string, stdin io.Reader, stdout, stderr io.Writer) int {
	var cli CLI
	exitCode := -1
	parser, err := kong.New(&cli,
		kong.Name("lapis-p2p"),
		kong.Description("Open peer-to-peer networking engine: identity, discovery, transfer and mesh."),
		kong.Exit(func(code int) { exitCode = code }),
		kong.ConfigureHelp(kong.HelpOptions{Compact: true}),
		kong.Writers(stdout, stderr),
	)
	if err != nil {
		fmt.Fprintln(stderr, "internal error:", err)
		return ExitError
	}
	kctx, err := parser.Parse(args)
	if exitCode >= 0 { // --help or similar
		return exitCode
	}
	if err != nil {
		// Parsing failed, so flags were not bound; honour --json anyway so
		// embedders always get a machine-readable error.
		cli.Globals.JSON = slices.Contains(args, "--json")
		app := newApp(&cli.Globals, stdin, stdout, stderr)
		return app.fail(&exitErr{code: ExitUsage, kind: "usage", err: fmt.Errorf("%w (see 'lapis-p2p --help')", err)})
	}
	app := newApp(&cli.Globals, stdin, stdout, stderr)
	if err := kctx.Run(app); err != nil {
		return app.fail(err)
	}
	return ExitOK
}
