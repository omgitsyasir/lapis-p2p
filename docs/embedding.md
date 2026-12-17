# Embedding

`lapis-p2p` was built to be driven by another program (the Lapis game launcher was the first). There are three
ways in, all with the same JSON contracts:

| Way | Use when |
|---|---|
| **`pkg/lapis`** (in-process Go) | your app is written in Go and should own the networking itself |
| **Control socket** (JSON-RPC 2.0 / NDJSON) | any language; run `lapis-p2p daemon` as a child or a user service |
| **CLI with `--json`** | scripts and simple integrations |

Every option keeps profiles isolated (`--home`/`--profile` or a profile directory), so an app never collides
with a user's own `lapis-p2p` instance.

---

## `pkg/lapis` (Go, in-process)

```go
import "github.com/omgitsyasir/lapis-p2p/pkg/lapis"

n, err := lapis.Open(filepath.Join(dataDir, "p2p"),
	lapis.WithDeviceName("My Device"),
	lapis.WithConfig(func(c *lapis.Config) error { c.Mesh.Enabled = true; return nil }),
)
if err != nil { /* … */ }
defer n.Close()

fmt.Println("this device:", n.ID())

// Pair with another device.
invite, _ := n.StartPairing(ctx, lapis.PairInvite, 10*time.Minute) // show invite.URI to the other device
// on the other device: n.AcceptPairing(ctx, uri, "")

// Follow events.
go func() {
	for ev := range n.Events(ctx, "peer.*", "transfer.*") {
		log.Println(ev.Type, ev.Data)
	}
}()

// Services without any local port.
n.Expose(ctx, lapis.Service{Name: "web", Target: "127.0.0.1:8080", Protocols: []string{"tcp"},
	Allow: []lapis.DeviceID{peer}})
conn, _ := n.DialService(ctx, peer, "web", 0) // net.Conn

// Transfers, including multi-source pulls.
t, _ := n.Send(ctx, peer.String(), "/abs/path/to/save")
t, _ = n.PullFrom(ctx, "home-server", "builds/v42", dir, []string{"deck", "nas=mirror/v42"}, true)
t, err = n.WaitTransfer(ctx, t.ID)
```

**Lifecycle.** `Open(profileDir, opts…)` uses the CLI's `--home <parent> --profile <base>` layout, creates the
profile on first use (`WithCreate(false)` to refuse), optionally edits the config before start (`WithConfig`),
starts networking and returns once the node is running (`daemon.started`). No control socket is opened unless
`WithControlSocket(true)`. `Close` stops everything; `Done()` closes when the node stops for any reason.
A listener that cannot bind does not fail `Open`: `Status.Listen` has the bound URLs and `Status.ListenErrors` (also
`daemon.started` `listenErrors`) the rest, unless the config sets `listen.strict` to `true`.

**Typed methods** (each calls the node's own RPC handler, so behaviour is identical to the socket):

| Area | Methods |
|---|---|
| node | `ID`, `Status`, `Config`, `ConfigVersion`, `EditConfig`, `UpdateConfig`, `Events`, `Call`, `Node` (the underlying `*node.Node`) |
| peers | `AddPeer`, `RemovePeer`, `RemovePeerIfRole`, `Peers`, `SetRole`, `SetPeer`, `Permissions`, `WaitConnected`, `Remote` (admin client on a peer) |
| pairing | `StartPairing`, `StartPairingLimited` (cap the invite URI length), `AcceptPairing` |
| services | `Expose`, `Unexpose`, `AllowService`, `Connect`, `Disconnect`, `DialService` |
| shares | `Shares`, `AddShare`, `RemoveShare`, `AllowShare` |
| transfers | `Send`, `SendWith`, `Pull`, `PullFrom`, `PullWith`, `AddSources`, `Transfers`, `ListTransfers`, `GetTransfer`, `ApproveTransfer`, `CancelTransfer`, `WaitTransfer`, `TransferRoutes`, `SetTransferRoute`, `RemoveTransferRoute` |
| exit | `UseExit`, `DialExit` |

Everything else is available through `n.Call(ctx, "v1.…", params, &result)`.

**Tags and routes.** `SendWith(ctx, lapis.SendOptions{Peer, Path, Tag})` tags a transfer and `SetTransferRoute` on the
receiver sends offers with that tag to their own directory (see
[Transfers](configuration.md#transfers)). A receiver without the feature ignores the tag and handles the offer as
usual; the send is not refused. If your application depends on routing, check that the peer's `Status.features`
(from `Peers`) contains `transfer.tag` first. Tags are chosen by the sender: never derive a path or a permission
from one yourself.

`WaitTransfer` returns an error with reason `not-found` for an unknown id, or for one already forgotten by the
retention sweep.

**Errors.** Methods that map to an RPC call (`Call` and the typed wrappers around it, such as `Status`, `AddPeer`,
`Connect`, `Send`, `CancelTransfer`) return `*lapis.RPCError` (use `errors.As`); `EditConfig`, `UpdateConfig`, `WaitConnected`,
`DialService` and `DialExit` return plain errors. `WaitTransfer` returns a `*lapis.RPCError` when the transfer cannot
be read (such as `not-found`) and a plain error when it ends failed, cancelled or rejected. For an `RPCError`: `Code` is a
`control.Code*` value and `lapis.ReasonOf(err)` returns the machine-readable `data.reason` (catalogue in the
[CLI reference](cli-reference.md#error-reasons); `control.DetailOf(err, "feature")` reads extras). In-process calls
return the same shape as the socket, and `errors.Is` still reaches lower-level sentinels such as
`transfer.ErrNotFound`.

```go
if _, err := n.Connect(ctx, lapis.ConnectOptions{Peer: peer, Service: "web", Listen: "127.0.0.1:8080"}); lapis.ReasonOf(err) == "address-in-use" {
	// pick another port and retry
}
```

**Editing the config.** `n.EditConfig(ctx, func(c *lapis.Config) error { ... })` changes a copy of the config,
then validates, saves and applies it as one atomic step, so no concurrent edit (RPC, pairing, introducer) is lost.
An error from the function is returned unchanged and nothing is saved; an invalid result has reason `invalid`.
The function runs under the config edit lock: keep it quick and do not edit the config through the node from
inside it (such a call waits until its `ctx` ends, forever without a deadline). `UpdateConfig` is the same method
under its older name. `n.ConfigVersion()` is the current config version, also carried by `config.changed` and
accepted as `ifVersion` by the `v1.config.*` and typed edit methods (see the [CLI reference](cli-reference.md)).

**App messages.** Small JSON messages to a paired peer, on topics the peer has allowed:

```go
// Receiver: accept a topic from one peer, then listen.
n.SetAppTopic(ctx, lapis.AppTopic{Topic: "com.example.app", Allow: []lapis.DeviceID{peerID}})
msgs, err := n.AppMessages(ctx, "com.example.app") // invalid filter: error, ReasonOf(err) == "invalid"
if err != nil {
	return err
}
for m := range msgs { // m.ID, m.DeviceID, m.Topic, m.Data (compact JSON)
	handle(m)
}
// Sender: delivered means a live subscription on the peer received it.
res, err := n.SendApp(ctx, "peer-name", "com.example.app", map[string]any{"seq": 1},
	lapis.AppConnectTimeout(0)) // 0 = do not wait for a connection (presence pings)
```

`lapis.ReasonOf(err)` tells what to do: `peer-not-connected`, `peer-unsupported` and `no-receiver` mean the peer is not
reachable right now; `no-ack` means it may or may not have received the message (retrying can deliver it twice);
`topic-not-available` means it is not allowed; `rate-limited` means slow down. Gate on the peer's
`PeerStatus.Features` containing `app.messages`. An `AppMessages` subscription is a receiver for as long as its
context lives.

For messages that must arrive, add `lapis.AppQueue(ttl)` (0 = 24h, at most 7 days): `SendApp` then returns
`State == "queued"` when the peer is offline or not listening, `AppPending(ctx, peer)` lists what is waiting and
`CancelApp(ctx, id)` removes one. Each queued message ends with an `app.delivered` or `app.expired` event, and
`queue-full` means the `app.queue` limit is reached. See
[Queued messages](architecture.md#queued-messages).

**Lower level** (`n.Node()` or `pkg/node` directly):

- `Mux()` registers your own RPC methods in a `vN.<app>.` namespace; they are served on the socket and to
  remote admins.
- `MeshStack()` (mesh tag) listens and dials on mesh addresses inside the userspace netstack.
- `OpenExitUDP(ctx)` (proxy tag) opens a UDP association through the selected exit peer
  (`WriteTo(payload, host, port)`, `ReadFrom()`).
- `RemoteClient(ctx, id)` opens a remote-admin JSON-RPC session on a peer that made you its admin.

```go
paths, _ := config.ResolvePaths("", "myapp") // "" = per-user default home
node.Init(paths, node.InitOptions{DeviceName: "My Device"})
n, _ := node.Open(node.Options{Paths: paths})
go n.Run(ctx) // until ctx is cancelled
sub := n.Events().Subscribe(64, "peer.*")
```

`peer.*` includes `peer.added`, `peer.removed` and `peer.updated`, so a parent can keep its peer list current
without polling `v1.peers.list` (re-read it after `events.dropped`).

`PeerStatus.LastSeenAt` and `LastAddress` say when and where a peer was last seen (nil and empty if never; kept
across restarts). `peer.disconnected` carries the same time.

## Control socket (any language)

Start `lapis-p2p --home <dir> --profile <name> daemon --init --json` (stdout is an NDJSON event stream), then
connect to the socket (`lapis-p2p --home … --profile … status --json` shows `controlAddress`) and exchange one
JSON object per line:

```json
{"jsonrpc":"2.0","id":1,"method":"v1.status"}
{"jsonrpc":"2.0","id":2,"method":"v1.events.subscribe","params":{"types":["peer.*","transfer.*"]}}
{"jsonrpc":"2.0","id":3,"method":"v1.transfer.pull","params":{"peer":"home-server","share":"builds/v42","autoSources":true}}
```

Notifications arrive as `{"jsonrpc":"2.0","method":"v1.event","params":{seq,time,type,data}}`, possibly before
the subscribe response.

For app messages subscribe with `{"types":["app.message"],"topics":["com.example.app","com.example.app.*"]}`.
`prefix.*` matches topics below the prefix and **not** the bare prefix, so list both to follow a topic and its
children; with `topics` and no `types`, types default to `app.*`. The subscription is what makes your process a
receiver: the sender's `v1.app.send` succeeds only while at least one live subscription (any unfiltered
`events` stream, `daemon --json` or a remote admin's subscription included, but not one whose buffer is full)
matches. It ends when the socket or pipe closes (including when your process dies) or on the first failed write,
and for the HTTP API when the request ends. Send with `{"method":"v1.app.send","params":{"peer":"…","topic":"…","data":{…},"connectTimeoutSeconds":0}}`. Add `"queue":true` to have it
stored and sent later when the peer cannot take it now, and watch `app.delivered` / `app.expired`.

The method list, params and results are in `lapis-p2p schema rpc`; events in
`lapis-p2p schema events`. See the [CLI reference](cli-reference.md#control-api-json-rpc) for error codes.
Errors look like `{"jsonrpc":"2.0","id":3,"error":{"code":-32002,"message":"...","data":{"reason":"address-in-use"}}}`;
branch on `code` and `data.reason` (see [error reasons](cli-reference.md#error-reasons)), never on `message`.

The optional loopback HTTP API exposes the same methods at `POST /v1/rpc` and events at `GET /v1/events`, with
the bearer token from the profile's `api-token` file.

## Detecting features

`lapis-p2p capabilities --json` (or `v1.capabilities`) lists compiled features and the tier
(`core`/`standard`/`full`/`custom`). A feature that is not compiled in returns `-32001` / exit code 4, and its
config is accepted but logged and ignored.

## Contracts and stability

- RPC methods are versioned (`v1.<area>.<verb>`), events carry `version.EventsSchema`, config carries
  `"version": 1`. Fields are added, never renamed or removed within a version.
- Exit codes are stable (see the CLI reference).
- Error reasons (`error.data.reason`) are additive-only: existing ones keep their name and code. Methods you register
  with `Mux()` should return `control.ReasonError(...)` for catalogue reasons, or `control.Errorf(...).WithReason("myapp-thing")`
  with an app-prefixed reason that is not in the catalogue.
- Your own data belongs in `config.extensions["com.example.app"]`; unknown top-level fields are rejected.
