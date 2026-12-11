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

**Typed methods** (each calls the node's own RPC handler, so behaviour is identical to the socket):

| Area | Methods |
|---|---|
| node | `ID`, `Status`, `Config`, `UpdateConfig`, `Events`, `Call`, `Node` (the underlying `*node.Node`) |
| peers | `AddPeer`, `RemovePeer`, `Peers`, `SetRole`, `SetPeer`, `Permissions`, `WaitConnected`, `Remote` (admin client on a peer) |
| pairing | `StartPairing`, `AcceptPairing` |
| services | `Expose`, `Unexpose`, `Connect`, `Disconnect`, `DialService` |
| transfers | `Send`, `Pull`, `PullFrom`, `AddSources`, `Transfers`, `ApproveTransfer`, `CancelTransfer`, `WaitTransfer` |
| exit | `UseExit`, `DialExit` |

Everything else is available through `n.Call(ctx, "v1.…", params, &result)`; failures are `*lapis.RPCError`
with a `control.Code*` code.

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
the subscribe response. The method list, params and results are in `lapis-p2p schema rpc`; events in
`lapis-p2p schema events`. See the [CLI reference](cli-reference.md#control-api-json-rpc) for error codes.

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
- Your own data belongs in `config.extensions["com.example.app"]`; unknown top-level fields are rejected.
