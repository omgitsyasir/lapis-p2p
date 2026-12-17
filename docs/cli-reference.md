# CLI reference

`lapis-p2p` is both a standalone tool and a client of the daemon for one profile. Every command works the same
way from scripts: `--json` output, stable exit codes, and the JSON Schemas printed by `lapis-p2p schema`.

- [Global flags](#global-flags)
- [Profiles and paths](#profiles-and-paths)
- [Commands](#commands)
- [Walkthrough](#walkthrough)
- [Machine output and exit codes](#machine-output-and-exit-codes)
- [Control API (JSON-RPC)](#control-api-json-rpc)
- [Events](#events)

---

## Global flags

| Flag | Env | Meaning |
|---|---|---|
| `-p, --profile NAME` | `LAPIS_P2P_PROFILE` | profile to use (default `default`; `^[a-z0-9][a-z0-9._-]{0,63}$`) |
| `--home DIR` | `LAPIS_P2P_HOME` | keep everything under `DIR/<profile>/` instead of the per-user defaults |
| `--json` | | machine output on stdout (one object, or NDJSON for streams) |
| `--log-level LEVEL` | | `debug`, `info`, `warn`, `error`; logs always go to stderr |

## Profiles and paths

Each profile has its own identity, config, state, control socket and daemon (one daemon per profile, enforced by
a lock file).

| | Linux | Windows |
|---|---|---|
| config, identity | `$XDG_CONFIG_HOME/lapis-p2p/<profile>/` | `%APPDATA%\lapis-p2p\<profile>\` |
| state | `$XDG_STATE_HOME/lapis-p2p/<profile>/` | `%LOCALAPPDATA%\lapis-p2p\<profile>\` |
| control socket | `$XDG_RUNTIME_DIR/lapis-p2p/<profile>.sock` | `\\.\pipe\lapis-p2p-<hash>-<profile>` |
| with `--home H` | `H/<profile>/`, state in `state/`, socket `control.sock` | same layout |

Files: `config.json`, `cert.pem`, `key.pem`, `api-token`, `daemon.lock`, and `state/http-address` while the
HTTP API runs. `lapis-p2p config path` prints the config location.

## Commands

### Daemon and inspection

| Command | Purpose |
|---|---|
| `init [--name NAME]` | Create the identity and config (random listen port in [20000, 60000)) |
| `daemon [--init]` | Run in the foreground; `--json` streams every event as NDJSON |
| `status` | Device, listeners, NAT, relay, mesh, proxy, peers, forwards, unfinished transfers |
| `events [-t TYPES]` | Follow events; `-t peer.*,service.denied` filters by type or prefix |
| `capabilities` | Compiled features, tier, protocol versions |
| `schema [all\|config\|events\|rpc\|capabilities]` | JSON Schemas for every public contract |
| `version` | Build information |

### Configuration

| Command | Purpose |
|---|---|
| `config show` | The whole config |
| `config get <path>` | One value |
| `config set <path> <value>` | Set a value; `<value>` is JSON, anything else is stored as a string |
| `config unset <path>` | Remove a value (back to its default) |
| `config path` | Where the config file is |
| `config validate [<file>]` | Validate the profile's config or another file |

Paths are dotted (`mesh.enabled`, `peers.0.name`, `bridges.-` appends) or JSON Pointers
(`/extensions/com.example.app`, for keys containing dots).

### Peers and pairing

| Command | Purpose |
|---|---|
| `peers [list]` | Trusted peers with state, transport, remote address, RTT; `--json` also lists the peer's wire `features` |
| `peers add <device-id> [--name] [--addr URL …] [--no-discovery] [--auto-accept]` | Trust a peer (both sides must add each other) |
| `peers remove <device-id>` | Stop trusting a peer |
| `pair [--invite] [--ttl 10m] [--no-wait]` | Open a pairing session: LAN short code, or invite URI with `--invite` |
| `accept <code-or-invite> [--name NAME]` | Pair with a device that ran `pair` |
| `peer role <peer> restricted\|full\|admin` | Set a peer's role (admin can only be granted locally) |
| `peer set <peer> [--name] [--[no-]introducer] [--[no-]auto-accept] [--override NAME=true\|false\|default …]` | Name, introducer flag, auto-accept and overrides (also pins an introduced peer) |
| `peer permissions <peer>` | The effective permissions of a peer |
| `peer call <peer> <method> [params-json]` | Run a control method on a peer that made you its admin |

`<peer>` is a DeviceID, a short ID or a peer name. `pair` waits for the outcome (Ctrl-C cancels the session)
and exits 5 if pairing fails.

### Services, forwards and the exit node

| Command | Purpose |
|---|---|
| `expose --name N --target HOST:PORT[-LAST] [--proto tcp,udp] [--mode stream\|datagram] (--allow ID … \| --allow-all-trusted)` | Expose a local service (≤256 ports) |
| `unexpose <name>` | Stop exposing; open connections that lose access close |
| `services` | Your exposed services, what peers offer you, and your forwards |
| `connect <peer> <service> [--listen ADDR] [--proto tcp,udp] [--persist] [--timeout 30s] [--mode stream\|datagram]` | Forward a loopback port to a peer's service |
| `disconnect <id>` | Close a forward (the ID is its listen address); also removes a persisted one |
| `exit use <peer\|off>` | Send proxy traffic outside the mesh through this peer |
| `exit [status]` | Selected exit peer, whether it offers an exit, whether it is connected |

### Transfers

| Command | Purpose |
|---|---|
| `send <peer> <path> [--wait]` | Offer a file or directory |
| `pull <peer> <share>[/<path>] [--dir DIR] [--sources SPEC,…] [--auto-sources] [--wait]` | Fetch from a peer's share, optionally from several sources at once |
| `sources <id> [SPEC …] [--auto]` | Add sources to an incoming transfer (pushed or pulled) |
| `transfers` | Transfers in both directions (finished ones for 7 days); `(+N)` shows extra sources |
| `approve <id> [--dir DIR]` / `reject <id>` | Accept or refuse an incoming offer |
| `cancel <id>` | Stop a transfer on both sides |

A source `SPEC` is `<peer>` (the same share reference as the pull) or `<peer>=<share>[/<path>]` (needed for
pushed transfers, or when the other peer shares the content under another name). `--auto-sources` / `--auto`
probes every connected trusted peer for the pull's share reference. Sources that turn out not to have the
identical content, or that refuse, are reported per source and never used.

### Which commands need the daemon

- **Daemon only:** `connect`, `disconnect`, `exit`, `peer call`, `pair`, `accept`, every transfer command,
  `events`, `status`.
- **Either:** `config set/unset`, `peers add/remove`, `peer role/set`, `expose/unexpose` edit `config.json`
  directly when the daemon is stopped, and go through the daemon when it is running so the change applies (and
  is announced) at once.
- **Offline:** `init`, `capabilities`, `schema`, `version`, `config show/get/path/validate`.

## Walkthrough

Two devices: a **laptop** and a **home server**.

```console
$ lapis-p2p init --name "Home Server"
Initialized profile "default"
Device ID: LB7ITFU-BZ3KBJM-UCT2XPQ-5CYCFUN-ZOSVVR3-ESQTFDA-4KRJ36B-L4HBWAG
$ lapis-p2p daemon            # or: lapis-p2p daemon --init
```

**Pair** (same LAN, short code):

```console
server$ lapis-p2p pair
Pairing code: 5460-W1Z9-ESWS
laptop$ lapis-p2p accept 5460-W1Z9-ESWS
Paired with Home Server (LB7ITFU-…). It is now a trusted peer.
```

Across the internet use `lapis-p2p pair --invite --ttl 30m` and pass the `lapis://pair?…` URI over a channel
you trust.

**Expose and connect:**

```console
server$ lapis-p2p expose --name immich --target 127.0.0.1:2283 --allow <laptop DeviceID>
laptop$ lapis-p2p connect home-server immich --listen 127.0.0.1:12283 --persist
Forwarding 127.0.0.1:12283 (tcp) → immich on home-server.
```

For real-time game UDP: `expose … --proto udp --mode datagram`.

**Proxy** (`standard` tier; read at start, so restart the daemon after enabling):

```sh
lapis-p2p config set proxy.enabled true
lapis-p2p config set mesh.enabled true
curl -x socks5h://127.0.0.1:19080 http://immich.home-server.lapis:2283/
```

**Bridge LAN-game discovery** (same name on every device, applies live):

```sh
lapis-p2p config set bridges.- '{"name":"minecraft","port":4445,"group":"224.0.2.60"}'
```

**Transfers:**

```console
laptop$ lapis-p2p send home-server ~/Saves/MyGame --wait
server$ lapis-p2p approve 3kq9x7m2a1b4c5d6 --dir /srv/saves

server$ lapis-p2p config set shares.- '{"name":"saves","path":"/srv/saves","allow":["<laptop DeviceID>"]}'
laptop$ lapis-p2p pull home-server saves/MyGame --dir ~/Saves --wait
```

**Multi-source pull.** Three devices share the same build; fetch from all of them at once:

```console
$ lapis-p2p pull home-server builds/v42 --sources deck,nas=mirror/v42 --wait
$ lapis-p2p pull home-server builds/v42 --auto-sources        # every connected peer sharing builds/v42
$ lapis-p2p sources 3kq9x7m2a1b4c5d6 nas=mirror/v42           # add one later
```

**Roles, host modules and the exit node:**

```console
$ lapis-p2p peer role laptop full
$ lapis-p2p peer set laptop --override canExit=false --override allowLAN=default
$ lapis-p2p config set relayServer.enabled true
$ lapis-p2p config set exitNode.enabled true
laptop$ lapis-p2p exit use home-server
laptop$ curl --proxy socks5h://127.0.0.1:19080 https://example.org/   # DNS resolved on home-server
```

UDP applications that support SOCKS5 UDP ASSOCIATE (for example DNS-over-UDP or game clients behind a SOCKS
wrapper) use the same proxy port and exit.

## Machine output and exit codes

With `--json`, stdout carries only JSON: one object, or NDJSON for streams (`daemon --json`, `events --json`).
Logs go to stderr (JSON-formatted). Errors are `{"error":{"kind","exitCode","message"}}` on stdout, even for
parse errors.

| Code | Meaning |
|---|---|
| 0 | ok |
| 1 | error |
| 2 | usage |
| 3 | daemon not running |
| 4 | not compiled in |
| 5 | auth / pairing failed, or forbidden |
| 6 | profile not initialized |
| 7 | daemon already running |
| 8 | invalid config or parameters |

## Control API (JSON-RPC)

The daemon serves **JSON-RPC 2.0, one object per line** on its control socket (Unix socket 0600 with a UID
check; Windows named pipe restricted to the user and SYSTEM). Max 1 MiB per line, no batches, up to 16
concurrent requests per connection, params decoded strictly. `lapis-p2p schema rpc` (or `v1.methods`) is the
authoritative list with schemas.

| Area | Methods |
|---|---|
| meta | `v1.methods`, `v1.status`, `v1.capabilities`, `v1.daemon.shutdown` |
| config | `v1.config.get`, `v1.config.set`, `v1.config.unset`, `v1.config.replace` |
| events | `v1.events.subscribe {types?, buffer?}` → `v1.event` notifications, `v1.events.unsubscribe` |
| peers | `v1.peers.list`, `v1.peers.add`, `v1.peers.remove`, `v1.peers.ping` |
| per peer | `v1.peer.role`, `v1.peer.set`, `v1.peer.permissions`, `v1.peer.call` |
| discovery | `v1.discovery.lan`, `v1.discovery.global` |
| pairing | `v1.pair.start`, `v1.pair.accept`, `v1.pair.list`, `v1.pair.cancel` |
| services | `v1.services.list`, `v1.services.expose`, `v1.services.unexpose`, `v1.services.connect`, `v1.services.disconnect`, `v1.bridges.list` |
| exit | `v1.exit.use`, `v1.exit.status` |
| transfers | `v1.transfer.send`, `v1.transfer.pull`, `v1.transfer.sources`, `v1.transfer.list`, `v1.transfer.approve`, `v1.transfer.reject`, `v1.transfer.cancel` |

Multi-source parameters: `v1.transfer.pull {peer, share, directory?, sources?: ["<peer>" | "<peer>=<share>[/<path>]"],
autoSources?}` and `v1.transfer.sources {id, sources?, autoSources?}` (at most 16 sources; `-32002` when the
transfer is not incoming or already finished). `transfer.Status` reports `sources: [{peer, share, auto?, state
(active/unavailable/mismatch/refused/failed), bytes, error?}]` and `autoSources`.

**Peer features.** `peers.Status.features` (results of `v1.peers.list`, `v1.peers.add`, `v1.pair.accept`) lists the
names announced in the peer's hello; it is absent while the peer is disconnected or for v0.1.0 peers. Gate new
peer-to-peer functionality on it, not on `remoteVersion`.

Error codes: `-32700` parse, `-32600` invalid request, `-32601` method not found, `-32602` invalid params,
`-32603` internal, `-32001` not compiled, `-32002` conflict, `-32003` unavailable, `-32004` auth failed,
`-32005` forbidden.

The optional **HTTP API** (`control.http.enabled`) serves `POST /v1/rpc` and an NDJSON `GET /v1/events?types=…`
on loopback, with `Authorization: Bearer <api-token>`; any `Origin` header is refused and `Host` must be the
bound address.

## Events

Envelope `{seq, time, type, data}`; `seq` grows by one per event, and a slow subscriber gets
`events.dropped {count}` before its next event. `lapis-p2p schema events` has every payload.

| Group | Types |
|---|---|
| daemon | `daemon.started`, `daemon.stopping`, `config.changed`, `events.dropped` |
| peers | `peer.discovered`, `peer.lost`, `peer.connected`, `peer.disconnected`, `peer.rejected`, `peer.introduced`, `peer.unintroduced` |
| network | `nat.changed`, `relay.joined`, `relay.left`, `mesh.ipv4.changed` |
| pairing | `pair.started`, `pair.succeeded`, `pair.failed` |
| services | `services.manifest`, `service.denied`, `forward.failed`, `bridge.dropped` |
| transfers | `transfer.offered`, `transfer.accepted`, `transfer.progress`, `transfer.source`, `transfer.completed`, `transfer.failed` |
| host modules | `host.denied`, `admin.request`, `circuit.opened`, `circuit.closed` |

`transfer.source {id, deviceId, share?, state, reason?}` reports each change of a source's state;
`peer.unintroduced` (same payload as `peer.introduced`) reports a peer removed because its introducer dropped it.

`peer.connected {deviceId, name?, state, transport, remoteAddress, outbound, upgrade?, features?}`: `features` is the
list of wire features the peer announced (absent for v0.1.0 peers). Additive; the events schema version is unchanged.
