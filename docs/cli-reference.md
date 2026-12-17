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

Files: `config.json`, `cert.pem`, `key.pem`, `api-token`, `daemon.lock`, `state/app-queue/<DeviceID>.json`
(queued app messages), `state/peers-seen.json` (when each peer was last seen) and `state/http-address` while the
HTTP API runs. `lapis-p2p config path` prints the config location.

## Commands

### Daemon and inspection

| Command | Purpose |
|---|---|
| `init [--name NAME]` | Create the identity and config (random listen port in [20000, 60000)) |
| `daemon [--init]` | Run in the foreground; `--json` streams every event as NDJSON |
| `status` | Device, config version, listeners (`Listen:`, plus a `Listen error:` line for each listener that could not bind as configured), NAT, relay, mesh, proxy, peers, forwards, unfinished transfers |
| `events [-t TYPES]` | Follow events; `-t peer.*,service.denied` filters by type or prefix |
| `capabilities` | Compiled features, tier, protocol versions |
| `schema [all\|config\|events\|rpc\|capabilities]` | JSON Schemas for every public contract |
| `version` | Build information |

### Configuration

| Command | Purpose |
|---|---|
| `config show [--with-version]` | The whole config |
| `config get <path> [--with-version]` | One value |
| `config set <path> [<value>] [--value-stdin \| --value-file <path>] [--if-version V]` | Set a value; `<value>` is JSON, anything else is stored as a string |
| `config unset <path> [--if-version V]` | Remove a value (back to its default) |
| `config path` | Where the config file is |
| `config validate [<file>]` | Validate the profile's config or another file |

`config set` takes its value from exactly one of the positional `<value>`, `--value-stdin` or `--value-file <path>`
(none or several is a usage error, exit 2). Reading it from stdin or a file keeps a secret, such as a relay URL with
`token=`, out of the process list. The value is parsed the same way (JSON if valid, else a string). Exactly one trailing
newline (`\n` or `\r\n`) is removed from stdin and file input and nothing else is trimmed; a positional value is never
trimmed, and `-` is an ordinary string, not "stdin". Empty input (empty stdin or file, or only a newline) is refused
with exit 8, so a script cannot write an empty secret by accident; pass `''` as the positional value to set an empty
string. A missing or unreadable `--value-file` exits 1, and a value over about 1 MiB exits 8. It works through the daemon or
offline, like the positional form.

```sh
printf '%s' 'relay://relay.example.net:22067/?id=<DeviceID>&token=<token>' | lapis-p2p config set relays.- --value-stdin
```

Paths are dotted (`mesh.enabled`, `peers.0.name`, `bridges.-` appends) or JSON Pointers
(`/extensions/com.example.app`, for keys containing dots).

**Config versions.** `--with-version` prints `{"version", "value"}`, where `version` is that of the whole config.
`--if-version V` makes the edit only if the config is still at that version: otherwise nothing is saved and the command
exits 1 with reason `version-mismatch` (a malformed version exits 8, reason `invalid`). It works the same with the
daemon running or stopped. `config set` and `config unset` print `{"ok": true, "configVersion"}` with `--json`; the
`shares`, `services allow` and `app topics` edits return `configVersion` too. `peers`, `peer role/set`,
`expose`/`unexpose` and `exit` have no `--if-version` (their RPC methods take `ifVersion`).

```sh
lapis-p2p config get device.name --with-version --json   # {"version":"<V>","value":"Home Server"}
lapis-p2p config set device.name Server --if-version <V> --json
```

### Peers and pairing

| Command | Purpose |
|---|---|
| `peers [list]` | Trusted peers with state, transport, remote address, RTT; `--json` also lists the peer's wire `features` |
| `peers add <device-id> [--name] [--addr URL …] [--no-discovery] [--auto-accept]` | Trust a peer (both sides must add each other) |
| `peers remove <device-id> [--if-role R]` | Stop trusting a peer (with `--if-role`, only if that is its role) and drop its queued app messages |
| `pair [--invite] [--ttl 10m] [--no-wait] [--max-bytes N]` | Open a pairing session: LAN short code, or invite URI with `--invite` (at most N bytes with `--max-bytes`) |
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
| `services [list]` | Your exposed services, what peers offer you, and your forwards |
| `services allow <name> [--add ID …] [--remove ID …] [--if-version V]` | Edit an exposed service's allow list; connections no longer permitted close |
| `connect <peer> <service> [--listen ADDR] [--proto tcp,udp] [--persist] [--timeout 30s] [--mode stream\|datagram]` | Forward a loopback port to a peer's service |
| `disconnect <id>` | Close a forward (the ID is its listen address); also removes a persisted one |
| `exit use <peer\|off>` | Send proxy traffic outside the mesh through this peer |
| `exit [status]` | Selected exit peer, whether it offers an exit, whether it is connected |

A `--persist` forward whose port cannot be bound is saved and retried every 30 seconds; `services` shows it with `error` and
`errorReason` (`address-in-use` or `bind-failed`, see [error reasons](#error-reasons)).

### Transfers

| Command | Purpose |
|---|---|
| `shares [list]` | Files and directories peers may pull |
| `shares add <name> <path> [--allow ID …] [--all-trusted] [--replace] [--if-version V]` | Share an absolute path; an existing name fails (exit 1, reason `exists`) without `--replace` |
| `shares remove <name> [--if-version V]` | Stop sharing (an unknown name exits 8, reason `not-found`) |
| `shares allow <name> [--add ID …] [--remove ID …] [--if-version V]` | Edit a share's allow list |
| `send <peer> <path> [--tag T] [--wait]` | Offer a file or directory, optionally tagged for the receiver's routes |
| `pull <peer> <share>[/<path>] [--dir DIR] [--sources SPEC,…] [--auto-sources] [--tag T] [--wait]` | Fetch from a peer's share, optionally from several sources at once |
| `sources <id> [SPEC …] [--auto]` | Add sources to an incoming transfer (pushed or pulled) |
| `transfers [list] [--peer P] [--state S,…] [--direction in\|out] [--tag T] [--since TIME] [--limit N] [--cursor ID]` | Transfers in both directions, oldest first (finished ones as long as `transfer.keepFinishedHours`, default a week); `(+N)` shows extra sources; `--since` is RFC 3339 |
| `transfers get <id>` | One transfer (an unknown or forgotten id exits 8, reason `not-found`) |
| `transfers routes [list]` | Receiver routes of tagged offers (daemon or config file) |
| `transfers routes set <tag> <dir> [--auto-accept] [--from ID …] [--all-trusted] [--if-version V]` | Save offers with this tag from these peers in an absolute directory; replaces the tag's route. Needs `--from` or `--all-trusted` |
| `transfers routes remove <tag> [--if-version V]` | Remove a route (an unknown tag exits 8, reason `not-found`) |
| `approve <id> [--dir DIR]` / `reject <id>` | Accept or refuse an incoming offer |
| `cancel <id>` | Stop a transfer on both sides |

A source `SPEC` is `<peer>` (the same share reference as the pull) or `<peer>=<share>[/<path>]` (needed for
pushed transfers, or when the other peer shares the content under another name). `--auto-sources` / `--auto`
probes every connected trusted peer for the pull's share reference. Sources that turn out not to have the
identical content, or that refuse, are reported per source and never used.

A tag is chosen by the sender and is visible to the other side (a pull's `--tag` stays on the puller): treat it as
an untrusted label. A route only picks the directory, and with `--auto-accept` skips approval, for the peers it
names; see [Transfers in the configuration guide](configuration.md#transfers).

### App messages

| Command | Purpose |
|---|---|
| `app send <peer> <topic> <json> [--timeout 30s] [--queue] [--ttl 24h]` | Send a JSON value to a peer and wait for its acknowledgement; `--timeout 0` does not wait for a connection. `--queue` stores it when it cannot be delivered now, for at most `--ttl` (1s to 168h) |
| `app pending [peer]` | List queued messages, oldest first (`--json`: the `v1.app.pending` array) |
| `app cancel <id>` | Remove a queued message |
| `app topics [list]` | List the topics this device accepts app messages on |
| `app topics set <topic> [--allow ID …] [--role R,…] [--all-trusted] [--if-version V]` | Accept a topic from the listed peers and roles (replaces the topic's entry) |
| `app topics remove <topic> [--if-version V]` | Stop accepting a topic |
| `events [-t types] [--topic topics]` | `--topic a,p.*` limits `app.*` events to those topics (other events are unaffected) |

`app send` prints `Delivered <id>.` or, with `--queue`, `Queued <id>.` (`--json`: `{"id", "state"}`). Delivered means a live subscription on
the peer received it, so a peer that allows the topic but is not listening answers `no-receiver`; see
[App messages](architecture.md#app-messages). `app topics set` needs `--allow`, `--role` or `--all-trusted`
(usage error otherwise), and `app send`, `app pending` and `app cancel` need a running daemon.

### Which commands need the daemon

- **Daemon only:** `connect`, `disconnect`, `exit`, `peer call`, `pair`, `accept`, every transfer command except `transfers routes`, `app send`,
  `app pending`, `app cancel`, `events`, `status`.
- **Either:** `config set/unset`, `peers add/remove`, `peer role/set`, `expose/unexpose`, `services allow`, `shares` (list, add, remove, allow),
  `app topics` (list, set, remove), `transfers routes` (list, set, remove) edit `config.json`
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

**Method parameters.** `v1.pair.start` takes `maxBytes?` (invite mode: the longest allowed URI in bytes; 0 or
absent is no limit, negative is `invalid`). Addresses are dropped by priority until the URI fits; if not even one
fits, the call fails with `invite-too-large` and no session is opened. `v1.peers.remove` takes `ifRole?`
(`restricted`, `full` or `admin`): the peer is removed only if that is its effective role, otherwise
`role-mismatch`.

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
Logs go to stderr (JSON-formatted). Errors are `{"error":{"kind","exitCode","message","reason"?}}` on stdout, even for
parse errors. `reason` is the daemon's machine-readable [error reason](#error-reasons); it is present only when the
daemon returned one (never for usage errors, offline config errors or "daemon not running").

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
| events | `v1.events.subscribe {types?, topics?, buffer?}` → `v1.event` notifications, `v1.events.unsubscribe` |
| peers | `v1.peers.list`, `v1.peers.add`, `v1.peers.remove`, `v1.peers.ping` |
| per peer | `v1.peer.role`, `v1.peer.set`, `v1.peer.permissions`, `v1.peer.call` |
| discovery | `v1.discovery.lan`, `v1.discovery.global` |
| pairing | `v1.pair.start`, `v1.pair.accept`, `v1.pair.list`, `v1.pair.cancel` |
| services | `v1.services.list`, `v1.services.expose`, `v1.services.unexpose`, `v1.services.allow`, `v1.services.connect`, `v1.services.disconnect`, `v1.bridges.list` |
| shares | `v1.shares.list`, `v1.shares.add`, `v1.shares.remove`, `v1.shares.allow` |
| exit | `v1.exit.use`, `v1.exit.status` |
| transfers | `v1.transfer.send`, `v1.transfer.pull`, `v1.transfer.sources`, `v1.transfer.list`, `v1.transfer.get`, `v1.transfer.approve`, `v1.transfer.reject`, `v1.transfer.cancel`, `v1.transfer.routes.set`, `v1.transfer.routes.remove`, `v1.transfer.routes.list` |
| app messages | `v1.app.send`, `v1.app.pending`, `v1.app.cancel`, `v1.app.topics.set`, `v1.app.topics.remove`, `v1.app.topics.list` |

Multi-source parameters: `v1.transfer.pull {peer, share, directory?, sources?: ["<peer>" | "<peer>=<share>[/<path>]"],
autoSources?}` and `v1.transfer.sources {id, sources?, autoSources?}` (at most 16 sources; `-32002` when the
transfer is not incoming or already finished). `transfer.Status` reports `sources: [{peer, share, auto?, state
(active/unavailable/mismatch/refused/failed), bytes, error?}]` and `autoSources`.

**Tags, lookup and filters.** `v1.transfer.send` and `v1.transfer.pull` take an optional `tag` (`a-z`, `0-9`,
`.`, `_`, `-`, starting with a letter or digit, at most 64; otherwise `-32602` `invalid`), reported as
`transfer.Status.tag`. A pushed offer carries it to the receiver; a pull keeps it on the puller only. Tags are
chosen by the sender: treat them as untrusted labels. A receiver without the `transfer.tag` peer feature ignores
them. `v1.transfer.get {id}` returns one transfer (`not-found` for an unknown or forgotten id).
`v1.transfer.list {since?, peer?, state?: [..], direction?: "in" | "out", tag?, limit?, cursor?}` filters
(no parameters: the full list, oldest first). `since` is RFC 3339 and compares `updatedAt`; `peer` is a DeviceID
(also of a removed peer), short ID or name (`unknown-peer`); `limit` is 1-1000 (absent or 0: no limit); `cursor`
is the id of the previous page's last transfer, and an unknown or meanwhile forgotten one is `invalid` (start
again with `since`).

**Receiver routes.** `v1.transfer.routes.set {tag, directory, autoAccept?, fromPeers?, allowAllTrusted?,
ifVersion?}` adds or replaces the route of a tag and returns it with `configVersion`: a tagged offer from a
matching trusted peer is saved in `directory`, and accepted without asking with `autoAccept` (unless the peer's
`autoAcceptTransfers` override is `false`). `directory` must be absolute, without `..` and outside the profile's
own files, and one of `fromPeers` or `allowAllTrusted` is required (`invalid`). `v1.transfer.routes.remove {tag,
ifVersion?}` returns `{ok, configVersion}` (`not-found` for an unknown tag); `v1.transfer.routes.list` returns
the routes. A remote admin can call them through `v1.peer.call`.

App message parameters: `v1.app.send {peer, topic, data, connectTimeoutSeconds?, queue?, ttlSeconds?}` →
`{id, state: "delivered" | "queued"}`
(`data` is any JSON value, `null` included, required, at most 65536 bytes compact; `connectTimeoutSeconds` is 0 to
3600, default 30, and 0 neither waits nor, without `queue`, wakes the dialer; `ttlSeconds` is 1 to 604800, 0 or
absent means 86400; see [Queued messages](architecture.md#queued-messages)). `v1.app.pending {peer?}` →
`[{id, peer, topic, bytes, createdAt, expiresAt}]`, oldest first. `v1.app.cancel {id}` → `{ok}` (`not-found` for
an unknown, expired or delivered id). `v1.app.topics.set {topic, allow?, allowAllTrusted?,
roles?}` replaces the topic's entry and needs at least one of the three (use `v1.app.topics.remove {topic}` to
revoke; `-32602` `not-found` for an unknown topic) and returns the stored entry; `v1.app.topics.list` returns
the entries. Edits go through the serialized config editor, so concurrent callers never lose each other's
changes. A remote admin can call them through `v1.peer.call`. `v1.events.subscribe` accepts `topics`: exact
topics or `prefix.*` that filter `app.*` events (invalid entries, or more than 64, are `-32602` `invalid`); an
unfiltered subscription is also a receiver. Both topic edits accept `ifVersion` and return `configVersion`.

**Shares and allow lists.** `v1.shares.list` returns `[{name, path, allow, allowAllTrusted?}]`.
`v1.shares.add {name, path, allow?, allowAllTrusted?, replace?, ifVersion?}` shares an absolute path; an existing
name fails with `-32002` `exists` unless `replace` is true. `v1.shares.remove {name, ifVersion?}` stops sharing.
`v1.shares.allow {name, add?, remove?, ifVersion?}` and `v1.services.allow {name, add?, remove?, ifVersion?}` edit
the allow list with full DeviceIDs (paired or not): adding a listed one or removing an unlisted one changes
nothing, both lists empty or an ID in both is `invalid`, an unknown name is `not-found`. All of these edits return
`configVersion`; `add` and `allow` return it with the stored share or service. A remote admin can call them through
`v1.peer.call`. Removing an ID from an allow list does not revoke access the peer has another way:
`allowAllTrusted`, or a role that reaches every service and share (`full`, `admin`).

**Config versions.** The config version is 16 lowercase hex characters derived from the bytes of `config.json`
(BLAKE3), so it survives restarts and changes exactly when the file does: changing a value and changing it back
gives the old version again, and an edit that changes nothing keeps it. `v1.status.configVersion` reports it, and
`v1.config.get {path?, withVersion?}` returns `{version, value}` when `withVersion` is true (the version is always
that of the whole config). `v1.config.set {path, value, ifVersion?}`, `v1.config.unset {path, ifVersion?}` and
`v1.config.replace {config, ifVersion?}` return `{ok, configVersion}`; with `ifVersion` they fail with `-32002`
`version-mismatch` (`data.currentVersion`) unless the config is still at that version. A malformed `ifVersion` is
`-32602` `invalid`; an absent or empty one is not checked. `v1.peers.add`, `v1.peers.remove`, `v1.peer.role`,
`v1.peer.set`, `v1.services.expose`, `v1.services.unexpose`, `v1.services.allow`, the `v1.shares.*` edits, the
topic edits and `v1.exit.use` take the same `ifVersion` and add `configVersion` to their result. All config edits
(RPC, pairing, introducers, embedders) are serialised, so none overwrites another. The version is neither a secret nor an authenticator.

**Peer features.** `peers.Status.features` (results of `v1.peers.list`, `v1.peers.add`, `v1.pair.accept`) lists the
names announced in the peer's hello; it is absent while the peer is disconnected or for v0.1.0 peers. Gate new
peer-to-peer functionality on it, not on `remoteVersion`.

**Presence.** The same results carry `lastSeenAt?` (RFC 3339, UTC) and `lastAddress?` (`host:port` of that
connection; relayed: the relay's address; not a dialable URL). They are recorded on connect, every 5 minutes while
connected and on disconnect, so they can lag by up to 5 minutes; `state` says whether the peer is connected now.
Absent if the peer was never seen. They survive restarts, are deleted when the peer is removed, never change the
config, and are not filled in without a running daemon (offline `peers list`).

Error codes: `-32700` parse, `-32600` invalid request, `-32601` method not found, `-32602` invalid params,
`-32603` internal, `-32001` not compiled, `-32002` conflict, `-32003` unavailable, `-32004` auth failed,
`-32005` forbidden.

### Error reasons

Every error a method returns carries `error.data = {"reason": "<kebab-case>", ...extra}`, for example
`{"code":-32002,"message":"...","data":{"reason":"address-in-use"}}`. Clients branch on **code + reason**, never
on the message text (messages are for humans and may change). Each reason always comes with the same code. New
reasons are added over time and existing ones are never renamed, so treat an unknown reason as opaque and fall back
to the code. Parse, invalid-request and method-not-found errors happen before a method runs and carry no `data`.
`lapis-p2p schema rpc` lists the same catalogue machine-readably under `x-errorReasons`.

| Reason | Code | Meaning |
|---|---|---|
| `invalid` | -32602 | A parameter or value is malformed or not acceptable (also strict-decoding failures). |
| `unknown-peer` | -32602 | The peer reference (DeviceID, short ID or name) matches no trusted peer, or matches several. |
| `not-found` | -32602 | The named transfer, forward, service, peer entry, pairing session, config path or file does not exist. |
| `peer-exists` | -32602 | `v1.peers.add` for a peer that is already configured. |
| `session-open` | -32602 | `v1.pair.start` in `code` mode while a code session is already open; cancel it first. |
| `not-running` | -32003 | Networking is not running on this daemon. |
| `peer-not-connected` | -32003 | The peer is trusted but has no live connection (after any connect wait). |
| `peer-unsupported` | -32003 | The connected peer did not announce the wire feature; `data.feature` names it. |
| `lan-disabled` | -32003 | LAN discovery is off, so short codes cannot be used; use an invite. |
| `invite-too-large` | -32003 | Not even one address fits into the invite within `maxBytes`; `data.minBytes` is the smallest limit that works. |
| `no-addresses` | -32003 | This device has no reachable address to put in an invite. |
| `unsupported-transport` | -32003 | The method needs a persistent connection (event subscriptions over `POST /v1/rpc`) or an event bus. |
| `address-in-use` | -32002 | A socket could not be bound because the address or port is in use (EADDRINUSE on Unix, WSAEADDRINUSE on Windows). |
| `bind-failed` | -32002 | A socket could not be bound for another reason (permission, address not available). |
| `wrong-state` | -32002 | The object exists but its current state does not allow the operation (for example approving a finished transfer). |
| `already-paired` | -32002 | This device already trusts the device that issued the invite. |
| `already-subscribed` | -32002 | The connection already has an event subscription. |
| `role-mismatch` | -32002 | The peer does not have the role given in `ifRole`; `data.currentRole` is its effective role. |
| `exists` | -32002 | An object with this name already exists, e.g. `v1.shares.add` without `replace`. |
| `version-mismatch` | -32002 | The config changed since the version given in `ifVersion`; `data.currentVersion` is the current one. |
| `wrong-code` | -32004 | The pairing code or invite secret is wrong. |
| `host-not-found` | -32004 | No device on the LAN advertises this pairing code. |
| `host-unreachable` | -32004 | No address of the pairing host could be reached (offline, or the invite was already used). |
| `pairing-failed` | -32004 | The pairing handshake or confirmation failed, or the peer could not be saved. |
| `not-admin` | -32005 | The calling peer is not (or no longer) an admin of this device. |
| `admin-change-forbidden` | -32005 | Admin roles can only be granted or revoked through the local control socket. |
| `forbidden` | -32005 | The caller may not do this (for example a remote admin chaining `v1.peer.call`). |
| `not-compiled` | -32001 | The feature is not compiled into this build tier. |
| `no-ack` | -32003 | The peer did not acknowledge the app message within 10 seconds (it may still have been delivered). |
| `no-receiver` | -32003 | The peer allows the topic but no subscription on it is listening right now. |
| `topic-not-available` | -32005 | The peer refused the topic: unknown to it or not allowed for this device (the two cases are indistinguishable by design). |
| `rate-limited` | -32002 | The peer's per-peer app message rate limit (`app.rateLimitPerPeer`) was exceeded. |
| `queue-full` | -32002 | This device's queue for that peer reached `app.queue`. |
| `internal` | -32603 | Unexpected failure (I/O or an unclassified error). |

`address-in-use` is what `v1.services.connect` returns when the requested loopback port is taken, so a client can
retry with another port without parsing text. A persisted forward that could not bind is saved and retried every
30 seconds; `v1.services.list` reports it with `error` and `errorReason` (`address-in-use` or `bind-failed`).

Code changes: two cases that used to be `-32603` are now `-32602 invalid` (`v1.transfer.send` of a path with an
unsupported name or that is not a regular file or directory, and a config edit that fails validation); a
`v1.config.replace` save failure (I/O) went from `-32602` to `-32603 internal`; and `v1.services.connect` while
networking is not running went from `-32002` to `-32003 not-running`.

The optional **HTTP API** (`control.http.enabled`) serves `POST /v1/rpc` and an NDJSON `GET /v1/events?types=…&topics=…`
on loopback, with `Authorization: Bearer <api-token>`; any `Origin` header is refused and `Host` must be the
bound address.

## Events

Envelope `{seq, time, type, data}`; `seq` grows by one per event, and a slow subscriber gets
`events.dropped {count}` before its next event. `lapis-p2p schema events` has every payload.

| Group | Types |
|---|---|
| daemon | `daemon.started`, `daemon.stopping`, `config.changed`, `events.dropped` |
| peers | `peer.discovered`, `peer.lost`, `peer.connected`, `peer.disconnected`, `peer.rejected`, `peer.introduced`, `peer.unintroduced`, `peer.added`, `peer.removed`, `peer.updated` |
| network | `nat.changed`, `relay.joined`, `relay.left`, `mesh.ipv4.changed` |
| pairing | `pair.started`, `pair.succeeded`, `pair.failed` |
| services | `services.manifest`, `service.denied`, `forward.failed`, `bridge.dropped` |
| transfers | `transfer.offered`, `transfer.accepted`, `transfer.progress`, `transfer.source`, `transfer.completed`, `transfer.failed` |
| host modules | `host.denied`, `admin.request`, `circuit.opened`, `circuit.closed` |
| app messages | `app.message`, `app.denied`, `app.delivered`, `app.expired` |

`peer.disconnected {deviceId, reason, lastSeenAt}` carries the time of the disconnect (RFC 3339, UTC).

`daemon.started` carries `listenAddresses` (the bound listeners) and, when any listener could not bind as
configured, `listenErrors` (same shape as in `v1.status`: `{address, reason, message, fallback?}`).

The transfer events carry `tag?` (untrusted), `share?` and, for incoming transfers, `directory?` (the
destination; on `transfer.offered`, the one chosen so far).
`transfer.source {id, deviceId, share?, state, reason?, tag?}` reports each change of a source's state;
`peer.unintroduced` (same payload as `peer.introduced`) reports a peer removed because its introducer dropped it.

`peer.added {deviceId, name, role, source}`, `peer.removed {deviceId, name, source}` and `peer.updated {deviceId,
name, role, changed}` report every change to the configured peer list, by any path, while the daemon runs. They
follow that edit's `config.changed`; `source` has the same vocabulary. `changed` names `name`, `addresses`,
`autoAccept`, `role`, `overrides`, `introducer` and/or `introducedBy` (accept unknown names); `name` and `role` are
always the new values, and each other changed field is carried under its own name, including cleared values
(`false`, `[]`, `{}`, `""`). There are none at daemon start or for edits made while no daemon runs, and they have no
order relative to `peer.connected`/`peer.disconnected`. After `events.dropped` (a large introducer list can burst),
re-read `v1.peers.list`. A type filter listing exact types without them never receives them; `peer.*` does.

`config.changed {source, version}` reports each saved config change: `version` is the new config version, and
`source` says who made it. `source` is an open string (accept unknown values); known ones are `rpc`, `pairing`,
`introducer`, `remote:<DeviceID>` (a remote admin), and, reserved for later, `init` and `expiry`.

`peer.connected {deviceId, name?, state, transport, remoteAddress, outbound, upgrade?, features?}`: `features` is the
list of wire features the peer announced (absent for v0.1.0 peers). Additive; the events schema version is unchanged.

`app.message {id, deviceId, topic, data, receivedAt}` is a message accepted from a peer (`deviceId` comes from the
authenticated connection; `data` is the sender's JSON, compact and uninterpreted; `receivedAt` is RFC 3339 UTC);
`app.denied {deviceId, topic}` is a message refused because the topic is unknown or not allowed for that peer.
`app.delivered {id, deviceId, topic}` reports that a message this device sent was acknowledged.
`app.expired {id, deviceId, topic, reason}` reports a queued message dropped undelivered (`reason`: `expired`,
`cancelled`, `topic not available` or `peer removed`). All four carry a topic, so `topics` filters on them.
`v1.events.subscribe` / `lapis-p2p events --topic` constrain only these types.
