# Control plane contracts (IPC / CLI / config)

Moved from CLAUDE.md on 2026-12-17; CLAUDE.md links here. Settled: change only with the maintainer's agreement.

## 9. Control plane contracts (IPC / CLI / config)

### Profiles and paths (`config.ResolvePaths`)
- `--profile` / `-p` / `$LAPIS_P2P_PROFILE` (default `default`; empty means default) must match
  `^[a-z0-9][a-z0-9._-]{0,63}$`.
- `--home` / `$LAPIS_P2P_HOME`: everything lives under `<home>/<profile>/`, with state in `state/` and the socket at
  `control.sock`.
- Default Linux layout: config `$XDG_CONFIG_HOME/lapis-p2p/<profile>/`, state
  `$XDG_STATE_HOME/lapis-p2p/<profile>/`, socket `$XDG_RUNTIME_DIR/lapis-p2p/<profile>.sock` (falls back to the
  config dir). Socket paths must stay under 104 bytes, otherwise it is an error that suggests a shorter `--home`.
- Default Windows layout: `%APPDATA%\lapis-p2p\<profile>\`, state `%LOCALAPPDATA%\lapis-p2p\<profile>\`, pipe
  `\\.\pipe\lapis-p2p-<sha256(configDir)[:16 hex]>-<profile>`.
- Files: `config.json` (0600), `cert.pem`, `key.pem` (0600), `api-token` (0600), `daemon.lock`, and
  `state/http-address` (written while the HTTP API runs, removed on stop).
- **One daemon per profile**, enforced by `daemon.lock` (flock/LockFileEx). The CLI's offline config edits
  take the same lock. If the daemon holds it, the edit goes through RPC instead so the daemon applies and
  announces it.

### Control socket
- Linux: a Unix socket in a 0700 directory owned by the user, the socket itself 0600, plus a `SO_PEERCRED` UID
  check. A stale socket is removed only after a failed connect probe.
- Windows: a named pipe via go-winio with DACL `D:P(A;;GA;;;<user SID>)(A;;GA;;;SY)`. go-winio sets
  `PIPE_REJECT_REMOTE_CLIENTS`.
- Protocol: **JSON-RPC 2.0, one object per line**, max 1 MiB per line, no batches, up to 16 concurrent requests per
  connection. Methods are versioned `v1.<area>.<verb>`. Params are decoded strictly (unknown fields rejected).
- Error codes: the JSON-RPC standard set plus `-32001` notCompiled, `-32002` conflict, `-32003` unavailable,
  `-32004` authFailed (pairing; the CLI maps it to exit code 5), `-32005` forbidden (e.g. a remote admin
  changing admin roles; exit code 5, kind `forbidden`).
- **Error reasons (v0.2.0, A7).** Every error a method returns has `error.data = {reason, ...extra}`; clients branch on
  code + reason, never on message text. The catalogue (`reason -> code`, one code per reason) is `pkg/control/reasons.go`
  (`ReasonXxx` constants, `Reasons()`, `ReasonError(reason, fmt, ...)`, `WithData`, `ReasonOf`, `DetailOf`, `ToError`),
  published as `x-errorReasons` in `schema rpc` and as a table in `docs/cli-reference.md` (checked by
  `TestDocsNameEveryErrorReason`). Parse, invalid-request and method-not-found errors stay reason-less. Reasons are
  never renamed; to add one: constant + catalogue row + docs row + test. Lower packages expose sentinels
  (`internal/errtag` adds one without changing the text); `pkg/node/errors.go` `mapError`/`fail` is the only
  sentinel-to-reason table. `v1.services.connect` returns `address-in-use` (-32002) for a busy port;
  `ForwardStatus.errorReason` (`address-in-use`/`bind-failed`) reports persisted forwards that cannot bind. Reasons of later
  items are not declared until built (A2a declared `no-ack`, `no-receiver`, `topic-not-available`, `rate-limited`; A2b: `queue-full`;
  A6: `version-mismatch`, `exists`; B1: `intent-mismatch`; `share-not-available`). Code changes: two former -32603 user mistakes are
  now -32602 `invalid` (`transfer.send` of an unsupported name/non-regular file, and a config edit failing validation);
  a `config.replace` save I/O failure went -32602 -> -32603 `internal`; `services.connect` with networking down went
  -32002 -> -32003 `not-running`. Saving a paired peer in `pair.accept` stays -32004 `pairing-failed`.
- Events: after `v1.events.subscribe {types?, buffer?}` the server pushes
  `{"jsonrpc":"2.0","method":"v1.event","params":<Event>}`. Notifications may arrive before the subscribe response.
- Methods (the authoritative list with JSON Schemas is `lapis-p2p schema rpc` / `v1.methods`):

  | Method | Params | Result / notes |
  |---|---|---|
  | `v1.methods` | – | method names |
  | `v1.status` | – | `deviceId, deviceName, profile, version, tier, startedAt, uptimeSeconds, controlAddress, httpAddress?, listen` (bound URLs, real ports)`, lanDiscovery, peersConnected, peersTotal, mesh, externalAddresses, natMappings, relay?, globalDiscovery, pairingSessions, meshRunning, proxyAddress?, forwards` |
  | `v1.capabilities` | – | compiled features + tier |
  | `v1.config.get` / `set` / `unset` / `replace` | `{path?, withVersion?}` / `{path, value, ifVersion?}` / `{path, ifVersion?}` / `{config, ifVersion?}` | dotted path or JSON Pointer; `get` returns the value, or `{version, value}`; edits return `{ok, configVersion}` |
  | `v1.daemon.shutdown` | – | |
  | `v1.events.subscribe` / `unsubscribe` | `{types?, buffer?}` | then `v1.event` notifications |
  | `v1.peers.list` / `add` / `remove` / `ping` | `add {deviceId, name?, addresses?, autoAccept?, ifVersion?}`; `remove {deviceId, ifVersion?}`; `ping {deviceId}` | `peers.Status` (`add` + `configVersion`); `remove` `{ok, configVersion}` |
  | `v1.discovery.lan` / `v1.discovery.global` | – | cache / server state |
  | `v1.pair.start` | `{mode: "code"\|"invite", ttlSeconds?, maxBytes?}` | session (code or invite) |
  | `v1.pair.accept` | `{code, name?}` (short code or invite URI) | the new peer's status; `-32004` on wrong code |
  | `v1.pair.list` / `v1.pair.cancel` | – / `{sessionId}` | |
  | `v1.services.list` | – | `{exposed: [ServiceConfig], available: [{deviceId, name?, services: [{name, protocols, port, count}]}], forwards: [ForwardStatus]}` |
  | `v1.services.expose` | `{name, target, protocols?, allow?, allowAllTrusted?, mode?, ifVersion?}` | `ServiceConfig` + `configVersion`; replaces a service of the same name |
  | `v1.services.unexpose` | `{name, ifVersion?}` | `{ok, configVersion}` |
  | `v1.services.allow` | `{name, add?, remove?, ifVersion?}` | `ServiceConfig` + `configVersion` |
  | `v1.shares.list` | – | `[ShareConfig {name, path, allow, allowAllTrusted?}]` |
  | `v1.shares.add` | `{name, path (absolute), allow?, allowAllTrusted?, replace?, ifVersion?}` | `ShareConfig` + `configVersion`; `exists` unless `replace` (upsert, keeps the position) |
  | `v1.shares.remove` | `{name, ifVersion?}` | `{ok, configVersion}`; `not-found` |
  | `v1.shares.allow` | `{name, add?, remove?, ifVersion?}` | `ShareConfig` + `configVersion`; `not-found` |
  | `v1.services.connect` | `{peer, service, protocols?, listen?, persist?, connectTimeoutSeconds?}` | `ForwardStatus {id, peer, service, protocols, listen, persisted, activeConnections, error?}`; `-32002` if the port is busy |
  | `v1.services.disconnect` | `{id}` (= the forward's listen address) | also removes a persisted forward from config |
  | `v1.bridges.list` | – | `[{name, port, active, error?, sent, received}]` |
  | `v1.transfer.send` | `{peer, path, tag?}` (path absolute) | `transfer.Status`; chunks and hashes first, offer delivered when connected |
  | `v1.transfer.pull` | `{peer, share ("<share>[/<path>]"), directory?, tag?}` | `transfer.Status` (state `requested`) |
  | `v1.transfer.list` | `{since?, peer?, state?, direction?, tag?, limit?, cursor?}` | `[transfer.Status]` both directions, oldest first, finished ones for `transfer.keepFinishedHours` |
  | `v1.transfer.get` | `{id}` | `transfer.Status`; unknown id `not-found` |
  | `v1.transfer.approve` | `{id, directory?}` | pending → active; `-32002` in another state |
  | `v1.transfer.reject` / `v1.transfer.cancel` | `{id}` | `-32002` if not possible in the current state |

  `services.expose` and `services.connect` take an optional `mode` (`stream`/`datagram`); `ForwardStatus` has
  `mode`. `transfer.Status` = `{id, direction (in/out), peer, name, state (requested, offered, pending,
  active, waiting, completed, failed, cancelled, rejected), files, bytesTotal, bytesDone, bytesReceived,
  bytesReused, directory?, source?, share?, error?, createdAt, updatedAt}`. Status gains `mesh.ipv4` and
  `transfers` (unfinished count).

  v0.2.0 (B7): an incoming transfer whose destination holds a link below the destination directory ends `failed`,
  its `error` (and `transfer.failed` `reason`) starting `transfer: unsafe destination`. After any receiver-side
  failure the receiver sends the existing `transfer.cancel` with reason `failed`, so the sender's transfer ends
  `cancelled`, reason `failed by the peer` (it used to stay unfinished).

  Milestone 7 adds (peer = DeviceID, short ID or name): `v1.peer.role {peer, role}` → `peers.Status`;
  `v1.peer.set {peer, name?, introducer?, autoAccept?, overrides?: {name: bool|null}}` → `peers.Status`
  (null removes an override); `v1.peer.permissions {peer}` → `config.Permissions`; `v1.peer.call {peer,
  method, params?}` → raw result; `v1.exit.use {peer|"off"}` / `v1.exit.status` → `ExitStatus {peer?, name?,
  offered, available, proxy?, compiled}`. `peers.Status` gained `role`, `overrides?`, `introducer?`,
  `introducedBy?`. `Node.Call` runs any method in-process.

  Milestone 8 adds: `v1.transfer.pull` gains `sources?: ["<peer>" | "<peer>=<share>[/<path>]"]` and
  `autoSources?`; `v1.transfer.sources {id, sources?, autoSources?}` → `transfer.Status` (incoming transfers
  only, ≤16 sources, `-32002` when finished or outgoing, `-32602` for bad specs or unknown IDs).
  `transfer.Status` gained `sources?: [{peer, share, auto?, state (active/unavailable/mismatch/refused/failed),
  bytes, error?}]` and `autoSources?`. `v1.config.set/unset`, `v1.peers.add/remove` now edit through
  `editConfig` (serialized read-modify-write; no lost updates under concurrent callers).

  v0.2.0 adds (A8): `v1.status` gained `listenErrors` (always an array; `listen` is also always an array, empty when
  outbound-only), `daemon.started` gained `listenErrors?`, config gained `listen.strict`; see §8.6.

  v0.2.0 adds (A1): `peers.Status` gained `features?` (wire features from the peer's hello, absent while
  disconnected or for v0.1.0 peers); `peer.connected` gained `features?`. Additive; no schema version bump.

  v0.2.0 adds (A4): `peers.Status` gained `lastSeenAt?` (RFC 3339 UTC; set on connect, every 5 minutes while
  connected and on disconnect) and `lastAddress?` (`host:port`; relayed: the relay's); `peer.disconnected` gained
  `lastSeenAt`. State file `<state>/peers-seen.json`. Go: `peers.Options.SeenFile/SeenRefresh`. Additive.

  v0.2.0 adds (A11): queued app messages of a removed peer are dropped with `app.expired` reason `peer removed`
  (a send under way fails `unknown-peer`); `v1.pair.start` gained `maxBytes?` (invite mode; 0 = no limit);
  `v1.peers.remove` gained `ifRole?` (`restricted`/`full`/`admin`, checked under the edit lock after
  `ifVersion`); reasons `role-mismatch` (-32002, `data.currentRole`) and `invite-too-large` (-32003,
  `data.minBytes`). CLI: `pair --max-bytes`, `peers remove --if-role`. Go: `lapis.StartPairingLimited`,
  `lapis.RemovePeerIfRole`, `pairing.Manager.StartLimited`, `config.RemovePeerIfRole`, `appmsg.DropPeers`;
  `appmsg.Peers` gained `IsTrusted`. Additive on the wire and in the RPC.

  v0.2.0 adds (A2a, §8.10): `v1.app.send {peer, topic, data, connectTimeoutSeconds?}` -> `{id, state: "delivered"}`;
  `v1.app.topics.set {topic, allow?, allowAllTrusted?, roles?}` -> the stored `config.AppTopicConfig`;
  `v1.app.topics.remove {topic}` -> `{ok}`; `v1.app.topics.list` -> `[AppTopicConfig]`; `v1.events.subscribe` gained
  `topics?` (and `GET /v1/events?topics=`); events `app.message {id, deviceId, topic, data, receivedAt}` and
  `app.denied {deviceId, topic}`; reasons `no-ack`, `no-receiver` (-32003), `topic-not-available` (-32005),
  `rate-limited` (-32002); wire feature `app.messages`; config `app.{topics[], rateLimitPerPeer}`. Additive.

  v0.2.0 adds (A2b): events `app.delivered {id, deviceId, topic}` (direct and queued sends) and
  `app.expired {id, deviceId, topic, reason}` (queued only; `expired`/`cancelled`/`topic not available`); reason
  `queue-full` (-32002); config `app.queue.{maxMessagesPerPeer, maxBytesPerPeer}`; `v1.app.send` gained `queue?`,
  `ttlSeconds?` (0/absent = 86400, max 604800) and `state: "queued"`; `v1.app.pending {peer?}` ->
  `[{id, peer, topic, bytes, createdAt, expiresAt}]` (oldest first); `v1.app.cancel {id}` -> `{ok}` (`not-found`
  for an unknown, expired or delivered id). State file `<state>/app-queue/<DeviceID>.json`. Additive.

  v0.2.0 adds (A6, §8.11): config versions (16 lowercase hex: BLAKE3 of `config.json`'s bytes) and
  compare-and-swap. `v1.status` gained `configVersion`; `v1.config.get` gained `withVersion?` -> `{version, value}`;
  `v1.config.set/unset/replace` gained `ifVersion?` and `configVersion` in the result. A stale `ifVersion` is
  `-32002` `version-mismatch` with `data.currentVersion`; a malformed one is `invalid`; absent or `""` skips the
  check. `config.changed` gained `version`, and its `source` is an open string (no enum): `rpc`, `init`, `pairing`,
  `introducer`, `remote:<DeviceID>`, `expiry` (later). Go: `node.ConfigCAS`, `node.ConfigVersioned`,
  `Node.EditConfig`, `Node.ConfigVersion`, `lapis.Node.EditConfig/ConfigVersion`, `events.ConfigSource*`,
  `events.KnownConfigSource`, `config.VersionOf/LoadVersioned/SaveVersioned/CheckVersion`. Additive.
  Also exported, so the offline CLI checks edits like the daemon does: `node.CheckName`, `node.AllowEditParams.Check`,
  `node.EditError`.

  Typed edits (A6): new `v1.shares.list/add/remove/allow` and `v1.services.allow`; `ifVersion?` and a
  `configVersion` result field on `v1.peers.add/remove`, `v1.peer.role/set`, `v1.services.expose/unexpose/allow`,
  `v1.shares.add/remove/allow`, `v1.app.topics.set/remove` and `v1.exit.use` (not on `v1.services.connect` /
  `disconnect`, whose persisted writes still change the version). `allow`'s `add`/`remove` take full DeviceIDs
  (paired or not), adding a listed or removing an unlisted one changes nothing, both empty or an ID in both is
  `invalid`. New reason `exists` (-32002). A remote admin has the same access as to `v1.config.set`. Go:
  `lapis.Node.Shares/AddShare/RemoveShare/AllowShare/AllowService`, `config.AddShare/RemoveShare/EditShareAllow/
  EditServiceAllow`, `ErrShareExists`, `ErrShareNotFound`. Additive.

  v0.2.0 adds (A5, §8.13): `tag?` (`^[a-z0-9][a-z0-9._-]{0,63}$`, else `invalid`) on `v1.transfer.send/pull` and on
  `transfer.Status`; peer wire feature and capability `transfer.tag`; `v1.transfer.get {id}`; `v1.transfer.list`
  parameters `since?` (RFC 3339, on `updatedAt`), `peer?` (DeviceID, short ID or name; else `unknown-peer`),
  `state?: [..]`, `direction?` (`in`/`out`), `tag?`, `limit?` (1-1000; absent or 0 = all), `cursor?` (id of the last
  item; unknown = `invalid`); no parameters = the full list. `v1.transfer.routes.set {tag, directory, autoAccept?,
  fromPeers?, allowAllTrusted?, ifVersion?}` -> route + `configVersion` (upsert; `invalid` for a bad tag, a relative,
  `..` or profile directory, or neither `fromPeers` nor `allowAllTrusted`), `v1.transfer.routes.remove {tag,
  ifVersion?}` -> `{ok, configVersion}` (`not-found`), `v1.transfer.routes.list` -> `[route]`. Events: `tag?` on
  `transfer.offered/accepted/progress/completed/failed/source`, `directory?` (incoming) on the first five, `share?`
  on `accepted/progress/completed/failed`. CLI: `send|pull --tag`, `transfers [list]` filters, `transfers get`,
  `transfers routes [list]|set|remove`. Go: `lapis.TransferRoute/TransferFilter/SendOptions/PullOptions`,
  `lapis.Node.GetTransfer/ListTransfers/SendWith/PullWith/TransferRoutes/SetTransferRoute/RemoveTransferRoute`
  (`WaitTransfer` now fails with `not-found` for an unknown id), `node.TransferListParams/TransferRouteSetParams/
  TransferRouteRemoveParams/TransferRouteEditResult/CheckTransferRoute`, `transfer.Filter`,
  `transfer.Manager.SendTagged/PullTagged/Query/Unfinished`, `config.TransferRouteConfig/ValidTransferTag/
  SetTransferRoute/RemoveTransferRoute/MatchTransferRoute/ErrTransferRouteNotFound`, `config.Paths.ProtectedDirectory`.
  Additive.

  Embedders may add methods via `Node.Mux()` in their own `vN.<app>.` namespace.

### HTTP API (optional, `control.http.enabled`, default off)
- Binds loopback only (non-loopback is refused at both validation and listen). `POST /v1/rpc` takes one JSON-RPC
  request. `GET /v1/events?types=a,b.*` is an NDJSON stream.
- Requires `Authorization: Bearer <api-token>`. **Any `Origin` header → 403.** **`Host` must be the bound loopback
  address** (DNS rebinding defence).

### Events (`pkg/events`)
- Envelope `{seq, time, type, data}`. `seq` increases by one per published event; a gap means the subscriber was
  slow. A slow subscriber then gets `events.dropped {count}` (seq 0) before its next event. Publish never blocks.
- Current types: `daemon.started` (now with `listenAddresses`), `daemon.stopping`, `config.changed {source,
  version}` (`source` is open, see the A6 paragraph above),
  `events.dropped`, `peer.discovered` (`source`: `lan`/`global`), `peer.lost`, `peer.connected` (`transport`:
  `quic`/`tcp`/`relay`, `upgrade`), `peer.disconnected`, `peer.rejected`; Phase 3: `nat.changed`,
  `relay.joined`, `relay.left`, `pair.started`, `pair.succeeded`, `pair.failed` (`final` = the session or
  attempt is over; host-side wrong guesses that leave the session open are not final); services milestone:
  `services.manifest`, `service.denied`, `forward.failed`, `bridge.dropped`; milestone 6: `mesh.ipv4.changed`,
  `transfer.offered`, `transfer.accepted`, `transfer.progress` (≤ every 500ms per transfer),
  `transfer.completed`, `transfer.failed` (`state`: failed/cancelled/rejected); `service.denied` gained
  `mesh`, manifest entries gained `mode`; milestone 7: `peer.introduced`, `host.denied {deviceId, module
  (discovery/relay/exit/admin), reason, target?}`, `admin.request {deviceId, method, allowed, error?}`,
  `circuit.opened`, `circuit.closed {from, to, bytes?}`; milestone 8: `transfer.source {id, deviceId, share?,
  state, reason?}`, `peer.unintroduced` (payload of `peer.introduced`); v0.2.0: `peer.connected` gained
  `features?`; `daemon.started` gained `listenErrors?` (A8); `app.message`, `app.denied` (A2a, §8.10); `app.delivered`, `app.expired` (A2b); `peer.added {deviceId, name, role,
  source}`, `peer.removed {deviceId, name, source}`, `peer.updated {deviceId, name, role, changed, addresses?,
  autoAccept?, overrides?, introducer?, introducedBy?}` (A3, §8.12; an optional field is present exactly when
  `changed` names it; `changed` and `role` are open; `token=` values in `addresses` are `REDACTED`; additive, events schema 1). Types and fields are a
  public contract: add freely, never rename or remove without bumping `version.EventsSchema`.

### CLI
- Global flags: `-p/--profile`, `--home`, `--json`, `--log-level` (stderr).
- Commands: `init [--name]`, `daemon [--init]`, `status`, `config show|get <path>|set <path> [<value>] [--value-stdin|--value-file <path>]|unset
  <path>|path|validate [<file>]`, `peers [list] | add <device-id> [--name] [--addr ...] [--no-discovery]
  [--auto-accept] | remove <device-id>`, `events [-t types,prefix.*]`, `pair [--invite] [--ttl 10m] [--no-wait]`,
  `accept <code-or-invite> [--name]`, `capabilities`, `schema [all|config|events|rpc|capabilities]`, `version`. A6: `config show|get --with-version` prints
  `{version, value}`; `config set|unset`, `app topics set|remove`, `shares add|remove|allow` and `services allow` take
  `--if-version V` and return `configVersion` (`config set|unset`: `{ok, configVersion}`), with the same checks, reasons
  and exit codes through the daemon or offline (version-mismatch and exists exit 1; invalid and not-found exit 8).
  `shares [list] | add <name> <path> [--allow id ...] [--all-trusted] [--replace] | remove <name> | allow <name>
  [--add id ...] [--remove id ...]` and `services [list] | allow <name> [--add id ...] [--remove id ...]` are
  daemon-or-offline. `status` prints `Config version:`. `pair` waits for the outcome (Ctrl-C
  cancels the session) and exits 5 on failure; with `--json` it prints the session object, then the outcome.
  `accept` is a top-level verb for pairing; a later transfer "accept" must use a different name or a subcommand.
  Services: `expose --name --target host:port[-last] [--proto tcp,udp] (--allow <id>... | --allow-all-trusted)`,
  `unexpose <name>`, `services`, `connect <peer> <service> [--listen] [--proto] [--persist] [--timeout]`,
  `disconnect <id>`. `expose`/`unexpose` follow the same daemon-or-offline rule as `peers`; `connect` and
  `disconnect` need the daemon. `expose` and `connect` take `--mode stream|datagram`.
  Roles (daemon-or-offline like `peers`): `peer role <peer> <role>`, `peer set <peer> [--name]
  [--[no-]introducer] [--[no-]auto-accept] [--override name=true|false|default …]`, `peer permissions <peer>`;
  daemon only: `peer call <peer> <method> [params-json]`, `exit use <peer|off>`, `exit [status]`. `peer`
  (singular) is per-peer management; `peers` stays the list/add/remove command.
  Transfers (need the daemon): `send <peer> <path> [--wait]`, `pull <peer> <share>[/<path>] [--dir]
  [--sources spec,…] [--auto-sources] [--wait]`, `sources <id> [spec…] [--auto]`, `transfers`, `approve <id> [--dir]`, `reject <id>`, `cancel <id>`. Incoming-offer approval is `approve`,
  because `accept` is the pairing verb. A5: `send|pull` gained `--tag`; `transfers [list] [--peer] [--state a,b]
  [--direction in|out] [--tag] [--since RFC3339] [--limit] [--cursor]` (bare `transfers` unchanged, table gained a
  TAG column), `transfers get <id>`; `transfers routes [list]` (daemon or config file) and `transfers routes
  set <tag> <dir> [--auto-accept] [--from id ...] [--all-trusted] [--if-version V]` / `remove <tag>
  [--if-version V]` (daemon-or-offline, same checks, reasons and exit codes as A6).
  App messages (A2a): `app send <peer> <topic> <json> [--timeout 30s]` (daemon only; `--timeout 0` = do not wait),
  `app topics [list]` (daemon or config file), `app topics set <topic> [--allow id ...] [--role r,...] [--all-trusted]`
  and `app topics remove <topic>` (daemon-or-offline like `peers`), `events --topic t,p.*`. A2b: `app send` gained
  `[--queue] [--ttl 24h]` (1s-168h); `app pending [peer]` and `app cancel <id>` (daemon only).
  `peers add/remove` go through the daemon when it holds the lock, otherwise edit config offline (same rule as
  `config set`). Don't add stub commands before they work.
- `--json`: stdout carries **only** machine output, either one JSON object or NDJSON for streams (`daemon --json`
  streams every event, `events --json`). Logs go to stderr (JSON-formatted in `--json` mode). Errors in `--json`
  mode are `{"error":{"kind","exitCode","message","reason"?}}` on stdout, even for parse errors; `reason` is the
  daemon's `data.reason` and is absent for errors that never crossed RPC.
- **Exit codes (stable):** 0 ok, 1 error, 2 usage, 3 daemon not running, 4 not compiled in, 5 auth/pairing failed,
  6 profile not initialized, 7 daemon already running, 8 invalid config/params. Pinned by
  `cmd/lapis-p2p/main_test.go`.
- `config set PATH [VALUE] [--value-stdin | --value-file FILE]`: exactly one of the three sources (else usage, exit 2,
  and nothing is read). The value is JSON; anything that isn't valid JSON is treated as a string. Stdin and file input
  lose exactly one trailing `\n` or `\r\n`; the positional VALUE is never trimmed and `-` is a plain string. Empty
  stdin/file input (or only a newline) is refused with exit 8 (pass `''` as VALUE to set an empty string); a missing
  or unreadable file or a stdin read error exits 1; a value over ~1 MiB (`maxValueBytes`) exits 8. This keeps secrets
  (relay `token=`) out of argv. The CLI reads stdin through `App.stdin` (`runIO`; `run` wraps it with `os.Stdin`).
  Config validation errors never echo a `token=` value (`config.redactSecrets`). PATH is dotted
  (`mesh.enabled`, `peers.0.name`, `peers.-` to append) or a JSON Pointer (`/extensions/com.example.app`, needed
  for keys containing dots).

### Config (`pkg/config`)
- A single JSON file, `"version": 1`. Migrations live in `migrations[n]` (n→n+1); never edit an old one. A newer
  file version gives `ErrNewerVersion`.
- **Unknown fields are rejected.** Embedders keep their data under `extensions` (keys reverse-DNS, opaque to us).
- Writes are atomic (temp + fsync + rename) and always validated. `Validate` returns all problems as
  `*FieldError{Path, Message}` joined.
- Every endpoint list (`discovery.global`, `relays`, `nat.stunServers`, `rendezvous`) defaults to `[]`.
- `services`, `forwards`, `bridges` and `shares` default to `[]`; names are DNS labels; ranges span ≤256 ports.
  `mode: datagram` requires `udp` in `protocols`. Read once at daemon start (restart to change): `listen`, `discovery`, `nat.upnp`, `nat.natpmp`,
  `relays`, `control`, `mesh`, `proxy.enabled`, `proxy.address`. Everything else applies live, including
  `nat.stunServers` (A9). The table in `docs/configuration.md` ("What applies when") lists every key, and
  `TestDocsConfigAppliesTable` pins the restart set, so changing either means editing both. New sections need no migration (absent = defaults); `version` stays 1.
- **Key reference** (defaults after `init`; `lapis-p2p schema config` has descriptions and types):

  | Key | Default / shape |
  |---|---|
  | `version` | `1` |
  | `device.name` | hostname (≤64 chars) |
  | `listen.addresses` | `["quic://0.0.0.0:P", "tcp://0.0.0.0:P"]`, P random, persisted at init |
  | `listen.strict` | `false` (true = exit when a listener cannot bind; read at start) |
  | `discovery.local.{enabled, intervalSeconds, ipv4Group, ipv6Group}` | `true, 30, "239.192.152.149:24827", "[ff12::4c50:3250]:24827"` |
  | `discovery.global` | `[]` (`https://host/?id=<DeviceID>`) |
  | `nat.{stunServers, upnp, natpmp}` | `[], true, true` |
  | `relays` | `[]` (`relay://host:port/?id=…` or `dynamic+https://…`) |
  | `rendezvous` | `[]` (unused until internet short codes) |
  | `control.http.{enabled, address}` | `false, "127.0.0.1:0"` |
  | `mesh.{enabled, ipv6Prefix, ipv4Cidr, mtu}` | `false, "fd9d:fdd:6c0::/48", "100.112.0.0/16", 1280` |
  | `proxy.{enabled, address}` | `false, "127.0.0.1:19080"` |
  | `peers[]` | `{deviceId, name, addresses: ["dynamic", URLs…], autoAccept, role?, overrides?, introducer?, introducedBy?}`; addresses may include `circuit://<host DeviceID>` |
| `discoveryServer.enabled` | `false` |
| `relayServer.{enabled, maxCircuitsPerPeer, maxBytesPerSec}` | `false, 8, 0` (0 = unlimited; 0 circuits in an old file normalizes to 8) |
| `exitNode.enabled` | `false` (proxy tag) |
| `proxy.exit` | absent = no exit peer; must be a configured peer (removing the peer clears it) |
  | `services[]` | `{name, protocols: ["tcp","udp"], target: "host:port[-last]", allow: [DeviceID], allowAllTrusted, mode?}` |
  | `forwards[]` | `{peer, service, protocols, listen: "127.0.0.1:port[-last]", connectTimeoutSeconds, mode?}` |
  | `shares[]` | `{name, path (absolute), allow: [DeviceID], allowAllTrusted}` (default `[]`) |
  | `transfer.directory` | `""` = `<state dir>/received` (absolute when set) |
  | `transfer.routes[]` | `{tag (^[a-z0-9][a-z0-9._-]{0,63}$, unique), directory (absolute, no `..`), autoAccept?, fromPeers: [DeviceID], allowAllTrusted?}` (default `[]`); applies only to a new tagged push from a trusted peer |
  | `transfer.keepFinishedHours`, `transfer.maxFinished` | `168` (0-87600, 0 = 168), `10000` (0-1000000, 0 = 10000): retention of final transfer records |
  | `app.topics[]`, `app.rateLimitPerPeer` | `[]`, `50`: `{topic, allow: [DeviceID], allowAllTrusted?, roles?: ["restricted"|"full"|"admin"]}` (§8.10) |
  | `app.queue` | `{maxMessagesPerPeer: 256, maxBytesPerPeer: 4194304}` (sender side; 1-10000, 64 KiB-256 MiB) |
  | `bridges[]` | `{name, port, group?, inject?, peers: [DeviceID]}` (empty peers = all connected trusted) |
  | `extensions` | `{}` keyed by reverse-DNS name, opaque |

---
