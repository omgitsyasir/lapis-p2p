# Architecture decisions (settled)

Moved from CLAUDE.md on 2026-12-17; CLAUDE.md links here. Settled: change only with the maintainer's agreement.

## 8. Architecture decisions (settled)

### 8.1 Identity
- One **Ed25519** self-signed cert per profile (20-year lifetime), stored as `cert.pem` + `key.pem` (PKCS#8,
  0600). `DeviceID = SHA-256(cert DER)`, shown Syncthing-style. Non-Ed25519 keys are rejected on load.
- If only one of cert/key exists, that is `ErrPartialIdentity`. It is never "repaired", because regenerating would
  silently change the DeviceID. `Save` refuses to overwrite.
- Peers are authorised **only** by DeviceID pinning: mTLS with `InsecureSkipVerify` plus `VerifyPeerCertificate`
  comparing SHA-256(peer cert) against the allow-list. No CAs, no hostnames.
- Subkeys: `HKDF-SHA256(ikm = Ed25519 seed, salt = "lapis-p2p", info = "lapis-p2p/<purpose>/v1")`, with purpose
  matching `^[a-z0-9][a-z0-9.-]{0,62}$` (`Identity.DeriveKey`, `Identity.DeriveX25519`). Never reuse the identity
  key in another protocol. Never use the Ed25519→X25519 birational map.
- When `wireguard` mode exists, its X25519 key is `DeriveX25519(PurposeWireGuard)`. The **public key is sent over
  the mTLS-authenticated session**; peers never compute it from the cert.

### 8.2 Mesh data plane
- **Raw IP packets over QUIC datagrams** on the existing authenticated peer connection go **straight into the
  gVisor netstack**. No WireGuard layer inside: QUIC/mTLS already encrypts end to end, including through relays.
- **Stream fallback:** a framed (length-prefixed) QUIC stream, or a framed stream over the relay's TCP session,
  carries packets when (a) the connection is relayed, or (b) a packet exceeds the current QUIC datagram limit.
  This is why the virtual link MTU can stay at **1280** (IPv6 minimum, enforced) even on paths where datagrams
  cap out near 1150 bytes.
- **Bulk vs realtime (Phase 2 decision):** one connection per peer, with RFC 9218 stream priorities instead of a
  second connection. Each stream starts with a class byte: control `1` (urgency 0), packets `2` (urgency 1,
  incremental), bulk `3` (urgency 5, incremental). Over TCP (yamux) there are no priorities; window limits keep
  control responsive (tested with 8 MiB bulk alongside control traffic). Revisit with a separate low-priority
  QUIC connection in Phase 5 if shared congestion control hurts game latency under real transfers.
- The netstack is **inside our process**. The OS and games **cannot see** mesh addresses. Apps reach peers
  through service forwards (`connect`), the broadcast bridge and the loopback proxy (§8.8). A privileged **TUN
  mode** (Wintun/`CAP_NET_ADMIN`) is a later opt-in.
- **Router** (`mesh.Router`, all tiers; runs when `mesh.enabled` and the mesh tag): one netstack per node with
  its own IPv6 + IPv4-candidate addresses; outbound packets go to the peer owning the destination, inbound
  packets are accepted only if the source belongs to the link's peer (anti-spoofing; IPv6 packets with an
  IPv4-mapped source are always dropped). Links attach on every
  `peers` OnConnected (including upgrades); packets to a peer without a link wake its dialer. Nothing listens on
  the netstack by default: embedders use `Node.MeshStack()`. The router consumes `Conn.ReceivePacket`, so
  don't also `mesh.Pump` a connection while the mesh is enabled.
- **Addressing:** the primary address is IPv6 ULA (`mesh.DeviceIPv6`): `/48` prefix, subnet 0, and a 64-bit IID
  from SHA-256("lapis-p2p mesh iid v1" ‖ DeviceID), so no coordination is needed. The secondary IPv4 address is
  `mesh.IPv4Candidate(cidr, id, attempt)`, a hash into the configured range that skips network/broadcast.
- **IPv4 negotiation (milestone 6):** every node with a running router sends control message
  `mesh.ipv4 {address}` on each connection and after each move. `Router.PeerIPv4` records it (announced
  addresses replace the attempt-0 guess used for peers that never announce, e.g. older versions or mesh off).
  If a peer claims *our* address and our DeviceID is larger, we move (`Router.MoveIPv4`: next attempt that no
  known peer uses; `Stack.SetIPv4` swaps the netstack address; connections on the old address break) and
  re-announce to every peer; the smaller DeviceID never moves. If two *other* peers claim one address, we send
  `mesh.ipv4.conflict {address}` to the larger one, which moves only if that is still its address. While a
  collision lasts the address routes to the smaller DeviceID. Event `mesh.ipv4.changed`; status shows
  `mesh.ipv4` (address in use) next to `ipv4Candidate` (attempt 0). Attempts are not persisted: a restart
  starts from attempt 0 and renegotiates.
- `wireguard-go` stays optional (later `wireguard` tag), solely for a standard WireGuard UDP endpoint.

### 8.3 Pairing (implemented in Phase 3, `pkg/pairing`)
- PAKE: `schollz/pake/v3` on P-256 with both DeviceIDs as identities (see §3: not CPace). The password is
  `SHA-256("lapis-p2p pair password v1|<mode>|<secret>")`, never raw text.
- The **host** opens a session (`v1.pair.start`); the **acceptor** dials it (`v1.pair.accept`). Modes:
  1. **LAN code** `RRRR-XXXX-XXXX`: 4-digit room + 40-bit Crockford base32 secret (input is case-insensitive,
     O→0, I/L→1, dashes/spaces ignored). The LAN announcement carries an optional `pair` field =
     `hex(SHA-256("lapis-p2p pair room v1|" + room)[:8])`; while a session is open the beacon interval drops to
     2s. Only the room tag is broadcast; the secret never leaves the devices except as PAKE input.
  2. **Invite URI** `lapis://pair?v=1&id=<DeviceID>&k=<session>&s=<26-char secret>&n=<name>&a=<addr>…`: no
     server; the acceptor pins `id` in TLS; `a` lists concrete LAN, external and relay addresses.
  3. **Internet short codes** via `config.rendezvous` (empty by default) are still to do (§13 extras).
- Handshake on the control stream of the pairing connection: `pair.hello {v, mode, session, pake}` →
  `pair.pake` → `pair.confirm` (acceptor MAC) → `pair.confirm` (host MAC) or `pair.error {reason, wrongCode}`.
  MAC = HMAC-SHA256(PAKE key, "lapis-p2p pair confirm v1|<role>|" ‖ transcript), transcript = length-prefixed
  label, mode, session, acceptor ID, host ID and **TLS exporter** `EXPORTER-lapis-p2p pair v1` (32 bytes;
  works over QUIC, TCP and relayed TLS). The host verifies the acceptor first, so a wrong guess learns nothing.
- Sessions are **single use**, expire (default 10 min, max 7 days), and end after **3 wrong attempts**; only one
  code session at a time. After sending `pair.error` the host waits (≤2s) for the acceptor to close, because
  closing a QUIC connection discards unread stream data.
- **Authorizer exception** (node): an untrusted device passes the TLS handshake only *inbound while a session is
  open*, or *outbound to the device we are dialing to pair*. Untrusted inbound connections go to
  `pairing.HandleInbound`, never to the peer manager. On success the peer is persisted (`addPairedPeer`,
  merging with an existing entry; addresses `["dynamic", …addresses that worked]`) and the pairing connection
  is handed to the peer manager.
- **Size cap** (A11): `fitInvite` only drops `a` (by class priority, round robin, original order kept) and, if no
  single address fits with it, `n`; never `id`, `k` or `s`. It runs before the session is registered.
  `ifRole` on `v1.peers.remove` is a precondition, not authorization.

### 8.4 Transfer (milestone 6, `pkg/transfer`, core)
- **Chunking:** FastCDC with normalized chunking level 2, **64 KiB / 256 KiB / 1 MiB** min/avg/max (the
  maintainer's milestone-6 brief; this replaced the earlier 16/64/256 KiB plan). Gear table = splitmix64 from
  seed `0x6c617069732d7032`, masks = top 20 / top 16 bits. Sizes, seed and masks are protocol: both sides chunk
  independently (delta sync), so they are pinned by `TestSplitBoundsAndDeterminism` and never change within
  manifest `v: 1`.
- **Hashes:** BLAKE3-256 per chunk (chunk ID) and over the whole file (`hash`); the manifest itself is
  identified by the BLAKE3 of its JSON bytes. Bao/verified streaming is not used (multi-source verifies whole chunks).
- **Manifest** `{v:1, name, files:[{path, size, modTime, exec?, hash, chunks:[{h, s}]}], dirs}`: slash paths
  relative to the destination, the sent directory's own name first. `ValidPath` rejects absolute paths, `..`,
  empty/`.` parts, backslashes, `:` (drive letters, ADS), NUL, trailing dots/spaces, reserved Windows names and
  `.lapis-tmp` names; duplicates are checked case-insensitively. Symlinks and special files are not sent.
  Every file and dir must be `name` itself or start with `name + "/"` (containment: a manifest can never write
  beside its own tree), and the receiver refuses a manifest whose name, file count or total size differ from
  the offer it approved (`manifest does not match the offer`). `modTime` is UTC truncated to the microsecond
  (NTFS keeps 100 ns, ext4 ns), so copies of a tree on different filesystems build the same manifest hash,
  which multi-source depends on.
- **Wire:** control messages `transfer.offer {id, name, files, bytes, manifest, share?, tag?}`, `transfer.accept`,
  `transfer.reject`, `transfer.cancel`, `transfer.done` (all `{id, reason?}`), `transfer.pull {id, share,
  path?}`. The **manifest goes over a bulk stream**, not control (deviation from the brief, for a reason: a
  large tree's manifest exceeds the 1 MiB control-message cap and would hold up pings at urgency 0). Bulk
  stream (class 3): `uint32 len + JSON {v:1, op: "manifest"|"chunks", id, file, want(bitmap, base64)}` →
  `uint32 len + JSON {error?}` → manifest blob, or per wanted chunk `uint32 index, uint32 size, data`, ended by
  `0xffffffff` (or `0xfffffffe` + message when the source no longer matches). One stream per file.
- **Pull model:** the receiver drives everything after consent: fetch manifest (checked against the offer's
  hash), then per file: re-verify chunks a previous attempt marked, copy chunks found in the existing
  destination file (delta sync, `localChunks`), request the rest with a bitmap, verify each chunk, `WriteAt`
  into `<path>.lapis-tmp`, verify the whole file, fsync, rename, set mtime. The sender re-hashes every chunk it
  reads and fails the transfer if the source changed since the offer.
- **No links below the destination (B7):** the receiver reaches everything through `destTree` (`dest.go`): an
  `os.Root` of the destination (which may itself be a link) and a stack of per-directory handles, each component
  `Lstat`ed, refused if a link, opened with `OpenRoot` and confirmed with `os.SameFile` (`os.Root` alone follows
  links that stay inside the root). Links are `fs.ModeSymlink` or, on Windows, any reparse tag with the
  name-surrogate bit `0x20000000` (read from the entry's own handle, never a list of known tags; cloud, dedup and
  WOF tags are not links). A preflight over the manifest runs before the first write of each attempt, then each
  file is checked again. Staging files are opened `O_EXCL` when new, `SameFile`-checked when resumed, and
  recreated if hard-linked or not plain. Delta sync reads only a plain destination file. Refusal is
  `ErrUnsafeDestination`, permanent, for the whole transfer (skipping files would report an incomplete folder as
  complete). On any permanent receive failure the receiver sends `transfer.cancel {id, reason: "failed"}`, again
  on reconnect while the sender has not been told.
- **State:** `<state>/transfers/<id>.json` (record: status, manifest hash, per-file done bitmap, per-file
  verified-chunk bitmaps, saved ≤1/s and per file) + `<id>.manifest.json`. Incoming `active` becomes `waiting`
  on load and on transient errors; `OnConnected` (or a new connection during a run: `kick`) resumes it.
  Errors are transient (connection) or permanent (`permanentError`: bad manifest/hash, source changed, disk
  errors) → `failed`. Final records are swept (§8.13). Staging files are removed on cancel/reject/failure.
- **Consent:** offers are `pending` until `v1.transfer.approve`, unless the sender has `autoAccept` in our peer
  list or we pulled it (`requested` → auto). Shares (`config.shares`) say what peers may pull; unknown and
  forbidden shares get the same `share not available`, and resolved paths must stay inside the share after
  `EvalSymlinks`. A `transfer.pull` can arrive twice (a pull created before the connection was up is sent on delivery
  and on connect, possibly on two connections) and is prepared once; the check and the in-progress mark are one locked
  step. A duplicate during preparation is ignored (rejecting it would fail the puller's transfer), and the offer or
  refusal is sent over the peer's connection current when it is ready. A duplicate of an already offered transfer gets
  the offer again, since the first may have been lost with its connection; receivers ignore a repeated offer.
- **Multi-source (milestone 8, `pkg/transfer/swarm.go`):** an *incoming* transfer may have up to 16 extra
  sources (`v1.transfer.pull {sources, autoSources}`, `v1.transfer.sources {id, sources, autoSources}`;
  spec `<peer>` = the pull's own share reference, or `<peer>=<share>[/<path>]`). A source is reached with a
  **seed request** on a bulk stream: `{v:1, op: "probe"|"chunks", share, manifest, file?, want?}` with no
  `id`. The seed resolves `share` exactly like a pull (`resolveShare`: permission re-checked on *every*
  request, same `share not available` refusal), builds or reuses (cache ≤32, invalidated by size/mtime) the
  manifest of the shared path, and answers `{error: "different content", manifest: <its hash>}` unless the
  hashes match; the receiver checks the returned hash as well. Probes run in parallel; states `active`,
  `unavailable` (not connected), `mismatch`, `refused`, `failed`, each published as `transfer.source` and
  listed in `Status.sources` (auto sources only while active). Per file, the missing chunks are cut into
  non-overlapping batches (missing/(4×sources), 1–32 chunks; one batch when there is one source) handed to idle sources, the
  primary included. A batch's unfinished chunks return to the queue when its source fails or stalls (no data
  for `StallTimeout`, 30s, only while another source exists); bad data bans the source for the run; a
  permanent error from the primary still fails the transfer. Every chunk is BLAKE3-verified whatever its
  source. Secondary sources keep a transfer going while the primary is offline (the run is retried while the
  connection lives); completion is reported to the primary when it returns (`record.Notified`).
- Bulk streams carry RFC 9218 urgency 5 on QUIC, so transfers never starve control, mesh or service traffic.
- **Stream close semantics (transport):** quic-go's `SendStream.Close` does not wake a `Write` blocked on flow
  control, so `quicStream.Close` aborts (`CancelWrite`) when a write is in progress and closes gracefully
  otherwise. Code that aborts a stream by closing it (serveBulk on shutdown, failover) relies on this.
  `Node.testTransferRate` (tests only) rate-limits received chunk data so a test can cut the link midway.

### 8.5 Discovery extras
- mDNS comes later. It overlaps the beacon, and port 5353 is shared with avahi and the Windows DNS client, so use
  SO_REUSEADDR/SO_REUSEPORT and never bind exclusively.

### 8.6 Transport, LAN discovery and peers (Phase 2)
- TLS 1.3 only, `RequireAnyClientCert`, Ed25519-only peer certs, self-connections refused, and
  **session tickets disabled** so resumption can never skip the pinning callback. ALPN is checked after the
  handshake on both QUIC and TCP. The `Authorizer` callback is the single point where pairing adds its
  temporary exception (§8.3); otherwise only configured peers pass, in both directions.
- Stream classes: control `1`, packets `2`, bulk `3`, service `4`, circuit `5`, exit `6`, admin `7`
  (`Conn.OpenStream/AcceptStream` for 5–7; QUIC urgency 2 like services; all count in `ActiveStreams`).
- Connection setup: the dialer opens the control stream and both sides exchange a JSON `hello`
  (`deviceName`, `version`, `tier`, `features?`) with a 10s handshake timeout. Control messages are uint32-length-prefixed
  JSON `{type, id, data}` (max 1 MiB). Packet-stream frames are uint16-length-prefixed.
- **Presence (v0.2.0, A4).** `pkg/peers/seen.go`: `<state>/peers-seen.json`
  `{"v":1,"peers":{id:{lastSeenAt,lastAddress}}}`, 0600, atomic; disposable (unreadable or unknown version: warn and
  start empty). Recorded on attach (saved before `peer.connected`), every 5 min per live connection, on detach and at
  shutdown. `SetPeers` only deletes records and marks them dirty (it runs under `node.mu`); `Run` writes. Lock order
  `seenMu` then `mu`, snapshot taken inside `seenMu`. Status shows the recorded value even while connected. While
  writes fail, only the first failure logs Warn (then Debug until a write succeeds).
- **Shutdown order.** The transport outlives `peers.Manager.Run`: `Run` sends a close frame on every connection
  while stopping, so `startNetwork` cancels `Transport.Serve` only after it returns. Otherwise the peer waits out
  the 45 s idle timeout. Connections arriving in between are closed by `Attach`.
- **Config at start.** `Node.Run` reloads the config once it holds `daemon.lock`, so an offline edit made after
  `Open` is kept.
- **Peer features (v0.2.0, A1).** The hello carries `features`: sorted wire-feature names, the same names as
  `v1.capabilities` features. There is **no separate features control message**: they are known the moment the
  connection attaches. The receiver sanitizes them (`transport.CleanFeatures`: names `[a-z0-9][a-z0-9.-]{0,63}`,
  deduplicated, sorted, at most 64). Baseline: `transfer` + `transfer.multisource`; `app.messages` (A2). v0.1.0 peers send none, so
  absence is only meaningful for features introduced in v0.2.0 or later; never read a missing `transfer` as "no
  transfer support". Registry: `wireFeatures` in `pkg/node/features.go` (each new peer-to-peer feature adds one
  entry there and one capabilities entry, checked by `TestWireFeaturesAreCapabilities`). Helpers:
  `Conn.Features/HasFeature`, `peers.Manager.HasFeature/RequireFeature` (`*peers.UnsupportedError`),
  `Node.requirePeerFeature` (returns `error`: -32003 `peer does not support <feature>` with reason
  `peer-unsupported` + `data.feature`, `peer-not-connected`, or `unknown-peer`). Test
  hook: `Node.testDropFeatures` / `daemonOpts.dropFeatures`. Nothing secret may become a feature name (the hello
  also goes to devices that are pairing).
- **Listener failures (v0.2.0, A8).** `transport.New` never fails because one listener cannot bind (unless
  `listen.strict`). Per URL: bind; on error classify (`listenReason`, order address-in-use > permission-denied >
  address-family-unsupported > other; EADDRNOTAVAIL on an IPv6 host counts as family-unsupported, because IPv6
  disabled on Linux answers that way). Only address-in-use and permission-denied retry once on an ephemeral port
  (an ephemeral port cannot cure the others, and port 0 never retries). Result is an `events.ListenError {address,
  reason, message, fallback?}`: `fallback` (the URL really listening) is present iff the listener runs on the
  ephemeral port; an entry without it is a skipped listener (slog Warn `listener skipped`). `reason`/`message`
  always describe the first failure. With no listener left: Warn `no listeners bound; running outbound-only`;
  `ListenAddrs()` is the bound list (non-nil), `ListenErrors()` the rest. `listen.strict` (default false, read at
  start) restores v0.1.0: a listener that fails even after the fallback ends `New` and the daemon (exit 1); a
  successful fallback is not fatal. v4 and v6 wildcards on one port coexist (Go sets V6ONLY; pinned by
  `TestDualStackListenersCoexist`). quic-go does not close a user-supplied UDP conn, so the transport tracks and
  closes its UDP sockets itself (`TestCloseReleasesSockets`). Dependents already follow the bound list (beacon,
  global announce, NAT mapping, STUN per bound QUIC family, hole punching); no code change there. Limitation: on an
  outbound-only host LAN-code pairing has no beacon and invite pairing fails with `no-addresses`. Skipped listeners
  are not retried until restart. Test hook: `transport.Options.BindHook` (`Node.testListenHook`,
  `daemonOpts.listenHook`), with `internal/netutil/nettest` errors.
- **Transport rank** (Phase 3): QUIC 2 > TCP 1 > relay 0. **Duplicate connections** resolve without
  negotiation: the higher rank wins; on equal rank keep the connection *dialed by the smaller DeviceID*. Both
  ends see the same transport, so they agree. When both were dialed by the **same** device (a regular dial
  racing `WaitConn`'s urgent dial), the smaller `Conn.TieBreakKey()` wins (TLS exporter
  `EXPORTER-lapis-p2p tie-break v1`, identical on both ends): handshakes can complete in a different order on
  each end, and "keep the first" let the ends keep different connections, so one end's service streams went
  to a connection the other end never served (`TestSameDialerDuplicatesAgree`). A losing or replaced connection is **retired after 2s**
  (`ReplaceGrace`), not closed at once, so the other side can attach the winner first.
- Peer states: `disconnected`, `dialing`, `connected-lan` (remote IP loopback/private/link-local),
  `connected-wan`, `relayed`. Candidates are sorted by rank, then LAN before WAN, then lexically (`rank.go`);
  `dynamic` and unknown schemes are dropped. Backoff 1s→2m doubling with ±20% jitter; discovery of a trusted
  peer resets it.
- **Upgrade loop:** a connected peer below QUIC rank is retried in the background (2s→5m backoff): first better
  candidates, then a **hole punch**: `punch {addresses}` / `punch-ack {addresses}` control messages exchange
  STUN-mapped `quic://` addresses (literal IPs only, no loopback/multicast/unspecified, ≤8), and both sides dial
  each other at once over the shared QUIC socket. The Windows "TCP instead of QUIC" flake was a transient QUIC
  failure with nothing retrying it; the upgrade loop fixes that class of problem.
- LAN packet: magic `0x4C503250` ("LP2P") + version byte `1` + JSON `{id, addresses, instance}`, ≤1400 bytes,
  ≤16 addresses. Unspecified listen hosts are announced as-is (receiver substitutes the source IP) plus concrete
  interface addresses. Receivers reject hostnames, and loopback addresses from other machines. Devices expire
  after 3× interval (`peer.lost`); a new `instance` means a restart and re-fires `peer.discovered`. Beacons skip
  loopback and point-to-point interfaces (e.g. `tailscale0`), which also keeps announcements off VPN tunnels.
  Missing multicast is a warning, not an error.
- Listen and discovery settings are read at daemon start (restart to change); the peer list applies live, and so does
  `nat.stunServers` (§8.7).
- Config stays **JSON** (`config.json`). TOML was suggested in the Phase 2 brief, but strict unknown-field
  rejection, JSON Pointer editing and schema generation all depend on JSON; switching needs maintainer agreement.
- Tests use loopback listeners and a random multicast port on the real group addresses, never the default port,
  so they don't interact with running daemons. Node tests also turn **UPnP/NAT-PMP off** (both default on) so
  they never talk to the real gateway, and use `Node.testLoopback` to allow loopback addresses for punching and
  global discovery. The dev machine runs Tailscale (`100.x`, `fd7a:115c:a1e0::/48`),
  which confirms the §6 non-collision rules matter in practice.

### 8.7 WAN connectivity (Phase 3)
- **STUN** (`pkg/nat`): RFC 5389 Binding over each QUIC socket (`Transport.PacketConn`), retransmit from 250ms,
  re-query every 90s to keep the mapping warm. Results feed `ExternalAddresses()` (announced) and
  `PunchAddrs()` (QUIC only). `nat.stunServers` is empty by default, so STUN is off unless configured.
  **Live (A9):** `Service.SetSTUNServers` (called from `network.apply`) swaps the list; an unchanged list is a no-op.
  Each QUIC family loop starts its STUN reader lazily (only while the list is non-empty), aborts an in-flight query
  when the list changes, discards results of a stale list generation, re-queries at once, and an empty list drops the
  results and publishes `nat.changed` (also published whenever the list change alters the external address set).
  Computing, comparing and publishing the address set is serialised, so the last event is never stale.
- **Port mapping:** NAT-PMP first, then UPnP IGD (SSDP to `239.255.255.250:1900`, a protocol constant, not an
  endpoint), on the default gateway only; 1h leases renewed at half; mappings removed on shutdown. Loopback and
  IPv6-specific listeners are never mapped. UPnP error 725 falls back to a permanent lease. NAT-PMP lifetimes
  under 1s are rounded up, because 0 means *delete*.
- **Global discovery** (`discovery.global`, the config key stays camelCase `global`): stdiscosrv API with mTLS.
  `?id=` pins the server's DeviceID **inside the TLS handshake** (nothing is sent to an impostor); `insecure`,
  `noannounce`, `nolookup` as upstream; https only. Announce shortly after start, on address change (≥10s
  apart), and on `Reannounce-After` (default 30 min); errors honour `Retry-After` (default 5 min). Announced:
  listen URLs (unspecified hosts are filled in by the server), NAT external addresses, the relay URL. Filtered
  out: loopback, link-local, private, CGNAT `100.64/10`, Tailscale `fd7a:115c:a1e0::/48`, our ULAs, addresses
  on point-to-point interfaces, hostnames. `Lookup` never blocks: cache 5 min; 404/errors are cached for
  `Retry-After` (≥1s, 60s default); results publish `peer.discovered` with `source: "global"` and wake the
  peer. With no servers it is inert.
- **Relays** (`relays`): relay:// URLs (`?id=` pins the relay; `token=` is never shown in public URLs) or
  `dynamic+https://` pools (strelaypoolsrv JSON, shuffled). The service stays joined to one relay at a time,
  fails over in order with 5s→5m backoff, answers pings, and accepts at most 8 concurrent session setups.
  strelaysrv gives the **requester** `ServerSocket=false`: it runs the TLS *client* over the session. Over the
  raw session we run our normal DeviceID-pinned TLS + yamux (`Transport.DialRelayed/AcceptRelayed`), so the
  relay sees only ciphertext. Relayed connections have no datagrams (packets use the stream) and state
  `relayed`; the upgrade loop keeps trying to punch to direct QUIC.
- The node composes everything in `pkg/node/network.go`: one dialer routes `relay://` through the relay;
  peer lookup = LAN + global.

### 8.8 Services, forwards, bridge and proxy (services milestone)
- **Service streams:** stream class `4` (`transport.ClassService`, QUIC urgency 2, incremental). After the class
  byte: `uint16 len + JSON {v:1, service, proto, index}` → `uint16 len + JSON {error?}`; then raw TCP bytes
  (EOF = half-close via `Stream.CloseWrite`) or `uint16`-framed UDP datagrams. One stream per TCP connection or
  per UDP client (source address) session; UDP sessions idle out after 2 min. Works over QUIC, TCP and relays.
- **Authorization** is checked by the *exposing* side on every stream: the peer must be trusted, listed in
  `allow` (or `allowAllTrusted`), and ask for an offered protocol and port index. Unknown and not-permitted
  services get the **same** reply (`service not available`) so names don't leak; the attempt publishes
  `service.denied`. Changing or removing a service closes open streams that are no longer permitted.
- **Manifests:** control message `services.manifest {services:[{name, protocols, port, count}]}` is sent to each
  peer on every connection (and on config change) listing only what *that* peer may use. Receivers keep the
  last one per peer (also while offline) and publish `services.manifest`. Manifests are hints for UIs, default
  ports and the proxy; they never grant anything.
- **Forwards** listen on **loopback only**. Port `i` of a local range maps to port `i` of the service's range.
  Default listen = the service's own ports on 127.0.0.1 (from the manifest). Ephemeral forwards live until
  disconnect/daemon exit; `--persist` ones live in `config.forwards` (fixed ports required), are re-bound at
  start and retried every 30s if the port is busy.
- **On-demand dialing:** a local connection calls `peers.WaitConn`, which wakes the dialer (resets backoff) and,
  if a dial is already in flight (possibly stuck in a QUIC Initial retransmit), races one urgent dial. The local
  connection is held up to `connectTimeoutSeconds` (default 30), then closed with `forward.failed`.
- **Upgrades don't cut tunnels:** a replaced connection stays open while `Conn.ActiveStreams()` > 0 (service and
  bulk streams), up to `RetireMax` (1h), then closes.
- **Bridge** (`config.bridges`, per name + port): a capture socket shares the port (`SO_REUSEADDR`, plus
  `SO_REUSEPORT` on Unix; the game must not bind exclusively), optionally joins an IPv4 multicast `group`, and
  forwards datagrams **from local addresses only** as `bridge.packet` control messages to allowed connected
  peers. Receivers re-emit them from one injector socket per (peer, original sender) to `inject` (default
  255.255.255.255, or the group) on *their* port for the same bridge name; unicast replies to an injector travel
  back and are delivered from the capture socket, **only to local addresses**. Loop safety: packets from peers
  are never re-forwarded and packets from our injector ports are never captured. 200 packets/s per direction,
  8 KiB max, drops reported as `bridge.dropped`. Discovery only: gameplay unicast to the discovered host needs a
  forward or the mesh. Multicast loopback is enabled on capture and injector sockets (Windows rule, §12).
- **Datagram mode (milestone 6):** `services[].mode` / `forwards[].mode` = `stream` (default) or `datagram`.
  The service's mode is announced in the manifest (`mode`) as the default for forwards; a forward's own mode
  wins; the exposing side honours either. A UDP opener in datagram mode adds `datagrams: true` to the open
  request when its connection has QUIC datagrams; the exposing side registers a flow
  (`Conn.NewFlowID` + `Conn.OpenFlow`) *before* answering `{flow: <id>}`. Flow datagrams share the connection's
  QUIC datagrams with mesh packets, told apart by the first byte: IP packets start with 0x4_/0x6_, flows with
  `0x01` (ID allocated by the sender) or `0x02` (allocated by the receiver) + uvarint ID + payload; the two
  type bytes keep each side's ID space apart, and `SendPacket` sends any packet starting 0x01/0x02 on the
  stream so it is never misread. The service stream stays open for the session (lifetime, idle timeout) and
  still carries `uint16`-framed payloads that exceed the datagram limit (`ErrDatagramTooLarge`). No flow (old
  peer, TCP, relay) → stream framing throughout; `v` stays 1. A session keeps its transport for its lifetime
  (no switch to datagrams after a TCP→QUIC upgrade; new sessions use the new connection).
- **Services on the mesh (milestone 6, mesh tag):** `services.Manager.SetMesh(MeshHost)` binds every TCP/UDP
  port of every exposed service on the netstack (all mesh addresses, dual stack). The caller is
  `Router.PeerFor(source address)` (trustworthy thanks to anti-spoofing) and must pass the same check as a
  service stream (`Manager.target`); refusals close the connection / drop the datagrams and publish
  `service.denied` with `mesh: true` (once per UDP source). UDP is demultiplexed per source address with its
  own connected socket to the target. Listeners follow config changes; a port already used on the netstack
  (e.g. by an embedder) is logged and skipped. `Manager.MeshPorts()` lists them.
- **Proxy** (`config.proxy`, proxy tag, off by default, default `127.0.0.1:19080`, below the transport's random
  port range): one loopback port; first byte `0x05` = SOCKS5 (no auth, CONNECT only), otherwise HTTP (CONNECT and
  absolute-form `http://` requests, never chained to another proxy). Destinations: `<service>.<peer>.lapis` →
  service tunnel; `<peer>.lapis` → a TCP service whose range covers the port, else the mesh; a mesh IP →
  the mesh, else a covering service. `<peer>` is a peer name as a DNS label (lower case; space `-` `_` `.` `/`
  `:` → `-`; other characters dropped), a full DeviceID, or its short ID; ambiguous names don't resolve.
  **Everything else is refused** (SOCKS5 `0x02`, HTTP 403), so it is never an open proxy. Any local process can
  use it, like the forwards.

### 8.9 Roles, host modules, exit node and embedding (milestone 7)
- **Roles** (`peers[].role`, absent = `restricted`): `restricted` = only services/shares whose `allow` names the
  peer **or** that set `allowAllTrusted` (an explicit host decision, kept for compatibility), bridges as
  configured, transfers need approval (unless the legacy `autoAccept`); `full` = additionally every exposed
  service **and share**, auto-accepted transfers, and every *enabled* host module; `admin` = full + remote
  management. `overrides` (`canDiscover`, `canRelay`, `canExit`, `allowLAN`, `autoAcceptTransfers`, each
  optional) win over the role in both directions but can never enable a module that is off; `allowLAN` is false
  for every role unless overridden. Effective result: `config.Config.Permissions(id)` / `v1.peer.permissions`.
  Permission checks read an atomic config snapshot (`Node.snap`), never `n.Config()`, because services re-check
  while a config change is applied under the node lock.
- **Admin is granted and revoked only locally.** `setConfig(ctx, …)` refuses (`-32005` forbidden) any change
  from a remote caller where `config.SameAdmins(old, new)` is false: role edits, `config.set/unset/replace`,
  `peers.remove` of an admin, everything. Pairing never sets a role (re-pairing keeps role, overrides,
  introducer, autoAccept); new and introduced peers are restricted.
- **Remote admin** uses stream class `7` (`ClassAdmin`), not the control stream: a full NDJSON JSON-RPC session
  served by a copy of the node's mux (`admin.server`), so events subscriptions and concurrent requests work and
  large results don't hold up pings. Every request re-checks `perms(caller).Admin`, publishes `admin.request`,
  and `v1.peer.call` is refused for remote callers (no chaining). Demotion closes open admin sessions.
  Client: `Node.RemoteClient` / `v1.peer.call {peer, method, params}`.
- **Offers:** on every connection and config change each node sends `host.offer {discovery, relay, exit}` = what
  it offers *that* peer. Clients only use what is offered.
- **Discovery server** (`discoveryServer.enabled`, `canDiscover`): clients announce `rendezvous.announce
  {addresses}`; `rendezvous.lookup {deviceId}` (message ID) → `rendezvous.result {deviceId, addresses}` with the
  target's announced addresses plus, for QUIC, its observed address (= its NAT mapping); the host also sends the
  target `rendezvous.punch {deviceId, addresses}` so both dial at once. Answers only for targets that are
  connected *and* have `canDiscover` themselves; loopback addresses go only to requesters on the same host.
  Client side is a non-blocking lookup source for the peer manager (cache 5 min, ≤1 lookup per target per 15s,
  reset on a new offer). **Introductions** use the same permission: `introduce.request` → `introduce.peers`
  (the introducer's peer list with static addresses); the receiver adds unknown peers as restricted with
  `introducedBy`, never edits existing peers, and only while it marks the sender `introducer`.
  **Removals propagate (milestone 8):** `introduce.peers` carries `complete: true` when the list is whole (≤
  `maxIntroducedPeers`); the introducer re-sends it to every connection that asked (and may still discover)
  whenever its peer list changes. On a complete list the receiver removes peers it got from that introducer
  that are no longer listed, but only while they are still *unpinned* (`removableIntroduced`: `introducedBy`
  set, role restricted, no overrides, not `introducer`, not `autoAccept`); if another introducer's last
  complete list still has the peer, `introducedBy` moves to it instead. Event `peer.unintroduced`. Lists carry
  `seq` (per introducer process, assigned under the host lock in snapshot order); sends and handling are
  concurrent, so the receiver applies lists one at a time (`introMu`) and ignores one older than the last it
  applied from that introducer (unless that list's connection is gone: a restarted introducer counts anew). **Pinning:**
  `v1.peer.role`, `v1.peer.set` and re-pairing clear `introducedBy`, so a peer the user touched is never removed.
- **Relay server** (`relayServer.enabled`, `canRelay` on **both** ends, `maxCircuitsPerPeer` default 8 counted
  per peer as either end, optional `maxBytesPerSec` = an **aggregate cap per requesting peer and direction**,
  shared by all of that peer's circuits through one limiter, read live from config): circuits run over existing peer
  connections (stream class `5`, no new port, not the strelaysrv protocol). Frames `{v:1, target}` A→H,
  `{v:1, source}` H→B, `{error?}` replies, then H splices; A/B run normal pinned TLS+yamux over it
  (`Transport.DialRelayed/AcceptRelayed`), so the transport is `relay` (rank 0, state `relayed`) and the
  upgrade loop keeps trying direct paths. The target checks the nested TLS identity equals the claimed source.
  Candidates `circuit://<host DeviceID>` come from the lookup source for every host offering a relay, and may
  also be configured as peer addresses. Losing `canRelay` closes circuits.
- **Exit node** (`exitNode.enabled`, `canExit`, proxy tag; `pkg/proxy/exit*.go`): stream class `6`,
  `{v:1, host, port}` → `{error?, code?, address?}` → raw TCP. The client proxy sends every non-`.lapis`,
  non-mesh destination (SOCKS5 domain/IP, HTTP CONNECT, absolute-form http) to `proxy.exit` *unresolved*; the
  exit resolves it, filters with `proxy.ExitAllowed` and re-checks the dialed address in `net.Dialer.Control`.
  Always refused: unspecified, multicast, broadcast, 0/8, IPv4-compatible `::/96` (except `::1`). Refused
  unless `allowLAN`: loopback, RFC 1918, ULA, link-local, site-local `fec0::/10`, 100.64/10. IPv4-mapped
  (`::ffff:0:0/96`) and NAT64 (`64:ff9b::/96`, `64:ff9b:1::/48`) addresses are judged by their embedded IPv4.
  Changing `proxy.exit` drops the proxy's pooled keep-alive connections; losing
  `canExit` (or `allowLAN` for connections opened with it) closes exit connections. Without `proxy.exit` the
  proxy refuses as before.
- **UDP through the exit (milestone 8):** the exit request gains `proto` (`tcp` default, `udp`; `host`/`port`
  omitted for UDP). A UDP association is one exit stream: frames `uint16 len` + SOCKS5-style address (`atyp`
  1/3/4, addr, port) + payload (≤ `MaxExitDatagram`) both ways. The exit uses one UDP socket per association,
  resolves names itself (1 min cache), applies `ExitAllowed` to every destination, passes back only replies
  from endpoints the client has sent to, idles out after 2 min and reports `host.denied` once per destination.
  An exit that predates UDP fails the request (no host) → `ErrExitUDPUnsupported`. The proxy's **SOCKS5 UDP ASSOCIATE** binds
  a loopback relay socket, locks it to the client's IP (and port, once known), drops fragments and
  `.lapis`/mesh destinations, and ends with the TCP control connection. Embedders: `Node.OpenExitUDP`.
- **`pkg/lapis`**: `Open(profileDir, opts…)` = `ResolvePaths(parent, base)` (so the CLI's `--home/--profile`
  layout), init on first use, optional `WithConfig`, `node.Options.NoControlSocket` unless
  `WithControlSocket(true)`, returns when `daemon.started` fires. Typed wrappers call the node's own RPC
  handlers in-process (`Node.Call`), so there is one implementation of every operation. No new dependencies.

### 8.10 App messages (v0.2.0, A2; `pkg/appmsg`, core)
A2 shipped in two commits, both implemented. **A2a**: direct send with ack/nack, the receiver, topics,
topic-filtered subscriptions, rate limit, dedupe. **A2b**: the persistent queue (below); it changed no A2a wire
format or reason.
- **Wire (feature `app.messages`, first entry of `wireFeatures`):** control messages `app.message {id, topic, data}`,
  `app.ack {id}`, `app.nack {id, reason}`. `id` = `crypto/rand.Text()` from the sender, accepted as
  `^[A-Za-z0-9_-]{1,64}$`; `data` = the compact JSON of any value (`null` ok, absent not), at most **65536 bytes
  compact** (measured after undoing the `<`-style escapes `encoding/json` adds when framing a `RawMessage`:
  `unescapeHTML`, applied both to RPC input and to received data). Nack reasons are constants in `pkg/appmsg`:
  `topic not available`, `no receiver`, `rate limited`, `invalid message`; any other text maps to `invalid` on the
  sender. Acks and nacks count only from the peer the message went to.
- **Topics** (`internal/apptopic`): `^[a-z0-9][a-z0-9.-]{0,63}$`; a filter is a topic or `prefix.*`, and `prefix.*`
  matches `prefix.<anything>` but **never the bare `prefix`** (consumers follow two topics with
  `["t","t.*"]`). `config.App.Topics[]` = `{topic, allow, allowAllTrusted?, roles?}`; `Config.AppTopicAllows(topic,
  id)` requires a *trusted* peer and reads its **current** effective role (`admin` is a role of its own); it is read
  from `n.snap` per message. `v1.app.topics.set` replaces the entry through `editTyped` (serialized) and requires at
  least one of allow/allowAllTrusted/roles (`invalid`; config validation itself accepts an entry that allows nobody);
  `remove` of an unknown topic is `not-found`. Both topic edits accept `ifVersion` (§8.11).
- **Receiver order** (`handleMessage`, runs on the connection's control read loop, never blocks): (1) token
  bucket per peer (`app.rateLimitPerPeer`, default 50/s, burst = rate, read live; needs only the connection's
  peer) runs **first** -> nack `rate limited` and *nothing else*, and only when the message's id passes `ValidID`
  (otherwise the message is dropped without an answer); (2) parse + validate id, topic and data -> nack
  `invalid message` (no event); an undecodable or invalid-id message is nacked with an **empty id**, an id is
  echoed only once it validated; (3) `Allowed(peer, topic)` -> else
  nack `topic not available` + `app.denied` (identical for unknown and forbidden topics, so no enumeration); (4)
  under `rxMu`: id in the peer's seen set (last 1024 ids, 10 min, in memory) -> ack without publishing; otherwise
  `Bus.PublishCounted(app.message)`; count 0 -> nack `no receiver` and the id is **not** recorded; count >= 1 ->
  record the id and ack. The sender is always `c.RemoteID()`.
- **Receivers.** `ack` means the event reached >= 1 live subscription matching type and topic. **Every** such
  subscription counts: control-socket, HTTP and in-process ones, an unfiltered `events` stream, `daemon --json`, a
  remote admin's subscription and, in tests, the harness's always-open unfiltered `d.sub` (close it, `d.sub.Close()`,
  in no-receiver tests). A subscription whose buffer is full does not count. `events.Bus` gained
  `SubscribeWith{Buffer, Types, Topics}`, `PublishCounted`, `Subscribers()` and the `events.TopicEvent` interface;
  `topics` constrains only events whose payload implements it (the `app.*` ones), and `topics` without `types`
  means `app.*`. `control.Server` closes a connection whose event write fails, so a dead subscriber is removed at
  once; HTTP subscriptions end with the request.
- **Sending** (`Manager.Send`; the RPC resolves the peer, validates, then calls it): live connection, else
  `connectTimeoutSeconds` (`*int`: absent = 30, 0 = do not wait, max 3600) through `Peers.WaitConn` (wakes the
  dialer; **0 neither waits nor wakes it**, so presence pings do not reset dial backoff); a connected peer without
  the feature fails at once with `peer-unsupported` (`data.feature`); then send and wait for ack/nack, `AckTimeout`
  (10 s) -> `no-ack`. If the connection closes unanswered and the peer has another live connection with the
  feature, the **same id** is sent again there (`Manager.transmit`; at most `maxResends` = 4 resends, all inside
  the one `AckTimeout` deadline, which a resend does not restart); the receiver's per-peer dedupe makes that
  safe. Without another live connection the loss is `no-ack` ("connection lost"). Sentinels (`ErrNoAck`, `ErrNoReceiver`, `ErrTopicNotAvailable`, `ErrRateLimited`, `ErrInvalid`,
  `ErrNotRunning`, `ErrNotFound` for a pending id, `ErrQueueFull`) are mapped in `pkg/node/errors.go`. Every
  delivered message, direct or queued, publishes `app.delivered`.
- **Queue** (`pkg/appmsg/queue.go`; sender side only, nothing new on the wire). `<state>/app-queue/<DeviceID>.json`
  (`{v:1, peer, messages[]}`, 0600 in a 0700 dir, `WriteFileAtomic` after **every** change, removed when empty).
  An unreadable file, unknown `v`, another peer's name inside or any invalid message sets the whole file aside as
  `.corrupt` (the next enqueue would overwrite it). A removed peer's file that cannot be deleted is renamed to
  `.removed`, else emptied, else retried on every sweep and at stop; load never reads `.removed`. Limits `app.queue` count unexpired messages, bytes = compact
  data + topic, read live -> `queue-full`. TTL default 24 h, max 7 d.
  - *When Send queues:* peer not connected (timeout 0: at once and `Peers.Wake`; positive: after `WaitConn`
    gives up), `no receiver`, `rate limited`, `no-ack`, or the same topic already queued for that peer. A refused
    topic and a connected peer without the feature stay errors. A send without `queue` never looks at the queue,
    so it is not ordered against it.
  - *Flush:* on `OnConnected`, after an enqueue and every 60 s for connected peers; at most one flusher per peer
    (a kick during a pass runs one more), 25 ms between sends. Order is per (peer, topic): `no receiver` or
    `invalid message` blocks that topic for the pass; `topic not available` drops the message; rate limit, no ack
    or a lost connection end the pass.
  - *Ending:* exactly one of `app.delivered` or `app.expired` (`expired`, `cancelled`, `topic not available`,
    `peer removed`).
  - *Removal* (A11): `commit` calls `DropPeers` after `apply` (peers already untrusted) and publishes after the
    peer events. `enqueue` checks, under `qmu`, the per-peer removal count taken when the send began and
    `Peers.IsTrusted`. Lock order: node `mu` -> `qmu` -> peer manager `mu`. `load` deletes the queue files of
    unconfigured peers; `startNetwork` applies edits made while the network was starting.
    A message cancelled or expired while in flight may still arrive and gets no `app.delivered`. Expired messages
    found at load are reported by the first 1 s sweep, not at load.
  - *Locks:* `qmu` = queue and files; `mu` = flusher bookkeeping, never held during I/O, so `OnConnected` never
    blocks. `Run` marks stopped, cancels and waits for flushers in one function.
- **Tests/hooks:** `Node.testAppAckTimeout`, `testAppMute` (`daemonOpts.appAckTimeout`, `appMute`);
  `Manager.PendingAcks()`, `Node.testAppRetry` (`daemonOpts.appRetry`). `pkg/lapis`: `SendApp`,
  `AppConnectTimeout(d)`, `AppQueue(ttl)`, `AppPending`, `CancelApp`, `SetAppTopic`, `RemoveAppTopic`,
  `AppTopics`, `AppMessages(ctx, topics...) (<-chan AppMessage, error)` (an in-process subscription is a receiver while ctx
  lives; an invalid filter returns an error with reason `invalid`, no channel).
- Data is opaque: never interpreted and never logged (only id, topic, peer short ID and size at debug). No
  encryption at rest: queue files hold message bodies in the state dir, protected by file mode only.

### 8.11 Config versions and edits (A6)
- **Version** = first 16 lowercase hex of BLAKE3-256 over the exact bytes of `config.json`: what `Save` writes, or
  the raw bytes read at `Open` (a hand-edited or migrated file is not canonical, and `Load` never rewrites it). So it
  is restart-stable with no extra state and changes iff the file changes. Content-addressed on purpose: A -> B -> A
  returns the old version and a no-op edit keeps it (`ifVersion` means "the config is exactly what I read"); no-op
  edits still save and publish `config.changed`. It is neither a secret nor an authenticator.
- **`ifVersion`**: absent or `""` = no check; not 16 lowercase hex = `invalid` (never a mismatch); well-formed but
  different = `-32002` `version-mismatch` with `data.currentVersion`. Checked under the edit lock, before the edit.
- **One edit lock** (`Node.editSem`, a 1-slot channel so that waiting honours ctx). `Node.edit` is the only writer
  path (`config.set/unset/replace`, typed RPCs, `SetConfig`, `EditConfig`, pairing, introducers, forwards, exit) and
  `commit` the only saver. Lock order: `editSem` -> `n.mu`, never reverse; no lock is taken twice. Appliers
  (`net.apply`) and `config.changed` run under `n.mu`, so both see configs in commit order; they must never block or
  edit the config (`Bus.Publish` never blocks). Callbacks given to `edit` run under the lock: a `pkg/lapis`
  `EditConfig` function that edits the config again waits until its ctx ends instead of succeeding.
- **`config.changed`** `{source, version}`: `source` is an open string (`events.ConfigSource*`,
  `KnownConfigSource`); `init` is reserved (nothing emits it: `Init` saves before the bus exists), `expiry` is for
  later. Offline CLI edits change the file and therefore the version the next daemon start reports.
- **Typed edits** go through `Node.editTyped(ctx, ifVersion, f)`: params embed `node.ConfigCAS`, results embed
  `node.ConfigVersioned`, and `exists`/`not-found` come from `config` sentinels mapped in `pkg/node/errors.go`.
  `v1.exit.use` takes `ifVersion`; `v1.services.connect{persist}` / `disconnect` do not (runtime forward operations
  returning `ForwardStatus`), though their writes take the same lock and change the version. `v1.app.send` is not a
  config edit and rejects it.
- **`shares.allow` / `services.allow`** take full DeviceIDs, the type of every allow list, so peers can be
  pre-authorized before pairing; no name or short-ID resolution. Adding a listed or removing an unlisted ID is a
  no-op; both lists empty or an ID in both is `invalid`; an unknown name is `not-found`.
- **`shares.add`** needs an absolute path (existence is not checked, as before). An existing name is `exists`
  (-32002) unless `replace`, which upserts in place. A remote admin may share any absolute path, the same power as
  `config.set shares.-` (admin = full plus remote management, §8.9).

### 8.12 Peer lifecycle events (A3)
`peer.added`, `peer.removed` and `peer.updated` are diffed in `Node.commit`, the one place that replaces the
config, so every writer is covered and no caller publishes them. They follow `config.changed` under `n.mu`, in the
order removed, added, updated, at most one per peer; reordering the list is nothing. Compared fields: name,
addresses (order matters), autoAccept, effective role, overrides, introducer, introducedBy. A new `PeerConfig`
field must be added to the diff (`peerevents.go`). `peer.connected`/`peer.disconnected` are not ordered against
them: `commit` applies the config to the network before publishing.

### 8.13 Transfer tags, routes and retention (A5)
A tag (`^[a-z0-9][a-z0-9._-]{0,63}$`) is sender-chosen metadata: stored in the record, carried by a push in
`transfer.offer.tag` (omitted when empty, so untagged offers are byte-identical to v0.1.0's), never used in a path
or as a permission beyond selecting a route. An invalid received tag is dropped. A pull keeps its tag locally (the
pull message is unchanged), and an offer's tag never overwrites it. A tagged send to a peer without the
`transfer.tag` feature is not refused: it gets today's handling; consumers that need routing check the feature.

`transfer.routes` are the receiver's. A route applies only to a new incoming push (no record for the id), from a
peer trusted at that moment and listed in `fromPeers` or covered by `allowAllTrusted`; it is evaluated once and
stored as the record's directory, so later edits, re-offers and pulls are not re-routed. It grants only the
directory and, with `autoAccept`, auto-accept; `overrides.autoAcceptTransfers: false` still denies auto-accept
(the directory is still chosen). `Paths.ProtectedDirectory` keeps routes out of the profile (except below
`<state>/received`), at set time and again at match time; a protected route written through `config.set` or the file
is skipped with a warning and never fails a commit or start. Links already inside a destination directory are
refused, as for `transfer.directory` (B7, above).

`v1.transfer.list` without `limit` returns everything; the cursor is the id of the last item, ordered by
`(createdAt, id)`, and an id no longer known is `invalid`. Only `completed`, `failed`, `cancelled` and `rejected`
records without a running worker are swept (at start and every 10 minutes): older than `keepFinishedHours`, then the
oldest beyond `maxFinished`. An incoming completed, rejected or cancelled record whose sender has not been told
(`notified` unset: the report was not sent, and the peer did not end it) expires by age only and does not count
against the maximum, so a later re-offer of the same id is still answered from the record.
