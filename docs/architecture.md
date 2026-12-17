# Architecture

How `lapis-p2p` identifies devices, connects them, carries their traffic and decides what each peer may do.
For the commands see the [CLI reference](cli-reference.md); for every config key see
[Configuration](configuration.md).

- [Building blocks](#building-blocks)
- [Identity](#identity)
- [Transport](#transport)
- [Finding and reaching peers](#finding-and-reaching-peers)
- [Pairing](#pairing)
- [Services, forwards and the bridge](#services-forwards-and-the-bridge)
- [Userspace mesh](#userspace-mesh)
- [Proxy and exit node](#proxy-and-exit-node)
- [File transfers](#file-transfers)
- [Roles and host modules](#roles-and-host-modules)
- [Security model](#security-model)
- [Network contracts](#network-contracts)

---

## Building blocks

```
                         ┌──────────────────────────── one daemon per profile ───────────────────────────┐
 apps / games            │                                                                                │
 ───────────────         │  loopback forwards ─┐                         ┌─ LAN multicast beacon          │
 127.0.0.1:2283  ───────►│  SOCKS5/HTTP proxy ─┤                         ├─ global discovery (stdiscosrv) │
 127.0.0.1:19080 ───────►│  UDP bridge ────────┤   peer manager          ├─ STUN · NAT-PMP · UPnP         │
                         │  transfers ─────────┼─► (one connection  ◄────┼─ relays (strelaysrv)           │
 parent app              │  mesh netstack ─────┤    per peer, QUIC   ────┼─ peer-hosted discovery/relay   │
 ───────────────         │  remote admin ──────┘    > TCP > relay)       └─ hole punching + upgrade loop  │
 JSON-RPC socket ───────►│  control plane: JSON-RPC 2.0 · events · config · capabilities · schema         │
 pkg/lapis (in-process)  │                                                                                │
                         └────────────────────────────────────────────────────────────────────────────────┘
```

Everything a device does runs inside one daemon process per *profile* (identity + config + state). The daemon
never touches the OS routing table, DNS or firewall; apps reach peers through loopback ports, the proxy, or the
Go API.

## Identity

- Each profile owns one **Ed25519 self-signed X.509 certificate** (20-year lifetime): `cert.pem` + `key.pem`
  (PKCS#8, mode 0600). If only one of the two exists the profile refuses to start rather than silently
  regenerating a new identity.
- The **DeviceID** is SHA-256 of the certificate (DER) in Syncthing-style Base32 with Luhn check characters:

  ```
  LB7ITFU-BZ3KBJM-UCT2XPQ-5CYCFUN-ZOSVVR3-ESQTFDA-4KRJ36B-L4HBWAG
  ```

  The first group is the *short ID* used in listings and `.lapis` names.
- Peers authenticate by **DeviceID pinning only**: mutual TLS 1.3 with mandatory client certificates, no CAs, no
  hostnames. A connection is accepted only if SHA-256 of the remote certificate is in the trusted-peer list.
  Session tickets are disabled so resumption can never bypass the check, and non-Ed25519 certificates are
  refused.
- Keys for other protocols are derived with HKDF-SHA256 from the identity seed
  (`info = "lapis-p2p/<purpose>/v1"`); the identity key is never reused in another protocol.

## Transport

- **QUIC** (`quic-go`, ALPN `lapis-p2p/1`) is preferred, with QUIC datagrams enabled. **TLS-over-TCP with
  `yamux`** is the fallback where UDP is blocked. Relayed connections run the same pinned TLS + yamux inside the
  relay's byte stream.
- **One connection per peer.** Every stream starts with a class byte; on QUIC it also sets an RFC 9218
  priority, so bulk transfers never starve control or real-time traffic:

  | Class | Byte | QUIC urgency | Carries |
  |---|---|---|---|
  | control | 1 | 0 | JSON control messages (hello, manifests, offers, punches, …) |
  | packets | 2 | 1 | mesh IP packets that do not fit a datagram, or any packet over TCP/relay |
  | bulk | 3 | 5 | transfer manifests and chunks |
  | service | 4 | 2 | service tunnels (TCP bytes or framed UDP) |
  | circuit | 5 | 2 | peer-hosted relay circuits |
  | exit | 6 | 2 | exit-node TCP connections and UDP associations |
  | admin | 7 | 2 | remote-admin JSON-RPC sessions |

- **Datagrams.** Mesh IP packets and datagram-mode UDP flows share the connection's QUIC datagrams; the first
  byte tells them apart (IP version nibble `4`/`6` vs flow type `0x01`/`0x02`). Over TCP and relays, or when a
  packet exceeds the datagram limit, the same payloads fall back to framed streams.
- **Hello and peer features.** The first message on the control stream is `{deviceName, version, tier, features}`.
  `features` is a sorted list of the names (as in `v1.capabilities`) of the wire features the peer implements
  (today `app.messages`, `transfer`, `transfer.multisource`). A peer that sends none (v0.1.0) has none: callers treat that as
  v0.1.0 behaviour, and the absence of `transfer` is not proof that such a peer lacks transfer support. New
  peer-to-peer RPCs fail at once with `-32003` `peer does not support <feature>` instead of timing out.
- **Listeners.** IPv4 and IPv6 wildcards (`0.0.0.0` and `[::]`) bind the same port side by side (the IPv6 sockets
  are IPv6-only). A listener that cannot bind is retried once on an ephemeral port (only when the port is busy or
  forbidden), then skipped and reported in `v1.status` `listenErrors`; it never stops the daemon unless
  `listen.strict` is set. With no listener the daemon is outbound-only. Everything that publishes addresses
  follows the list of bound listeners: the LAN beacon, global announcements, NAT port mapping, STUN (one client
  per bound QUIC family) and hole punching (only where a QUIC listener and a mapped address exist). Outbound dials
  use a dial-only socket per family when no listener of that family exists.
- **Ranking and duplicates.** QUIC (2) > TCP (1) > relay (0). When both sides dial at once, the higher rank wins;
  at equal rank the connection dialed by the smaller DeviceID wins. Both ends compute the same answer, and the
  loser is retired after a 2 s grace period. A replaced connection stays open while it still carries service or
  bulk streams (up to an hour), so an upgrade never cuts a tunnel.

## Finding and reaching peers

| Mechanism | Needs | Notes |
|---|---|---|
| **LAN beacon** | nothing | multicast `239.192.152.149:24827` / `[ff12::4c50:3250]:24827`, own magic `LP2P`; skips loopback and point-to-point (VPN) interfaces |
| **Static addresses** | an address | `quic://host:port`, `tcp://host:port` in the peer entry |
| **NAT-PMP / UPnP IGD** | a cooperative router | on by default; talks only to the default gateway; 1 h leases renewed at half |
| **STUN** | `nat.stunServers` | runs on each bound QUIC listener's own UDP socket, so the mapped address is the one peers reach; the list applies without a restart |
| **Hole punching** | STUN on both sides | connected peers exchange mapped `quic://` addresses and dial each other simultaneously |
| **Upgrade loop** | a connection below QUIC | retries better candidates and hole punching in the background (2 s → 5 min) |
| **Global discovery** | `discovery.global` | `stdiscosrv`-compatible, HTTPS + mTLS, server DeviceID pinned in the handshake |
| **Relays** | `relays` | `strelaysrv`-compatible; the relay sees only ciphertext |
| **Peer-hosted discovery** | a peer with `discoveryServer` | lookups + coordinated punching through a peer you trust |
| **Peer-hosted relay** | a peer with `relayServer` | circuits over existing peer connections (`circuit://<host>`) |

Every endpoint list is **empty by default**; nothing talks to third-party infrastructure unless configured.
Candidates are tried by rank, then LAN before WAN; failures back off from 1 s to 2 min with jitter, and a
discovery hit resets the backoff.

**Presence.** The daemon records when and where each peer was last seen (on connect, every 5 minutes while
connected, on disconnect) in `<state dir>/peers-seen.json`, readable by the owner only. The value can therefore lag
while a peer is connected; the connection state is the liveness signal. The file holds IP addresses, is never sent
to peers as such, and a peer's record is deleted when the peer is removed (a re-added peer starts with none). The
values (`lastSeenAt`, `lastAddress`) are part of `v1.peers.list`, so local control clients and remote admins can
read them. The file is not part of the config, and nothing reads it while no daemon runs.

## Pairing

Pairing makes two devices trust each other without copying DeviceIDs by hand.

- **PAKE:** SPAKE2-style (`schollz/pake/v3`, P-256) with both DeviceIDs bound in. The password is
  `SHA-256("lapis-p2p pair password v1|<mode>|<secret>")`.
- **Channel binding:** confirmation MACs cover a transcript that includes a TLS exporter value, so a code can't
  be relayed into another connection. The host verifies the joining device first; a wrong guess learns nothing.
- **LAN short code** `RRRR-XXXX-XXXX`: a 4-digit room plus a 40-bit secret. Only a hash of the room is
  broadcast (the beacon speeds up to 2 s while a session is open).
- **Invite URI** `lapis://pair?v=1&id=…&k=…&s=…&a=…`: single use, works across the internet with no server; the
  joining device pins `id` in TLS. A host can cap the URI length (`maxBytes`, `pair --max-bytes`; a parent that
  embeds the invite in its own link typically uses 2048). Addresses are then kept by priority, one of each class
  before a second of any: relay; QUIC public IPv4, private IPv4, public IPv6; TCP public IPv4, private IPv4,
  public IPv6; other QUIC; other TCP (ULA, CGNAT, link-local, loopback, host names). The device name is dropped
  only if no address fits with it; the ID, session and secret are never changed.
- Sessions are single use, expire (default 10 min, max 7 days) and end after 3 wrong attempts. New peers are
  always `restricted`.

## Services, forwards and the bridge

```
 laptop                                          home server
 ┌───────────────────────────┐                   ┌───────────────────────────┐
 │ browser / app             │                   │ Immich on 127.0.0.1:2283  │
 │   → 127.0.0.1:2283 ───────┼── QUIC (mTLS) ────┼──→ lapis-p2p → 127.0.0.1 │
 │     (lapis-p2p forward)   │   service stream  │      (allow-list check)   │
 └───────────────────────────┘                   └───────────────────────────┘
```

- **Expose** publishes a local `host:port[-last]` (TCP and/or UDP, up to 256 ports) to an allow-list. Each peer
  receives a *manifest* of what it may use; manifests are hints, and access is checked again on every stream.
  Unknown and forbidden services get the same `service not available` answer.
- **Connect** binds a loopback-only port; each TCP connection or UDP client address becomes one service stream.
  If the peer is offline, it is dialed on demand while the app's connection waits (30 s default).
- **Datagram mode** carries UDP payloads as unreliable QUIC datagrams (a late packet is dropped, not queued),
  falling back to the stream for oversize payloads and for TCP/relayed connections.
- **Broadcast bridge** captures LAN-game discovery broadcasts/multicasts from local apps (sharing the port with
  `SO_REUSEADDR`/`SO_REUSEPORT`) and re-emits them on each peer's LAN; replies travel back to the original
  sender. 200 packets/s per direction, 8 KiB max, local senders only, loop-safe.

**Split traffic.** Only traffic an app sends to a `lapis-p2p` loopback port (or the proxy) is tunnelled. The
OS routing table, DNS and any system VPN are untouched.

## Userspace mesh

`mesh` build tag; `mesh.enabled` in config.

- Each device has an IPv6 ULA in `fd9d:fdd:6c0::/48` derived from its DeviceID (no coordination) and an IPv4
  address in `100.112.0.0/16` (configurable).
- IPv4 addresses are **negotiated**: devices announce their address; when two collide, the one with the larger
  DeviceID moves to its next candidate (`mesh.ipv4.changed`).
- A **gVisor netstack** runs inside the daemon. Raw IP packets travel as QUIC datagrams (or framed streams);
  MTU 1280.
- **Anti-spoofing:** inbound packets must come from an address of the link's own peer; IPv6 packets with
  IPv4-mapped sources are dropped.
- Exposed services answer on the mesh addresses too, with the caller identified by its (trustworthy) mesh
  source address and the same allow-list.
- The OS cannot see mesh addresses: apps use the proxy, embedders use `Node.MeshStack()`.

## Proxy and exit node

`proxy` build tag. One loopback port (default `127.0.0.1:19080`) speaks SOCKS5 (CONNECT and UDP ASSOCIATE, no
auth) and HTTP (CONNECT and absolute-form `http://`).

| Destination | Goes to |
|---|---|
| `<service>.<peer>.lapis[:port]` | that service on that peer |
| `<peer>.lapis:<port>` | a TCP service whose range covers the port, else the peer's mesh address |
| a mesh IPv6/IPv4 address | that peer's netstack |
| anything else, TCP | the selected **exit peer**, unresolved (DNS happens there); refused if none is selected |
| anything else, UDP (SOCKS5 UDP ASSOCIATE) | a UDP association through the exit peer; refused if none is selected |

The proxy is never an open proxy and never chains to another proxy.

**Exit node** (`exitNode.enabled`, per-peer `canExit`): exit streams carry either one TCP connection or one
**UDP association**. The exit resolves names itself and checks every address it is about to use, including the
one the OS actually dials:

- never: unspecified, multicast, broadcast, `0.0.0.0/8`, IPv4-compatible `::a.b.c.d`;
- only with `allowLAN` for that peer: loopback, RFC 1918, ULA `fc00::/7`, link-local, site-local `fec0::/10`,
  CGNAT/tailnet `100.64.0.0/10`;
- IPv4-mapped (`::ffff:a.b.c.d`) and NAT64 (`64:ff9b::/96`, `64:ff9b:1::/48`) addresses are judged by the IPv4
  address they carry.

A UDP association sends from one socket on the exit and passes back only replies from endpoints the client has
sent to. The SOCKS5 relay socket accepts datagrams only from the client's own address and port. Losing
`canExit` (or `allowLAN`, for associations opened with it) closes them.

## File transfers

```
 receiver                       primary source (offer / share)
 ┌──────────────┐  control: transfer.offer / pull / accept / done
 │ manifest ◄───┼──── bulk stream: manifest (hash = offer.manifest) ─────────┐
 │ chunk queue  │                                                           │
 │  ├─ batch ───┼──── bulk stream: chunks k..k+n (by transfer ID) ──────────┤
 │  ├─ batch ───┼──── bulk stream: chunks … (seed request: share + hash) ── secondary source
 │  └─ batch ───┼──── bulk stream: chunks … (seed request: share + hash) ── secondary source
 └──────────────┘
```

- **Chunking:** FastCDC (normalized level 2), 64 KiB / 256 KiB / 1 MiB min/avg/max; each chunk is named by its
  BLAKE3-256 hash, each file has a whole-file BLAKE3 hash, and the manifest is identified by the BLAKE3 of its
  JSON bytes. Chunking parameters are part of manifest `v: 1` and never change within it.
- **Manifest rules:** slash paths that are all inside the transfer's own name, no absolute paths, `..`, drive
  letters, `:` (streams), NUL, trailing dots/spaces, reserved Windows names or staging names; case-insensitive
  duplicates are refused. The receiver also checks that the manifest's name, file count and size are those of
  the offer it approved. Modification times are kept to the microsecond.
- **No links:** a transfer never creates a symbolic link or junction. A manifest cannot describe one, links in
  the sent tree are left out, and everything received is a plain file or directory.
- **Links in the destination are never followed:** before writing anything, and again for each file, every path
  component below the destination directory, the file's name and its `.lapis-tmp` name are checked without
  following links. A symbolic link, junction, volume mount point or other name-surrogate reparse point there
  fails the whole transfer (`transfer: unsafe destination: ...`, naming the entry); nothing is created, written,
  renamed or removed through it, and the sender is told (its transfer ends cancelled, `failed by the peer`).
  Remove the link, or approve or route the transfer into its target directory, and send again. The destination
  directory itself, and anything above it, may be a link. Not links: cloud (OneDrive), deduplicated and
  WOF-compressed files, and Unix bind or other mounts. A hard-linked staging file is discarded and a hard-linked
  destination file replaced, neither written in place. A local process that swaps entries while the transfer runs
  cannot redirect it through a directory already checked and open.
- **Consent:** an offer waits for `approve` unless the sender may auto-accept (role `full`/`admin`,
  `autoAccept`, or the `autoAcceptTransfers` override) or the receiver pulled it.
- **Pull model:** after consent the receiver fetches the manifest, then for each file re-verifies what a
  previous attempt left, copies chunks the existing destination file already has (**delta sync**), and fetches
  the rest. Files are written to `<path>.lapis-tmp`, verified whole, fsynced and renamed.
- **Resume:** progress (done files, verified chunks) is persisted under the state directory; interrupted
  transfers continue when the peer is back, without re-fetching verified chunks.
- **Multi-source (swarming):** an incoming transfer can list additional *sources*: peers holding content whose
  manifest has the identical hash, in a share the receiver may pull. Each source is probed first: it applies
  the share permissions exactly as for a pull, builds (or reuses) the manifest of the shared path and answers
  only when the hashes match; the receiver checks the hash too. The missing chunks of each file are split into
  non-overlapping batches handed to idle sources (the primary included). A source that disconnects or stalls
  (no data for 30 s while another source could take over) is dropped and its unfinished batch goes back to the
  queue; a source that sends bad data is dropped for the rest of the run. Every chunk is verified whatever its
  source, so a source can slow a transfer down but never corrupt it. With `autoSources`, every connected trusted
  peer is probed for the same share reference. A transfer finished by secondary sources while its primary was
  away reports completion to the primary when it returns.
- **Priorities:** bulk streams run at QUIC urgency 5.

## App messages

Small JSON messages between paired peers, for applications built on lapis-p2p (presence pings, sync nudges,
chat). The receiver decides which topics it accepts and from whom; the data is opaque to lapis-p2p, never
interpreted and never logged.

```
 sender                                    receiver
 v1.app.send ──► control: app.message {id, topic, data}
                                           rate limit ► topic allowed? ► duplicate id? ► publish app.message
              ◄── control: app.ack {id}  or  app.nack {id, reason}   (ack = handed to >= 1 live subscription)
```

- **Topics** are `^[a-z0-9][a-z0-9.-]{0,63}$`. `app.topics[]` lists the topics a device accepts; a peer may send
  on one if it is listed in `allow`, if `allowAllTrusted` is set, or if its *current* role is in `roles`. `admin`
  is a role of its own: `roles: ["full"]` does not admit an admin peer. A device that is not a configured peer is
  never admitted, whatever the topic says.
- **Acknowledgement means delivery.** `ack` is sent only after the message was handed to at least one live
  subscription whose type and topic filter match (control socket, HTTP or in-process). With none, the receiver
  answers `no receiver` at once and the sender gets `no-receiver` (not a 10 second wait). With no answer within
  10 seconds the sender gets `no-ack`. If the connection closes unanswered (typically a losing duplicate
  connection) and the peer has another live connection with the feature, the same id is sent again there, at
  most 4 times, all inside that one 10 second deadline; the receiver's per-peer duplicate check makes it safe. A retry may then deliver the message twice, so receivers should be
  idempotent. *Any* matching subscription counts, including an unfiltered `events` stream, `daemon --json` and a
  remote admin's event subscription; a subscription whose buffer is full does not.
- **Unknown and forbidden topics are indistinguishable.** Both get `topic not available` and one `app.denied`
  event on the receiver; a malformed message gets `invalid message` and no event.
- **Rate limit.** `app.rateLimitPerPeer` (default 50) messages per second per peer, a token bucket read per
  message. The check comes first, before the message is parsed or anything is published, so a flood costs at
  most one short `rate limited` answer per message and nothing else; a limited message whose id is not valid
  is dropped without an answer.
- **Duplicates.** The sender chooses the message id. The receiver remembers the last 1024 ids (at most 10
  minutes) per peer, in memory: a repeated id is acknowledged without being delivered again, and an id that was
  answered `no receiver` is not remembered. Delivery is at-least-once, also across a receiver restart.
- **Size.** The compact JSON encoding of `data` may be at most 65536 bytes.
- **Feature.** Peers announce `app.messages` in their hello; sending to a connected peer that did not fails at
  once with `peer-unsupported`, also with `queue`.
- **Subscribing by topic.** `v1.events.subscribe {types?, topics?}` and `GET /v1/events?topics=` filter `app.*`
  events by topic: exact names or `prefix.*`. `prefix.*` matches topics below the prefix and **not** the bare
  prefix, so to follow `com.example.friends` and `com.example.friends.own` subscribe to
  `["com.example.friends", "com.example.friends.*"]`. With `topics` and no `types`, types default to `app.*`;
  other event types are never affected by `topics`.

### Queued messages

For messages that must arrive, send with `queue: true` (`app send --queue`). A message that cannot be delivered
now is stored on the **sender** and the call returns `state: "queued"` instead of an error: the peer is not
connected (after `connectTimeoutSeconds`; 0 queues at once and wakes the dialer), it answers `no receiver` or
`rate limited`, or it does not acknowledge in time. A refused topic (`topic-not-available`) and a connected peer
without the feature (`peer-unsupported`) are still errors.

- **Where.** `<state dir>/app-queue/<DeviceID>.json`, one file per destination peer, readable by the owner only.
  Message data is stored **unencrypted**. Every change rewrites that peer's file (up to 4 MiB by default) before
  the call returns, so the queue survives restarts and crashes. A file that cannot be read is renamed to
  `*.corrupt` and logged, never overwritten. If the file of a removed peer cannot be deleted, it is renamed to
  `*.removed` (or emptied) so its messages are never sent; delete such a file at will.
- **Bounds.** Per destination peer, `app.queue.maxMessagesPerPeer` (256) and `app.queue.maxBytesPerPeer` (4 MiB,
  data plus topic); beyond either the send fails with `queue-full`.
- **Sending.** The queue is flushed when the peer connects, after a new message is queued and every 60 seconds
  while it is connected, at no more than 40 messages per second.
- **Order** is kept per peer and topic among `queue: true` messages: a topic nobody listens on waits without
  blocking other topics, and new queued messages for it go behind the older ones. A send without `queue` is not
  ordered against the queue and can arrive first.
- **End.** Each queued message ends with exactly one event on the sender: `app.delivered`, or `app.expired` with
  `reason` `expired` (the TTL, `ttlSeconds`, default 24 hours, at most 7 days, ran out), `cancelled`
  (`v1.app.cancel`), `topic not available` (the peer refused it; not retried) or `peer removed`. A message
  cancelled or expired while it is being sent may still arrive.
- **Removal.** Removing a peer, by any config edit, deletes its queued messages from memory and disk; a send
  still under way fails with `unknown-peer` instead of queueing, even if the peer is added again meanwhile. A
  peer removed by editing the config while the daemon is stopped has its queue deleted at the next start; if it
  is removed and added again in that time, the daemon sees no change and keeps the queue.
- **Edge cases.** An `invalid message` answer (a receiver with stricter limits) is retried until the TTL and holds
  back later messages of that topic. If the queue file cannot be written while a message expires or is removed, a
  restart can report or send it again.
- **At least once.** If an acknowledgement is lost, the message is sent again under the same id. The receiver
  drops repeats for 10 minutes (1024 ids per peer, in memory); a later retry or a receiver restart can deliver it
  twice, so receivers should be idempotent.

## Roles and host modules

Every peer has a role on *your* device:

| | `restricted` (default) | `full` | `admin` |
|---|---|---|---|
| services / shares | only those whose `allow` names it, or `allowAllTrusted` | all | all |
| transfers | wait for approval (unless `autoAccept`) | auto-accepted | auto-accepted |
| discovery server, relay, exit | no | each enabled module | each enabled module |
| remote management | no | no | yes |

- `overrides` (`canDiscover`, `canRelay`, `canExit`, `allowLAN`, `autoAcceptTransfers`) win over the role in
  both directions but never enable a module that is turned off. `allowLAN` is off for every role unless
  overridden.
- **Admin is local-only to grant.** Any change that grants or revokes admin from a remote caller is refused
  (`-32005 forbidden`). Remote admin runs over stream class 7; every request is re-checked and published as
  `admin.request`, and `v1.peer.call` cannot be chained.
- **Peer-hosted discovery** (`discoveryServer.enabled`): peers announce their addresses; lookups return them
  (plus the observed QUIC address) and trigger a coordinated punch. Only targets that themselves have
  `canDiscover` are answered.
- **Introducers:** a peer you mark `introducer` (and that lets you discover) shares its peer list; unknown peers
  are added as `restricted` with `introducedBy`. When the introducer later drops a peer from its list, the peer
  is removed here too, unless it was pinned (edited with `peer set`/`peer role`, re-paired, or given a role,
  overrides, `introducer` or `autoAccept`) or another introducer still lists it (which then becomes its
  introducer). Existing peers are never edited by introductions.
- **Peer-hosted relay** (`relayServer.enabled`, `canRelay` on both ends): circuits are spliced over existing
  peer connections; the two ends run their own pinned TLS inside, so the host sees ciphertext only.
  `maxCircuitsPerPeer` (default 8) counts each peer as either end; `maxBytesPerSec` is an aggregate cap per
  requesting peer and direction across all of its circuits, and applies live.
- Every module sends each peer a `host.offer` of what *that* peer may use; taking a permission away closes the
  circuits, exit connections and admin sessions it covered.

## Security model

- **Authentication by pinned identity only;** TLS 1.3 everywhere (forward secrecy), no resumption.
- **Relay blindness:** relays and peer-hosted circuits carry an end-to-end pinned TLS session.
- **Least privilege by default:** new, paired and introduced peers are `restricted`; host modules are off;
  shares and services need an explicit allow; `allowLAN` is never implied by a role.
- **No enumeration:** unknown and forbidden services, shares and seed requests get the same answer
  (`service not available` / `share not available`); unknown and forbidden app topics get `topic not available`.
- **App messages are allow-listed:** a topic must be configured and allow the sender. The sender is always the
  authenticated connection, never a field of the payload, and the data is never interpreted. Queued outgoing
  messages are stored unencrypted in the sender's state directory.
- **Loopback only:** forwards, the proxy, SOCKS5 UDP relays and the HTTP API refuse non-loopback addresses. The
  HTTP API also requires a bearer token, rejects any `Origin` header and checks `Host`.
- **Transfers stay inside their destination:** see the manifest rules above; shares resolve symlinks and must
  stay inside the share.
- **Local boundary:** any process on *your* machine can use your loopback forwards and proxy; the access policy
  is enforced between devices, not between local users.

## Network contracts

| Item | Syncthing / Tailscale | lapis-p2p |
|---|---|---|
| Transport listen | ST `:22000` | `quic://0.0.0.0:P`, `tcp://0.0.0.0:P`, P random in [20000, 60000) at `init` |
| LAN discovery v4 / v6 | ST `:21027` | `239.192.152.149:24827` / `[ff12::4c50:3250]:24827` |
| ALPN (peer / relay) | `bep/1.0` / `bep-relay` | `lapis-p2p/1` / `bep-relay` |
| Mesh IPv6 | TS `fd7a:115c:a1e0::/48` | `fd9d:fdd:6c0::/48` |
| Mesh IPv4 | TS `100.64.0.0/10` | `100.112.0.0/16` (configurable; netstack only, never in the OS routing table) |
| Proxy | — | `127.0.0.1:19080` |
