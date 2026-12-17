# CLAUDE.md — lapis-p2p

Read this before you change anything. It holds the rules all sessions must keep; reference material lives in
`docs/agents/` (moved verbatim). Settled decisions: change only with the maintainer's agreement, and update the
docs in the same change.

## 0. Start here

- **Repo:** `github.com/omgitsyasir/lapis-p2p`, branch `dev`, MPL-2.0. State: v0.1.0 released; v0.2.0 in progress
  on `dev` (history: `docs/agents/history.md`; plan: `lapis-program/contracts/p2p-v0.2.0.md`). Tags only on the
  maintainer's word. `-race` runs in CI only (the Windows dev box has no C compiler).
- **Hard rules:** never touch `_upstream/`; never run `gofmt -w .` (scope to `cmd pkg internal`); no hardcoded
  endpoints; `CGO_ENABLED=0`; go floor 1.26.0; keep the gVisor pin; ask before new dependencies; never rename
  RPC/event/config fields; commit only through the §10 workflow.

## Where to find things

| Need | File |
|---|---|
| Design decisions (by section number 8.x) | `docs/agents/design.md` |
| Public contracts: RPC, events, CLI, config | `docs/agents/contracts.md` |
| Build tags/tiers, layout, network table, Syncthing map, platform notes, full former text of §1-3, 10, 11 | `docs/agents/reference.md` |
| History, roadmap, next milestone | `docs/agents/history.md` |
| User docs | `README.md`, `docs/*.md` |

Update `docs/agents/contracts.md` (and `docs/`) in the same change as any contract; update
`docs/agents/design.md` when a design settles. Contracts are additive: add freely, never rename or remove.

## 1. Non-negotiable principles

- **Decoupled and open.** No proprietary dependencies. No hardcoded endpoints: discovery, relay, STUN and
  rendezvous servers come from config and every default list is **empty** (`TestDefaultIsValidAndHasNoEndpoints`).
  Never default to Syncthing Foundation infrastructure.
- **Embeddable.** A parent process must drive everything without parsing human text: `--profile` isolation,
  control socket, `--json`/NDJSON, `schema`, `capabilities --json`, stable exit codes.
- **Coexists with Syncthing** (no port/ALPN/group collisions; see reference.md §6).
- **`CGO_ENABLED=0` always**; every release tier is a static pure-Go binary.
- **Rootless by default.** No default-path feature may require root, admin, a kernel module or a driver.
- **No Syncthing folder model.** Reuse only networking ideas; nothing from `lib/model`, `lib/db`, `lib/scanner`,
  `lib/fs` or BEP index/cluster-config messages.
- Tier tags: every tagged feature has a `//go:build <tag>` implementation **and** a `//go:build !<tag>` stub with
  the **same exported method set** returning `ErrNotCompiled`. `go build ./...` and `go test ./...` with no tags
  must always pass. Never list a feature in capabilities before it works.

## 2. License and attribution

- License MPL-2.0. `NOTICE` lists upstream code and dependencies.
- Code adapted from Syncthing keeps its original per-file header; add `// Adapted from <path> for lapis-p2p, 2026:
  <what changed>` under it. Never strip upstream headers. List the file in `NOTICE`.
- Code adapted from MIT/BSD/Apache sources carries an attribution comment with the copyright line; project goes
  in `NOTICE`. Every new direct dependency goes into `NOTICE` in the same change, with its license.
- New original files start with:
  ```go
  // Copyright (C) 2026 The lapis-p2p Authors.
  //
  // This Source Code Form is subject to the terms of the Mozilla Public
  // License, v. 2.0. If a copy of the MPL was not distributed with this file,
  // You can obtain one at https://mozilla.org/MPL/2.0/.
  ```
- **`_upstream/` is reference only** and git-ignored. Never modify it, build in it, commit it, or point a
  `replace` at it. Do experiments in a scratch dir outside the repo.
- Never run tree-wide writers from the repo root: `gofmt -w .` and `goimports -w .` rewrite `_upstream/`. Use
  `gofmt -w cmd pkg internal`. (`go vet ./...` and `go test ./...` are safe.)

## 3. Toolchain and dependencies

- `go.mod` says `go 1.26.0`; dev toolchain 1.27.4. Don't use stdlib APIs newer than 1.26.
- **gVisor stays pinned** to `gvisor.dev/gvisor v0.0.0-20250503011706-39ed1f5ac29c` (newer `go` branch changed
  `tcpip.Address` and breaks our netstack glue). Never run `go get -u ./...`; after any dependency change check
  `go.mod` still has the pin. Beware dependencies that pull a newer gvisor (tailscale.com, newer wireguard-go).
- Never depend on the `github.com/syncthing/syncthing` module; copy and adapt leaf packages with attribution.
- **Ask before adding any dependency**, especially with a large transitive tree. Prefer the stdlib.
- Current direct dependencies and approvals: `docs/agents/reference.md` (archive §3).

## 10. Coding conventions

- `gofmt` (scoped) and `go vet` clean for every tag set and `GOOS=windows`; `go mod tidy -diff` clean.
- `log/slog`; wrap errors with `%w`; sentinel errors for conditions callers branch on.
- No global mutable state in `pkg/` beyond init-time registration. Long-running services use `Run/Serve(ctx)
  error`, stop on context cancel, never leak goroutines. In teardown **cancel before `wg.Wait()`** in one
  deferred func (separate defers run LIFO and deadlock).
- Platform code in `_linux.go` / `_unix.go` / `_windows.go`, never runtime `GOOS` switches for syscalls.
- JSON fields are camelCase; schema-visible structs use `desc:""` / `enum:""` tags.
- Tests: loopback networking only; table-driven where it helps; short temp dirs for Unix sockets
  (`os.MkdirTemp("", "lp2p")`); negative-path tests for security-sensitive code. Multi-daemon tests live in
  `pkg/node/*_integration_test.go` in the normal suite (helpers listed in reference.md archive §10). Proxy/mesh
  tests carry `//go:build mesh && proxy`.
- Tests needing **fixed or adjacent ports** must use `reserveUDPPorts` (hold all ports, release right before
  binding, pick from [20000, 32000)). Never pick `:0` and assume `port+1` is free.
- RPC handlers return `control.ReasonError` / `fail(err, fallback)`, never `control.Errorf` (guarded by
  `TestNodeUsesReasonErrors`); no function returns `*control.Error` as its result type (return `error`).
- Conventional Commits, **no `Co-Authored-By` trailers**. Commit only through the workflow below (or when the
  maintainer asks).

### Workflow (Planner → Worker → Auditor)
Every non-trivial change runs on `dev` as three fresh subagents:
1. **Planner** writes a file-level plan with exact test names to `.lapis/plan.json`. No source edits.
2. **Worker** implements strictly in scope, updates `docs/` and `docs/agents/contracts.md` for any contract
   change, runs `just verify` until green, writes `.lapis/change.json`. No commit.
3. **Auditor** reviews `git diff` against plan, change and this file, runs `just verify`, checks every new test
   appears as `--- PASS` (`scripts/check-test-names.sh`), writes `.lapis/audit.json`
   `{"verdict": "pass"|"fail", "findings": [...]}`.
4. On `pass`, `just ship-push "<conventional message>"` re-verifies, clears `.lapis` files, commits, pushes to
   `dev`. Flaky tests get a root-cause fix, never a retry.

### Verification (what CI runs; `just verify` does all of it, quietly, full logs in `.lapis/`)
`gofmt -l cmd pkg internal` prints nothing; `go mod tidy -diff`; `go vet` for tags `""`, `mesh,proxy`,
`mesh,proxy,webrtc` on linux and windows; `go test -count=1 ./...` and with `-tags mesh,proxy`; `-race` in CI
(needs CGO); `GOTOOLCHAIN=go1.26.0 go test ./...`; `scripts/build.sh`.

## 11. Git and release

- `dev` is the default branch; `release` is stable; tags `vX.Y.Z` go on `release`, only on the maintainer's
  instruction. A pushed `v*` tag runs the release workflow (details: reference.md archive §11).
- Never commit `_upstream/`, `dist/`, binaries, or `.dev-profiles/`.
- The later VPS (`stdiscosrv` + `strelaysrv`) is **never compiled in**.
