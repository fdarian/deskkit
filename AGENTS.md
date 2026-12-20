# deskkit

Toolkit of utilities for building software that runs on a personal computer: Tauri apps, Bun
sidecars, and CLIs. Ships raw TypeScript, no build step — every consumer is Bun, and `exports` point directly at `./src/**/*.ts`.
Consumed as a git dependency, not published to a registry. The name is deliberately generic:
SQLite/Drizzle plumbing (`sqlite`), the sidecar boot handshake/lock (`sidecar`) and a per-user
background daemon over a Unix socket (`daemon`) are the first three modules; more land later under
their own subpaths.

## Stack

- pnpm (package management) + Bun (runtime) — no Turborepo, no changesets, no CI: single package,
  git-dependency consumption only.
- `@total-typescript/tsconfig` preset, biome (tabs, single quotes), `#/*` → `src/*` alias.
- Effect v4 (`effect@4.1.7`) — including its CLI toolkit, `effect/cli`
  (see the `src/cli.ts` bullet below) — `@effect/platform-bun`, `@effect/sql-sqlite-bun`, and drizzle-orm
  v1 release candidate (`1.0.0-rc.5-ab785fc`) are all `peerDependencies`, not `dependencies`: a nested copy of any
  of them in a consumer's tree would give it a second, incompatible `Effect<A,E,R>` type identity and
  broken Layer resolution. `effect` and `@effect/platform-bun` are the non-optional peers — every export
  path needs `effect`, and the `deskkit` bin imports a platform layer directly, so an absent
  `@effect/platform-bun` is a hard `Cannot find module` at run time rather than a missing-`Layer` type
  error the consumer can see. `@effect/sql-sqlite-bun` and `drizzle-orm` are `optional: true` in
  `peerDependenciesMeta` since only some subpaths need them (see each module's bullet below). Consumers
  pin their own versions; this repo re-pins the same versions in `devDependencies` so local
  dev/test/typecheck matches. drizzle-orm's Effect integration
  (`drizzle-orm/sqlite-core/effect`, `drizzle-orm/effect-sqlite-bun`) is what `src/sqlite/migrations.ts`
  and `client.ts` build on.
- `@orpc/client` and `@orpc/server` are `devDependencies` only — `src/daemon` never imports them, it
  just hands an app a message-port-shaped object. They exist so the tests can run real oRPC calls over
  a `DaemonPort` and check it stays assignable to oRPC's `SupportedMessagePort`.

## Dev

- `bun run test` (vitest, via `@effect/vitest`) — exercises the full loop: a temp-dir db, the two
  fixture bundles under `test/fixtures/`, `applyEmbeddedMigrations` against a real connection.
- `bun run check:type` / `check:lint` / `format`.
- Regenerate a fixture's migration bundle after touching its schema:
  `cd test/fixtures/<domain> && bunx drizzle-kit generate && bun ../../../src/cli.ts gen-migrations`.
  `gen-migrations` only reads drizzle-kit 1.x's migrations layout — a `drizzle/` folder still on the
  pre-1.x layout (a `meta/_journal.json`) needs one `drizzle-kit up` first (drizzle-kit itself already
  refuses to `generate` against it either way).
- `DESKKIT_LAUNCHD_E2E=1 bun run test test/daemon-launchd-e2e.test.ts` runs the macOS launchd end-to-end
  tests, off by default: they load a real LaunchAgent (test label, `paths.launchAgentsDir` in a temp
  dir) into the invoking user's `gui/<uid>` domain. The other `test/daemon-*.test.ts` files use
  `test/support/fake-launchctl.ts` in place of `Launchctl`.

## Architecture

- `src/cli.ts` — the `deskkit` bin, wiring only: assembles each module's command (currently just
  `sqlite`'s `gen-migrations`) under the `deskkit` root via `effect/cli`'s `Command`, and runs
  it with `@effect/platform-bun`'s `BunServices.layer` + `BunRuntime.runMain`. New module commands slot
  in here the same way — no codegen logic lives in this file.
- `src/sqlite/client.ts` — `layerSqliteClient`, a thin `Layer` around `@effect/sql-sqlite-bun`'s
  `SqliteClient.make` that additionally runs `PRAGMA foreign_keys = ON` (the one pragma the library
  itself doesn't cover — busy_timeout and WAL are already its own defaults).
- `src/sqlite/migration-layout.ts` — `readMigrationLayout`, reads and orders a drizzle-kit 1.x
  migrations folder (one `<timestamp>_<tag>/migration.sql` directory per migration, no journal file).
  Fails with `LegacyMigrationsLayoutError` if it finds a leftover `meta/_journal.json` instead of
  silently misreading it.
- `src/sqlite/migrations.ts` — `applyEmbeddedMigrations` + `MigrationBundle`, builds a
  `MigrationMeta[]` by hand from an embedded bundle and applies it through drizzle-orm's public
  `migrate()` (`drizzle-orm/sqlite-core/effect`).
- `src/sqlite/gen-migrations.ts` — `migration-layout.ts` → embedded-bundle codegen, exported as the
  `genMigrationsCommand` that `src/cli.ts` wires up as `deskkit gen-migrations`
  (`bun -b deskkit gen-migrations`).
- `src/sqlite/testing.ts` — `layerTempSqlClient`, a `SqliteClient` layer backed by a real db file in a
  throwaway temp directory, built on `layerSqliteClient` so tests also exercise the `foreign_keys`
  pragma.
- `test/fixtures/domain-{a,b}` — two independent drizzle schemas with committed bundles, standing in
  for two consumer domains sharing one db file.
- `src/sidecar/handshake.ts` — one file, `sidecar.json`, does both jobs a data dir's sidecar needs:
  `acquireSidecar`/`releaseSidecar` are a `wx`-based (`O_EXCL`) cross-process claim on which process
  is allowed to own the dir (extracted from two sibling apps' near-identical
  `sidecar/sidecar-lock.ts`; liveness of the recorded owner is a caller-supplied
  `SidecarLivenessCheck`, not baked in, so this module takes no dependency on any app's RPC client),
  and the same `wx` write carries the full `{ port, token }` handshake — claiming and publishing are
  one act. `releaseSidecar(dataDir, owner)` removes the file only if it still records `owner`'s
  `{ port, token }`, so a process that lost or no longer holds the claim can't wipe a live owner's
  handshake. A recorded owner on the same port the acquiring process is itself listening on is taken
  over without a liveness check — a TCP port has exactly one owner, so it can only be this process's
  own prior incarnation. `readSidecarJson`/`readHandshakeFile` (retry-tolerant read) and
  `awaitSidecarHandshake` (polls for a handshake carrying a caller-supplied `token`) round out the
  module.
- `src/daemon/` — per-user background daemon on a Unix socket; [`README.md`](src/daemon/README.md) is
  the usage guide. Entry points: `index.ts` (public exports, `./daemon`),
  `Daemon.ts` (`Daemon.make`), `instance.ts` (binds one `DaemonConfig` to the `connect`/`serve`/
  `keepAwake`/`status`/`setMode` methods an app gets).
  - `DaemonMode.ts`, `config.ts`, `errors.ts`, `paths.ts` — `OnDemand`/`AlwaysOn` schema plus its
    JSON codec (the wire and the `DESKKIT_DAEMON_MODE` env var share it); `DaemonOptions` → resolved
    `DaemonConfig`; the tagged errors; and path defaults per platform (pure `resolvePaths`, effectful
    `ensureRuntimeDir`/`ensureLogDir`).
  - `protocol.ts`, `port.ts`, `handshake.ts` — the wire: `[u32 BE length][u8 kind][payload]` frames
    (kind 0 control JSON, 1 app text, 2 app binary; max 64 MiB), `DaemonConnection`/`DaemonPort` over a
    Bun socket (outbound queue, inbound buffering until a listener attaches), and the `Hello` →
    `Ok`/`Mismatch` exchange with `dial`/`probe`.
  - `lock.ts` — `flock` through `bun:ffi`: `tryLock`, `lockWithRetry`, `lockScoped`. The daemon holds
    `daemon.lock` for its whole life, so a crashed daemon needs no stale-lock detection; clients hold
    `control.lock` briefly while restarting or reconfiguring it.
  - `serve.ts` — the daemon process: mode resolution, `daemon.lock` contention (a duplicate returns, an
    AlwaysOn process displaces an OnDemand incumbent; a held lock whose owner doesn't answer yet — still
    binding its socket — is re-attempted and re-probed on a schedule, not just waited on), `Bun.listen` (then `chmod 0600` on the socket — no peer auth, and a caller-supplied runtime dir may be shared), connection counting, idle exit,
    `keepAwake` holds, `Shutdown` with `shutdownGrace`.
  - `connect.ts`, `spawn.ts`, `lifecycle.ts` — the client: dial, start when `ifNotRunning` says to
    (`spawnDetached`, or launchd `kickstart` when a plist is installed), and the one-per-`connect`
    version replacement. `lifecycle.ts` holds what `connect` and `setMode` share
    (`shutdownAndWait` — sends `Shutdown` best-effort (a failed send is only logged, so a daemon that never answers ends in `DaemonStopTimeout`) and re-sends on every lock-poll tick, since a daemon that holds `daemon.lock` but hasn't bound its socket yet misses the first one — `controlLockTimeout`, and the lock-error mappers: waiting on `control.lock` times out as
    `ControlLockTimeout`, waiting on `daemon.lock` as `DaemonStopTimeout`, each carrying the real duration;
    `DaemonStartTimeout` is only the start/dial wait).
    `awaitUp` respawns a child that exited with no socket up, but stops at the third such exit and fails
    with `DaemonStartTimeout` (last `exitCode`/`signal`) — only if `daemon.lock` is free: a child that
    exited 0 because it lost the lock race to a still-booting daemon must not count against that daemon.
    Every wait for an old daemon to be gone (`shutdownAndWait`, `serve`'s post-displace lock wait) is
    bounded by `daemonExitTimeout` in `config.ts` — `shutdownGrace` + the 5s interrupted-work unwind +
    `startTimeout` — not `startTimeout` alone, since a draining daemon keeps `daemon.lock` that long.
    `controlLockTimeout` is that plus another `startTimeout` (it wraps a full replace).
  - `launchd.ts`, `mode.ts` — `Launchctl` (the one service that executes `launchctl`; tests swap it),
    plist rendering/atomic write (`validateJob` rejects XML-1.0-invalid characters with `InvalidLaunchdValue` before anything is written or stopped), the bootout → await → bootstrap `reload`; and `status`/`setMode`/
    `applyMode`, the mode-transition table. A `connect` that replaces a daemon and a `setMode(AlwaysOn)` keep `control.lock`
    until the new daemon answers (`awaitUp` / `awaitAnswering`): a client let in sooner sees a booting daemon refusing connections and
    `kickstart -k`s it. `bootout` SIGTERMs, so AlwaysOn → OnDemand sends the daemon
    a graceful `Shutdown` first; the fake's `onBootout` hook is where a test kills the daemon it stands in for, `onStart` (on `bootstrap`/`kickstart`) where it starts one — `setMode(AlwaysOn)` waits for an answer, so a test that expects it to succeed needs one.
- `test/support/fake-launchctl.ts` — a state-machine fake of the `launchctl` subcommands the daemon
  uses, including `print` exiting 113 for an unloaded job and `bootstrap` over a loaded one failing
  with errno 5.

## Why raw TS, why hand-built `MigrationMeta[]`

These sidecars ship as `bun build --compile` binaries, so the source `drizzle/` folder doesn't exist
at runtime and drizzle's folder-based `migrate()` helpers are unusable — including the ones shipped per
driver package (e.g. `drizzle-orm/effect-sqlite-bun`'s own `migrate()`), which call `readMigrationFiles`
under the hood and need a real `drizzle/` folder on disk. The fix: generate migrations normally, bundle
each migration's SQL into a TS module via Bun import attributes (`gen-migrations`), then build a
`MigrationMeta[]` from that embedded, pre-ordered `{ name, sql }[]` by hand and hand it to drizzle-orm's
public, driver-agnostic `migrate()` (`drizzle-orm/sqlite-core/effect`) — the one entry point that
accepts pre-read migrations instead of a folder path.

## Gotchas

- **`gen-migrations` only reads drizzle-kit 1.x's migrations layout — the pre-1.x layout is not
  supported at all, not even as a fallback.** Ordering has no journal to consult in the 1.x layout:
  `migration-layout.ts` sorts by migration directory name, safe lexicographically only because
  drizzle-kit's `<timestamp>_<tag>` names carry a fixed-width 14-digit UTC timestamp prefix (matches
  the guarantee drizzle-orm's own fs-based `readMigrationFiles` relies on,
  `node_modules/drizzle-orm/migrator.js`). A repo whose `drizzle/` still holds a `meta/_journal.json`
  needs `drizzle-kit up` before `gen-migrations` will read it — it fails fast with
  `LegacyMigrationsLayoutError` instead of misparsing the old layout.
- **`applyEmbeddedMigrations`'s `migrationsTable` defaults to `'__drizzle_migrations'`** (drizzle's own
  SQLite default), fine for single-lineage apps. Apps with more than one domain sharing a db file must
  pass an explicit per-domain name — drizzle decides "already applied" by migration *name*, checked
  against the set of names already recorded in that one bookkeeping table, sound as long as every
  migration's name is unique within the table, not guaranteed for two independently-generated bundles
  sharing one. This bug has shipped before (back when the check was timestamp-based rather than
  name-based): two domains defaulted to `__drizzle_migrations`, and whichever bundle was generated
  later, if applied first, made the other's genuinely-new migration look already-applied and silently
  skipped it. See `test/sqlite.test.ts`'s "distinct migrationsTables" test.
- **`@effect/platform-bun` releases in lockstep with core `effect`.** Both are `peerDependencies`
  (see `Stack`) — the consumer must pin `@effect/platform-bun` to the exact same `effect` version it
  installs. On any bump, re-check that
  `Command.Environment`'s member union in `effect/cli`'s `Command` still matches
  `BunServices`'s union in `@effect/platform-bun` — `src/cli.ts` relies on `BunServices.layer` fully
  satisfying what `Command.run` requires.
- **`drizzle-orm` and `effect` are version-coupled through drizzle's own internals, and it fails at run
  time rather than at typecheck.** drizzle-orm's `cache/core/cache-effect.ts` builds its errors with
  `effect`'s `Schema` tagged-error constructor, so a `drizzle-orm` built against a different `Schema` API
  than the installed `effect` leaves `tsc` clean and then throws
  (`Schema$1.TaggedErrorClass is not a function`) the moment `test/sqlite.test.ts` imports drizzle. Move
  the two together, and run the suite — not just `check:type` — to confirm a bump.
- **`drizzle-orm`/`drizzle-kit` are pinned to `1.0.0-rc.5-ab785fc`, a commit-suffixed build, on purpose.**
  It is the earliest published drizzle that targets the current `effect` `Schema` API; the newest *named*
  release, `1.0.0-rc.4`, still targets the pre-rc one. The declared peer range is `^1.0.0-rc.5`, which
  admits this snapshot, any later named `rc`, and `1.0.0` itself, while excluding `rc.4`. Drop the
  suffixed pin for the plain version once drizzle cuts a named `rc.5` or later.
- **Import `@effect/platform-bun` by subpath (`/BunServices`, `/BunRuntime`, `/BunFileSystem`), never the
  package root.** The root barrel evaluates every module including `BunHttpPlatform`, which reaches into
  `effect/http` internals that can move between releases; the subpaths touch a far narrower slice of
  `effect`, so a partial version skew surfaces as a type error rather than a throw at import time.
- `dbUse`/`DbError` (a query-result wrapper) and data-dir/path resolution are explicitly out of
  scope — apps resolve their own db paths and wrap their own queries.
- **`acquireSidecar`'s `isAlive` must resolve to `false` for anything short of a confirmed-alive
  answer** (timeout, connection refused, non-2xx) — never let a transport failure surface as a typed
  error through it. That's what keeps the liveness check the *only* way to tell "the owning process
  crashed" apart from "it's genuinely still running" (never a staleness heuristic — not the lock
  file's age, not a PID that might have been reused), and what keeps `acquireSidecar`'s own
  declared errors (`SidecarAlreadyRunning | LockAcquisitionFailed | SidecarTakeoverContested`) from silently widening. A
  `SIGKILL`'d owner's `sidecar.json` surviving on disk is the expected steady-state case, not a bug —
  the Tauri/Rust side hard-kills the sidecar child on app exit, so `releaseSidecar` never runs in
  prod; recovery only ever happens through the next boot's liveness check.
- **`isAlive` must confirm the recorded owner's `token`, not just that something answers on its
  port.** A dead sidecar's port can later be bound by an unrelated process; a port-only check reads
  that as a live owner and blocks startup with `SidecarAlreadyRunning` forever. The recorded
  handshake carries the token for exactly this — have the health-check endpoint return the token it
  was started with and compare.
- **Takeover clears a stale `sidecar.json` by rename-then-verify, never by removing the path.**
  Two contenders can judge the same stale owner dead; a by-path `remove` from the slower one would
  delete the faster one's freshly `wx`-created claim, and both would believe they own the dir.
  `clearJudgedOwner` renames the file to a private `sidecar.json.stale-<uuid>` (atomic — one
  contender gets any given inode), checks its token is still the one that was judged, and only then
  drops it; a mismatch means a newer claim was grabbed, so it is `link`ed back and re-evaluated
  through `isAlive`. If a third claimant already holds the path by then, it fails with
  `SidecarTakeoverContested` instead of guessing. `test/sidecar.test.ts`'s two-contenders-over-one-stale-owner test guards this; it
  loops 1000 rounds because the race fires ~1% of the time per round.
- **`sidecar.json` is created via `wx` and written in the same call** — claiming and publishing are
  one act, not two — so a concurrent reader can briefly observe an empty or partial file between
  `open()` and the write landing. `readHandshakeFile` retries through that window; a reader outside
  deskkit (e.g. the Rust side polling this file directly) must do the same — treat a parse failure as
  "keep polling," not as an error. `sidecar.json` also now disappears on a clean `releaseSidecar`,
  where before `sidecar.lock` and `sidecar.json` were separate and only the lock file was removed.
- **A test that needs real time to pass — `Effect.sleep`, or a `Schedule`-driven delay via
  `Effect.retry`/`Effect.repeat` — needs `it.live`, not `it.effect`.** `it.effect` runs against
  `TestClock`'s virtual time, which nothing advances unless the test explicitly does, so a delay
  inside a forked fiber just hangs until vitest's own timeout fires. See `test/sidecar.test.ts`'s
  `awaitSidecarHandshake` test, the only one so far that needs real time to pass for two fibers to
  interleave.
- **The `test` script is `bun --bun vitest run`, not plain `vitest run`.** `src/sqlite/client.ts`
  depends on `@effect/sql-sqlite-bun`, which imports `bun:sqlite`, so the suite only runs under Bun —
  but vitest's bin resolves via a `#!/usr/bin/env node` shebang, and plain `bun run test` hands the
  whole process tree, workers included, to the system Node.js. `--bun` keeps it on Bun. See
  `vitest.config.ts`'s top comment and its `bun-sql-text-import` plugin (works around Vite/rolldown not
  understanding Bun's `with { type: 'text' }` import attribute on the generated `.sql` imports).
- **`Bun` `socket.write` writes partially and doesn't buffer** — a 32 MiB write returned 8192.
  `port.ts` keeps an outbound queue: write until short, keep the remainder, flush from the `drain`
  handler. Writing through the socket directly drops the tail of any large message silently.
- **A `Duration` only survives the wire through `Schema.toCodecJson`.** `DaemonMode.jsonCodec` and
  `controlCodec` are `Schema.fromJsonString(Schema.toCodecJson(...))`; plain `Schema.fromJsonString(schema)`
  fails to decode an `OnDemand`'s `idleTimeout`. Any new control message or env value carrying a
  `Duration` goes through the same wrapper.
- **The `flock` fd is `FD_CLOEXEC` under Bun** (checked on Bun 1.5.0 through `child_process`), so a
  child the daemon spawns doesn't inherit the lock and keep it past the daemon's death. That is why
  `daemon.lock` is just an `openSync(path, 'a')` that's never closed or unlinked — the lock lives on the
  open file description, so the path only has to exist. Never `lockScoped` `daemon.lock`: closing the fd
  is what releases it. Two fds on the same file conflict even inside one process, which is how
  `tryLock` reports `LockHeld` to a second attempt in the same process.
- **`bootstrap` over a loaded job fails with errno 5, and `bootout` returns before the job is gone.**
  Every (re)load is `bootout` → poll `print` until it exits 113 → `bootstrap` (`launchd.ts`'s
  `reload`). Never bootstrap without awaiting the unload first. `bootout` of a job that isn't loaded
  exits 3 or 113 depending on the launchd version, so both are accepted.
- **`SubscriptionRef.modify` notifies subscribers even when the state is unchanged.** In `serve.ts`
  the idle timer restarts on every `lifecycle` change, so a connection that doesn't count (`'control'`
  intent, or a `Mismatch` reply) must only *read* it (`admit`), never `modify`; otherwise a `status`
  poll loop would keep resetting the idle clock.
- **Only `'app'` connections count as open.** `Hello.intent` is `'app'` or `'control'`; `status`,
  `setMode` and `Shutdown` senders dial as `'control'`, and a connection is counted only after an `Ok`
  reply. Dialing a status probe as `'app'` keeps an on-demand daemon alive for as long as it's polled.
- **A refused connection and a dead socket look alike on purpose.** A daemon that has decided to shut
  down closes new connections without a reply; the client sees EOF before `Ok`, treats it as
  "unreachable" and retries or spawns — the same path as a missing or refused socket. That's what
  makes an idle-exit race (connecting while the daemon is closing) invisible to callers; don't turn
  early EOF into an error.
- **Starting through launchd holds `control.lock` until the daemon answers.** `kickstart -k` on a job
  that is merely still booting kills it, so a second client must find the daemon up on its re-dial
  rather than kick it again. A plain spawn needs no such lock — `daemon.lock` already makes a duplicate
  exit. `setMode` and `connect` wait up to `controlLockTimeout` for it (the holder may be mid-replace).
- **The plist's bytes must be deterministic.** `plistMatches` compares the installed file to a fresh
  render as a string, which is how `setMode(alwaysOn)` knows it can leave a running daemon alone. That
  rests on sorted env keys and no inherited environment (`spawn.ts` and the plist use exactly
  `config.env` + `HOME` + `DESKKIT_DAEMON_MODE`). Don't fold the caller's `process.env` in. The plist is
  written `0600` (it embeds `env`, possibly secrets); launchd loads it fine as long as it isn't
  group/world-writable, and `DESKKIT_LAUNCHD_E2E=1` asserts that.
- **`Bun.listen({ unix })` creates the socket `0755`, and the socket path caps at 103 bytes** (macOS
  `sun_path` is 104 with the NUL). `ensureRuntimeDir` makes the dir `0700` before anything binds (and refuses a symlink, via `lstat`, so
  a squatter's `/tmp/<name>-<uid>` link can't redirect it; it only *tightens* an existing dir for the default
  location — `DaemonPaths.runtimeDirOverridden` — a caller-supplied one keeps its mode), and
  `resolvePaths` fails with `SocketPathTooLong` rather than letting `Bun.listen` fail obscurely.
- **A Bun socket `data` chunk is a reused buffer.** `port.ts` copies it (`new Uint8Array(chunk)`) before
  the frame decoder keeps or slices it, and `abort` settles the connection *before* `terminate()` since
  `terminate()` may fire the `close` handler synchronously and lose the failure reason.
- **An on-demand daemon that nobody has dialed yet waits `max(idleTimeout, startTimeout)`, not
  `idleTimeout`.** A daemon exists because a client is about to dial it, and that client polls for up
  to `startTimeout`; with a shorter idle timeout the daemon would exit just before the client arrives,
  and every respawn would lose the same race. The longer wait ends at the first admitted `'app'`
  connection (`Lifecycle.everServed` in `serve.ts`); after that it is plain `idleTimeout`.
- **`Daemon.make` must capture only `FileSystem`, `Path` and `Launchctl` from its context, never the
  whole thing.** `makeDaemon` picks them with `Context.pick`; capturing everything would re-provide a
  `Scope` from a caller that ran `Daemon.make` inside `Effect.scoped` to every `connect`, tying each
  connection to that outer scope instead of the caller's. Closing a `connect` scope would then no
  longer close the socket, so the daemon would never see the client leave and never idle out.
- **Hello's shape must stay decodable by protocol-1 daemons.** A daemon already running can never be
  changed, only replaced, and the replacement path starts with that old daemon decoding the new client's
  `Hello` and answering `Mismatch`. So `Hello.protocol` decodes any positive integer (not
  `Literal(1)`), `serve` answers `Mismatch` for a `protocol` other than `PROTOCOL_VERSION` regardless of
  `buildId`, and `Hello`'s other fields (`intent`, `buildId`, `buildTime`) and `Mismatch`'s shape stay as
  they are. Add fields to a future `Hello` only as ones a protocol-1 daemon ignores. A `Hello` that fails
  to decode closes the connection, which a client reads as an unreachable daemon and respawns over.
