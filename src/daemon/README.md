# daemon

A per-user background process that your app's clients (a CLI, a desktop app) talk to over a Unix
socket. Two apps that each needed one ended up hand-rolling the same four things: stop a second copy
from starting, start it when nobody's running, shut it down when nobody's using it, and deal with a
client and daemon that come from different builds. This module does those once, and hands you a
message-port-shaped object per connection to run your own RPC on.

Import from `deskkit/daemon`. It needs `effect` and `@effect/platform-bun` (the platform layer);
the module has no dependency on any RPC library.

## Two modes

A daemon is always in one of two modes, a tagged union exported as `DaemonMode`:

- **`OnDemand`** — started by the first client that asks for it, and exits once no client has been
  connected for `idleTimeout`. Nothing is installed on the machine. Until its first client connects,
  the wait is the longer of `idleTimeout` and `startTimeout`, so a daemon nobody dials can linger for
  up to `startTimeout`; a short `idleTimeout` would otherwise exit it before the client that started
  it gets to dial.
- **`AlwaysOn`** — installed as a macOS LaunchAgent: it starts at login, is restarted if it crashes,
  and never idles out.

```ts
import { DaemonMode } from 'deskkit/daemon';

DaemonMode.onDemand('10 minutes'); // any Effect Duration input; must be positive and finite
DaemonMode.alwaysOn;
```

There's no state file for the mode. A daemon is AlwaysOn exactly when its LaunchAgent plist exists;
an on-demand daemon's idle timeout lives in the running process. `connect` only ever starts
`OnDemand` daemons, so a client connecting can never install a LaunchAgent — that takes an explicit
`setMode(DaemonMode.alwaysOn)`.

## Define the daemon

`Daemon.make` takes everything that identifies the daemon and describes how to launch it. Wrap it in
a `Context.Service` so both the client and the daemon process get it from one place:

```ts
import * as BunServices from '@effect/platform-bun/BunServices';
import { Context, Layer } from 'effect';
import { Daemon } from 'deskkit/daemon';

export class AppDaemon extends Context.Service<AppDaemon>()('app/daemon', {
	make: Daemon.make({
		name: 'myapp',
		buildId: BUILD_ID, // equality: same id, same build
		buildTime: BUILD_TIME, // epoch ms; decides which of two builds is newer
		command: [process.execPath, 'serve'], // full absolute argv
		env: { PATH: '/usr/local/bin:/usr/bin:/bin' },
	}),
}) {
	static readonly layer = Layer.effect(AppDaemon, AppDaemon.make);
}
```

Both programs below provide `AppDaemon.layer` and `BunServices.layer`. The default paths are
rooted in the calling process's `HOME`, and that same `HOME` is handed to the daemon.

| Option | |
|---|---|
| `name` | Names the default paths and label. |
| `buildId`, `buildTime` | The build this process belongs to — see [Versions](#versions). |
| `command` | The argv that runs `serve`, used both to spawn an on-demand daemon and as the LaunchAgent's `ProgramArguments`. Use absolute paths, and never a `bunx`/`npx` cache path — it can vanish between runs. |
| `env` | The daemon's whole environment — see [Environment and working directory](#environment-and-working-directory). |
| `label` | The launchd label. Default `dev.<name>.daemon`. |
| `processType` | launchd `ProcessType` (`Background`, `Interactive`, …). Unset by default. |
| `startTimeout` | How long a client waits for a freshly started daemon to answer. It is also the slack added to `shutdownGrace` when waiting for an old daemon to exit or for `control.lock`. Default 15 seconds. |
| `shutdownGrace` | How long a shutting-down daemon lets `keepAwake` work finish before interrupting it. Default 30 seconds. |
| `paths` | `{ runtimeDir?, logFile?, launchAgentsDir? }` — see [Paths](#paths). |

`startTimeout` and `shutdownGrace` must be positive and finite, like `onDemand`'s `idleTimeout`; anything else is a defect (a thrown programmer error), not a typed failure.

`Daemon.make` fails with `SocketPathTooLong` when `<runtimeDir>/daemon.sock` is over 103 bytes, the
limit of a Unix socket path on macOS. Point `paths.runtimeDir` somewhere shorter.

## The daemon process

`serve` runs the daemon in the current process. It returns normally on idle exit, on a shutdown
request, or immediately if another daemon already serves the same runtime dir — so a duplicate
launch exits 0 rather than erroring. The one exception is an AlwaysOn process finding an OnDemand
daemon: it asks that one to shut down and takes over. `serve` installs no signal handlers; `BunRuntime.runMain` owns
SIGTERM.

```ts
import * as BunRuntime from '@effect/platform-bun/BunRuntime';
import { RPCHandler } from '@orpc/server/message-port';
import { Effect } from 'effect';

const handler = new RPCHandler(router);

const program = Effect.gen(function* () {
	const daemon = yield* AppDaemon;
	yield* daemon.serve({
		onConnection: (port) =>
			Effect.sync(() => handler.upgrade(port, { context: {} })),
	});
}).pipe(Effect.provide(AppDaemon.layer), Effect.provide(BunServices.layer));

BunRuntime.runMain(program);
```

`onConnection` runs once per client, after its handshake, with the port open. Return promptly —
attach listeners rather than running the session inside it; the connection's control messages
aren't read until it returns. App frames that arrive before a `message` listener is attached are
buffered without a cap, so attach one promptly (oRPC's `upgrade` does). A message listener that throws is reported through `reportError`, like on a
DOM `MessagePort`; the other listeners and later messages still get delivered.

The daemon reads its mode from the `DESKKIT_DAEMON_MODE` environment variable, which whoever
started it sets. To run it by hand during development, pass `serve({ mode, onConnection })`; the
option is only used when the variable is absent. With neither, `serve` fails with
`DaemonModeMissing`.

### Work that outlives its client

An on-demand daemon exits after `idleTimeout` with no connected client, even if a background job is
mid-run. Wrap the job in `keepAwake` to hold the daemon up while it runs:

```ts
yield* runJob.pipe(daemon.keepAwake);
```

On shutdown the daemon waits up to `shutdownGrace` for held work to finish, then interrupts it.

## The client

```ts
import { createORPCClient } from '@orpc/client';
import { RPCLink } from '@orpc/client/message-port';
import { Effect } from 'effect';
import { DaemonMode } from 'deskkit/daemon';

const program = Effect.gen(function* () {
	const daemon = yield* AppDaemon;
	const port = yield* daemon.connect({
		ifNotRunning: DaemonMode.onDemand('10 minutes'),
	});
	const client = createORPCClient<typeof router>(new RPCLink({ port }));
	// ...
}).pipe(Effect.scoped, Effect.provide(AppDaemon.layer), Effect.provide(BunServices.layer));
```

The port is tied to the surrounding scope: closing the scope closes the connection, and the
daemon's idle clock starts once the last connection is gone. `DaemonPort` is the two-event shape
oRPC's message-port adapters accept (`message` and `close`, plus `postMessage`); it carries
`string` and `Uint8Array`, with messages capped at 64 MiB (a bigger `postMessage` throws and sends
nothing).

`ifNotRunning` only matters when nothing answers, and only accepts `OnDemand`. Omit it and a stopped
daemon is `DaemonNotRunning`. If a LaunchAgent plist is installed, `connect` starts the daemon
through launchd instead of spawning it — which means AlwaysOn, whatever `ifNotRunning` says.

Waiting on a starting daemon ends in `DaemonStartTimeout`; waiting on a competing `connect`/`setMode` ends in
`ControlLockTimeout`, and waiting on an old daemon to exit in `DaemonStopTimeout`.
A client that spawns the daemon respawns a child that exits before the socket is up, but gives up
after the third such exit — once `daemon.lock` is free, i.e. no other daemon is booting — with a
`DaemonStartTimeout` carrying the last child's `exitCode` / `signal` (or, when the program couldn't be launched at all — ENOENT, EACCES — the spawn error as `cause`), instead of waiting out `startTimeout`.

deskkit doesn't depend on oRPC; the snippets are typechecked against `@orpc/client` and
`@orpc/server` 2.0.0-beta.21.

## Status and mode

```ts
const status = yield* daemon.status;
// { installed: boolean, loaded: boolean, running: Option<{ pid, buildId, buildTime, mode }> }

yield* daemon.setMode(DaemonMode.alwaysOn);
yield* daemon.setMode(DaemonMode.onDemand('30 minutes'));
```

`status` reports and never repairs. `installed` is whether the plist file exists, `loaded` whether
launchd has the job (always `false` off macOS, where there is no launchd), and `running` whether anything answers on the socket (a daemon of a different
build still answers, with its own pid, build and mode). Probing never keeps an on-demand daemon
awake.

`setMode` is client-only: called from inside the process that's running `serve` through the same
`Daemon`, it fails with `SetModeInsideDaemon`. What it does depends on where the daemon is:

| Target | Effect |
|---|---|
| `AlwaysOn` | Writes the plist, stops any running daemon, then loads the job into launchd and waits up to `startTimeout` for it to answer (`DaemonStartTimeout` if it doesn't). A daemon already AlwaysOn under an identical plist is left alone. macOS only — elsewhere `UnsupportedPlatform`. |
| `OnDemand`, on-demand daemon running | Sends the new timeout to the running daemon. Same pid, no dropped clients, and the idle clock restarts under the new timeout. |
| `OnDemand`, from AlwaysOn | Shuts a running daemon down first (`Shutdown`, so `keepAwake` work gets `shutdownGrace`), then unloads the job and deletes the plist; if a daemon was running, starts a fresh unmanaged on-demand one with the new timeout. |
| `OnDemand`, nothing running or installed | Does nothing. The timeout reaches the daemon through the next `connect`'s `ifNotRunning`. |

**Switching between AlwaysOn and OnDemand restarts the daemon.** That drops every connected client
and interrupts `keepAwake` work once `shutdownGrace` runs out. Only OnDemand → OnDemand is live: a `SetMode` message that
reaches an AlwaysOn daemon is ignored (and logged), since a launchd-managed daemon that idle-exits
cleanly isn't restarted.

`setMode` and the `connect` paths that restart a daemon serialize on `control.lock`, and keep it until the new daemon answers — a client that got in earlier would find a booting daemon refusing connections, take it for dead, and `kickstart -k` it.

## Environment and working directory

The daemon doesn't inherit its launcher's environment, in either mode — otherwise the LaunchAgent's
contents would depend on whichever shell last ran `setMode`, and an on-demand daemon would behave
differently from an AlwaysOn one. Its environment is exactly `env`, plus `HOME` (copied from the
client) and `DESKKIT_DAEMON_MODE` (both override a same-named key in `env`). **A daemon that
shells out needs `PATH` in `env`** — there's none to inherit.

`env` is written into the LaunchAgent plist (which can't hold a NUL or other XML-forbidden characters — see `InvalidLaunchdValue`), so the plist is created `0600` (launchd only requires that it not be
group- or world-writable); a secret in `env` isn't readable by other users.

The working directory is the runtime dir in both modes. stdout and stderr are appended to the log
file, which is never rotated.

## Paths

Each default is overridable through `paths` (`runtimeDir`, `logFile`, `launchAgentsDir`).

| | macOS | Linux |
|---|---|---|
| Runtime dir | `~/Library/Application Support/<name>/run/` | `$XDG_RUNTIME_DIR/<name>/`, else `/tmp/<name>-<uid>/` |
| Log file | `~/Library/Logs/<name>/daemon.log` | `$XDG_STATE_HOME/<name>/daemon.log`, else `~/.local/state/<name>/daemon.log` |
| LaunchAgents dir | `~/Library/LaunchAgents/` (plist: `<label>.plist`) | — |

The runtime dir holds three files: `daemon.sock`; `daemon.lock`, held by the daemon for as long as
it lives (so a crash frees it, with no stale-lock detection); and `control.lock`, held briefly by
clients that restart or reconfigure the daemon. The module creates the runtime dir `0700`. It also tightens an existing one it owns with looser
permissions, so the socket is never reachable by other users — but only the default location. A
`paths.runtimeDir` you supply keeps its permissions if it already exists (you may have shared it on
purpose; a missing one is still created `0700`). Either way `serve` sets `daemon.sock` itself to `0600` once it is listening — the socket does no peer authentication, so in a shared directory the file mode is the only gate. A directory owned by someone else, or a symlink (even to a directory of yours), is `UnsafeRuntimeDir`, default or not. The log file's directory is created before
any spawn or launchd load.

## Versions

Every handshake carries the client's `buildId` and `buildTime`. Same `buildId` is a match. When
they differ:

- **The client's `buildTime` is strictly newer**: it replaces the daemon, once per `connect`, under
  `control.lock` — so of several newer clients that arrive together, only the first restarts it. The
  daemon keeps its mode. An on-demand daemon is shut down and respawned with the same idle timeout;
  an AlwaysOn one has its plist rewritten with this client's `command` and is reloaded. This happens
  with or without `ifNotRunning`, and drops the old daemon's clients.
- **Otherwise** (an older or equal `buildTime`): `DaemonBuildMismatch { client, daemon }`, with the
  daemon untouched.
- **A replacement that still doesn't match** is also `DaemonBuildMismatch`, never a second restart.

The handshake also carries a wire `protocol` number (currently 1). A daemon decodes any positive-integer
`protocol` and answers `Mismatch` to one other than its own, whatever the `buildId` — so a client from
a future protocol, which by then has a newer `buildTime`, replaces it through the path above instead of
finding a daemon that looks unreachable. Hello's shape is what lets daemons that are already installed be
replaced later, so it can't change incompatibly.

## Limits

- **AlwaysOn is macOS-only.** Elsewhere `setMode(alwaysOn)` fails with `UnsupportedPlatform`;
  there's no systemd support.
- **The lock uses `flock` through `bun:ffi`**, so the module runs under Bun only, and on Linux only
  against glibc (`libc.so.6`).
- **A crashed AlwaysOn daemon can take about 10 seconds to come back**; launchd throttles restarts.
- **`SIGKILL` leaves the socket file behind.** That's expected: the next `serve` removes it once it
  holds `daemon.lock`.

### Linux

On-demand mode works on Linux: the on-demand end-to-end suite passes there (11/11 in the `oven/bun`
Docker image, Bun 1.5.0). `connect`, `serve`, `status` and `setMode(onDemand)` don't touch launchd
(`status` reports `installed: false, loaded: false`); only AlwaysOn needs macOS.

## Errors

All are `Schema.TaggedError`s exported from `deskkit/daemon`.

| Error | When |
|---|---|
| `DaemonNotRunning` | `connect` with no `ifNotRunning` and nothing answering. |
| `DaemonStartTimeout` | A started daemon never answered within `startTimeout`, or its spawned children exited three times first (the last one's `exitCode` / `signal`, or the spawn error as `cause`, attached). |
| `DaemonStopTimeout` | An old daemon was still running after `shutdownGrace` + 5 seconds + `startTimeout`; carries that `timeout`. |
| `ControlLockTimeout` | `control.lock` stayed held for that plus another `startTimeout`; carries that `timeout`. |
| `DaemonBuildMismatch` | See [Versions](#versions). |
| `HandshakeError` | A peer answered the handshake wrongly or took over 5 seconds. |
| `InvalidLaunchdValue` | `setMode(alwaysOn)` found a character XML 1.0 can't carry (a control character other than tab/LF/CR, U+FFFE/U+FFFF, a lone surrogate) in the label, `command`, `env`, `processType` or a path; names the offending key (`command[1]`, `env.TOKEN`) and the code point. Raised before the plist is written or any daemon is stopped. |
| `LaunchctlError` | `launchctl` failed to run or exited unexpectedly. |
| `UnsupportedPlatform` | AlwaysOn off macOS, or a platform the paths can't be resolved for. |
| `SocketPathTooLong` | See [define the daemon](#define-the-daemon). |
| `UnsafeRuntimeDir`, `DaemonFileError` | The runtime dir isn't safe to use, or a filesystem operation on a daemon-owned path failed. |
| `DaemonModeMissing` | `serve` with neither `DESKKIT_DAEMON_MODE` nor a `mode` option. |
| `SetModeInsideDaemon` | `setMode` from the process that's serving. |
| `LockTimeout`, `LockFileError` | `serve` couldn't get `daemon.lock` within `shutdownGrace` + 5 seconds + `startTimeout` (the longest a draining incumbent holds it), or couldn't open the lock file. |
