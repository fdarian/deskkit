import { Effect, Exit, Option, Ref, Schedule, Scope } from 'effect';
import type { DaemonConfig } from './config.ts';
import type * as DaemonMode from './DaemonMode.ts';
import {
	type BuildInfo,
	DaemonBuildMismatch,
	DaemonNotRunning,
	DaemonStartTimeout,
} from './errors.ts';
import { DaemonUnreachable, dial } from './handshake.ts';
import {
	jobPid,
	kickstartLoading,
	installed as plistInstalled,
} from './launchd.ts';
import {
	controlLockTimeout,
	mapControlLockErrors,
	mapLockFileErrors,
	shutdownAndWait,
} from './lifecycle.ts';
import {
	LOCK_RETRY_INTERVAL,
	lockScoped,
	releaseLock,
	tryLock,
} from './lock.ts';
import { applyMode } from './mode.ts';
import { ensureLogDir, ensureRuntimeDir } from './paths.ts';
import type { DaemonConnection } from './port.ts';
import type { Mismatch } from './protocol.ts';
import { type SpawnedDaemon, spawnDetached } from './spawn.ts';

export interface ConnectOptions {
	/**
	 * Only consulted when nothing is running: start an unmanaged on-demand
	 * daemon with this mode. A connect never installs a LaunchAgent, hence
	 * `OnDemand` only. Omitted: nothing running is `DaemonNotRunning`.
	 */
	readonly ifNotRunning?: DaemonMode.OnDemand | undefined;
}

type Answer =
	| { readonly _tag: 'Up'; readonly connection: DaemonConnection }
	| { readonly _tag: 'Mismatch'; readonly reply: Mismatch };

/** Whatever started the daemon being waited for; all `awaitUp` needs is whether it died. */
type Starter = Pick<SpawnedDaemon, 'exit'>;

/** launchd restarts a managed daemon itself; there is no child of ours to watch. */
const managedStarter: Starter = { exit: Effect.succeedNone };

const buildOf = (reply: Mismatch): BuildInfo => ({
	buildId: reply.buildId,
	buildTime: reply.buildTime,
});

/**
 * One handshake with intent `'app'`. An `Ok` connection stays open for the
 * life of `scope`; a `Mismatch` one is closed at once, since the daemon has
 * nothing more to say to it.
 */
const attemptDial = (config: DaemonConfig, scope: Scope.Scope) =>
	Effect.gen(function* () {
		const attempt = yield* Scope.fork(scope);
		const dialed = yield* dial(
			config.paths.socketPath,
			config.build,
			'app',
		).pipe(
			Scope.provide(attempt),
			Effect.onError((cause) => Scope.close(attempt, Exit.failCause(cause))),
		);
		if (dialed.reply._tag === 'Ok') {
			return { _tag: 'Up', connection: dialed.connection } satisfies Answer;
		}
		yield* Scope.close(attempt, Exit.void);
		return { _tag: 'Mismatch', reply: dialed.reply } satisfies Answer;
	});

/** A plist on disk means launchd owns the daemon: start it there, not as a stray child. */
const startDaemon = (config: DaemonConfig, mode: DaemonMode.OnDemand) =>
	Effect.gen(function* () {
		if (!(yield* plistInstalled(config.paths.plistPath))) {
			return yield* spawnDetached(config, mode);
		}
		// A job with a pid whose socket refuses is wedged; plain kickstart
		// would leave it alone.
		const pid = yield* jobPid(config.label);
		yield* ensureRuntimeDir(config.paths);
		yield* ensureLogDir(config.paths);
		yield* kickstartLoading(config.label, config.paths.plistPath, {
			kill: Option.isSome(pid),
		});
		return managedStarter;
	});

const backoff = Schedule.min([
	Schedule.exponential('20 millis'),
	Schedule.spaced('250 millis'),
]);

/** Children that may exit with no socket before `awaitUp` stops respawning. */
const MAX_EXITED_STARTERS = 3;

/**
 * Dials until something answers, for up to `startTimeout`. A starter that
 * has exited while the socket is still dead is replaced with `respawn`, until
 * `MAX_EXITED_STARTERS` of them have: a binary that exits at once would
 * otherwise be respawned on every backoff tick. Refusals and early closes are
 * the normal sound of a daemon that is still booting or on its way out, so
 * both are retried alike.
 */
const awaitUp = <E, R>(
	config: DaemonConfig,
	scope: Scope.Scope,
	first: Starter,
	respawn: Effect.Effect<Starter, E, R>,
) =>
	Effect.gen(function* () {
		const starter = yield* Ref.make(first);
		const exitedStarters = yield* Ref.make(0);
		const respawnIfExited = Effect.gen(function* () {
			const exit = yield* (yield* Ref.get(starter)).exit;
			if (Option.isNone(exit)) return;
			const exitedCount = yield* Ref.updateAndGet(exitedStarters, (n) => n + 1);
			if (exitedCount >= MAX_EXITED_STARTERS) {
				// A child that lost `daemon.lock` exits cleanly while the winner is
				// still booting; only a free lock means no daemon is on its way.
				const free = yield* tryLock(config.paths.daemonLockPath).pipe(
					Effect.flatMap(releaseLock),
					Effect.as(true),
					Effect.catchTag('LockHeld', () => Effect.succeed(false)),
					mapLockFileErrors,
				);
				if (!free) return;
				return yield* new DaemonStartTimeout({
					startTimeout: config.startTimeout,
					exitCode: exit.value.code,
					signal: exit.value.signal,
					cause: exit.value.error,
				});
			}
			yield* Ref.set(starter, yield* respawn);
		});
		return yield* attemptDial(config, scope).pipe(
			Effect.tapErrorTag('DaemonUnreachable', () => respawnIfExited),
			Effect.retry({
				schedule: backoff.pipe(
					Schedule.upTo({ duration: config.startTimeout }),
				),
				while: (error) => error instanceof DaemonUnreachable,
			}),
			Effect.catchTag('DaemonUnreachable', () =>
				Effect.fail(
					new DaemonStartTimeout({ startTimeout: config.startTimeout }),
				),
			),
		);
	});

const startThenAwait = (
	config: DaemonConfig,
	scope: Scope.Scope,
	mode: DaemonMode.OnDemand,
) =>
	Effect.gen(function* () {
		const starter = yield* startDaemon(config, mode);
		return yield* awaitUp(config, scope, starter, startDaemon(config, mode));
	});

/**
 * Starting through launchd happens under `control.lock`, held until the
 * daemon answers: `kickstart -k` on a job that is merely still booting would
 * kill it, so a client that lost the race must find the daemon up on its
 * re-dial rather than kill it. Spawning needs no lock: the daemon's own
 * `daemon.lock` already makes a duplicate exit.
 */
const startAndAwait = (
	config: DaemonConfig,
	scope: Scope.Scope,
	mode: DaemonMode.OnDemand,
) =>
	Effect.gen(function* () {
		if (!(yield* plistInstalled(config.paths.plistPath))) {
			return yield* startThenAwait(config, scope, mode);
		}
		yield* ensureRuntimeDir(config.paths);
		return yield* Effect.scoped(
			Effect.gen(function* () {
				yield* lockScoped(
					config.paths.controlLockPath,
					LOCK_RETRY_INTERVAL,
					controlLockTimeout(config),
				).pipe(mapControlLockErrors);
				const current = yield* attemptDial(config, scope).pipe(
					Effect.asSome,
					Effect.catchTag('DaemonUnreachable', () => Effect.succeedNone),
				);
				if (Option.isSome(current)) return current.value;
				return yield* startThenAwait(config, scope, mode);
			}),
		);
	});

const requireNewer = (config: DaemonConfig, daemon: Mismatch) =>
	Effect.gen(function* () {
		if (config.build.buildTime > daemon.buildTime) return;
		return yield* new DaemonBuildMismatch({
			client: config.build,
			daemon: buildOf(daemon),
		});
	});

/** Replaces the daemon with one of this client's build, keeping its mode. */
const restartDaemon = (config: DaemonConfig, mode: DaemonMode.DaemonMode) =>
	mode._tag === 'AlwaysOn'
		? applyMode(config, mode, { restart: true }).pipe(Effect.as(managedStarter))
		: shutdownAndWait(config).pipe(Effect.andThen(spawnDetached(config, mode)));

const respawnKeepingMode = (
	config: DaemonConfig,
	mode: DaemonMode.DaemonMode,
) =>
	mode._tag === 'AlwaysOn'
		? Effect.succeed(managedStarter)
		: spawnDetached(config, mode);

/**
 * The one replacement a `connect` is allowed. Under `control.lock`, so that
 * of several newer clients that all saw the old daemon only the first
 * restarts it; the rest find it already `Ok` on re-handshake. The lock is
 * held until the new daemon answers, not just until it is started: a client
 * that got in earlier would find a booting daemon refusing connections, take
 * it for dead, and `kickstart -k` it.
 */
const replaceDaemon = (
	config: DaemonConfig,
	scope: Scope.Scope,
	seen: Mismatch,
	options: ConnectOptions,
) =>
	Effect.gen(function* () {
		yield* requireNewer(config, seen);
		yield* ensureRuntimeDir(config.paths);
		const answer = yield* Effect.scoped(
			Effect.gen(function* () {
				yield* lockScoped(
					config.paths.controlLockPath,
					LOCK_RETRY_INTERVAL,
					controlLockTimeout(config),
				).pipe(mapControlLockErrors);
				const current = yield* attemptDial(config, scope).pipe(
					Effect.asSome,
					Effect.catchTag('DaemonUnreachable', () => Effect.succeedNone),
				);
				if (Option.isNone(current)) {
					// It exited between the two handshakes.
					if (options.ifNotRunning === undefined) {
						return yield* new DaemonNotRunning();
					}
					const mode = options.ifNotRunning;
					return yield* awaitUp(
						config,
						scope,
						yield* startDaemon(config, mode),
						startDaemon(config, mode),
					);
				}
				if (current.value._tag === 'Up') return current.value;
				yield* requireNewer(config, current.value.reply);
				const mode = current.value.reply.mode;
				return yield* awaitUp(
					config,
					scope,
					yield* restartDaemon(config, mode),
					respawnKeepingMode(config, mode),
				);
			}),
		);
		if (answer._tag === 'Up') return answer;
		return yield* new DaemonBuildMismatch({
			client: config.build,
			daemon: buildOf(answer.reply),
		});
	});

/**
 * Connects to the daemon, starting it first when `ifNotRunning` says to.
 * The connection (an `'app'` one, counted by the daemon) lasts as long as the
 * surrounding scope. A build mismatch is resolved at most once, and only in
 * the direction of the newer build.
 */
export const connect = (config: DaemonConfig, options: ConnectOptions = {}) =>
	Effect.gen(function* () {
		const scope = yield* Effect.scope;
		const first = yield* attemptDial(config, scope).pipe(
			Effect.catchTag('DaemonUnreachable', () =>
				Effect.gen(function* () {
					if (options.ifNotRunning === undefined) {
						return yield* new DaemonNotRunning();
					}
					return yield* startAndAwait(config, scope, options.ifNotRunning);
				}),
			),
		);
		const answer =
			first._tag === 'Up'
				? first
				: yield* replaceDaemon(config, scope, first.reply, options);
		yield* answer.connection.openApp;
		return answer.connection.port;
	});
