import {
	Config,
	Deferred,
	Duration,
	Effect,
	FiberSet,
	FileSystem,
	Latch,
	Option,
	Queue,
	Ref,
	Schedule,
	Stream,
	SubscriptionRef,
} from 'effect';
import {
	type DaemonConfig,
	daemonExitTimeout,
	INTERRUPTED_HOLDS_UNWIND,
} from './config.ts';
import * as DaemonMode from './DaemonMode.ts';
import {
	DaemonFileError,
	DaemonModeMissing,
	type UnsafeRuntimeDir,
	type UnsupportedPlatform,
} from './errors.ts';
import {
	awaitHello,
	dial,
	type HandshakeReply,
	probe,
	sendReply,
} from './handshake.ts';
import {
	type HeldLock,
	LOCK_RETRY_INTERVAL,
	type LockFileError,
	LockTimeout,
	lockWithRetry,
	releaseLock,
	tryLock,
} from './lock.ts';
import { ensureRuntimeDir } from './paths.ts';
import {
	type DaemonConnection,
	type DaemonPort,
	type DaemonSocketData,
	daemonSocketHandlers,
} from './port.ts';
import { type ControlMessage, PROTOCOL_VERSION, Shutdown } from './protocol.ts';

/**
 * Per `Daemon.make` instance, shared by `serve` and `keepAwake` (and, via
 * `serving`, by `setMode`'s `SetModeInsideDaemon` check).
 */
export interface ServeState {
	/** True from the start of `serve` until it returns. */
	readonly serving: Ref.Ref<boolean>;
	/** Live `keepAwake` scopes. Counting outside `serve` is harmless. */
	readonly holds: SubscriptionRef.SubscriptionRef<number>;
	/** Opened by a shutting-down `serve` once `shutdownGrace` ran out; closed again when it returns. */
	readonly interruptHolds: Latch.Latch;
}

export const makeServeState: Effect.Effect<ServeState> = Effect.gen(
	function* () {
		return {
			serving: yield* Ref.make(false),
			holds: yield* SubscriptionRef.make(0),
			interruptHolds: yield* Latch.make(false),
		};
	},
);

/**
 * Keeps an OnDemand daemon from idling out while `self` runs, and defers
 * shutdown for up to `shutdownGrace`, after which `self` is interrupted.
 */
export const keepAwake =
	(state: ServeState) =>
	<A, E, R>(self: Effect.Effect<A, E, R>): Effect.Effect<A, E, R> =>
		Effect.acquireUseRelease(
			SubscriptionRef.update(state.holds, (holds) => holds + 1),
			() =>
				Effect.raceFirst(
					self,
					state.interruptHolds.await.pipe(Effect.andThen(Effect.interrupt)),
				),
			() => SubscriptionRef.update(state.holds, (holds) => holds - 1),
		);

export interface ServeOptions<R> {
	/**
	 * Called once per connection that handshook `Ok`, with its port already
	 * open. Should return promptly (attach listeners, don't run the session):
	 * the connection's control messages aren't read until it does.
	 */
	readonly onConnection: (port: DaemonPort) => Effect.Effect<void, never, R>;
	/** Only used when `DESKKIT_DAEMON_MODE` is absent, for running a daemon by hand. */
	readonly mode?: DaemonMode.DaemonMode | undefined;
}

export type ServeError =
	| Config.ConfigError
	| DaemonModeMissing
	| DaemonFileError
	| UnsafeRuntimeDir
	| UnsupportedPlatform
	| LockFileError
	| LockTimeout;

const resolveMode = (fallback: DaemonMode.DaemonMode | undefined) =>
	Effect.gen(function* () {
		const fromEnv = yield* Config.schema(
			DaemonMode.jsonCodec,
			DaemonMode.envVar,
		).pipe(Config.option);
		if (Option.isSome(fromEnv)) return fromEnv.value;
		if (fallback !== undefined) return fallback;
		return yield* new DaemonModeMissing();
	});

/** Asks a running daemon to shut down; whatever it answers (or doesn't) is fine, `lockWithRetry` is the real wait. */
const displaceIncumbent = (config: DaemonConfig) =>
	dial(config.paths.socketPath, config.build, 'control').pipe(
		Effect.flatMap((dialed) =>
			dialed.connection.sendControl(new Shutdown()).pipe(Effect.orDie),
		),
		Effect.catchTags({
			DaemonUnreachable: () => Effect.void,
			HandshakeError: (error) =>
				Effect.logWarning('incumbent daemon did not handshake', error),
		}),
		Effect.scoped,
	);

const incumbentOf = (config: DaemonConfig) =>
	probe(config).pipe(
		Effect.catchTag('HandshakeError', (error) =>
			Effect.logWarning('socket answered without a handshake', error).pipe(
				Effect.as(Option.none<HandshakeReply>()),
			),
		),
	);

/**
 * `None` when another daemon should keep the dir and this process should
 * simply return: a duplicate, or an OnDemand one up against anything. Only an
 * AlwaysOn process displaces an OnDemand incumbent.
 *
 * A held lock whose owner isn't answering yet is most likely a daemon still
 * binding its socket, so the lock is re-attempted and the incumbent re-probed
 * until one of them gives an answer, rather than waiting on the lock alone.
 */
const claimDaemonLock = (config: DaemonConfig, mode: DaemonMode.DaemonMode) => {
	const path = config.paths.daemonLockPath;
	const exitTimeout = daemonExitTimeout(config);
	const waitForLock = lockWithRetry(
		path,
		LOCK_RETRY_INTERVAL,
		exitTimeout,
	).pipe(Effect.map(Option.some));
	const attempt = tryLock(path).pipe(
		Effect.map(Option.some),
		Effect.catchTag('LockHeld', (held) =>
			Effect.gen(function* () {
				const incumbent = yield* incumbentOf(config);
				if (Option.isNone(incumbent)) return yield* held;
				if (
					mode._tag === 'AlwaysOn' &&
					incumbent.value.mode._tag === 'OnDemand'
				) {
					yield* displaceIncumbent(config);
					return yield* waitForLock;
				}
				return Option.none<HeldLock>();
			}),
		),
	);
	return attempt.pipe(
		Effect.retry({
			schedule: Schedule.spaced(LOCK_RETRY_INTERVAL).pipe(
				Schedule.upTo({ duration: exitTimeout }),
			),
			while: (error) => error._tag === 'LockHeld',
		}),
		Effect.catchTag('LockHeld', (held) =>
			Effect.fail(new LockTimeout({ path: held.path, timeout: exitTimeout })),
		),
	);
};

interface Lifecycle {
	/** Connections that handshook `Ok` and are still open. */
	readonly open: number;
	/** Set once shutdown is decided; from then on nothing is admitted. */
	readonly closing: boolean;
	/** Whether any app connection has ever been admitted. */
	readonly everServed: boolean;
}

type Admission = 'refused' | 'counted' | 'uncounted';

/**
 * One atomic step covering "is the daemon closing" and "count this
 * connection", so a connection can't be admitted after the idle exit decided
 * there was nobody left.
 */
const admit = (
	lifecycle: SubscriptionRef.SubscriptionRef<Lifecycle>,
	counts: boolean,
): Effect.Effect<Admission> => {
	// `modify` notifies subscribers even when the state is unchanged, which
	// would restart the idle timer, so connections that don't count only read.
	if (!counts) {
		return SubscriptionRef.get(lifecycle).pipe(
			Effect.map((state) => (state.closing ? 'refused' : 'uncounted')),
		);
	}
	return SubscriptionRef.modify(
		lifecycle,
		(state): readonly [Admission, Lifecycle] =>
			state.closing
				? ['refused', state]
				: ['counted', { ...state, open: state.open + 1, everServed: true }],
	);
};

/** Whether idle exit should proceed: nobody connected, nothing held, not already closing. */
const claimIdleExit = (
	lifecycle: SubscriptionRef.SubscriptionRef<Lifecycle>,
	state: ServeState,
) =>
	SubscriptionRef.modify(
		lifecycle,
		(current): readonly [boolean, Lifecycle] => {
			if (
				current.open === 0 &&
				!current.closing &&
				SubscriptionRef.getUnsafe(state.holds) === 0
			) {
				return [true, { ...current, closing: true }];
			}
			return [false, current];
		},
	);

const runDaemon = <R>(
	config: DaemonConfig,
	state: ServeState,
	mode: DaemonMode.DaemonMode,
	onConnection: ServeOptions<R>['onConnection'],
) =>
	Effect.gen(function* () {
		const fs = yield* FileSystem.FileSystem;
		const socketPath = config.paths.socketPath;
		const lifecycle = yield* SubscriptionRef.make<Lifecycle>({
			open: 0,
			closing: false,
			everServed: false,
		});
		const modeRef = yield* SubscriptionRef.make(mode);
		const stopRequested = yield* Deferred.make<void>();
		const connections = yield* FiberSet.make();

		yield* fs.remove(socketPath, { force: true }).pipe(
			Effect.mapError(
				(cause) =>
					new DaemonFileError({
						path: socketPath,
						operation: 'remove stale socket',
						cause,
					}),
			),
		);

		const incoming = yield* Queue.unbounded<DaemonConnection>();
		const listener = yield* Effect.acquireRelease(
			Effect.try({
				try: () =>
					Bun.listen({
						unix: socketPath,
						data: undefined as DaemonSocketData,
						socket: daemonSocketHandlers((connection) => {
							Queue.offerUnsafe(incoming, connection);
						}),
					}),
				catch: (cause) =>
					new DaemonFileError({
						path: socketPath,
						operation: 'listen',
						cause,
					}),
			}),
			(bound) => Effect.sync(() => bound.stop(true)),
		);
		// Bun creates the socket per the umask, and it has no peer auth: in a
		// caller-supplied runtime dir that others can enter, the mode is the
		// only gate.
		yield* fs.chmod(socketPath, 0o600).pipe(
			Effect.mapError(
				(cause) =>
					new DaemonFileError({
						path: socketPath,
						operation: 'chmod socket',
						cause,
					}),
			),
		);

		const beginStop = Effect.andThen(
			SubscriptionRef.update(lifecycle, (current) => ({
				...current,
				closing: true,
			})),
			Deferred.succeed(stopRequested, undefined),
		);

		const handleControl = (message: ControlMessage) => {
			switch (message._tag) {
				case 'Shutdown':
					return beginStop;
				case 'SetMode':
					// A launchd-managed daemon that idle-exits 0 isn't restarted, so
					// the wire can't talk an AlwaysOn daemon into OnDemand; leaving
					// AlwaysOn goes through `setMode`, which restarts it.
					return SubscriptionRef.modify(
						modeRef,
						(current): readonly [boolean, DaemonMode.DaemonMode] =>
							current._tag === 'AlwaysOn'
								? [false, current]
								: [true, message.mode],
					).pipe(
						Effect.flatMap((applied) =>
							applied
								? Effect.void
								: Effect.logWarning('ignoring SetMode: daemon is AlwaysOn'),
						),
					);
				default:
					return Effect.void;
			}
		};

		const handleConnection = (connection: DaemonConnection) =>
			Effect.gen(function* () {
				const hello = yield* awaitHello(connection);
				const verdict =
					hello.protocol === PROTOCOL_VERSION &&
					hello.buildId === config.build.buildId
						? 'Ok'
						: 'Mismatch';
				yield* Effect.acquireUseRelease(
					admit(lifecycle, verdict === 'Ok' && hello.intent === 'app'),
					(admission) =>
						Effect.gen(function* () {
							if (admission === 'refused') return;
							yield* sendReply(connection, verdict, {
								pid: process.pid,
								build: config.build,
								mode: yield* SubscriptionRef.get(modeRef),
							});
							if (admission === 'counted') {
								yield* connection.openApp;
								yield* onConnection(connection.port);
							}
							yield* Stream.fromQueue(connection.control).pipe(
								Stream.runForEach(handleControl),
							);
						}),
					(admission) =>
						admission === 'counted'
							? SubscriptionRef.update(lifecycle, (current) => ({
									...current,
									open: current.open - 1,
								}))
							: Effect.void,
				);
			}).pipe(
				Effect.catchTag('HandshakeError', (error) =>
					Effect.logDebug('connection dropped during handshake', error),
				),
				Effect.ensuring(connection.close),
			);

		yield* Effect.forkScoped(
			Stream.fromQueue(incoming).pipe(
				Stream.runForEach((connection) =>
					FiberSet.run(connections, handleConnection(connection)),
				),
			),
		);

		// A daemon exists because a client is on its way to dial it, and that
		// client polls for up to `startTimeout`. Until the first connection, an
		// idle timeout shorter than that would let the daemon exit just before
		// the client arrives, and each respawn would lose the same race.
		const idleDeadline = (
			idleTimeout: Duration.Duration,
			everServed: boolean,
		) =>
			everServed ? idleTimeout : Duration.max(idleTimeout, config.startTimeout);

		// `switchMap` drops the pending sleep whenever any input changes, so the
		// timer only ever measures an unbroken idle stretch under the latest mode.
		yield* Effect.forkScoped(
			Stream.zipLatestAll(
				SubscriptionRef.changes(lifecycle),
				SubscriptionRef.changes(state.holds),
				SubscriptionRef.changes(modeRef),
			).pipe(
				Stream.switchMap(([life, holds, currentMode]) =>
					currentMode._tag === 'OnDemand' &&
					life.open === 0 &&
					!life.closing &&
					holds === 0
						? Stream.fromEffect(
								Effect.sleep(
									idleDeadline(currentMode.idleTimeout, life.everServed),
								),
							)
						: Stream.empty,
				),
				Stream.runForEach(() =>
					claimIdleExit(lifecycle, state).pipe(
						Effect.flatMap((claimed) =>
							claimed
								? Deferred.succeed(stopRequested, undefined)
								: Effect.void,
						),
					),
				),
			),
		);

		yield* Deferred.await(stopRequested);
		yield* Effect.logInfo('daemon shutting down');

		yield* Effect.sync(() => listener.stop());

		const holdsDrained = SubscriptionRef.changes(state.holds).pipe(
			Stream.filter((holds) => holds === 0),
			Stream.runHead,
		);
		const drainedInGrace = yield* holdsDrained.pipe(
			Effect.timeoutOption(config.shutdownGrace),
		);
		if (Option.isNone(drainedInGrace)) {
			yield* Effect.logWarning(
				'shutdown grace over, interrupting keepAwake work',
			);
			yield* state.interruptHolds.open;
			yield* holdsDrained.pipe(Effect.timeoutOption(INTERRUPTED_HOLDS_UNWIND));
		}

		yield* FiberSet.clear(connections);
	}).pipe(Effect.ensuring(state.interruptHolds.close));

/**
 * Runs the daemon in this process and returns normally on idle exit,
 * `Shutdown`, or when another daemon already owns the runtime dir. The lock,
 * the socket and every connection are released when it returns; it installs
 * no signal handlers.
 */
export const serve = <R>(
	config: DaemonConfig,
	state: ServeState,
	options: ServeOptions<R>,
): Effect.Effect<void, ServeError, R | FileSystem.FileSystem> =>
	Effect.gen(function* () {
		yield* Effect.acquireRelease(Ref.set(state.serving, true), () =>
			Ref.set(state.serving, false),
		);
		const mode = yield* resolveMode(options.mode);
		yield* ensureRuntimeDir(config.paths);
		const claim = yield* claimDaemonLock(config, mode);
		if (Option.isNone(claim)) {
			yield* Effect.logInfo('another daemon already serves this runtime dir');
			return;
		}
		const lock = claim.value;
		yield* Effect.addFinalizer(() => releaseLock(lock));
		yield* runDaemon(config, state, mode, options.onConnection);
	}).pipe(Effect.scoped);
