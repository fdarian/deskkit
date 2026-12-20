import { Duration, Effect } from 'effect';
import { type DaemonConfig, daemonExitTimeout } from './config.ts';
import { DaemonFileError, DaemonStartTimeout } from './errors.ts';
import { dial } from './handshake.ts';
import {
	LOCK_RETRY_INTERVAL,
	type LockFileError,
	type LockTimeout,
	lockWithRetry,
	releaseLock,
} from './lock.ts';
import { ensureRuntimeDir } from './paths.ts';
import { type ControlMessage, Shutdown } from './protocol.ts';

/**
 * A client-side lock wait that ran out is reported as the one timeout error
 * the public API has, and an unopenable lock file as the one filesystem error.
 */
export const mapLockErrors =
	(config: DaemonConfig) =>
	<A, R>(effect: Effect.Effect<A, LockTimeout | LockFileError, R>) =>
		effect.pipe(
			Effect.catchTags({
				LockTimeout: () =>
					Effect.fail(
						new DaemonStartTimeout({ startTimeout: config.startTimeout }),
					),
				LockFileError: (error) =>
					Effect.fail(
						new DaemonFileError({
							path: error.path,
							operation: 'open lock file',
							cause: error.cause,
						}),
					),
			}),
		);

/**
 * How long a client waits for `control.lock`. The holder may be mid-replace,
 * which can take a full `daemonExitTimeout` to shut the old daemon down and
 * a `startTimeout` to bring the new one up.
 */
export const controlLockTimeout = (config: DaemonConfig) =>
	Duration.sum(daemonExitTimeout(config), config.startTimeout);

/**
 * Sends one control message over a `'control'` connection, which the daemon
 * never counts as open. `false` when nothing is serving. Closing the scope
 * flushes the message before the socket goes.
 */
export const sendControlMessage = (
	config: DaemonConfig,
	message: ControlMessage,
) =>
	dial(config.paths.socketPath, config.build, 'control').pipe(
		Effect.flatMap((dialed) =>
			dialed.connection.sendControl(message).pipe(Effect.orDie),
		),
		Effect.as(true),
		Effect.catchTag('DaemonUnreachable', () => Effect.succeed(false)),
		Effect.scoped,
	);

/**
 * Waits for `daemon.lock` to be free — the daemon holds it for its whole
 * life, so free means gone. The lock is dropped again immediately: it is only
 * a probe, and whoever starts the next daemon takes it for real.
 */
export const waitForDaemonGone = (config: DaemonConfig) =>
	lockWithRetry(
		config.paths.daemonLockPath,
		LOCK_RETRY_INTERVAL,
		daemonExitTimeout(config),
	).pipe(
		mapLockErrors(config),
		Effect.flatMap((lock) => releaseLock(lock)),
	);

/**
 * Asks the running daemon to shut down and returns once it has released
 * `daemon.lock`, bounded by `daemonExitTimeout`. Nothing running is fine: there
 * is nothing to shut down. A daemon that is already on its way out (refusing
 * connections, lock still held) is waited for all the same.
 */
export const shutdownAndWait = (config: DaemonConfig) =>
	Effect.gen(function* () {
		yield* ensureRuntimeDir(config.paths);
		yield* sendControlMessage(config, new Shutdown());
		yield* waitForDaemonGone(config);
	});
