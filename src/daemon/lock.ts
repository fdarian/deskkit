import { dlopen, FFIType, read } from 'bun:ffi';
import { closeSync, openSync } from 'node:fs';
import { Duration, Effect, Schedule, Schema } from 'effect';

/** How often a waiting process re-attempts a held lock. */
export const LOCK_RETRY_INTERVAL = Duration.millis(50);

const LOCK_EX = 2;
const LOCK_NB = 4;

const FLOCK = {
	flock: { args: [FFIType.i32, FFIType.i32], returns: FFIType.i32 },
} as const;

/** Both libcs expose a function returning a pointer to the calling thread's errno. */
const bindLibc = () => {
	switch (process.platform) {
		case 'darwin': {
			const lib = dlopen('libSystem.B.dylib', {
				...FLOCK,
				__error: { args: [], returns: FFIType.ptr },
			});
			return {
				flock: lib.symbols.flock,
				errnoLocation: lib.symbols.__error,
				ewouldblock: 35,
			};
		}
		case 'linux': {
			const lib = dlopen('libc.so.6', {
				...FLOCK,
				__errno_location: { args: [], returns: FFIType.ptr },
			});
			return {
				flock: lib.symbols.flock,
				errnoLocation: lib.symbols.__errno_location,
				ewouldblock: 11,
			};
		}
		default:
			throw new Error(
				`deskkit/daemon locks are unsupported on ${process.platform}`,
			);
	}
};

/**
 * Bound on first use rather than at import, so importing this module never
 * fails on a platform or libc the lock can't run on.
 */
const libc = (() => {
	let bound: ReturnType<typeof bindLibc> | undefined;
	return () => {
		bound ??= bindLibc();
		return bound;
	};
})();

/** Another process (or another fd in this one) holds the `flock` on `path`. */
export class LockHeld extends Schema.TaggedError<LockHeld>()('LockHeld', {
	path: Schema.String,
}) {}

/** `lockWithRetry` kept finding `path` held until `timeout` elapsed. */
export class LockTimeout extends Schema.TaggedError<LockTimeout>()(
	'LockTimeout',
	{ path: Schema.String, timeout: Schema.Duration },
) {}

/** The lock file itself couldn't be opened (missing directory, permissions). */
export class LockFileError extends Schema.TaggedError<LockFileError>()(
	'LockFileError',
	{ path: Schema.String, cause: Schema.Defect() },
) {}

/**
 * An acquired `flock`. It lives exactly as long as `fd` stays open: a daemon
 * holds it for its whole life and `serve` releases it through a finalizer once
 * it returns; a short-lived holder goes through `lockScoped`.
 */
export interface HeldLock {
	readonly path: string;
	readonly fd: number;
}

const flockNonBlocking = (fd: number): 'acquired' | 'held' => {
	const lib = libc();
	const attempt = (): 'acquired' | 'held' | number => {
		if (lib.flock(fd, LOCK_EX | LOCK_NB) === 0) return 'acquired';
		const errnoPointer = lib.errnoLocation();
		if (errnoPointer === null) throw new Error('errno location was null');
		const errno = read.i32(errnoPointer);
		return errno === lib.ewouldblock ? 'held' : errno;
	};
	const first = attempt();
	if (typeof first === 'string') return first;
	// errno is read in a separate FFI call after `flock`, so the runtime can
	// clobber it in between; one retry tells that apart from a real failure.
	const second = attempt();
	if (typeof second === 'string') return second;
	throw new Error(`flock(fd ${fd}) failed with errno ${second}`);
};

/**
 * One non-blocking attempt. The file is opened `a` and never unlinked: the
 * lock is on the open file description, so the path only has to exist. A
 * lost attempt closes its fd — only a winning one is kept open. A failure
 * of `flock` other than "held" is a defect.
 */
export const tryLock = (
	path: string,
): Effect.Effect<HeldLock, LockHeld | LockFileError> =>
	Effect.gen(function* () {
		const fd = yield* Effect.try({
			try: () => openSync(path, 'a'),
			catch: (cause) => new LockFileError({ path, cause }),
		});
		const outcome = yield* Effect.sync(() => flockNonBlocking(fd)).pipe(
			Effect.onError(() => Effect.sync(() => closeSync(fd))),
		);
		if (outcome === 'held') {
			yield* Effect.sync(() => closeSync(fd));
			return yield* new LockHeld({ path });
		}
		return { path, fd };
	});

/**
 * Closes the lock's fd, which is what releases a `flock`. `lockScoped` and
 * `serve`'s finalizer call it when their scope closes; a daemon must not
 * release `daemon.lock` any earlier than that.
 */
export const releaseLock = (lock: HeldLock): Effect.Effect<void> =>
	Effect.sync(() => closeSync(lock.fd));

/**
 * `tryLock` retried every `interval` for up to `timeout`, then fails with
 * `LockTimeout`. Only `LockHeld` is retried; any other failure surfaces at once.
 */
export const lockWithRetry = (
	path: string,
	interval: Duration.Input,
	timeout: Duration.Input,
): Effect.Effect<HeldLock, LockTimeout | LockFileError> =>
	tryLock(path).pipe(
		Effect.retry({
			schedule: Schedule.spaced(interval).pipe(
				Schedule.upTo({ duration: timeout }),
			),
			while: (error) => error._tag === 'LockHeld',
		}),
		Effect.catchTag('LockHeld', () =>
			Effect.fail(
				new LockTimeout({
					path,
					timeout: Duration.fromInputUnsafe(timeout),
				}),
			),
		),
	);

/**
 * `lockWithRetry` whose lock is released when the surrounding scope closes —
 * for locks held briefly (`control.lock`). Never use it for `daemon.lock`.
 */
export const lockScoped = (
	path: string,
	interval: Duration.Input,
	timeout: Duration.Input,
) => Effect.acquireRelease(lockWithRetry(path, interval, timeout), releaseLock);
