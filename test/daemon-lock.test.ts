import { readdirSync } from 'node:fs';
import * as BunFileSystem from '@effect/platform-bun/BunFileSystem';
import { describe, expect, it } from '@effect/vitest';
import { Duration, Effect, Exit, Fiber, FileSystem } from 'effect';
import {
	lockScoped,
	lockWithRetry,
	releaseLock,
	tryLock,
} from '../src/daemon/lock.ts';

const holderScript = new URL('./fixtures/daemon-lock/hold.ts', import.meta.url)
	.pathname;

const makeLockPath = Effect.gen(function* () {
	const fs = yield* FileSystem.FileSystem;
	const dir = yield* fs.makeTempDirectoryScoped({ prefix: 'deskkit-lock-' });
	return `${dir}/daemon.lock`;
});

const openFdCount = () => readdirSync('/dev/fd').length;

interface Holder {
	readonly firstLine: string;
	readonly kill: Effect.Effect<void>;
}

/** Runs the fixture against `lockPath` and resolves with the first line it prints. */
const spawnHolder = (lockPath: string) =>
	Effect.acquireRelease(
		Effect.tryPromise(async (): Promise<Holder> => {
			const child = Bun.spawn(['bun', holderScript, lockPath], {
				stdout: 'pipe',
				stderr: 'inherit',
			});
			const reader = child.stdout.getReader();
			const chunk = await reader.read();
			if (chunk.value === undefined) {
				throw new Error('holder exited without printing');
			}
			return {
				firstLine: new TextDecoder().decode(chunk.value).trim(),
				kill: Effect.promise(async () => {
					child.kill('SIGKILL');
					await child.exited;
				}),
			};
		}),
		(holder) => holder.kill,
	);

describe('daemon lock', () => {
	it.live(
		'a second process cannot lock while the first holds it, and can after SIGKILL',
		() =>
			Effect.gen(function* () {
				const lockPath = yield* makeLockPath;
				const first = yield* spawnHolder(lockPath);
				expect(first.firstLine).toBe('held');

				const second = yield* spawnHolder(lockPath);
				expect(second.firstLine).toBe('busy');

				const whileHeld = yield* tryLock(lockPath).pipe(Effect.exit);
				expect(Exit.isFailure(whileHeld)).toBe(true);

				yield* first.kill;

				const afterKill = yield* tryLock(lockPath);
				expect(afterKill.path).toBe(lockPath);
			}).pipe(Effect.scoped, Effect.provide(BunFileSystem.layer)),
	);

	it.live('lockWithRetry acquires once the holder is killed', () =>
		Effect.gen(function* () {
			const lockPath = yield* makeLockPath;
			const holder = yield* spawnHolder(lockPath);
			expect(holder.firstLine).toBe('held');

			const waiting = yield* lockWithRetry(
				lockPath,
				'20 millis',
				'10 seconds',
			).pipe(Effect.forkChild);
			yield* Effect.sleep('100 millis');
			expect(waiting.pollUnsafe()).toBeUndefined();

			yield* holder.kill;
			const lock = yield* Fiber.join(waiting);
			expect(lock.path).toBe(lockPath);
		}).pipe(Effect.scoped, Effect.provide(BunFileSystem.layer)),
	);

	it.live(
		'lockWithRetry fails with LockTimeout while the lock stays held',
		() =>
			Effect.gen(function* () {
				const lockPath = yield* makeLockPath;
				yield* spawnHolder(lockPath);

				const result = yield* lockWithRetry(
					lockPath,
					'20 millis',
					'200 millis',
				).pipe(Effect.flip);
				expect(result._tag).toBe('LockTimeout');
				if (result._tag !== 'LockTimeout') return;
				expect(Duration.toMillis(result.timeout)).toBe(200);
			}).pipe(Effect.scoped, Effect.provide(BunFileSystem.layer)),
	);

	it.live('lockScoped releases the lock when its scope closes', () =>
		Effect.gen(function* () {
			const lockPath = yield* makeLockPath;

			yield* Effect.gen(function* () {
				yield* lockScoped(lockPath, '20 millis', '1 second');
				const contender = yield* tryLock(lockPath).pipe(Effect.flip);
				expect(contender._tag).toBe('LockHeld');
			}).pipe(Effect.scoped);

			const reacquired = yield* tryLock(lockPath);
			yield* releaseLock(reacquired);
		}).pipe(Effect.scoped, Effect.provide(BunFileSystem.layer)),
	);

	it.live('a failed attempt does not keep the lock file open', () =>
		Effect.gen(function* () {
			const lockPath = yield* makeLockPath;
			const held = yield* tryLock(lockPath);
			const before = openFdCount();
			yield* Effect.forEach(
				Array.from({ length: 50 }),
				() => tryLock(lockPath).pipe(Effect.flip),
				{ discard: true },
			);
			expect(openFdCount()).toBe(before);
			yield* releaseLock(held);
		}).pipe(Effect.scoped, Effect.provide(BunFileSystem.layer)),
	);

	it.live('reports an unopenable lock file as LockFileError', () =>
		Effect.gen(function* () {
			const lockPath = yield* makeLockPath;
			const error = yield* tryLock(`${lockPath}.missing/dir/x.lock`).pipe(
				Effect.flip,
			);
			expect(error._tag).toBe('LockFileError');
		}).pipe(Effect.scoped, Effect.provide(BunFileSystem.layer)),
	);
});
