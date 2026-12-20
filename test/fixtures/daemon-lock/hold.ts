import * as BunRuntime from '@effect/platform-bun/BunRuntime';
import { Console, Effect } from 'effect';
import { tryLock } from '../../../src/daemon/lock.ts';

/**
 * Holds the lock at argv[2] until killed, printing `held` once it owns it.
 * Prints `busy` and exits if somebody else owns it.
 */
const program = Effect.gen(function* () {
	const path = process.argv[2];
	if (path === undefined) {
		return yield* Effect.die(new Error('lock path required'));
	}
	yield* tryLock(path).pipe(
		Effect.matchEffect({
			onSuccess: () => Console.log('held').pipe(Effect.andThen(Effect.never)),
			onFailure: () => Console.log('busy'),
		}),
	);
});

BunRuntime.runMain(program);
