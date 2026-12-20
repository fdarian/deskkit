import * as BunServices from '@effect/platform-bun/BunServices';
import { describe, expect, it } from '@effect/vitest';
import { Cause, Duration, Effect, Exit } from 'effect';
import { type DaemonOptions, resolveConfig } from '../src/daemon/config.ts';

const options = (overrides: Partial<DaemonOptions>): DaemonOptions => ({
	name: 'demo',
	buildId: 'a',
	buildTime: 1,
	command: ['/bin/true'],
	env: {},
	paths: { runtimeDir: '/tmp/dks-config' },
	...overrides,
});

const defectOf = (overrides: Partial<DaemonOptions>) =>
	resolveConfig(options(overrides)).pipe(
		Effect.exit,
		Effect.map((exit) => {
			if (!Exit.isFailure(exit)) throw new Error('expected a failure');
			return exit.cause.reasons.flatMap((reason) =>
				Cause.isDieReason(reason) && reason.defect instanceof Error
					? [reason.defect.message]
					: [],
			);
		}),
		Effect.provide(BunServices.layer),
	);

describe('resolveConfig durations', () => {
	for (const name of ['startTimeout', 'shutdownGrace'] as const) {
		for (const [label, value] of [
			['zero', 0],
			['negative', -1000],
			['infinite', Duration.infinity],
		] as const) {
			it.effect(`dies on a ${label} ${name}`, () =>
				Effect.gen(function* () {
					const messages = yield* defectOf({ [name]: value });
					expect(messages).toEqual([
						`${name} must be a positive, finite duration`,
					]);
				}),
			);
		}
	}

	it.effect('accepts positive finite durations', () =>
		Effect.gen(function* () {
			const config = yield* resolveConfig(
				options({ startTimeout: '1 second', shutdownGrace: '2 seconds' }),
			);
			expect(Duration.toMillis(config.startTimeout)).toBe(1000);
			expect(Duration.toMillis(config.shutdownGrace)).toBe(2000);
		}).pipe(Effect.provide(BunServices.layer)),
	);
});
