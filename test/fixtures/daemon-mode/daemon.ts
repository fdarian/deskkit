import * as BunRuntime from '@effect/platform-bun/BunRuntime';
import * as BunServices from '@effect/platform-bun/BunServices';
import { Config, Effect } from 'effect';
import { resolveConfig } from '../../../src/daemon/config.ts';
import { makeServeState, serve } from '../../../src/daemon/serve.ts';

/**
 * A daemon with no app behind it, for tests that need `spawnDetached` to start
 * a real process. Its identity and paths arrive through the environment the
 * spawner set up; the mode through `DESKKIT_DAEMON_MODE`, like any daemon.
 */
const program = Effect.gen(function* () {
	const runtimeDir = yield* Config.String('FIXTURE_RUNTIME_DIR');
	const logFile = yield* Config.String('FIXTURE_LOG_FILE');
	const launchAgentsDir = yield* Config.String('FIXTURE_AGENTS_DIR');
	const buildId = yield* Config.String('FIXTURE_BUILD_ID');
	const buildTime = yield* Config.Number('FIXTURE_BUILD_TIME');
	const config = yield* resolveConfig({
		name: 'deskkit-test',
		buildId,
		buildTime,
		command: [],
		env: {},
		paths: { runtimeDir, logFile, launchAgentsDir },
	});
	const state = yield* makeServeState;
	yield* serve(config, state, { onConnection: () => Effect.void });
}).pipe(Effect.provide(BunServices.layer));

BunRuntime.runMain(program);
