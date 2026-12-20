import { Config, Effect, Schema } from 'effect';
import type { Daemon } from '../../../src/daemon/index.ts';

/**
 * Everything the e2e fixture's processes need to agree on. It travels as
 * environment variables: the test hands it to client processes directly, and a
 * client forwards it into the daemon it spawns (the daemon's whole
 * environment is the spawner's `env` option).
 */
export type E2eVars = {
	readonly name: string;
	readonly dir: string;
	readonly buildId: string;
	readonly buildTime: number;
	/** The argv that starts the daemon, `serve` role included. */
	readonly command: ReadonlyArray<string>;
	/** The idle timeout a `connect` role process starts a daemon with. */
	readonly idleMs: number;
	/** How long a `connect` role process keeps its connection open. */
	readonly holdMs: number;
	/** The build id a daemon reports; differs from `buildId` to fake a stale install. */
	readonly daemonBuildId: string;
	/** A `keepAwake` job that takes this long to unwind, so shutdown is slow. */
	readonly slowShutdownMs: number;
};

const Command = Schema.fromJsonString(Schema.Array(Schema.String));

export const toEnv = (vars: E2eVars): Record<string, string> => ({
	E2E_NAME: vars.name,
	E2E_DIR: vars.dir,
	E2E_BUILD_ID: vars.buildId,
	E2E_BUILD_TIME: String(vars.buildTime),
	E2E_COMMAND: JSON.stringify(vars.command),
	E2E_IDLE_MS: String(vars.idleMs),
	E2E_HOLD_MS: String(vars.holdMs),
	E2E_DAEMON_BUILD_ID: vars.daemonBuildId,
	E2E_SLOW_SHUTDOWN_MS: String(vars.slowShutdownMs),
});

export const varsFromEnv = Effect.gen(function* () {
	return {
		name: yield* Config.String('E2E_NAME'),
		dir: yield* Config.String('E2E_DIR'),
		buildId: yield* Config.String('E2E_BUILD_ID'),
		buildTime: yield* Config.Number('E2E_BUILD_TIME'),
		command: yield* Config.schema(Command, 'E2E_COMMAND'),
		idleMs: yield* Config.Number('E2E_IDLE_MS'),
		holdMs: yield* Config.Number('E2E_HOLD_MS'),
		daemonBuildId: yield* Config.String('E2E_DAEMON_BUILD_ID'),
		slowShutdownMs: yield* Config.Number('E2E_SLOW_SHUTDOWN_MS'),
	} satisfies E2eVars;
});

export const runtimeDirOf = (dir: string) => `${dir}/run`;

export const daemonOptions = (vars: E2eVars): Daemon.Options => ({
	name: vars.name,
	buildId: vars.buildId,
	buildTime: vars.buildTime,
	command: vars.command,
	env: { PATH: '/usr/bin:/bin', ...toEnv(vars) },
	startTimeout: '10 seconds',
	shutdownGrace: '200 millis',
	paths: {
		runtimeDir: runtimeDirOf(vars.dir),
		logFile: `${vars.dir}/logs/daemon.log`,
		launchAgentsDir: `${vars.dir}/agents`,
	},
});
