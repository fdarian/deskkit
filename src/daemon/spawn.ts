import { spawn } from 'node:child_process';
import { closeSync, openSync } from 'node:fs';
import {
	type Config,
	Deferred,
	Effect,
	type FileSystem,
	type Path,
	Schema,
} from 'effect';
import type { DaemonConfig } from './config.ts';
import * as DaemonMode from './DaemonMode.ts';
import {
	DaemonFileError,
	type UnsafeRuntimeDir,
	type UnsupportedPlatform,
} from './errors.ts';
import { ensureLogDir, ensureRuntimeDir, homeDir } from './paths.ts';

/** A daemon this process started on its own. */
export interface SpawnedDaemon {
	readonly pid: number | undefined;
	/**
	 * True once the child has exited or failed to start. A client waiting for
	 * the socket to come up uses it to tell "still booting" from "died, spawn
	 * again".
	 */
	readonly exited: Effect.Effect<boolean>;
}

export type SpawnError =
	| Config.ConfigError
	| DaemonFileError
	| UnsafeRuntimeDir
	| UnsupportedPlatform;

/**
 * Starts the daemon unmanaged (no launchd), on-demand: detached into its own
 * session so it outlives this process, cwd the runtime dir, stdout/stderr
 * appended to the log file. The child's environment is exactly `config.env`
 * plus `HOME` and the mode — never this process's — so it matches what a
 * LaunchAgent would run with.
 */
export const spawnDetached = (
	config: DaemonConfig,
	mode: DaemonMode.OnDemand,
): Effect.Effect<
	SpawnedDaemon,
	SpawnError,
	FileSystem.FileSystem | Path.Path
> =>
	Effect.gen(function* () {
		const home = yield* homeDir;
		yield* setup(config);
		const modeJson = yield* Schema.encodeEffect(DaemonMode.jsonCodec)(
			mode,
		).pipe(Effect.orDie);
		const exited = yield* Deferred.make<void>();
		const logPath = config.paths.logFile;
		const program = config.command[0];
		if (program === undefined) {
			return yield* Effect.die(new Error('DaemonConfig.command is empty'));
		}
		const child = yield* Effect.acquireUseRelease(
			Effect.try({
				try: () => openSync(logPath, 'a'),
				catch: (cause) =>
					new DaemonFileError({
						path: logPath,
						operation: 'open log file',
						cause,
					}),
			}),
			(logFd) =>
				Effect.try({
					try: () =>
						spawn(program, config.command.slice(1), {
							detached: true,
							cwd: config.paths.runtimeDir,
							env: {
								...config.env,
								HOME: home,
								[DaemonMode.envVar]: modeJson,
							},
							stdio: ['ignore', logFd, logFd],
						}),
					catch: (cause) =>
						new DaemonFileError({
							path: program,
							operation: 'spawn daemon',
							cause,
						}),
				}),
			// The child holds its own copy of the fd.
			(logFd) => Effect.sync(() => closeSync(logFd)),
		);
		const markExited = () => Deferred.doneUnsafe(exited, Effect.void);
		child.once('exit', markExited);
		// An unlaunchable program (ENOENT) is reported here, asynchronously.
		child.once('error', markExited);
		child.unref();
		return {
			pid: child.pid,
			exited: Deferred.isDone(exited),
		} satisfies SpawnedDaemon;
	});

const setup = (config: DaemonConfig) =>
	Effect.andThen(ensureRuntimeDir(config.paths), ensureLogDir(config.paths));
