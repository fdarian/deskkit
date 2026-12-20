import { spawn } from 'node:child_process';
import { closeSync, openSync } from 'node:fs';
import {
	type Config,
	Deferred,
	Effect,
	type FileSystem,
	Option,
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

/**
 * How a spawned daemon ended. When the program never launched (ENOENT, EACCES),
 * `code` and `signal` are `undefined` and `error` is why.
 */
export interface ChildExit {
	readonly code: number | undefined;
	readonly signal: string | undefined;
	readonly error: Error | undefined;
}

/** A daemon this process started on its own. */
export interface SpawnedDaemon {
	readonly pid: number | undefined;
	/** `None` while the child runs; set once it has exited or failed to start. */
	readonly exit: Effect.Effect<Option.Option<ChildExit>>;
	/**
	 * True once the child has exited or failed to start. A client waiting for
	 * the socket to come up uses it to tell "still booting" from "died".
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
		const exited = yield* Deferred.make<ChildExit>();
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
		const markExited = (result: ChildExit) =>
			Deferred.doneUnsafe(exited, Effect.succeed(result));
		child.once('exit', (code, signal) =>
			markExited({
				code: code ?? undefined,
				signal: signal ?? undefined,
				error: undefined,
			}),
		);
		// An unlaunchable program (ENOENT) is reported here, asynchronously.
		child.once('error', (error) =>
			markExited({ code: undefined, signal: undefined, error }),
		);
		child.unref();
		return {
			pid: child.pid,
			exit: Deferred.poll(exited).pipe(
				Effect.flatMap(
					Option.match({
						onNone: () => Effect.succeedNone,
						onSome: (done) => Effect.map(done, Option.some),
					}),
				),
			),
			exited: Deferred.isDone(exited),
		} satisfies SpawnedDaemon;
	});

const setup = (config: DaemonConfig) =>
	Effect.andThen(ensureRuntimeDir(config.paths), ensureLogDir(config.paths));
