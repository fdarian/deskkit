import { Config, Effect, FileSystem, Option, Path } from 'effect';
import {
	DaemonFileError,
	SocketPathTooLong,
	UnsafeRuntimeDir,
	UnsupportedPlatform,
} from './errors.ts';

/** `sockaddr_un.sun_path` is 104 bytes on macOS, one of them the terminating NUL. */
export const SOCKET_PATH_LIMIT = 103;

export interface DaemonPaths {
	readonly runtimeDir: string;
	/** The caller supplied `runtimeDir`; `ensureRuntimeDir` then leaves an existing directory's permissions alone. */
	readonly runtimeDirOverridden: boolean;
	readonly socketPath: string;
	/** Held by the daemon for its whole life. */
	readonly daemonLockPath: string;
	/** Held briefly by clients while they restart or reconfigure the daemon. */
	readonly controlLockPath: string;
	readonly logFile: string;
	readonly launchAgentsDir: string;
	readonly plistPath: string;
}

export interface PathOverrides {
	readonly runtimeDir?: string;
	readonly logFile?: string;
	readonly launchAgentsDir?: string;
}

export interface ResolvePathsOptions {
	readonly name: string;
	readonly label: string;
	readonly paths?: PathOverrides | undefined;
	/** Only for tests that exercise the other platform's defaults. */
	readonly platform?: NodeJS.Platform | undefined;
}

export const defaultLabel = (name: string) => `dev.${name}.daemon`;

/** The numeric user id, which names the launchd domain and the `/tmp` fallback dir. */
export const currentUid = Effect.suspend(() => {
	const uid = process.getuid?.();
	return uid === undefined
		? Effect.fail(
				new UnsupportedPlatform({
					platform: process.platform,
					operation: 'resolve the current user id',
				}),
			)
		: Effect.succeed(uid);
});

/** What the daemon sees as `HOME`, and what every default below is rooted in. */
export const homeDir = Config.String('HOME');

const unixDefaults = (
	options: ResolvePathsOptions,
	platform: NodeJS.Platform,
) =>
	Effect.gen(function* () {
		const path = yield* Path.Path;
		const home = yield* homeDir;
		switch (platform) {
			case 'darwin':
				return {
					runtimeDir: path.join(
						home,
						'Library',
						'Application Support',
						options.name,
						'run',
					),
					logFile: path.join(
						home,
						'Library',
						'Logs',
						options.name,
						'daemon.log',
					),
				};
			case 'linux': {
				const xdgRuntime = yield* Config.String('XDG_RUNTIME_DIR').pipe(
					Config.option,
				);
				const xdgState = yield* Config.String('XDG_STATE_HOME').pipe(
					Config.option,
				);
				const uid = yield* currentUid;
				return {
					runtimeDir: Option.isSome(xdgRuntime)
						? path.join(xdgRuntime.value, options.name)
						: path.join('/tmp', `${options.name}-${uid}`),
					logFile: path.join(
						Option.getOrElse(xdgState, () =>
							path.join(home, '.local', 'state'),
						),
						options.name,
						'daemon.log',
					),
				};
			}
			default:
				return yield* new UnsupportedPlatform({
					platform,
					operation: 'resolve default daemon paths',
				});
		}
	});

/** Pure resolution: touches no directories, so it is safe to call from `status`. */
export const resolvePaths = (options: ResolvePathsOptions) =>
	Effect.gen(function* () {
		const path = yield* Path.Path;
		const overrides = options.paths;
		const platform = options.platform ?? process.platform;
		const defaults = unixDefaults(options, platform);
		const runtimeDir = overrides?.runtimeDir ?? (yield* defaults).runtimeDir;
		const logFile = overrides?.logFile ?? (yield* defaults).logFile;
		const launchAgentsDir =
			overrides?.launchAgentsDir ??
			path.join(yield* homeDir, 'Library', 'LaunchAgents');

		const socketPath = path.join(runtimeDir, 'daemon.sock');
		const socketBytes = new TextEncoder().encode(socketPath).length;
		if (socketBytes > SOCKET_PATH_LIMIT) {
			return yield* new SocketPathTooLong({
				path: socketPath,
				bytes: socketBytes,
				limit: SOCKET_PATH_LIMIT,
			});
		}

		return {
			runtimeDir,
			runtimeDirOverridden: overrides?.runtimeDir !== undefined,
			socketPath,
			daemonLockPath: path.join(runtimeDir, 'daemon.lock'),
			controlLockPath: path.join(runtimeDir, 'control.lock'),
			logFile,
			launchAgentsDir,
			plistPath: path.join(launchAgentsDir, `${options.label}.plist`),
		} satisfies DaemonPaths;
	});

const fileError = (path: string, operation: string) => (cause: unknown) =>
	new DaemonFileError({ path, operation, cause });

/**
 * Creates the runtime dir and leaves it 0700, so the socket is never
 * reachable by other users even though `Bun.listen` creates it 0755. A
 * directory owned by someone else, or a symlink, fails rather than being
 * taken over — that is the `/tmp/<name>-<uid>` squatting case — and one of ours with
 * looser permissions is tightened. The exception is a caller-supplied
 * `runtimeDir` that already exists: it may be shared on purpose (a project
 * directory, say), so it stays as it is, though still owner- and symlink-checked.
 */
export const ensureRuntimeDir = (paths: DaemonPaths) =>
	Effect.gen(function* () {
		const fs = yield* FileSystem.FileSystem;
		const dir = paths.runtimeDir;
		const existed = Option.isSome(
			yield* fs.lstat(dir).pipe(
				Effect.map(Option.some),
				Effect.catchIf(
					(error) => error.reason._tag === 'NotFound',
					() => Effect.succeedNone,
				),
				Effect.mapError(fileError(dir, 'inspect runtime dir')),
			),
		);
		yield* fs
			.makeDirectory(dir, { recursive: true, mode: 0o700 })
			.pipe(Effect.mapError(fileError(dir, 'create runtime dir')));
		// lstat, not stat: a squatter's symlink to a directory we own would
		// otherwise pass every check below while pointing somewhere they control.
		const info = yield* fs
			.lstat(dir)
			.pipe(Effect.mapError(fileError(dir, 'stat runtime dir')));
		if (info.type === 'SymbolicLink') {
			return yield* new UnsafeRuntimeDir({
				path: dir,
				reason: 'is a symbolic link',
			});
		}
		if (info.type !== 'Directory') {
			return yield* new UnsafeRuntimeDir({
				path: dir,
				reason: 'not a directory',
			});
		}
		const uid = yield* currentUid;
		if (Option.isSome(info.uid) && info.uid.value !== uid) {
			return yield* new UnsafeRuntimeDir({
				path: dir,
				reason: `owned by uid ${info.uid.value}, not ${uid}`,
			});
		}
		const mayChangeMode = !paths.runtimeDirOverridden || !existed;
		if (mayChangeMode && (info.mode & 0o777) !== 0o700) {
			yield* fs
				.chmod(dir, 0o700)
				.pipe(Effect.mapError(fileError(dir, 'chmod runtime dir')));
		}
	});

/** The log file's directory must exist before launchd or `spawn` opens the log for writing. */
export const ensureLogDir = (paths: DaemonPaths) =>
	Effect.gen(function* () {
		const fs = yield* FileSystem.FileSystem;
		const path = yield* Path.Path;
		const dir = path.dirname(paths.logFile);
		yield* fs
			.makeDirectory(dir, { recursive: true })
			.pipe(Effect.mapError(fileError(dir, 'create log dir')));
	});
