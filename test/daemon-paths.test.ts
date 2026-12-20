import { mkdirSync, statSync, symlinkSync, writeFileSync } from 'node:fs';
import * as BunServices from '@effect/platform-bun/BunServices';
import { describe, expect, it } from '@effect/vitest';
import { ConfigProvider, Effect, FileSystem, Layer } from 'effect';
import {
	defaultLabel,
	ensureLogDir,
	ensureRuntimeDir,
	resolvePaths,
	SOCKET_PATH_LIMIT,
} from '../src/daemon/paths.ts';

const uid = process.getuid?.() as number;

const withEnv = (env: Record<string, string>) =>
	Layer.mergeAll(
		BunServices.layer,
		ConfigProvider.layer(ConfigProvider.fromEnv({ env })),
	);

const mode = (path: string) => statSync(path).mode & 0o777;

describe('resolvePaths', () => {
	it.effect('uses the macOS locations by default', () =>
		Effect.gen(function* () {
			const paths = yield* resolvePaths({
				name: 'demo',
				label: defaultLabel('demo'),
				platform: 'darwin',
			});
			expect(paths).toEqual({
				runtimeDir: '/Users/me/Library/Application Support/demo/run',
				runtimeDirOverridden: false,
				socketPath:
					'/Users/me/Library/Application Support/demo/run/daemon.sock',
				daemonLockPath:
					'/Users/me/Library/Application Support/demo/run/daemon.lock',
				controlLockPath:
					'/Users/me/Library/Application Support/demo/run/control.lock',
				logFile: '/Users/me/Library/Logs/demo/daemon.log',
				launchAgentsDir: '/Users/me/Library/LaunchAgents',
				plistPath: '/Users/me/Library/LaunchAgents/dev.demo.daemon.plist',
			});
		}).pipe(Effect.provide(withEnv({ HOME: '/Users/me' }))),
	);

	it.effect('puts the Linux runtime dir under XDG_RUNTIME_DIR', () =>
		Effect.gen(function* () {
			const paths = yield* resolvePaths({
				name: 'demo',
				label: 'l',
				platform: 'linux',
			});
			expect(paths.runtimeDir).toBe('/run/user/1000/demo');
			expect(paths.socketPath).toBe('/run/user/1000/demo/daemon.sock');
			expect(paths.logFile).toBe('/state/demo/daemon.log');
		}).pipe(
			Effect.provide(
				withEnv({
					HOME: '/home/me',
					XDG_RUNTIME_DIR: '/run/user/1000',
					XDG_STATE_HOME: '/state',
				}),
			),
		),
	);

	it.effect('falls back to /tmp/<name>-<uid> and ~/.local/state on Linux', () =>
		Effect.gen(function* () {
			const paths = yield* resolvePaths({
				name: 'demo',
				label: 'l',
				platform: 'linux',
			});
			expect(paths.runtimeDir).toBe(`/tmp/demo-${uid}`);
			expect(paths.logFile).toBe('/home/me/.local/state/demo/daemon.log');
		}).pipe(Effect.provide(withEnv({ HOME: '/home/me' }))),
	);

	it.effect('lets every override win and derives the rest from it', () =>
		Effect.gen(function* () {
			const paths = yield* resolvePaths({
				name: 'demo',
				label: 'com.example.demo',
				platform: 'darwin',
				paths: {
					runtimeDir: '/r',
					logFile: '/l/out.log',
					launchAgentsDir: '/agents',
				},
			});
			expect(paths).toEqual({
				runtimeDir: '/r',
				runtimeDirOverridden: true,
				socketPath: '/r/daemon.sock',
				daemonLockPath: '/r/daemon.lock',
				controlLockPath: '/r/control.lock',
				logFile: '/l/out.log',
				launchAgentsDir: '/agents',
				plistPath: '/agents/com.example.demo.plist',
			});
		}).pipe(Effect.provide(withEnv({ HOME: '/Users/me' }))),
	);

	it.effect('refuses a socket path over the sun_path limit', () =>
		Effect.gen(function* () {
			const runtimeDir = `/${'a'.repeat(SOCKET_PATH_LIMIT)}`;
			const error = yield* resolvePaths({
				name: 'demo',
				label: 'l',
				paths: {
					runtimeDir,
					logFile: '/l',
					launchAgentsDir: '/a',
				},
			}).pipe(Effect.flip);
			expect(error._tag).toBe('SocketPathTooLong');
		}).pipe(Effect.provide(withEnv({ HOME: '/Users/me' }))),
	);

	it.effect('accepts a socket path of exactly the limit', () =>
		Effect.gen(function* () {
			const filler = 'a'.repeat(SOCKET_PATH_LIMIT - '/daemon.sock'.length - 1);
			const paths = yield* resolvePaths({
				name: 'demo',
				label: 'l',
				paths: {
					runtimeDir: `/${filler}`,
					logFile: '/l',
					launchAgentsDir: '/a',
				},
			});
			expect(paths.socketPath.length).toBe(SOCKET_PATH_LIMIT);
		}).pipe(Effect.provide(withEnv({ HOME: '/Users/me' }))),
	);

	it.effect('counts the limit in bytes, not characters', () =>
		Effect.gen(function* () {
			const error = yield* resolvePaths({
				name: 'demo',
				label: 'l',
				paths: {
					runtimeDir: `/${'é'.repeat(50)}`,
					logFile: '/l',
					launchAgentsDir: '/a',
				},
			}).pipe(Effect.flip);
			expect(error._tag).toBe('SocketPathTooLong');
		}).pipe(Effect.provide(withEnv({ HOME: '/Users/me' }))),
	);

	it.effect('fails on a platform it has no defaults for', () =>
		Effect.gen(function* () {
			const error = yield* resolvePaths({
				name: 'demo',
				label: 'l',
				platform: 'win32',
			}).pipe(Effect.flip);
			expect(error._tag).toBe('UnsupportedPlatform');
		}).pipe(Effect.provide(withEnv({ HOME: 'C:/Users/me' }))),
	);
});

describe('ensureRuntimeDir', () => {
	const makeTempPaths = Effect.gen(function* () {
		const fs = yield* FileSystem.FileSystem;
		const root = yield* fs.makeTempDirectoryScoped({
			prefix: 'deskkit-paths-',
		});
		return {
			root,
			paths: {
				runtimeDir: `${root}/nested/run`,
				runtimeDirOverridden: false,
				socketPath: `${root}/nested/run/daemon.sock`,
				daemonLockPath: `${root}/nested/run/daemon.lock`,
				controlLockPath: `${root}/nested/run/control.lock`,
				logFile: `${root}/logs/deep/daemon.log`,
				launchAgentsDir: `${root}/agents`,
				plistPath: `${root}/agents/l.plist`,
			},
		};
	});

	it.effect('creates the directory 0700', () =>
		Effect.gen(function* () {
			const temp = yield* makeTempPaths;
			yield* ensureRuntimeDir(temp.paths);
			expect(mode(temp.paths.runtimeDir)).toBe(0o700);
		}).pipe(Effect.scoped, Effect.provide(BunServices.layer)),
	);

	it.effect(
		'tightens an existing directory of ours with looser permissions',
		() =>
			Effect.gen(function* () {
				const fs = yield* FileSystem.FileSystem;
				const temp = yield* makeTempPaths;
				yield* fs.makeDirectory(temp.paths.runtimeDir, { recursive: true });
				yield* fs.chmod(temp.paths.runtimeDir, 0o755);
				yield* ensureRuntimeDir(temp.paths);
				expect(mode(temp.paths.runtimeDir)).toBe(0o700);
			}).pipe(Effect.scoped, Effect.provide(BunServices.layer)),
	);

	it.effect(
		'leaves an existing caller-supplied directory with its own permissions',
		() =>
			Effect.gen(function* () {
				const fs = yield* FileSystem.FileSystem;
				const temp = yield* makeTempPaths;
				const paths = { ...temp.paths, runtimeDirOverridden: true };
				yield* fs.makeDirectory(paths.runtimeDir, { recursive: true });
				yield* fs.chmod(paths.runtimeDir, 0o755);
				yield* ensureRuntimeDir(paths);
				expect(mode(paths.runtimeDir)).toBe(0o755);
			}).pipe(Effect.scoped, Effect.provide(BunServices.layer)),
	);

	it.effect('creates a missing caller-supplied directory 0700', () =>
		Effect.gen(function* () {
			const temp = yield* makeTempPaths;
			const paths = { ...temp.paths, runtimeDirOverridden: true };
			yield* ensureRuntimeDir(paths);
			expect(mode(paths.runtimeDir)).toBe(0o700);
		}).pipe(Effect.scoped, Effect.provide(BunServices.layer)),
	);

	it.effect('still refuses a caller-supplied symlink', () =>
		Effect.gen(function* () {
			const fs = yield* FileSystem.FileSystem;
			const temp = yield* makeTempPaths;
			const target = `${temp.root}/victim`;
			mkdirSync(target, { mode: 0o700 });
			yield* fs.makeDirectory(`${temp.root}/nested`, { recursive: true });
			symlinkSync(target, temp.paths.runtimeDir);
			const error = yield* ensureRuntimeDir({
				...temp.paths,
				runtimeDirOverridden: true,
			}).pipe(Effect.flip);
			expect(error._tag).toBe('UnsafeRuntimeDir');
		}).pipe(Effect.scoped, Effect.provide(BunServices.layer)),
	);

	it.effect('refuses a path that is not a directory', () =>
		Effect.gen(function* () {
			const temp = yield* makeTempPaths;
			const fs = yield* FileSystem.FileSystem;
			yield* fs.makeDirectory(`${temp.root}/nested`, { recursive: true });
			writeFileSync(temp.paths.runtimeDir, '');
			const error = yield* ensureRuntimeDir(temp.paths).pipe(Effect.flip);
			expect(error._tag).toBe('DaemonFileError');
		}).pipe(Effect.scoped, Effect.provide(BunServices.layer)),
	);

	it.effect.skipIf(uid === 0)('refuses a directory owned by another user', () =>
		Effect.gen(function* () {
			const temp = yield* makeTempPaths;
			const error = yield* ensureRuntimeDir({
				...temp.paths,
				runtimeDir: '/',
			}).pipe(Effect.flip);
			expect(error._tag).toBe('UnsafeRuntimeDir');
		}).pipe(Effect.scoped, Effect.provide(BunServices.layer)),
	);

	it.effect('refuses a symlink, even to a directory of ours', () =>
		Effect.gen(function* () {
			const fs = yield* FileSystem.FileSystem;
			const temp = yield* makeTempPaths;
			const target = `${temp.root}/victim`;
			mkdirSync(target, { mode: 0o700 });
			yield* fs.makeDirectory(`${temp.root}/nested`, { recursive: true });
			symlinkSync(target, temp.paths.runtimeDir);
			const error = yield* ensureRuntimeDir(temp.paths).pipe(Effect.flip);
			expect(error).toMatchObject({
				_tag: 'UnsafeRuntimeDir',
				reason: 'is a symbolic link',
			});
		}).pipe(Effect.scoped, Effect.provide(BunServices.layer)),
	);

	it.effect.skipIf(uid === 0)(
		'fails with DaemonFileError when the directory cannot be inspected',
		() =>
			Effect.gen(function* () {
				const fs = yield* FileSystem.FileSystem;
				const temp = yield* makeTempPaths;
				yield* fs.makeDirectory(temp.paths.runtimeDir, { recursive: true });
				const parent = `${temp.root}/nested`;
				yield* fs.chmod(parent, 0o000);
				const error = yield* ensureRuntimeDir(temp.paths).pipe(
					Effect.ensuring(fs.chmod(parent, 0o700).pipe(Effect.ignore)),
					Effect.flip,
				);
				expect(error).toMatchObject({
					_tag: 'DaemonFileError',
					operation: 'inspect runtime dir',
				});
			}).pipe(Effect.scoped, Effect.provide(BunServices.layer)),
	);

	it.effect('creates the log file directory', () =>
		Effect.gen(function* () {
			const temp = yield* makeTempPaths;
			yield* ensureLogDir(temp.paths);
			expect(statSync(`${temp.root}/logs/deep`).isDirectory()).toBe(true);
			yield* ensureLogDir(temp.paths);
		}).pipe(Effect.scoped, Effect.provide(BunServices.layer)),
	);
});
