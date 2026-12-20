import { fileURLToPath } from 'node:url';
import * as BunServices from '@effect/platform-bun/BunServices';
import { describe, expect, it } from '@effect/vitest';
import {
	type Duration,
	Effect,
	FileSystem,
	Layer,
	Option,
	type Path,
	Schedule,
	type Scope,
} from 'effect';
import { type DaemonOptions, resolveConfig } from '../src/daemon/config.ts';
import * as DaemonMode from '../src/daemon/DaemonMode.ts';
import { dialError } from '../src/daemon/handshake.ts';
import { makeDaemon } from '../src/daemon/instance.ts';
import {
	Launchctl,
	type LaunchdJob,
	writePlist,
} from '../src/daemon/launchd.ts';
import { shutdownAndWait } from '../src/daemon/lifecycle.ts';
import { releaseLock, tryLock } from '../src/daemon/lock.ts';
import { homeDir } from '../src/daemon/paths.ts';
import { makeServeState, serve } from '../src/daemon/serve.ts';
import { spawnDetached } from '../src/daemon/spawn.ts';
import { makeFakeLaunchctl } from './support/fake-launchctl.ts';

const fixture = fileURLToPath(
	new URL('./fixtures/daemon-mode/daemon.ts', import.meta.url),
);
const timeout = 30_000;
const onDarwin = process.platform === 'darwin';

interface Build {
	readonly buildId: string;
	readonly buildTime: number;
}

const buildA: Build = { buildId: 'build-a', buildTime: 1_000 };
const buildB: Build = { buildId: 'build-b', buildTime: 2_000 };

interface ClientOptions {
	readonly build: Build;
	/** The build the daemon this client spawns will report, when it isn't the client's own. */
	readonly spawnedBuildId?: string;
	readonly command?: ReadonlyArray<string>;
	readonly startTimeout?: Duration.Input;
}

/**
 * One temp dir shared by every client a test makes, so they all talk to the
 * same runtime dir. A daemon left running is shut down on the way out.
 */
const makeWorld = (launchctl = makeFakeLaunchctl()) =>
	Effect.gen(function* () {
		const fs = yield* FileSystem.FileSystem;
		const root = yield* fs.makeTempDirectoryScoped({ prefix: 'dkc-' });
		const paths = {
			runtimeDir: root,
			logFile: `${root}/logs/daemon.log`,
			launchAgentsDir: `${root}/agents`,
		};
		const name = `dkc-${crypto.randomUUID().slice(0, 8)}`;

		const optionsFor = (client: ClientOptions): DaemonOptions => ({
			name,
			buildId: client.build.buildId,
			buildTime: client.build.buildTime,
			command: client.command ?? [process.execPath, fixture],
			env: {
				PATH: '/usr/bin:/bin',
				FIXTURE_RUNTIME_DIR: paths.runtimeDir,
				FIXTURE_LOG_FILE: paths.logFile,
				FIXTURE_AGENTS_DIR: paths.launchAgentsDir,
				FIXTURE_BUILD_ID: client.spawnedBuildId ?? client.build.buildId,
				FIXTURE_BUILD_TIME: String(client.build.buildTime),
			},
			startTimeout: client.startTimeout ?? '10 seconds',
			shutdownGrace: '2 seconds',
			paths,
		});

		const client = (
			options: ClientOptions,
			layer: Layer.Layer<Launchctl> = launchctl.layer,
		) => makeDaemon(optionsFor(options)).pipe(Effect.provide(layer));

		const config = yield* resolveConfig(optionsFor({ build: buildA }));
		yield* Effect.addFinalizer(() =>
			shutdownAndWait(config).pipe(Effect.ignore),
		);
		return { client, config, launchctl, name };
	});

const scenario = <A, E>(
	body: (
		world: Effect.Success<ReturnType<typeof makeWorld>>,
	) => Effect.Effect<
		A,
		E,
		FileSystem.FileSystem | Path.Path | Launchctl | Scope.Scope
	>,
) =>
	Effect.gen(function* () {
		const world = yield* makeWorld();
		return yield* body(world).pipe(Effect.provide(world.launchctl.layer));
	}).pipe(Effect.scoped, Effect.provide(BunServices.layer));

const runningOf = (daemon: Effect.Success<ReturnType<typeof makeDaemon>>) =>
	daemon.status.pipe(
		Effect.flatMap((status) =>
			Option.isSome(status.running)
				? Effect.succeed(status.running.value)
				: Effect.fail('nothing running'),
		),
	);

const onDemand = DaemonMode.onDemand('30 seconds');

describe('connect', () => {
	it.live(
		'starts a daemon and reuses it',
		() =>
			scenario((world) =>
				Effect.gen(function* () {
					const client = yield* world.client({ build: buildA });
					yield* Effect.scoped(client.connect({ ifNotRunning: onDemand }));
					const started = yield* runningOf(client);
					expect(started.buildId).toBe('build-a');
					expect(started.mode).toEqual(onDemand);

					yield* Effect.scoped(client.connect({ ifNotRunning: onDemand }));
					expect((yield* runningOf(client)).pid).toBe(started.pid);

					const second = yield* world.client({ build: buildA });
					yield* Effect.scoped(second.connect());
					expect((yield* runningOf(client)).pid).toBe(started.pid);
				}),
			),
		timeout,
	);

	it.live(
		'is DaemonNotRunning without ifNotRunning, and starts nothing',
		() =>
			scenario((world) =>
				Effect.gen(function* () {
					const client = yield* world.client({ build: buildA });
					const error = yield* Effect.scoped(client.connect()).pipe(
						Effect.flip,
					);
					expect(error._tag).toBe('DaemonNotRunning');
					expect((yield* client.status).running).toEqual(Option.none());
				}),
			),
		timeout,
	);

	it.live(
		'is DaemonStartTimeout when the command exits at once',
		() =>
			scenario((world) =>
				Effect.gen(function* () {
					const client = yield* world.client({
						build: buildA,
						command: [process.execPath, '-e', ''],
						startTimeout: '1 second',
					});
					const error = yield* Effect.scoped(
						client.connect({ ifNotRunning: onDemand }),
					).pipe(Effect.flip);
					expect(error._tag).toBe('DaemonStartTimeout');
				}),
			),
		timeout,
	);

	it.live(
		'gives up after a few spawns of a command that keeps exiting, naming its exit code',
		() =>
			scenario((world) =>
				Effect.gen(function* () {
					const client = yield* world.client({
						build: buildA,
						command: ['/bin/sh', '-c', 'echo spawned; exit 7'],
						startTimeout: '30 seconds',
					});
					const started = Date.now();
					const error = yield* Effect.scoped(
						client.connect({ ifNotRunning: onDemand }),
					).pipe(Effect.flip);
					expect(Date.now() - started).toBeLessThan(10_000);
					expect(error).toMatchObject({
						_tag: 'DaemonStartTimeout',
						exitCode: 7,
					});
					const fs = yield* FileSystem.FileSystem;
					const log = yield* fs.readFileString(world.config.paths.logFile);
					expect(log.match(/spawned/g)).toHaveLength(3);
				}),
			),
		timeout,
	);

	it.live(
		'keeps waiting while another process holds daemon.lock, even if its own children exit',
		() =>
			scenario((world) =>
				Effect.gen(function* () {
					const client = yield* world.client({
						build: buildA,
						command: ['/bin/sh', '-c', 'echo spawned'],
						startTimeout: '2 seconds',
					});
					const fs = yield* FileSystem.FileSystem;
					yield* fs.makeDirectory(world.config.paths.runtimeDir, {
						recursive: true,
					});
					const lock = yield* tryLock(world.config.paths.daemonLockPath);
					const started = Date.now();
					const error = yield* Effect.scoped(
						client.connect({ ifNotRunning: onDemand }),
					).pipe(Effect.flip, Effect.ensuring(releaseLock(lock)));
					expect(Date.now() - started).toBeGreaterThanOrEqual(1_900);
					expect(error._tag).toBe('DaemonStartTimeout');
					expect(error).not.toHaveProperty('exitCode');
				}),
			),
		timeout,
	);

	it.live(
		'is DaemonStartTimeout carrying the spawn error when the program cannot be launched',
		() =>
			scenario((world) =>
				Effect.gen(function* () {
					const client = yield* world.client({
						build: buildA,
						command: ['/nonexistent/deskkit-daemon'],
						startTimeout: '1 second',
					});
					const error = yield* Effect.scoped(
						client.connect({ ifNotRunning: onDemand }),
					).pipe(Effect.flip);
					expect(error._tag).toBe('DaemonStartTimeout');
					expect(error).toMatchObject({ cause: { code: 'ENOENT' } });
					expect(error).toHaveProperty('exitCode', undefined);
				}),
			),
		timeout,
	);

	it.live(
		'leaves a newer daemon alone and fails an older client with DaemonBuildMismatch',
		() =>
			scenario((world) =>
				Effect.gen(function* () {
					const newer = yield* world.client({ build: buildB });
					yield* Effect.scoped(newer.connect({ ifNotRunning: onDemand }));
					const before = yield* runningOf(newer);

					const older = yield* world.client({ build: buildA });
					const error = yield* Effect.scoped(
						older.connect({ ifNotRunning: onDemand }),
					).pipe(Effect.flip);
					expect(error).toMatchObject({
						_tag: 'DaemonBuildMismatch',
						client: buildA,
						daemon: buildB,
					});
					expect(yield* runningOf(newer)).toEqual(before);
				}),
			),
		timeout,
	);

	it.live(
		'replaces an older daemon with a newer client build, keeping its mode',
		() =>
			scenario((world) =>
				Effect.gen(function* () {
					const older = yield* world.client({ build: buildA });
					yield* Effect.scoped(older.connect({ ifNotRunning: onDemand }));
					const before = yield* runningOf(older);

					const newer = yield* world.client({ build: buildB });
					yield* Effect.scoped(newer.connect());
					const after = yield* runningOf(newer);
					expect(after.buildId).toBe('build-b');
					expect(after.pid).not.toBe(before.pid);
					expect(after.mode).toEqual(onDemand);
				}),
			),
		timeout,
	);

	it.live(
		'restarts once, then reports DaemonBuildMismatch when the new daemon still differs',
		() =>
			scenario((world) =>
				Effect.gen(function* () {
					const older = yield* world.client({ build: buildA });
					yield* Effect.scoped(older.connect({ ifNotRunning: onDemand }));
					const before = yield* runningOf(older);

					const liar = yield* world.client({
						build: buildB,
						spawnedBuildId: 'build-c',
					});
					const error = yield* Effect.scoped(liar.connect()).pipe(Effect.flip);
					expect(error).toMatchObject({
						_tag: 'DaemonBuildMismatch',
						client: buildB,
						daemon: { buildId: 'build-c' },
					});
					const after = yield* runningOf(liar);
					expect(after.pid).not.toBe(before.pid);
				}),
			),
		timeout,
	);
});

describe('connect with a LaunchAgent installed', () => {
	const installPlist = (world: Effect.Success<ReturnType<typeof makeWorld>>) =>
		Effect.gen(function* () {
			const job = {
				label: world.config.label,
				plistPath: world.config.paths.plistPath,
				command: world.config.command,
				env: world.config.env,
				home: yield* homeDir,
				runtimeDir: world.config.paths.runtimeDir,
				logFile: world.config.paths.logFile,
			} satisfies LaunchdJob;
			yield* writePlist(job);
			world.launchctl.calls.length = 0;
		});

	const mutating = (world: Effect.Success<ReturnType<typeof makeWorld>>) =>
		world.launchctl.calls.filter((call) => !call.startsWith('print'));

	it.live(
		'kickstarts the job instead of spawning',
		() =>
			scenario((world) =>
				Effect.gen(function* () {
					yield* installPlist(world);
					world.launchctl.loaded.add(world.config.label);
					const client = yield* world.client({
						build: buildA,
						startTimeout: '500 millis',
					});
					const error = yield* Effect.scoped(
						client.connect({ ifNotRunning: onDemand }),
					).pipe(Effect.flip);
					// The fake launchctl starts no process.
					expect(error._tag).toBe('DaemonStartTimeout');
					expect(mutating(world).map((call) => call.split(' ')[0])).toEqual([
						'kickstart',
					]);
					expect(mutating(world)[0]).not.toContain('-k');
				}),
			),
		timeout,
	);

	it.live(
		'kills a job that has a pid but a refusing socket',
		() =>
			scenario((world) =>
				Effect.gen(function* () {
					yield* installPlist(world);
					world.launchctl.loaded.add(world.config.label);
					world.launchctl.running.set(world.config.label, 4242);
					const client = yield* world.client({
						build: buildA,
						startTimeout: '500 millis',
					});
					yield* Effect.scoped(client.connect({ ifNotRunning: onDemand })).pipe(
						Effect.flip,
					);
					expect(mutating(world)[0]).toContain('kickstart -k');
				}),
			),
		timeout,
	);

	it.live(
		'loads an unloaded job before kickstarting it',
		() =>
			scenario((world) =>
				Effect.gen(function* () {
					yield* installPlist(world);
					const client = yield* world.client({
						build: buildA,
						startTimeout: '500 millis',
					});
					yield* Effect.scoped(client.connect({ ifNotRunning: onDemand })).pipe(
						Effect.flip,
					);
					expect(mutating(world).map((call) => call.split(' ')[0])).toEqual([
						'kickstart',
						'bootstrap',
						'kickstart',
					]);
				}),
			),
		timeout,
	);

	it.live(
		'does not touch launchd without ifNotRunning',
		() =>
			scenario((world) =>
				Effect.gen(function* () {
					yield* installPlist(world);
					world.launchctl.loaded.add(world.config.label);
					const client = yield* world.client({ build: buildA });
					const error = yield* Effect.scoped(client.connect()).pipe(
						Effect.flip,
					);
					expect(error._tag).toBe('DaemonNotRunning');
					expect(mutating(world)).toEqual([]);
				}),
			),
		timeout,
	);

	it.live(
		'concurrent clients issue at most one kickstart -k against a wedged job',
		() =>
			scenario((world) =>
				Effect.gen(function* () {
					yield* installPlist(world);
					world.launchctl.loaded.add(world.config.label);
					world.launchctl.running.set(world.config.label, 4242);
					const services = yield* Effect.context<
						FileSystem.FileSystem | Path.Path
					>();
					// A kickstart that starts a real process, as launchd would.
					const launching = Layer.succeed(
						Launchctl,
						Launchctl.of({
							run: (args) =>
								Effect.gen(function* () {
									const inner = yield* Launchctl;
									const result = yield* inner.run(args);
									if (args[0] === 'kickstart') {
										yield* spawnDetached(world.config, onDemand).pipe(
											Effect.provideContext(services),
											Effect.orDie,
										);
									}
									return result;
								}).pipe(Effect.provide(world.launchctl.layer)),
						}),
					);
					const clients = yield* Effect.forEach(Array.from({ length: 5 }), () =>
						world.client({ build: buildA }, launching),
					);
					yield* Effect.forEach(
						clients,
						(client) =>
							Effect.scoped(client.connect({ ifNotRunning: onDemand })),
						{ concurrency: 'unbounded' },
					);
					const pids = yield* Effect.forEach(clients, (client) =>
						runningOf(client).pipe(Effect.map((running) => running.pid)),
					);
					expect(new Set(pids).size).toBe(1);
					expect(
						world.launchctl.calls.filter((call) =>
							call.startsWith('kickstart -k'),
						),
					).toHaveLength(1);
				}),
			),
		timeout,
	);
});

describe('replacing an AlwaysOn daemon', () => {
	it.live.skipIf(!onDarwin)(
		'holds control.lock until the new daemon answers, so no racing client kickstarts -k it',
		() =>
			scenario((world) =>
				Effect.gen(function* () {
					const scope = yield* Effect.scope;
					const services = yield* Effect.context<
						FileSystem.FileSystem | Path.Path
					>();
					const newer = yield* resolveConfig({
						name: world.name,
						buildId: buildB.buildId,
						buildTime: buildB.buildTime,
						command: world.config.command,
						env: world.config.env,
						paths: {
							runtimeDir: world.config.paths.runtimeDir,
							logFile: world.config.paths.logFile,
							launchAgentsDir: world.config.paths.launchAgentsDir,
						},
					});
					const startServing = (config: typeof newer, lag: Duration.Input) =>
						Effect.sleep(lag).pipe(
							Effect.andThen(makeServeState),
							Effect.flatMap((state) =>
								serve(config, state, {
									onConnection: () => Effect.void,
									mode: DaemonMode.alwaysOn,
								}),
							),
							Effect.ignore,
							Effect.provideContext(services),
							Effect.forkIn(scope),
						);

					// AlwaysOn build A, as launchd would be running it.
					yield* writePlist({
						label: world.config.label,
						plistPath: world.config.paths.plistPath,
						command: world.config.command,
						env: world.config.env,
						home: yield* homeDir,
						runtimeDir: world.config.paths.runtimeDir,
						logFile: world.config.paths.logFile,
					});
					world.launchctl.loaded.add(world.config.label);
					world.launchctl.running.set(world.config.label, 4242);
					yield* startServing(world.config, 0);
					yield* Effect.gen(function* () {
						const probe = yield* world.client({ build: buildA });
						yield* runningOf(probe);
					}).pipe(
						Effect.retry({
							times: 100,
							schedule: Schedule.spaced('20 millis'),
						}),
					);
					world.launchctl.calls.length = 0;

					// A bootstrapped job takes 600ms to answer.
					const launching = Layer.succeed(
						Launchctl,
						Launchctl.of({
							run: (args) =>
								Effect.gen(function* () {
									const inner = yield* Launchctl;
									const result = yield* inner.run(args);
									if (args[0] === 'bootstrap') {
										yield* startServing(newer, '600 millis');
									}
									return result;
								}).pipe(Effect.provide(world.launchctl.layer)),
						}),
					);
					const clients = yield* Effect.forEach(Array.from({ length: 4 }), () =>
						world.client({ build: buildB }, launching),
					);
					yield* Effect.forEach(
						clients,
						(client) =>
							Effect.scoped(client.connect({ ifNotRunning: onDemand })),
						{ concurrency: 'unbounded' },
					);
					expect(
						world.launchctl.calls.filter((call) =>
							call.startsWith('kickstart'),
						),
					).toEqual([]);
					expect(
						world.launchctl.calls.filter((call) =>
							call.startsWith('bootstrap'),
						),
					).toHaveLength(1);
					const running = yield* runningOf(
						clients[0] as (typeof clients)[number],
					);
					expect(running.buildId).toBe('build-b');
					expect(running.mode._tag).toBe('AlwaysOn');
				}),
			),
		timeout,
	);
});

describe('dialError', () => {
	it.each([
		['ENOENT', 'missing'],
		['ECONNREFUSED', 'refused'],
		['EAGAIN', 'busy'],
		['ECONNRESET', 'reset'],
	])('classifies %s as a daemon that is not reachable yet', (code, reason) => {
		expect(dialError({ code })).toMatchObject({
			_tag: 'DaemonUnreachable',
			reason,
		});
	});

	it('leaves any other errno a handshake error', () => {
		expect(dialError({ code: 'EACCES' })._tag).toBe('HandshakeError');
	});
});
