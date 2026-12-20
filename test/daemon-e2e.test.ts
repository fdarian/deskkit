import { homedir, tmpdir } from 'node:os';
import { fileURLToPath } from 'node:url';
import * as BunServices from '@effect/platform-bun/BunServices';
import { afterAll, beforeAll, describe, expect, it } from '@effect/vitest';
import { createORPCClient } from '@orpc/client';
import { RPCLink } from '@orpc/client/message-port';
import {
	type Duration,
	Effect,
	FileSystem,
	Option,
	Schedule,
	Schema,
} from 'effect';
import { Daemon, DaemonMode, type DaemonPort } from '../src/daemon/index.ts';
import {
	daemonOptions,
	type E2eVars,
	runtimeDirOf,
	toEnv,
} from './fixtures/daemon-e2e/options.ts';
import type { DaemonClient } from './fixtures/daemon-e2e/router.ts';

/**
 * End to end through the public `Daemon` API: real daemon processes started
 * from `fixtures/daemon-e2e/app.ts` (or a `bun build --compile` of it), real
 * unix sockets, oRPC on top. Slower than the rest of the suite, so each test
 * starts its own daemon (unique `name`, everything under one temp dir) and
 * kills whatever is left in a finalizer.
 */

const appPath = fileURLToPath(
	new URL('./fixtures/daemon-e2e/app.ts', import.meta.url),
);
const timeout = 60_000;

const WhoAmI = Schema.fromJsonString(
	Schema.Struct({ pid: Schema.Number, buildId: Schema.String }),
);

const buildA = { buildId: 'build-a', buildTime: 1_000 };
const buildB = { buildId: 'build-b', buildTime: 2_000 };

const isAlive = (pid: number) => {
	try {
		process.kill(pid, 0);
		return true;
	} catch {
		return false;
	}
};

const eventually = <E, R>(
	check: Effect.Effect<boolean, E, R>,
	within: Duration.Input,
) =>
	check.pipe(
		Effect.flatMap((ok) => (ok ? Effect.void : Effect.fail('not yet'))),
		Effect.retry(Schedule.spaced('50 millis')),
		Effect.timeout(within),
	);

type Overrides = Partial<Omit<E2eVars, 'name' | 'dir' | 'command'>>;

/** A temp dir, a unique daemon name, and the cleanup of whatever daemons ran in it. */
const makeWorld = (launcher: ReadonlyArray<string>) =>
	Effect.gen(function* () {
		const fs = yield* FileSystem.FileSystem;
		const dir = yield* fs.makeTempDirectoryScoped({ prefix: 'dke-' });
		const name = `dke-${crypto.randomUUID().slice(0, 8)}`;
		const procsLog = `${dir}/procs.log`;

		/** Pids from `procs.log`, for one event or (without) every one. */
		const procPids = (event?: 'start' | 'served') =>
			fs.readFileString(procsLog).pipe(
				Effect.map((text) =>
					text
						.split('\n')
						.filter((line) =>
							line.startsWith(event === undefined ? '' : `${event} `),
						)
						.filter((line) => line.length > 0)
						.map((line) => Number(line.split(' ')[1])),
				),
				Effect.orElseSucceed(() => []),
			);

		yield* Effect.addFinalizer(() =>
			procPids().pipe(
				Effect.flatMap((pids) =>
					Effect.sync(() => {
						for (const pid of pids) {
							try {
								process.kill(pid, 'SIGKILL');
							} catch {
								// already gone
							}
						}
					}),
				),
			),
		);

		const vars = (overrides: Overrides = {}): E2eVars => {
			const merged = {
				...buildA,
				idleMs: 30_000,
				holdMs: 0,
				slowShutdownMs: 0,
				...overrides,
			};
			return {
				...merged,
				name,
				dir,
				command: [...launcher, 'serve'],
				daemonBuildId: overrides.daemonBuildId ?? merged.buildId,
			};
		};

		const client = (overrides?: Overrides) =>
			Daemon.make(daemonOptions(vars(overrides)));

		/** A separate OS process doing `connect` and reporting who answered. */
		const connectInProcess = (overrides?: Overrides) =>
			Effect.gen(function* () {
				const result = yield* Effect.tryPromise(async () => {
					const child = Bun.spawn([...launcher, 'connect'], {
						env: {
							HOME: homedir(),
							PATH: '/usr/bin:/bin',
							...toEnv(vars(overrides)),
						},
						stdout: 'pipe',
						stderr: 'pipe',
					});
					const [stdout, stderr, code] = await Promise.all([
						child.stdout.text(),
						child.stderr.text(),
						child.exited,
					]);
					return { stdout, stderr, code };
				});
				if (result.code !== 0) {
					return yield* Effect.die(
						new Error(
							`connect process exited ${result.code}: ${result.stderr}`,
						),
					);
				}
				return yield* Schema.decodeUnknownEffect(WhoAmI)(result.stdout);
			});

		const socketGone = fs
			.exists(`${runtimeDirOf(dir)}/daemon.sock`)
			.pipe(Effect.map((exists) => !exists));

		return { client, connectInProcess, procPids, socketGone, name };
	});

const scenario = (launcher: ReadonlyArray<string>) => (body: Body) =>
	makeWorld(launcher).pipe(
		Effect.flatMap(body),
		Effect.scoped,
		Effect.provide(BunServices.layer),
	);

type Body = (
	world: Effect.Success<ReturnType<typeof makeWorld>>,
) => Effect.Effect<void, unknown, BunServices.BunServices>;

const apiOf = (port: DaemonPort): DaemonClient =>
	createORPCClient(new RPCLink({ port }));

const whoami = (port: DaemonPort) =>
	Effect.tryPromise(() => apiOf(port).whoami());

const runningPid = (daemon: Daemon.Daemon) =>
	daemon.status.pipe(
		Effect.map((status) =>
			Option.isSome(status.running) ? status.running.value.pid : undefined,
		),
	);

const onDemand = (idle: Duration.Input) => DaemonMode.onDemand(idle);

const suite = (label: string, launcher: () => ReadonlyArray<string>) => {
	const run = (body: Body) => scenario(launcher())(body);

	describe(label, () => {
		it.live(
			'starts a daemon, reuses it, and serves oRPC over the port',
			() =>
				run((world) =>
					Effect.gen(function* () {
						const daemon = yield* world.client();
						const first = yield* Effect.scoped(
							Effect.gen(function* () {
								const port = yield* daemon.connect({
									ifNotRunning: onDemand('30 seconds'),
								});
								const client = apiOf(port);
								expect(yield* Effect.tryPromise(() => client.echo('hi'))).toBe(
									'hi',
								);
								const counted = yield* Effect.tryPromise(async () => {
									const seen: Array<number> = [];
									for await (const n of await client.count(5)) seen.push(n);
									return seen;
								});
								expect(counted).toEqual([1, 2, 3, 4, 5]);
								return yield* whoami(port);
							}),
						);
						expect(first.buildId).toBe('build-a');
						expect(yield* runningPid(daemon)).toBe(first.pid);

						const second = yield* Effect.scoped(
							daemon
								.connect({ ifNotRunning: onDemand('30 seconds') })
								.pipe(Effect.flatMap(whoami)),
						);
						expect(second.pid).toBe(first.pid);
						expect(yield* world.procPids('start')).toEqual([first.pid]);
					}),
				),
			timeout,
		);

		it.live(
			'exits after the idle timeout and removes the socket',
			() =>
				run((world) =>
					Effect.gen(function* () {
						const daemon = yield* world.client();
						const pid = yield* Effect.scoped(
							daemon
								.connect({ ifNotRunning: onDemand('1 second') })
								.pipe(Effect.flatMap(whoami)),
						);
						const closedAt = Date.now();
						expect(isAlive(pid.pid)).toBe(true);
						yield* eventually(
							Effect.sync(() => !isAlive(pid.pid)),
							'10 seconds',
						);
						expect(Date.now() - closedAt).toBeGreaterThanOrEqual(900);
						expect(yield* world.socketGone).toBe(true);
						expect(yield* runningPid(daemon)).toBeUndefined();
					}),
				),
			timeout,
		);

		it.live(
			'a status poll loop does not keep it alive',
			() =>
				run((world) =>
					Effect.gen(function* () {
						const daemon = yield* world.client();
						const pid = yield* Effect.scoped(
							daemon
								.connect({ ifNotRunning: onDemand('1 second') })
								.pipe(Effect.flatMap(whoami)),
						);
						yield* eventually(
							daemon.status.pipe(
								Effect.map((status) => Option.isNone(status.running)),
							),
							'10 seconds',
						);
						// The socket goes first; the process follows a moment later.
						yield* eventually(
							Effect.sync(() => !isAlive(pid.pid)),
							'5 seconds',
						);
					}),
				),
			timeout,
		);

		it.live(
			'keepAwake holds it past the idle timeout, then it exits',
			() =>
				run((world) =>
					Effect.gen(function* () {
						const daemon = yield* world.client();
						const pid = yield* Effect.scoped(
							Effect.gen(function* () {
								const port = yield* daemon.connect({
									ifNotRunning: onDemand('500 millis'),
								});
								return yield* Effect.tryPromise(() =>
									apiOf(port).holdAwake(2_500),
								);
							}),
						);
						yield* Effect.sleep('1500 millis');
						expect(yield* runningPid(daemon)).toBe(pid);
						yield* eventually(
							Effect.sync(() => !isAlive(pid)),
							'10 seconds',
						);
					}),
				),
			timeout,
		);

		it.live(
			'a connect loop against a 50ms idle timeout never errors',
			() =>
				run((world) =>
					Effect.gen(function* () {
						const daemon = yield* world.client();
						const pids = yield* Effect.forEach(
							Array.from({ length: 30 }, (_, index) => index),
							(index) =>
								Effect.scoped(
									daemon
										.connect({ ifNotRunning: onDemand('50 millis') })
										.pipe(Effect.flatMap(whoami)),
								).pipe(
									Effect.tap(() => Effect.sleep(index % 2 === 0 ? 20 : 90)),
									Effect.map((who) => who.pid),
								),
						);
						expect(pids).toHaveLength(30);
						// The loop is only a race if the daemon actually idled out under it.
						expect(new Set(pids).size).toBeGreaterThan(1);
					}),
				),
			timeout * 2,
		);

		it.live(
			'recovers after the daemon is killed with SIGKILL',
			() =>
				run((world) =>
					Effect.gen(function* () {
						const daemon = yield* world.client();
						const before = yield* Effect.scoped(
							daemon
								.connect({ ifNotRunning: onDemand('30 seconds') })
								.pipe(Effect.flatMap(whoami)),
						);
						process.kill(before.pid, 'SIGKILL');
						yield* eventually(
							Effect.sync(() => !isAlive(before.pid)),
							'5 seconds',
						);
						const after = yield* Effect.scoped(
							daemon
								.connect({ ifNotRunning: onDemand('30 seconds') })
								.pipe(Effect.flatMap(whoami)),
						);
						expect(after.pid).not.toBe(before.pid);
					}),
				),
			timeout,
		);

		it.live(
			'10 concurrent connects from separate processes start exactly one daemon',
			() =>
				run((world) =>
					Effect.gen(function* () {
						const answers = yield* Effect.forEach(
							Array.from({ length: 10 }),
							() => world.connectInProcess(),
							{ concurrency: 'unbounded' },
						);
						const pids = new Set(answers.map((answer) => answer.pid));
						expect(pids.size).toBe(1);
						expect(yield* world.procPids('served')).toEqual([...pids]);
					}),
				),
			timeout,
		);

		it.live(
			'a newer client waits out a slow shutdown and replaces the daemon',
			() =>
				run((world) =>
					Effect.gen(function* () {
						const older = yield* world.client({ slowShutdownMs: 1_000 });
						const before = yield* Effect.scoped(
							older
								.connect({ ifNotRunning: onDemand('30 seconds') })
								.pipe(Effect.flatMap(whoami)),
						);

						const newer = yield* world.client(buildB);
						const startedAt = Date.now();
						const after = yield* Effect.scoped(
							newer.connect().pipe(Effect.flatMap(whoami)),
						);
						expect(Date.now() - startedAt).toBeGreaterThanOrEqual(900);
						expect(after.buildId).toBe('build-b');
						expect(after.pid).not.toBe(before.pid);
						expect(isAlive(before.pid)).toBe(false);
						expect(
							Option.map(
								(yield* newer.status).running,
								(running) => running.mode,
							),
						).toEqual(Option.some(onDemand('30 seconds')));
					}),
				),
			timeout,
		);

		it.live(
			'two newer clients at once restart the daemon exactly once',
			() =>
				run((world) =>
					Effect.gen(function* () {
						const older = yield* world.client();
						const before = yield* Effect.scoped(
							older
								.connect({ ifNotRunning: onDemand('30 seconds') })
								.pipe(Effect.flatMap(whoami)),
						);

						const answers = yield* Effect.forEach(
							[0, 1],
							() => world.connectInProcess(buildB),
							{ concurrency: 'unbounded' },
						);
						const [first, second] = answers;
						expect(first?.pid).toBe(second?.pid);
						expect(first?.pid).not.toBe(before.pid);
						expect(first?.buildId).toBe('build-b');
						expect(yield* world.procPids('served')).toEqual([
							before.pid,
							first?.pid,
						]);
					}),
				),
			timeout,
		);

		it.live(
			'a live SetMode changes the timeout without changing the pid',
			() =>
				run((world) =>
					Effect.gen(function* () {
						const daemon = yield* world.client();
						const before = yield* Effect.scoped(
							daemon
								.connect({ ifNotRunning: onDemand('30 seconds') })
								.pipe(Effect.flatMap(whoami)),
						);
						yield* daemon.setMode(onDemand('1 second'));

						const status = yield* daemon.status;
						expect(status.running).toEqual(
							Option.some(
								expect.objectContaining({
									pid: before.pid,
									mode: onDemand('1 second'),
								}),
							),
						);
						// Under the old 30s timeout this would time out.
						yield* eventually(
							Effect.sync(() => !isAlive(before.pid)),
							'10 seconds',
						);
					}),
				),
			timeout,
		);
	});
};

suite('daemon e2e (bun script)', () => [process.execPath, appPath]);

describe('daemon e2e (compiled)', () => {
	let binary: ReadonlyArray<string> = [];
	let buildDir = '';

	beforeAll(async () => {
		buildDir = await Bun.$`mktemp -d ${tmpdir()}/dke-bin-XXXXXX`.text();
		buildDir = buildDir.trim();
		const output = `${buildDir}/app`;
		const built =
			await Bun.$`bun build --compile ${appPath} --outfile ${output}`
				.quiet()
				.nothrow();
		if (built.exitCode !== 0) {
			throw new Error(`bun build --compile failed: ${built.stderr.toString()}`);
		}
		binary = [output];
	}, 180_000);

	afterAll(async () => {
		await Bun.$`rm -rf ${buildDir}`.quiet();
	});

	const run = (body: Body) => scenario(binary)(body);

	it.live(
		'starts, reuses, and idles out',
		() =>
			run((world) =>
				Effect.gen(function* () {
					const daemon = yield* world.client();
					const first = yield* Effect.scoped(
						daemon
							.connect({ ifNotRunning: onDemand('1 second') })
							.pipe(Effect.flatMap(whoami)),
					);
					expect(first.buildId).toBe('build-a');
					expect(isAlive(first.pid)).toBe(true);

					const reused = yield* Effect.scoped(
						daemon
							.connect({ ifNotRunning: onDemand('1 second') })
							.pipe(Effect.flatMap(whoami)),
					);
					expect(reused.pid).toBe(first.pid);

					const fromProcess = yield* world.connectInProcess({ idleMs: 1_000 });
					expect(fromProcess.pid).toBe(first.pid);

					yield* eventually(
						Effect.sync(() => !isAlive(first.pid)),
						'10 seconds',
					);
					expect(yield* world.socketGone).toBe(true);
				}),
			),
		timeout,
	);
});
