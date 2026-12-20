import { spawnSync } from 'node:child_process';
import { fileURLToPath } from 'node:url';
import * as BunServices from '@effect/platform-bun/BunServices';
import { describe, expect, it } from '@effect/vitest';
import {
	type Duration,
	Effect,
	FileSystem,
	Option,
	type Path,
	Schedule,
} from 'effect';
import type { ChildProcessSpawner } from 'effect/process';
import { Daemon, DaemonMode } from '../src/daemon/index.ts';

/**
 * Runs against the real `launchctl` in the user's gui domain, so it is opt-in:
 * `DESKKIT_LAUNCHD_E2E=1 bun run test test/daemon-launchd-e2e.test.ts`.
 * Every job is labelled `dev.deskkit-e2e-<random>.daemon` and torn down in a
 * finalizer; nothing outside those labels is touched.
 */
const enabled =
	process.env.DESKKIT_LAUNCHD_E2E === '1' && process.platform === 'darwin';

const fixture = fileURLToPath(
	new URL('./fixtures/daemon-mode/daemon.ts', import.meta.url),
);
const timeout = 120_000;
// launchd's ThrottleInterval delays a crash restart by up to ~10s.
const restartWindow = '25 seconds';

interface Build {
	readonly buildId: string;
	readonly buildTime: number;
}

const buildA: Build = { buildId: 'build-a', buildTime: 1_000 };
const buildB: Build = { buildId: 'build-b', buildTime: 2_000 };

const uid = process.getuid?.() ?? -1;

const printJob = (label: string) => {
	const result = spawnSync('launchctl', ['print', `gui/${uid}/${label}`], {
		encoding: 'utf8',
	});
	const pid = /^\tpid = (\d+)\s*$/m.exec(result.stdout)?.[1];
	return {
		loaded: result.status === 0,
		pid: pid === undefined ? Option.none<number>() : Option.some(Number(pid)),
	};
};

/** Processes whose command line carries the label — only this test's own daemons do. */
const daemonPids = (label: string) =>
	spawnSync('pgrep', ['-f', label], { encoding: 'utf8' })
		.stdout.split('\n')
		.filter((line) => line !== '')
		.map(Number);

const isAlive = (pid: number) => {
	try {
		process.kill(pid, 0);
		return true;
	} catch {
		return false;
	}
};

const eventually = <A, E, R>(
	what: string,
	effect: Effect.Effect<A, E, R>,
	until: (value: A) => boolean,
	within: Duration.Input = '15 seconds',
) =>
	effect.pipe(
		Effect.repeat({ schedule: Schedule.spaced('250 millis'), until }),
		Effect.timeout(within),
		Effect.catchTag('TimeoutError', () =>
			Effect.die(new Error(`timed out waiting for ${what}`)),
		),
	);

const makeWorld = Effect.gen(function* () {
	const fs = yield* FileSystem.FileSystem;
	const root = yield* fs.makeTempDirectoryScoped({ prefix: 'dkl-' });
	const suffix = crypto.randomUUID().slice(0, 8);
	const label = `dev.deskkit-e2e-${suffix}.daemon`;
	const paths = {
		runtimeDir: root,
		logFile: `${root}/logs/daemon.log`,
		launchAgentsDir: `${root}/agents`,
	};
	const plistPath = `${paths.launchAgentsDir}/${label}.plist`;

	// Registered before anything is loaded, so it runs even when a test fails
	// halfway. The label in argv is what lets it find the daemons.
	yield* Effect.addFinalizer(() =>
		Effect.sync(() => {
			spawnSync('launchctl', ['bootout', `gui/${uid}/${label}`]);
			spawnSync('rm', ['-f', plistPath]);
			for (const pid of daemonPids(label)) process.kill(pid, 'SIGKILL');
		}),
	);

	const client = (build: Build) =>
		Daemon.make({
			name: `dkl-${suffix}`,
			label,
			buildId: build.buildId,
			buildTime: build.buildTime,
			// Absolute paths only: launchd has no PATH to resolve them with. The
			// trailing build id makes the plist differ between clients.
			command: [process.execPath, fixture, label, build.buildId],
			env: {
				PATH: '/usr/bin:/bin',
				FIXTURE_RUNTIME_DIR: paths.runtimeDir,
				FIXTURE_LOG_FILE: paths.logFile,
				FIXTURE_AGENTS_DIR: paths.launchAgentsDir,
				FIXTURE_BUILD_ID: build.buildId,
				FIXTURE_BUILD_TIME: String(build.buildTime),
			},
			startTimeout: '15 seconds',
			shutdownGrace: '2 seconds',
			paths,
		});

	const running = (daemon: Daemon.Daemon) =>
		daemon.status.pipe(Effect.map((status) => status.running));

	const readLog = fs
		.readFileString(paths.logFile)
		.pipe(Effect.orElseSucceed(() => ''));

	return { fs, label, paths, plistPath, client, running, readLog };
});

const scenario = <A, E>(
	body: (
		world: Effect.Success<typeof makeWorld>,
	) => Effect.Effect<
		A,
		E,
		FileSystem.FileSystem | Path.Path | ChildProcessSpawner.ChildProcessSpawner
	>,
) =>
	Effect.gen(function* () {
		return yield* body(yield* makeWorld);
	}).pipe(Effect.scoped, Effect.provide(BunServices.layer));

describe.skipIf(!enabled)('launchd e2e', () => {
	it.live(
		'setMode(alwaysOn) installs a loaded, running job',
		() =>
			scenario((world) =>
				Effect.gen(function* () {
					const daemon = yield* world.client(buildA);
					yield* daemon.setMode(DaemonMode.alwaysOn);

					const up = yield* eventually(
						'the job to answer',
						world.running(daemon),
						Option.isSome,
					);
					if (Option.isNone(up)) return yield* Effect.die('unreachable');
					expect(up.value.mode._tag).toBe('AlwaysOn');

					const job = printJob(world.label);
					expect(job.loaded).toBe(true);
					expect(job.pid).toEqual(Option.some(up.value.pid));

					const info = yield* world.fs.stat(world.plistPath);
					expect(info.mode & 0o777).toBe(0o600);

					const status = yield* daemon.status;
					expect(status.installed).toBe(true);
					expect(status.loaded).toBe(true);
				}),
			),
		timeout,
	);

	it.live(
		'launchd restarts an always-on daemon after kill -9',
		() =>
			scenario((world) =>
				Effect.gen(function* () {
					const daemon = yield* world.client(buildA);
					yield* daemon.setMode(DaemonMode.alwaysOn);
					const first = yield* eventually(
						'the job to answer',
						world.running(daemon),
						Option.isSome,
					);
					if (Option.isNone(first)) return yield* Effect.die('unreachable');

					process.kill(first.value.pid, 'SIGKILL');

					const second = yield* eventually(
						'launchd to restart the daemon',
						world.running(daemon),
						(running) =>
							Option.isSome(running) && running.value.pid !== first.value.pid,
						restartWindow,
					);
					if (Option.isNone(second)) return yield* Effect.die('unreachable');
					expect(second.value.mode._tag).toBe('AlwaysOn');
					expect(printJob(world.label).pid).toEqual(
						Option.some(second.value.pid),
					);
				}),
			),
		timeout,
	);

	it.live(
		'setMode(alwaysOn) over a running on-demand daemon leaves one, launchd-owned',
		() =>
			scenario((world) =>
				Effect.gen(function* () {
					const daemon = yield* world.client(buildA);
					yield* Effect.scoped(
						daemon.connect({ ifNotRunning: DaemonMode.onDemand('1 minute') }),
					);
					const unmanaged = yield* world.running(daemon);
					if (Option.isNone(unmanaged)) return yield* Effect.die('not started');
					expect(unmanaged.value.mode._tag).toBe('OnDemand');
					expect(printJob(world.label).loaded).toBe(false);

					yield* daemon.setMode(DaemonMode.alwaysOn);

					const managed = yield* eventually(
						'the always-on daemon',
						world.running(daemon),
						Option.isSome,
					);
					if (Option.isNone(managed)) return yield* Effect.die('unreachable');
					expect(managed.value.mode._tag).toBe('AlwaysOn');
					expect(managed.value.pid).not.toBe(unmanaged.value.pid);
					expect(isAlive(unmanaged.value.pid)).toBe(false);
					expect(daemonPids(world.label)).toEqual([managed.value.pid]);
					expect(printJob(world.label).pid).toEqual(
						Option.some(managed.value.pid),
					);
					// The on-demand daemon was told to shut down, in the shared log.
					expect(yield* world.readLog).toContain('daemon shutting down');
				}),
			),
		timeout,
	);

	it.live(
		'setMode(onDemand) removes the plist and leaves an unmanaged daemon that idles out',
		() =>
			scenario((world) =>
				Effect.gen(function* () {
					const daemon = yield* world.client(buildA);
					yield* daemon.setMode(DaemonMode.alwaysOn);
					const managed = yield* eventually(
						'the always-on daemon',
						world.running(daemon),
						Option.isSome,
					);
					if (Option.isNone(managed)) return yield* Effect.die('unreachable');

					yield* daemon.setMode(DaemonMode.onDemand('2 seconds'));

					const status = yield* daemon.status;
					expect(status.installed).toBe(false);
					expect(status.loaded).toBe(false);
					expect(yield* world.fs.exists(world.plistPath)).toBe(false);
					expect(printJob(world.label).loaded).toBe(false);
					expect(isAlive(managed.value.pid)).toBe(false);

					const unmanaged = yield* eventually(
						'the on-demand daemon',
						world.running(daemon),
						Option.isSome,
					);
					if (Option.isNone(unmanaged)) return yield* Effect.die('unreachable');
					expect(unmanaged.value.mode._tag).toBe('OnDemand');
					expect(unmanaged.value.pid).not.toBe(managed.value.pid);
					expect(printJob(world.label).loaded).toBe(false);

					yield* eventually(
						'the idle daemon to exit',
						world.running(daemon),
						Option.isNone,
						'15 seconds',
					);
					expect(daemonPids(world.label)).toEqual([]);
				}),
			),
		timeout,
	);

	it.live(
		'a newer client restarts an older always-on daemon through launchd',
		() =>
			scenario((world) =>
				Effect.gen(function* () {
					const older = yield* world.client(buildA);
					yield* older.setMode(DaemonMode.alwaysOn);
					const before = yield* eventually(
						'the always-on daemon',
						world.running(older),
						Option.isSome,
					);
					if (Option.isNone(before)) return yield* Effect.die('unreachable');
					expect(before.value.buildId).toBe('build-a');

					const newer = yield* world.client(buildB);
					yield* Effect.scoped(newer.connect());

					const after = yield* world.running(newer);
					if (Option.isNone(after)) return yield* Effect.die('not running');
					expect(after.value.buildId).toBe('build-b');
					expect(after.value.mode._tag).toBe('AlwaysOn');
					expect(after.value.pid).not.toBe(before.value.pid);
					expect(daemonPids(world.label)).toEqual([after.value.pid]);
					expect(printJob(world.label).pid).toEqual(
						Option.some(after.value.pid),
					);

					const plist = yield* world.fs.readFileString(world.plistPath);
					expect(plist).toContain('<string>build-b</string>');
					expect(plist).not.toContain('<string>build-a</string>');
					const info = yield* world.fs.stat(world.plistPath);
					expect(info.mode & 0o777).toBe(0o600);

					// launchd's StandardOutPath: the old daemon logged its shutdown there.
					expect(yield* world.readLog).toContain('daemon shutting down');
				}),
			),
		timeout,
	);
});
