import { dirname } from 'node:path';
import { fileURLToPath } from 'node:url';
import * as BunServices from '@effect/platform-bun/BunServices';
import { describe, expect, it } from '@effect/vitest';
import {
	Deferred,
	Duration,
	Effect,
	Fiber,
	FileSystem,
	Layer,
	Option,
	type Path,
	Queue,
	Ref,
	Schedule,
	type Scope,
	Stream,
	SubscriptionRef,
} from 'effect';
import { daemonExitTimeout, resolveConfig } from '../src/daemon/config.ts';
import { connect } from '../src/daemon/connect.ts';
import * as DaemonMode from '../src/daemon/DaemonMode.ts';
import { UnsupportedPlatform } from '../src/daemon/errors.ts';
import { awaitHello, probe, sendReply } from '../src/daemon/handshake.ts';
import {
	Launchctl,
	type LaunchdJob,
	renderPlist,
	writePlist,
} from '../src/daemon/launchd.ts';
import {
	controlLockTimeout,
	shutdownAndWait,
} from '../src/daemon/lifecycle.ts';
import { releaseLock, tryLock } from '../src/daemon/lock.ts';
import { applyMode, setMode, status } from '../src/daemon/mode.ts';
import { ensureRuntimeDir, homeDir } from '../src/daemon/paths.ts';
import {
	type DaemonConnection,
	type DaemonSocketData,
	daemonSocketHandlers,
} from '../src/daemon/port.ts';
import {
	keepAwake,
	makeServeState,
	type ServeState,
	serve,
} from '../src/daemon/serve.ts';
import { spawnDetached } from '../src/daemon/spawn.ts';
import { makeFakeLaunchctl } from './support/fake-launchctl.ts';

const fixture = fileURLToPath(
	new URL('./fixtures/daemon-mode/daemon.ts', import.meta.url),
);
const label = 'dev.deskkit-test.daemon';
const timeout = 20_000;
const onDarwin = process.platform === 'darwin';

/** Runs `effect` with `process.platform` reading as `platform`, as on a machine that has no launchd. */
const onPlatform =
	(platform: NodeJS.Platform) =>
	<A, E, R>(effect: Effect.Effect<A, E, R>) =>
		Effect.acquireUseRelease(
			Effect.sync(() => {
				const original = process.platform;
				Object.defineProperty(process, 'platform', { value: platform });
				return original;
			}),
			() => effect,
			(original) =>
				Effect.sync(() => {
					Object.defineProperty(process, 'platform', { value: original });
				}),
		);

/** A `Launchctl` that, like the real one off macOS, fails every call. */
const unsupportedLaunchctl = Layer.succeed(
	Launchctl,
	Launchctl.of({
		run: () =>
			Effect.fail(
				new UnsupportedPlatform({ platform: 'linux', operation: 'launchctl' }),
			),
	}),
);

const poll = Schedule.spaced('20 millis').pipe(
	Schedule.upTo({ duration: '5 seconds' }),
);

const eventually = <E, R>(check: Effect.Effect<boolean, E, R>) =>
	Effect.flatMap(check, (ok) =>
		ok ? Effect.void : Effect.fail('condition not met yet'),
	).pipe(Effect.retry(poll));

interface HarnessOptions {
	readonly command?: ReadonlyArray<string>;
	readonly startTimeout?: Duration.Input;
	readonly shutdownGrace?: Duration.Input;
	readonly loaded?: ReadonlyArray<string>;
	readonly onBootout?: (label: string) => Effect.Effect<void>;
	/** How long a job launchd starts takes to answer; none by default. */
	readonly bootLag?: Duration.Input;
}

/**
 * One temp dir holding the runtime dir, log and LaunchAgents dir, a fake
 * launchctl, and a `ServeState` for the *client* side (a daemon running
 * in-process gets its own). A daemon the test spawns is shut down on the way out.
 */
const makeHarness = (options: HarnessOptions = {}) =>
	Effect.gen(function* () {
		const fs = yield* FileSystem.FileSystem;
		const root = yield* fs.makeTempDirectoryScoped({ prefix: 'dks-' });
		const paths = {
			runtimeDir: root,
			logFile: `${root}/logs/daemon.log`,
			launchAgentsDir: `${root}/agents`,
		};
		const config = yield* resolveConfig({
			name: 'deskkit-test',
			buildId: 'build-a',
			buildTime: 1_000,
			command: options.command ?? [process.execPath, fixture],
			env: {
				PATH: '/usr/bin:/bin',
				FIXTURE_RUNTIME_DIR: paths.runtimeDir,
				FIXTURE_LOG_FILE: paths.logFile,
				FIXTURE_AGENTS_DIR: paths.launchAgentsDir,
				FIXTURE_BUILD_ID: 'build-a',
				FIXTURE_BUILD_TIME: '1000',
			},
			startTimeout: options.startTimeout ?? '5 seconds',
			shutdownGrace: options.shutdownGrace ?? '2 seconds',
			paths,
		});
		const scope = yield* Effect.scope;
		const services = yield* Effect.context<FileSystem.FileSystem | Path.Path>();
		const fake = makeFakeLaunchctl({
			loaded: options.loaded,
			onBootout: options.onBootout,
			// What launchd's RunAtLoad does: the loaded job comes up as an AlwaysOn daemon.
			onStart: () =>
				Effect.sleep(options.bootLag ?? 0).pipe(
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
					Effect.asVoid,
				),
		});
		const state = yield* makeServeState;
		yield* Effect.addFinalizer(() =>
			shutdownAndWait(config).pipe(Effect.ignore),
		);
		return { config, fake, state };
	});

type Harness = Effect.Success<ReturnType<typeof makeHarness>>;

const scenario = (
	options: HarnessOptions,
	body: (
		harness: Harness,
	) => Effect.Effect<
		void,
		unknown,
		FileSystem.FileSystem | Path.Path | Launchctl | Scope.Scope
	>,
) =>
	Effect.gen(function* () {
		const harness = yield* makeHarness(options);
		yield* body(harness).pipe(Effect.provide(harness.fake.layer));
	}).pipe(Effect.scoped, Effect.provide(BunServices.layer));

/** Runs `serve` in this process; resolves once it answers a handshake. */
const startDaemon = (
	harness: Harness,
	mode: DaemonMode.DaemonMode,
	state?: ServeState,
) =>
	Effect.gen(function* () {
		const daemonState = state ?? (yield* makeServeState);
		const fiber = yield* Effect.forkChild(
			serve(harness.config, daemonState, {
				onConnection: () => Effect.void,
				mode,
			}),
		);
		yield* eventually(probe(harness.config).pipe(Effect.map(Option.isSome)));
		return { fiber, state: daemonState };
	});

const jobOf = (harness: Harness, command = harness.config.command) =>
	Effect.gen(function* () {
		return {
			label,
			plistPath: harness.config.paths.plistPath,
			command,
			env: harness.config.env,
			home: yield* homeDir,
			runtimeDir: harness.config.paths.runtimeDir,
			logFile: harness.config.paths.logFile,
		} satisfies LaunchdJob;
	});

/** What an earlier AlwaysOn `setMode` would have left behind. */
const installPlist = (
	harness: Harness,
	options?: {
		readonly command?: ReadonlyArray<string>;
		readonly loaded?: boolean;
	},
) =>
	Effect.gen(function* () {
		yield* writePlist(yield* jobOf(harness, options?.command));
		if (options?.loaded !== false) harness.fake.loaded.add(label);
		harness.fake.calls.length = 0;
	});

/** The launchctl calls that changed something. */
const verbs = (harness: Harness) =>
	harness.fake.calls
		.filter((call) => !call.startsWith('print'))
		.map((call) =>
			call
				.split(' ')
				.slice(0, call.startsWith('kickstart -k') ? 2 : 1)
				.join(' '),
		);

const exists = (path: string) =>
	Effect.gen(function* () {
		const fs = yield* FileSystem.FileSystem;
		return yield* fs.exists(path);
	});

const probeMode = (harness: Harness) =>
	probe(harness.config).pipe(
		Effect.map((reply) => Option.map(reply, (found) => found.mode)),
	);

const probePid = (harness: Harness) =>
	probe(harness.config).pipe(
		Effect.map((reply) => Option.map(reply, (found) => found.pid)),
	);

const alwaysOn = DaemonMode.alwaysOn;

describe('status', () => {
	it.live('reports nothing for a fresh runtime dir', () =>
		scenario({}, (harness) =>
			Effect.gen(function* () {
				const result = yield* status(harness.config);
				expect(result).toEqual({
					installed: false,
					loaded: false,
					running: Option.none(),
				});
			}),
		),
	);

	it.live('reports the plist, the loaded job and the running daemon', () =>
		scenario({}, (harness) =>
			Effect.gen(function* () {
				yield* installPlist(harness);
				const mode = DaemonMode.onDemand('1 minute');
				yield* startDaemon(harness, mode);
				const result = yield* status(harness.config);
				expect(result.installed).toBe(true);
				expect(result.loaded).toBe(true);
				expect(result.running).toEqual(
					Option.some({
						pid: process.pid,
						buildId: 'build-a',
						buildTime: 1_000,
						mode,
					}),
				);
			}),
		),
	);

	it.live('reports a plist that is not loaded, and repairs nothing', () =>
		scenario({}, (harness) =>
			Effect.gen(function* () {
				yield* installPlist(harness, { loaded: false });
				const result = yield* status(harness.config);
				expect(result.installed).toBe(true);
				expect(result.loaded).toBe(false);
				expect(verbs(harness)).toEqual([]);
			}),
		),
	);

	it.live('reports a loaded job whose plist is gone', () =>
		scenario({ loaded: [label] }, (harness) =>
			Effect.gen(function* () {
				const result = yield* status(harness.config);
				expect(result.installed).toBe(false);
				expect(result.loaded).toBe(true);
				expect(verbs(harness)).toEqual([]);
			}),
		),
	);

	it.live(
		'off macOS reports the plist file as it is and loaded as false, without asking launchd',
		() =>
			scenario({}, (harness) =>
				Effect.gen(function* () {
					yield* installPlist(harness);
					const result = yield* status(harness.config).pipe(
						onPlatform('linux'),
						Effect.provide(unsupportedLaunchctl),
					);
					expect(result.installed).toBe(true);
					expect(result.loaded).toBe(false);
					expect(harness.fake.calls).toEqual([]);
				}),
			),
	);
});

describe('setMode guards', () => {
	it.live('fails inside the process that is serving', () =>
		scenario({}, (harness) =>
			Effect.gen(function* () {
				yield* startDaemon(
					harness,
					DaemonMode.onDemand('1 minute'),
					harness.state,
				);
				const toOnDemand = yield* setMode(
					harness.config,
					harness.state,
					DaemonMode.onDemand('5 seconds'),
				).pipe(Effect.flip);
				expect(toOnDemand._tag).toBe('SetModeInsideDaemon');
				const toAlwaysOn = yield* setMode(
					harness.config,
					harness.state,
					alwaysOn,
				).pipe(Effect.flip);
				expect(toAlwaysOn._tag).toBe('SetModeInsideDaemon');
				expect(verbs(harness)).toEqual([]);
			}),
		),
	);

	it.live.skipIf(onDarwin)(
		'refuses AlwaysOn off macOS before touching anything',
		() =>
			scenario({}, (harness) =>
				Effect.gen(function* () {
					const error = yield* setMode(
						harness.config,
						harness.state,
						alwaysOn,
					).pipe(Effect.flip);
					expect(error._tag).toBe('UnsupportedPlatform');
					expect(yield* exists(harness.config.paths.plistPath)).toBe(false);
					expect(verbs(harness)).toEqual([]);
				}),
			),
	);
});

describe('setMode to AlwaysOn', () => {
	it.live.skipIf(!onDarwin)(
		'creates the log dir when it only has to kickstart a current, loaded job',
		() =>
			scenario({}, (harness) =>
				Effect.gen(function* () {
					yield* installPlist(harness);
					expect(yield* exists(dirname(harness.config.paths.logFile))).toBe(
						false,
					);
					yield* setMode(harness.config, harness.state, alwaysOn);
					expect(verbs(harness)).toEqual(['kickstart -k']);
					expect(yield* exists(dirname(harness.config.paths.logFile))).toBe(
						true,
					);
				}),
			),
		timeout,
	);

	it.live.skipIf(!onDarwin)(
		'writes the plist before the running daemon is shut down, then reloads',
		() =>
			scenario({}, (harness) =>
				Effect.gen(function* () {
					const daemon = yield* startDaemon(
						harness,
						DaemonMode.onDemand('1 minute'),
					);
					const release = yield* Deferred.make<void>();
					yield* Effect.forkChild(
						keepAwake(daemon.state)(Deferred.await(release)),
					);
					yield* eventually(
						SubscriptionRef.get(daemon.state.holds).pipe(
							Effect.map((holds) => holds === 1),
						),
					);

					const switching = yield* Effect.forkChild(
						setMode(harness.config, harness.state, alwaysOn),
					);
					// The daemon stops listening the moment it takes `Shutdown`, then
					// lingers on its `keepAwake` hold: the plist must already be there.
					yield* eventually(
						probe(harness.config).pipe(Effect.map(Option.isNone)),
					);
					expect(yield* exists(harness.config.paths.plistPath)).toBe(true);
					const stillHeld = yield* tryLock(
						harness.config.paths.daemonLockPath,
					).pipe(Effect.flip);
					expect(stillHeld._tag).toBe('LockHeld');
					expect(verbs(harness)).toEqual([]);

					yield* Deferred.succeed(release, undefined);
					yield* Fiber.join(switching);
					yield* Fiber.join(daemon.fiber);
					expect(verbs(harness)).toEqual(['bootout', 'bootstrap']);
					expect(harness.fake.loaded.has(label)).toBe(true);
				}),
			),
		timeout,
	);

	it.live.skipIf(!onDarwin)(
		'installs and loads when nothing is running or installed',
		() =>
			scenario({}, (harness) =>
				Effect.gen(function* () {
					yield* setMode(harness.config, harness.state, alwaysOn);
					const fs = yield* FileSystem.FileSystem;
					const plist = yield* fs.readFileString(
						harness.config.paths.plistPath,
					);
					expect(plist).toBe(renderPlist(yield* jobOf(harness)));
					expect(plist).toContain('AlwaysOn');
					expect(verbs(harness)).toEqual(['bootout', 'bootstrap']);
					expect(harness.fake.loaded.has(label)).toBe(true);
				}),
			),
		timeout,
	);

	it.live.skipIf(!onDarwin)(
		'rejects an unrepresentable job before writing or stopping anything',
		() =>
			scenario({ command: [process.execPath, 'serve\u0001'] }, (harness) =>
				Effect.gen(function* () {
					yield* startDaemon(harness, DaemonMode.onDemand('1 minute'));
					const pidBefore = yield* probePid(harness);
					const error = yield* setMode(
						harness.config,
						harness.state,
						alwaysOn,
					).pipe(Effect.flip);
					expect(error).toMatchObject({
						_tag: 'InvalidLaunchdValue',
						key: 'command[1]',
					});
					expect(yield* exists(harness.config.paths.plistPath)).toBe(false);
					expect(verbs(harness)).toEqual([]);
					expect(yield* probePid(harness)).toEqual(pidBefore);
				}),
			),
		timeout,
	);

	it.live.skipIf(!onDarwin)(
		'holds control.lock until the job answers, so a racing connect does not kickstart -k it',
		() =>
			scenario({ bootLag: '600 millis' }, (harness) =>
				Effect.gen(function* () {
					const switching = yield* Effect.forkChild(
						setMode(harness.config, harness.state, alwaysOn),
					);
					yield* eventually(Effect.sync(() => harness.fake.loaded.has(label)));
					yield* Effect.scoped(
						connect(harness.config, {
							ifNotRunning: DaemonMode.onDemand('1 minute'),
						}),
					);
					yield* Fiber.join(switching);
					expect(
						harness.fake.calls.filter((call) => call.startsWith('kickstart')),
					).toEqual([]);
					expect(yield* probeMode(harness)).toEqual(Option.some(alwaysOn));
				}),
			),
		timeout,
	);

	it.live.skipIf(!onDarwin)(
		'leaves a current plist and a running AlwaysOn daemon alone',
		() =>
			scenario({}, (harness) =>
				Effect.gen(function* () {
					yield* installPlist(harness);
					yield* startDaemon(harness, alwaysOn);
					const before = yield* probePid(harness);
					yield* setMode(harness.config, harness.state, alwaysOn);
					expect(verbs(harness)).toEqual([]);
					expect(yield* probePid(harness)).toEqual(before);
				}),
			),
		timeout,
	);

	it.live.skipIf(!onDarwin)(
		'kickstarts a current, loaded job that is not running',
		() =>
			scenario({}, (harness) =>
				Effect.gen(function* () {
					yield* installPlist(harness);
					yield* setMode(harness.config, harness.state, alwaysOn);
					expect(verbs(harness)).toEqual(['kickstart -k']);
				}),
			),
		timeout,
	);

	it.live.skipIf(!onDarwin)(
		'bootstraps a current plist that launchd lost',
		() =>
			scenario({}, (harness) =>
				Effect.gen(function* () {
					yield* installPlist(harness, { loaded: false });
					yield* setMode(harness.config, harness.state, alwaysOn);
					expect(verbs(harness)).toEqual(['bootout', 'bootstrap']);
					expect(harness.fake.loaded.has(label)).toBe(true);
				}),
			),
		timeout,
	);

	it.live.skipIf(!onDarwin)(
		'rewrites a plist whose bytes differ, restarting the daemon',
		() =>
			scenario({}, (harness) =>
				Effect.gen(function* () {
					yield* installPlist(harness, { command: ['/old/bun', 'serve.ts'] });
					const daemon = yield* startDaemon(harness, alwaysOn);
					yield* setMode(harness.config, harness.state, alwaysOn);
					yield* Fiber.join(daemon.fiber);
					const fs = yield* FileSystem.FileSystem;
					expect(yield* fs.readFileString(harness.config.paths.plistPath)).toBe(
						renderPlist(yield* jobOf(harness)),
					);
					expect(verbs(harness)).toEqual(['bootout', 'bootstrap']);
				}),
			),
		timeout,
	);

	it.live.skipIf(!onDarwin)(
		'replaces an identical AlwaysOn daemon when asked to restart',
		() =>
			scenario({}, (harness) =>
				Effect.gen(function* () {
					yield* installPlist(harness);
					const daemon = yield* startDaemon(harness, alwaysOn);
					yield* applyMode(harness.config, alwaysOn, { restart: true });
					yield* Fiber.join(daemon.fiber);
					expect(verbs(harness)).toEqual(['bootout', 'bootstrap']);
				}),
			),
		timeout,
	);
});

describe('setMode to OnDemand', () => {
	const target = DaemonMode.onDemand('7 seconds');

	it.live(
		'lets an AlwaysOn daemon finish its keepAwake work before the job is booted out',
		() =>
			Effect.gen(function* () {
				const daemonFiber = yield* Ref.make<
					Option.Option<Fiber.Fiber<unknown, unknown>>
				>(Option.none());
				const finishedJob = yield* Ref.make(false);
				const finishedAtBootout = yield* Ref.make(false);
				// launchd SIGTERMs the daemon's process on bootout.
				const onBootout = () =>
					Effect.gen(function* () {
						yield* Ref.set(finishedAtBootout, yield* Ref.get(finishedJob));
						const fiber = yield* Ref.get(daemonFiber);
						if (Option.isSome(fiber)) yield* Fiber.interrupt(fiber.value);
					});
				yield* scenario({ onBootout }, (harness) =>
					Effect.gen(function* () {
						yield* installPlist(harness);
						const daemon = yield* startDaemon(harness, alwaysOn);
						yield* Ref.set(daemonFiber, Option.some(daemon.fiber));
						yield* Effect.forkChild(
							Effect.sleep('400 millis').pipe(
								Effect.andThen(Ref.set(finishedJob, true)),
								keepAwake(daemon.state),
							),
						);
						yield* eventually(
							SubscriptionRef.get(daemon.state.holds).pipe(
								Effect.map((holds) => holds === 1),
							),
						);
						yield* setMode(harness.config, harness.state, target);
						expect(yield* Ref.get(finishedAtBootout)).toBe(true);
					}),
				);
			}),
		timeout,
	);

	it.live(
		'uninstalls an AlwaysOn job that is not running without starting anything',
		() =>
			scenario({}, (harness) =>
				Effect.gen(function* () {
					yield* installPlist(harness);
					yield* setMode(harness.config, harness.state, target);
					expect(yield* exists(harness.config.paths.plistPath)).toBe(false);
					expect(harness.fake.loaded.has(label)).toBe(false);
					expect(verbs(harness)).toEqual(['bootout']);
					expect(yield* probe(harness.config)).toEqual(Option.none());
					expect(yield* exists(harness.config.paths.logFile)).toBe(false);
				}),
			),
		timeout,
	);

	it.live(
		'boots out a loaded job whose plist is already gone',
		() =>
			scenario({ loaded: [label] }, (harness) =>
				Effect.gen(function* () {
					yield* setMode(harness.config, harness.state, target);
					expect(verbs(harness)).toEqual(['bootout']);
					expect(harness.fake.loaded.has(label)).toBe(false);
				}),
			),
		timeout,
	);

	it.live(
		'restarts a running AlwaysOn daemon as an on-demand one',
		() =>
			scenario({}, (harness) =>
				Effect.gen(function* () {
					yield* installPlist(harness);
					// The fake's bootout doesn't stop processes, as launchd would.
					const daemon = yield* startDaemon(harness, alwaysOn);
					yield* setMode(harness.config, harness.state, target);
					yield* Fiber.join(daemon.fiber);
					expect(yield* exists(harness.config.paths.plistPath)).toBe(false);
					yield* eventually(
						probeMode(harness).pipe(
							Effect.map(
								(mode) => Option.isSome(mode) && mode.value._tag === 'OnDemand',
							),
						),
					);
					expect(yield* probeMode(harness)).toEqual(Option.some(target));
					expect(yield* probePid(harness)).not.toEqual(
						Option.some(process.pid),
					);
				}),
			),
		timeout,
	);

	it.live(
		'retunes an on-demand daemon that survived the uninstall',
		() =>
			scenario({}, (harness) =>
				Effect.gen(function* () {
					yield* installPlist(harness);
					yield* startDaemon(harness, DaemonMode.onDemand('1 minute'));
					yield* setMode(harness.config, harness.state, target);
					yield* eventually(
						probeMode(harness).pipe(
							Effect.map(
								(mode) =>
									Option.isSome(mode) &&
									mode.value._tag === 'OnDemand' &&
									mode.value.idleTimeout.toString() ===
										target.idleTimeout.toString(),
							),
						),
					);
					expect(yield* probePid(harness)).toEqual(Option.some(process.pid));
					expect(verbs(harness)).toEqual(['bootout']);
					expect(yield* exists(harness.config.paths.logFile)).toBe(false);
				}),
			),
		timeout,
	);

	it.live(
		'retunes a running on-demand daemon in place',
		() =>
			scenario({}, (harness) =>
				Effect.gen(function* () {
					yield* startDaemon(harness, DaemonMode.onDemand('1 minute'));
					yield* setMode(harness.config, harness.state, target);
					yield* eventually(
						probeMode(harness).pipe(
							Effect.map(
								(mode) =>
									Option.isSome(mode) &&
									mode.value._tag === 'OnDemand' &&
									mode.value.idleTimeout.toString() ===
										target.idleTimeout.toString(),
							),
						),
					);
					expect(yield* probePid(harness)).toEqual(Option.some(process.pid));
					expect(verbs(harness)).toEqual([]);
					expect(yield* exists(harness.config.paths.logFile)).toBe(false);
				}),
			),
		timeout,
	);

	it.live(
		'replaces a hand-run AlwaysOn daemon that has no plist',
		() =>
			scenario({}, (harness) =>
				Effect.gen(function* () {
					const daemon = yield* startDaemon(harness, alwaysOn);
					yield* setMode(harness.config, harness.state, target);
					yield* Fiber.join(daemon.fiber);
					yield* eventually(probeMode(harness).pipe(Effect.map(Option.isSome)));
					expect(yield* probeMode(harness)).toEqual(Option.some(target));
				}),
			),
		timeout,
	);

	it.live(
		"swaps a live daemon's timeout without launchd, as on a platform that has none",
		() =>
			scenario({}, (harness) =>
				Effect.gen(function* () {
					const daemon = yield* startDaemon(
						harness,
						DaemonMode.onDemand('1 minute'),
					);
					const pid = yield* probePid(harness);
					yield* setMode(harness.config, harness.state, target).pipe(
						onPlatform('linux'),
						Effect.provide(unsupportedLaunchctl),
					);
					expect(yield* probeMode(harness)).toEqual(Option.some(target));
					expect(yield* probePid(harness)).toEqual(pid);
					expect(daemon.fiber.pollUnsafe()).toBeUndefined();
				}),
			),
		timeout,
	);

	it.live('does nothing when nothing is running or installed', () =>
		scenario({}, (harness) =>
			Effect.gen(function* () {
				yield* setMode(harness.config, harness.state, target);
				expect(verbs(harness)).toEqual([]);
				expect(yield* probe(harness.config)).toEqual(Option.none());
				expect(yield* exists(harness.config.paths.plistPath)).toBe(false);
				expect(yield* exists(harness.config.paths.logFile)).toBe(false);
			}),
		),
	);
});

describe('shutdownAndWait', () => {
	it.live('tolerates a daemon that is not there', () =>
		scenario({}, (harness) => shutdownAndWait(harness.config)),
	);

	it.live(
		'returns once the daemon has released its lock',
		() =>
			scenario({}, (harness) =>
				Effect.gen(function* () {
					const daemon = yield* startDaemon(
						harness,
						DaemonMode.onDemand('1 minute'),
					);
					yield* shutdownAndWait(harness.config);
					const lock = yield* tryLock(harness.config.paths.daemonLockPath);
					yield* releaseLock(lock);
					yield* Fiber.join(daemon.fiber);
				}),
			),
		timeout,
	);

	it.live(
		'keeps sending Shutdown while the lock is held, reaching a daemon that binds late',
		() =>
			scenario(
				{ startTimeout: '1 second', shutdownGrace: '1 second' },
				(harness) =>
					Effect.gen(function* () {
						yield* ensureRuntimeDir(harness.config.paths);
						// A daemon between claiming `daemon.lock` and binding its socket.
						const held = yield* tryLock(harness.config.paths.daemonLockPath);
						const waiting = yield* Effect.forkChild(
							shutdownAndWait(harness.config),
						);
						yield* Effect.sleep('300 millis');

						const incoming = yield* Queue.unbounded<DaemonConnection>();
						yield* Effect.acquireRelease(
							Effect.sync(() =>
								Bun.listen({
									unix: harness.config.paths.socketPath,
									data: undefined as DaemonSocketData,
									socket: daemonSocketHandlers((connection) => {
										Queue.offerUnsafe(incoming, connection);
									}),
								}),
							),
							(listener) => Effect.sync(() => listener.stop(true)),
						);
						yield* Effect.forkScoped(
							Stream.fromQueue(incoming).pipe(
								Stream.runForEach((connection) =>
									Effect.gen(function* () {
										yield* awaitHello(connection);
										yield* sendReply(connection, 'Ok', {
											pid: process.pid,
											build: harness.config.build,
											mode: DaemonMode.onDemand('1 minute'),
										});
										yield* Stream.fromQueue(connection.control).pipe(
											Stream.filter((message) => message._tag === 'Shutdown'),
											Stream.runHead,
										);
										yield* releaseLock(held);
									}).pipe(Effect.ignore, Effect.forkChild),
								),
							),
						);

						const exit = yield* Fiber.join(waiting).pipe(
							Effect.timeout('3 seconds'),
						);
						expect(exit).toBeUndefined();
					}),
			),
		// Without the re-send this waits out the full 7s daemon-exit timeout.
		10_000,
	);

	it.live(
		'times out when something else keeps the lock',
		() =>
			scenario(
				{ startTimeout: '300 millis', shutdownGrace: '100 millis' },
				(harness) =>
					Effect.gen(function* () {
						yield* shutdownAndWait(harness.config);
						yield* Effect.acquireRelease(
							tryLock(harness.config.paths.daemonLockPath),
							releaseLock,
						);
						const error = yield* shutdownAndWait(harness.config).pipe(
							Effect.flip,
						);
						expect(error._tag).toBe('DaemonStopTimeout');
						if (error._tag !== 'DaemonStopTimeout') return;
						expect(Duration.toMillis(error.timeout)).toBe(
							Duration.toMillis(daemonExitTimeout(harness.config)),
						);
					}),
			),
		// The daemon-exit wait now includes the fixed 5s unwind allowance.
		10_000,
	);

	it.live(
		'times out, rather than failing, when the daemon accepts but never answers',
		() =>
			scenario(
				{ startTimeout: '300 millis', shutdownGrace: '100 millis' },
				(harness) =>
					Effect.gen(function* () {
						yield* ensureRuntimeDir(harness.config.paths);
						yield* Effect.acquireRelease(
							tryLock(harness.config.paths.daemonLockPath),
							releaseLock,
						);
						yield* Effect.acquireRelease(
							Effect.sync(() =>
								Bun.listen({
									unix: harness.config.paths.socketPath,
									data: undefined as DaemonSocketData,
									socket: daemonSocketHandlers(() => {}),
								}),
							),
							(listener) => Effect.sync(() => listener.stop(true)),
						);
						const error = yield* shutdownAndWait(harness.config).pipe(
							Effect.flip,
						);
						expect(error._tag).toBe('DaemonStopTimeout');
					}),
			),
		// Every send waits out the 5s handshake timeout.
		30_000,
	);
});

describe('setMode', () => {
	it.live(
		'is ControlLockTimeout, carrying the wait, when control.lock stays held',
		() =>
			scenario(
				{ startTimeout: '300 millis', shutdownGrace: '100 millis' },
				(harness) =>
					Effect.gen(function* () {
						yield* ensureRuntimeDir(harness.config.paths);
						yield* Effect.acquireRelease(
							tryLock(harness.config.paths.controlLockPath),
							releaseLock,
						);
						const error = yield* setMode(
							harness.config,
							harness.state,
							DaemonMode.onDemand('1 minute'),
						).pipe(Effect.flip);
						expect(error._tag).toBe('ControlLockTimeout');
						if (error._tag !== 'ControlLockTimeout') return;
						expect(Duration.toMillis(error.timeout)).toBe(
							Duration.toMillis(controlLockTimeout(harness.config)),
						);
					}),
			),
		10_000,
	);
});

describe('spawnDetached', () => {
	it.live(
		'starts a daemon in the given mode, logging to the log file',
		() =>
			scenario({}, (harness) =>
				Effect.gen(function* () {
					const mode = DaemonMode.onDemand('1 minute');
					const spawned = yield* spawnDetached(harness.config, mode);
					yield* eventually(
						probe(harness.config).pipe(Effect.map(Option.isSome)),
					);
					expect(yield* probeMode(harness)).toEqual(Option.some(mode));
					expect(yield* probePid(harness)).toEqual(Option.some(spawned.pid));
					expect(yield* spawned.exited).toBe(false);
					expect(yield* exists(harness.config.paths.logFile)).toBe(true);
				}),
			),
		timeout,
	);

	it.live(
		'hands the child exactly config.env, HOME and the mode',
		() =>
			scenario({ command: ['/usr/bin/env'] }, (harness) =>
				Effect.gen(function* () {
					yield* Effect.acquireRelease(
						Effect.sync(() => {
							process.env.DESKKIT_LEAK_CHECK = 'leaked';
						}),
						() =>
							Effect.sync(() => {
								delete process.env.DESKKIT_LEAK_CHECK;
							}),
					);
					const spawned = yield* spawnDetached(
						harness.config,
						DaemonMode.onDemand('1 minute'),
					);
					yield* eventually(spawned.exited);
					const fs = yield* FileSystem.FileSystem;
					const log = yield* fs.readFileString(harness.config.paths.logFile);
					expect(log).toContain('PATH=/usr/bin:/bin');
					expect(log).toContain(`HOME=${yield* homeDir}`);
					expect(log).toContain('DESKKIT_DAEMON_MODE=');
					expect(log).not.toContain('DESKKIT_LEAK_CHECK');
				}),
			),
		timeout,
	);

	it.live('reports a program that cannot be launched as exited', () =>
		scenario({ command: ['/nonexistent/deskkit-daemon'] }, (harness) =>
			Effect.gen(function* () {
				const spawned = yield* spawnDetached(
					harness.config,
					DaemonMode.onDemand('1 minute'),
				);
				yield* eventually(spawned.exited);
			}),
		),
	);
});
