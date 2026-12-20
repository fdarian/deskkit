import * as BunServices from '@effect/platform-bun/BunServices';
import { describe, expect, it } from '@effect/vitest';
import {
	ConfigProvider,
	Deferred,
	Duration,
	Effect,
	Exit,
	Fiber,
	FileSystem,
	Option,
	type Path,
	Queue,
	Ref,
	Schedule,
	type Scope,
} from 'effect';
import { resolveConfig } from '../src/daemon/config.ts';
import * as DaemonMode from '../src/daemon/DaemonMode.ts';
import { dial, type HandshakeIntent, probe } from '../src/daemon/handshake.ts';
import { shutdownAndWait } from '../src/daemon/lifecycle.ts';
import {
	type DaemonConnection,
	type DaemonPort,
	type DaemonSocketData,
	daemonSocketHandlers,
} from '../src/daemon/port.ts';
import { Hello, SetMode, Shutdown } from '../src/daemon/protocol.ts';
import {
	keepAwake,
	makeServeState,
	type ServeState,
	serve,
} from '../src/daemon/serve.ts';

const poll = Schedule.spaced('10 millis').pipe(
	Schedule.upTo({ duration: '3 seconds' }),
);

const noEnv = ConfigProvider.layer(ConfigProvider.fromUnknown({}));

const makeDaemon = (
	options: {
		readonly buildId?: string;
		readonly shutdownGrace?: Duration.Input;
		readonly startTimeout?: Duration.Input;
		readonly runtimeDir?: string;
	} = {},
) =>
	Effect.gen(function* () {
		const fs = yield* FileSystem.FileSystem;
		const runtimeDir =
			options.runtimeDir ??
			(yield* fs.makeTempDirectoryScoped({ prefix: 'dks-' }));
		const config = yield* resolveConfig({
			name: 'deskkit-test',
			buildId: options.buildId ?? 'build-a',
			buildTime: 1_000,
			command: ['/bin/false'],
			env: {},
			shutdownGrace: options.shutdownGrace,
			startTimeout: options.startTimeout,
			paths: {
				runtimeDir,
				logFile: `${runtimeDir}/daemon.log`,
				launchAgentsDir: `${runtimeDir}/agents`,
			},
		});
		return { config, state: yield* makeServeState };
	});

type Daemon = Effect.Success<ReturnType<typeof makeDaemon>>;

const ignoreConnections = () => Effect.void;

const startServe = (
	daemon: Daemon,
	mode: DaemonMode.DaemonMode,
	onConnection: (port: DaemonPort) => Effect.Effect<void> = ignoreConnections,
	state: ServeState = daemon.state,
) => Effect.forkChild(serve(daemon.config, state, { onConnection, mode }));

/** Polls until the daemon's socket answers a handshake. */
const awaitServing = (daemon: Daemon) =>
	probe(daemon.config).pipe(
		Effect.flatMap((reply) =>
			Option.isSome(reply) ? Effect.void : Effect.fail('not serving yet'),
		),
		Effect.retry(poll),
	);

const dialDaemon = (
	daemon: Daemon,
	buildId = daemon.config.build.buildId,
	intent: HandshakeIntent = 'app',
) =>
	dial(
		daemon.config.paths.socketPath,
		{ buildId, buildTime: daemon.config.build.buildTime },
		intent,
	);

const timed = <A, E, R>(effect: Effect.Effect<A, E, R>) =>
	Effect.map(Effect.timed(effect), ([duration, value]) => ({
		millis: Duration.toMillis(duration),
		value,
	}));

/** `Some(exit)` if the fiber finished within `within`. */
const finishesWithin = <A, E>(
	fiber: Fiber.Fiber<A, E>,
	within: Duration.Input,
) => Fiber.await(fiber).pipe(Effect.timeoutOption(within));

const run = <A, E>(
	effect: Effect.Effect<A, E, FileSystem.FileSystem | Path.Path | Scope.Scope>,
) =>
	effect.pipe(
		Effect.scoped,
		Effect.provide(noEnv),
		Effect.provide(BunServices.layer),
	);

describe('serve handshake', () => {
	it.live('answers Ok with pid, build and mode when the build matches', () =>
		run(
			Effect.gen(function* () {
				const daemon = yield* makeDaemon();
				const mode = DaemonMode.onDemand('10 seconds');
				yield* startServe(daemon, mode);
				yield* awaitServing(daemon);
				const dialed = yield* dialDaemon(daemon);
				expect(dialed.reply._tag).toBe('Ok');
				expect(dialed.reply.pid).toBe(process.pid);
				expect(dialed.reply.buildId).toBe('build-a');
				expect(dialed.reply.buildTime).toBe(1_000);
				expect(dialed.reply.mode).toEqual(mode);
			}),
		),
	);

	it.live(
		'answers Mismatch for another build, still accepts Shutdown, and never opens the app',
		() =>
			run(
				Effect.gen(function* () {
					const daemon = yield* makeDaemon();
					const opened = yield* Ref.make(0);
					const fiber = yield* startServe(
						daemon,
						DaemonMode.onDemand('10 seconds'),
						() => Ref.update(opened, (n) => n + 1),
					);
					yield* awaitServing(daemon);
					// awaitServing's own probe handshakes Ok, so it opens once.
					yield* Ref.set(opened, 0);
					yield* Effect.scoped(
						Effect.gen(function* () {
							const dialed = yield* dialDaemon(daemon, 'build-b');
							expect(dialed.reply._tag).toBe('Mismatch');
							expect(dialed.reply.buildId).toBe('build-a');
							yield* dialed.connection.sendControl(new Shutdown());
						}),
					);
					const exit = yield* finishesWithin(fiber, '3 seconds');
					expect(Option.isSome(exit) && Exit.isSuccess(exit.value)).toBe(true);
					expect(yield* Ref.get(opened)).toBe(0);
				}),
			),
	);

	it.live(
		'makes the socket 0600 even in a group- and world-accessible runtime dir',
		() =>
			run(
				Effect.gen(function* () {
					const fs = yield* FileSystem.FileSystem;
					const runtimeDir = yield* fs.makeTempDirectoryScoped({
						prefix: 'dks-',
					});
					yield* fs.chmod(runtimeDir, 0o777);
					const daemon = yield* makeDaemon({ runtimeDir });
					yield* startServe(daemon, DaemonMode.onDemand('10 seconds'));
					yield* awaitServing(daemon);
					const info = yield* fs.stat(daemon.config.paths.socketPath);
					expect(info.mode & 0o777).toBe(0o600);
				}),
			),
	);

	it.live('hands an Ok connection to onConnection with a working port', () =>
		run(
			Effect.gen(function* () {
				const daemon = yield* makeDaemon();
				const received = yield* Ref.make<ReadonlyArray<string>>([]);
				yield* startServe(daemon, DaemonMode.onDemand('10 seconds'), (port) =>
					Effect.sync(() => {
						port.addEventListener('message', (event) => {
							port.postMessage(`echo:${String(event.data)}`);
						});
					}),
				);
				yield* awaitServing(daemon);
				const dialed = yield* dialDaemon(daemon);
				yield* dialed.connection.openApp;
				dialed.connection.port.addEventListener('message', (event) => {
					Effect.runSync(
						Ref.update(received, (all) => [...all, String(event.data)]),
					);
				});
				dialed.connection.port.postMessage('hi');
				yield* Ref.get(received).pipe(
					Effect.filterOrFail(
						(all) => all.length > 0,
						() => 'no echo yet',
					),
					Effect.retry(poll),
				);
				expect(yield* Ref.get(received)).toEqual(['echo:hi']);
			}),
		),
	);
});

describe('serve idle exit', () => {
	it.live('exits after the idle timeout and removes the socket', () =>
		run(
			Effect.gen(function* () {
				const fs = yield* FileSystem.FileSystem;
				const daemon = yield* makeDaemon({ startTimeout: '100 millis' });
				const fiber = yield* startServe(
					daemon,
					DaemonMode.onDemand('300 millis'),
				);
				const finished = yield* timed(Fiber.await(fiber));
				expect(Exit.isSuccess(finished.value)).toBe(true);
				expect(finished.millis).toBeGreaterThanOrEqual(250);
				expect(finished.millis).toBeLessThan(2_000);
				expect(yield* fs.exists(daemon.config.paths.socketPath)).toBe(false);
				expect(yield* Ref.get(daemon.state.serving)).toBe(false);
			}),
		),
	);

	it.live(
		'gives a daemon nobody has dialed yet a full startTimeout, not just the idle timeout',
		() =>
			run(
				Effect.gen(function* () {
					const daemon = yield* makeDaemon({ startTimeout: '1500 millis' });
					const fiber = yield* startServe(
						daemon,
						DaemonMode.onDemand('100 millis'),
					);
					yield* awaitServing(daemon);
					expect(Option.isNone(yield* finishesWithin(fiber, '1 second'))).toBe(
						true,
					);
					const finished = yield* timed(Fiber.await(fiber));
					expect(Exit.isSuccess(finished.value)).toBe(true);
				}),
			),
	);

	it.live(
		'goes back to the idle timeout once a connection has come and gone',
		() =>
			run(
				Effect.gen(function* () {
					const daemon = yield* makeDaemon({ startTimeout: '5 seconds' });
					const fiber = yield* startServe(
						daemon,
						DaemonMode.onDemand('200 millis'),
					);
					yield* awaitServing(daemon);
					yield* Effect.scoped(dialDaemon(daemon));
					const exit = yield* finishesWithin(fiber, '2 seconds');
					expect(Option.isSome(exit) && Exit.isSuccess(exit.value)).toBe(true);
				}),
			),
	);

	it.live(
		'stays up while an Ok connection is open, exits one timeout after it closes',
		() =>
			run(
				Effect.gen(function* () {
					const daemon = yield* makeDaemon();
					const fiber = yield* startServe(
						daemon,
						DaemonMode.onDemand('200 millis'),
					);
					yield* awaitServing(daemon);
					yield* Effect.scoped(
						Effect.gen(function* () {
							const dialed = yield* dialDaemon(daemon);
							expect(dialed.reply._tag).toBe('Ok');
							expect(
								Option.isNone(yield* finishesWithin(fiber, '700 millis')),
							).toBe(true);
						}),
					);
					const finished = yield* timed(Fiber.await(fiber));
					expect(Exit.isSuccess(finished.value)).toBe(true);
					expect(finished.millis).toBeGreaterThanOrEqual(150);
				}),
			),
	);

	it.live(
		'answers Mismatch to a Hello from another protocol, even for the same build',
		() =>
			run(
				Effect.gen(function* () {
					const daemon = yield* makeDaemon();
					const opened = yield* Ref.make(0);
					yield* startServe(daemon, DaemonMode.onDemand('10 seconds'), () =>
						Ref.update(opened, (n) => n + 1),
					);
					yield* awaitServing(daemon);
					yield* Ref.set(opened, 0);

					const answered = Deferred.makeUnsafe<DaemonConnection>();
					yield* Effect.acquireRelease(
						Effect.promise(() =>
							Bun.connect({
								unix: daemon.config.paths.socketPath,
								data: undefined as DaemonSocketData,
								socket: daemonSocketHandlers((connection) =>
									Deferred.doneUnsafe(answered, Effect.succeed(connection)),
								),
							}),
						),
						(socket) => Effect.sync(() => socket.terminate()),
					);
					const connection = yield* Deferred.await(answered);
					yield* connection.sendControl(
						new Hello({
							protocol: 2,
							intent: 'app',
							buildId: daemon.config.build.buildId,
							buildTime: daemon.config.build.buildTime,
						}),
					);
					const reply = yield* Queue.take(connection.control);
					expect(reply._tag).toBe('Mismatch');
					expect(yield* Ref.get(opened)).toBe(0);
				}),
			),
	);

	it.live('does not count a Mismatch connection as open', () =>
		run(
			Effect.gen(function* () {
				const daemon = yield* makeDaemon({ startTimeout: '100 millis' });
				const fiber = yield* startServe(
					daemon,
					DaemonMode.onDemand('200 millis'),
				);
				yield* awaitServing(daemon);
				yield* Effect.scoped(
					Effect.gen(function* () {
						const dialed = yield* dialDaemon(daemon, 'build-b');
						expect(dialed.reply._tag).toBe('Mismatch');
						const exit = yield* finishesWithin(fiber, '1500 millis');
						expect(Option.isSome(exit)).toBe(true);
					}),
				);
			}),
		),
	);

	it.live('does not count an Ok control connection as open', () =>
		run(
			Effect.gen(function* () {
				const daemon = yield* makeDaemon({ startTimeout: '100 millis' });
				const fiber = yield* startServe(
					daemon,
					DaemonMode.onDemand('200 millis'),
				);
				yield* awaitServing(daemon);
				const dialed = yield* dialDaemon(
					daemon,
					daemon.config.build.buildId,
					'control',
				);
				expect(dialed.reply._tag).toBe('Ok');
				expect(Option.isSome(yield* finishesWithin(fiber, '1500 millis'))).toBe(
					true,
				);
			}),
		),
	);

	it.live(
		'a probe loop faster than the idle timeout does not keep the daemon alive',
		() =>
			run(
				Effect.gen(function* () {
					const daemon = yield* makeDaemon({ startTimeout: '100 millis' });
					const fiber = yield* startServe(
						daemon,
						DaemonMode.onDemand('400 millis'),
					);
					yield* awaitServing(daemon);
					const prober = yield* Effect.forkChild(
						probe(daemon.config).pipe(
							Effect.repeat(Schedule.spaced('50 millis')),
						),
					);
					const exit = yield* finishesWithin(fiber, '2 seconds');
					expect(Option.isSome(exit) && Exit.isSuccess(exit.value)).toBe(true);
					yield* Fiber.interrupt(prober);
				}),
			),
	);

	it.live('keepAwake holds the daemon past the timeout', () =>
		run(
			Effect.gen(function* () {
				const daemon = yield* makeDaemon({ startTimeout: '100 millis' });
				const fiber = yield* startServe(
					daemon,
					DaemonMode.onDemand('150 millis'),
				);
				yield* awaitServing(daemon);
				const job = yield* Effect.forkChild(
					Effect.sleep('700 millis').pipe(keepAwake(daemon.state)),
				);
				yield* Effect.sleep('50 millis');
				expect(Option.isNone(yield* finishesWithin(fiber, '500 millis'))).toBe(
					true,
				);
				yield* Fiber.join(job);
				const exit = yield* finishesWithin(fiber, '2 seconds');
				expect(Option.isSome(exit)).toBe(true);
			}),
		),
	);

	it.live('a live SetMode swaps the idle timeout', () =>
		run(
			Effect.gen(function* () {
				const daemon = yield* makeDaemon();
				const fiber = yield* startServe(
					daemon,
					DaemonMode.onDemand('30 seconds'),
				);
				yield* awaitServing(daemon);
				yield* Effect.scoped(
					Effect.gen(function* () {
						const dialed = yield* dialDaemon(daemon);
						yield* dialed.connection.sendControl(
							new SetMode({ mode: DaemonMode.onDemand('200 millis') }),
						);
					}),
				);
				const finished = yield* timed(Fiber.await(fiber));
				expect(Exit.isSuccess(finished.value)).toBe(true);
				expect(finished.millis).toBeLessThan(3_000);
			}),
		),
	);

	it.live('reports the swapped mode to later handshakes', () =>
		run(
			Effect.gen(function* () {
				const daemon = yield* makeDaemon();
				yield* startServe(daemon, DaemonMode.onDemand('30 seconds'));
				yield* awaitServing(daemon);
				const swapped = DaemonMode.onDemand('20 seconds');
				const dialed = yield* dialDaemon(daemon);
				yield* dialed.connection.sendControl(new SetMode({ mode: swapped }));
				const reported = yield* probe(daemon.config).pipe(
					Effect.flatMap((reply) =>
						Option.isSome(reply) && reply.value.mode._tag === 'OnDemand'
							? Effect.succeed(reply.value.mode)
							: Effect.fail('unreachable'),
					),
					Effect.filterOrFail(
						(mode) => Duration.toMillis(mode.idleTimeout) === 20_000,
						() => 'not swapped yet',
					),
					Effect.retry(poll),
				);
				expect(reported).toEqual(swapped);
			}),
		),
	);

	it.live('ignores a wire SetMode while AlwaysOn', () =>
		run(
			Effect.gen(function* () {
				const daemon = yield* makeDaemon();
				const fiber = yield* startServe(daemon, DaemonMode.alwaysOn);
				yield* awaitServing(daemon);
				yield* Effect.scoped(
					Effect.gen(function* () {
						const dialed = yield* dialDaemon(daemon);
						yield* dialed.connection.sendControl(
							new SetMode({ mode: DaemonMode.onDemand('100 millis') }),
						);
					}),
				);
				yield* Effect.sleep('600 millis');
				expect(Option.isNone(yield* finishesWithin(fiber, '10 millis'))).toBe(
					true,
				);
				const reply = yield* probe(daemon.config);
				expect(Option.isSome(reply) && reply.value.mode._tag).toBe('AlwaysOn');
			}),
		),
	);

	it.live('AlwaysOn never idles out', () =>
		run(
			Effect.gen(function* () {
				const daemon = yield* makeDaemon();
				const fiber = yield* startServe(daemon, DaemonMode.alwaysOn);
				yield* awaitServing(daemon);
				yield* Effect.sleep('400 millis');
				expect(Option.isNone(yield* finishesWithin(fiber, '10 millis'))).toBe(
					true,
				);
			}),
		),
	);
});

describe('serve shutdown', () => {
	it.live('lets keepAwake work finish within the grace, then returns', () =>
		run(
			Effect.gen(function* () {
				const daemon = yield* makeDaemon({ shutdownGrace: '5 seconds' });
				const fiber = yield* startServe(daemon, DaemonMode.alwaysOn);
				yield* awaitServing(daemon);
				const finishedJob = yield* Ref.make(false);
				const job = yield* Effect.forkChild(
					Effect.sleep('400 millis').pipe(
						Effect.andThen(Ref.set(finishedJob, true)),
						keepAwake(daemon.state),
					),
				);
				yield* Effect.scoped(
					Effect.gen(function* () {
						const dialed = yield* dialDaemon(daemon);
						yield* dialed.connection.sendControl(new Shutdown());
						// The daemon closes every connection once it is done.
						yield* dialed.connection.closed;
					}),
				);
				const finished = yield* timed(Fiber.await(fiber));
				expect(Exit.isSuccess(finished.value)).toBe(true);
				expect(yield* Ref.get(finishedJob)).toBe(true);
				expect(Exit.isSuccess(yield* Fiber.await(job))).toBe(true);
			}),
		),
	);

	it.live('interrupts keepAwake work that outlives the grace', () =>
		run(
			Effect.gen(function* () {
				const daemon = yield* makeDaemon({ shutdownGrace: '300 millis' });
				const fiber = yield* startServe(daemon, DaemonMode.alwaysOn);
				yield* awaitServing(daemon);
				const job = yield* Effect.forkChild(
					Effect.never.pipe(keepAwake(daemon.state)),
				);
				yield* Effect.scoped(
					Effect.gen(function* () {
						const dialed = yield* dialDaemon(daemon);
						yield* dialed.connection.sendControl(new Shutdown());
					}),
				);
				const finished = yield* timed(Fiber.await(fiber));
				expect(Exit.isSuccess(finished.value)).toBe(true);
				expect(finished.millis).toBeGreaterThanOrEqual(250);
				expect(finished.millis).toBeLessThan(3_000);
				const jobExit = yield* Fiber.await(job);
				expect(Exit.isFailure(jobExit) && Exit.hasInterrupts(jobExit)).toBe(
					true,
				);
				expect(yield* Ref.get(daemon.state.serving)).toBe(false);
			}),
		),
	);

	it.live('removes the socket and refuses connections once shut down', () =>
		run(
			Effect.gen(function* () {
				const fs = yield* FileSystem.FileSystem;
				const daemon = yield* makeDaemon();
				const fiber = yield* startServe(daemon, DaemonMode.alwaysOn);
				yield* awaitServing(daemon);
				yield* Effect.scoped(
					Effect.gen(function* () {
						const dialed = yield* dialDaemon(daemon);
						yield* dialed.connection.sendControl(new Shutdown());
					}),
				);
				yield* Fiber.await(fiber);
				expect(yield* fs.exists(daemon.config.paths.socketPath)).toBe(false);
				expect(Option.isNone(yield* probe(daemon.config))).toBe(true);
			}),
		),
	);
});

describe('serve startup', () => {
	it.live('fails with DaemonModeMissing without env or option', () =>
		run(
			Effect.gen(function* () {
				const daemon = yield* makeDaemon();
				const exit = yield* Effect.exit(
					serve(daemon.config, daemon.state, {
						onConnection: ignoreConnections,
					}),
				);
				expect(Exit.isFailure(exit)).toBe(true);
				expect(JSON.stringify(exit)).toContain('DaemonModeMissing');
				expect(yield* Ref.get(daemon.state.serving)).toBe(false);
			}),
		),
	);

	it.live('reads the mode from DESKKIT_DAEMON_MODE ahead of the option', () =>
		Effect.gen(function* () {
			const daemon = yield* makeDaemon();
			const encoded = JSON.stringify({ _tag: 'AlwaysOn' });
			const fiber = yield* Effect.forkChild(
				serve(daemon.config, daemon.state, {
					onConnection: ignoreConnections,
					mode: DaemonMode.onDemand('100 millis'),
				}).pipe(
					Effect.provide(
						ConfigProvider.layer(
							ConfigProvider.fromUnknown({ [DaemonMode.envVar]: encoded }),
						),
					),
				),
			);
			yield* awaitServing(daemon);
			yield* Effect.sleep('400 millis');
			const dialed = yield* dialDaemon(daemon);
			expect(dialed.reply.mode._tag).toBe('AlwaysOn');
			expect(Option.isNone(yield* finishesWithin(fiber, '10 millis'))).toBe(
				true,
			);
		}).pipe(
			Effect.scoped,
			Effect.provide(noEnv),
			Effect.provide(BunServices.layer),
		),
	);

	it.live(
		'rejects a malformed DESKKIT_DAEMON_MODE instead of falling back',
		() =>
			Effect.gen(function* () {
				const daemon = yield* makeDaemon();
				const exit = yield* Effect.exit(
					serve(daemon.config, daemon.state, {
						onConnection: ignoreConnections,
						mode: DaemonMode.alwaysOn,
					}).pipe(
						Effect.provide(
							ConfigProvider.layer(
								ConfigProvider.fromUnknown({ [DaemonMode.envVar]: 'nope' }),
							),
						),
					),
				);
				expect(Exit.isFailure(exit)).toBe(true);
				expect(JSON.stringify(exit)).not.toContain('DaemonModeMissing');
			}).pipe(
				Effect.scoped,
				Effect.provide(noEnv),
				Effect.provide(BunServices.layer),
			),
	);

	it.live('reports serving only while serve is active', () =>
		run(
			Effect.gen(function* () {
				const daemon = yield* makeDaemon();
				expect(yield* Ref.get(daemon.state.serving)).toBe(false);
				const fiber = yield* startServe(daemon, DaemonMode.alwaysOn);
				yield* awaitServing(daemon);
				expect(yield* Ref.get(daemon.state.serving)).toBe(true);
				yield* Fiber.interrupt(fiber);
				expect(yield* Ref.get(daemon.state.serving)).toBe(false);
			}),
		),
	);
});

describe('serve lock contention', () => {
	it.live(
		'an OnDemand duplicate returns normally and leaves the incumbent up',
		() =>
			run(
				Effect.gen(function* () {
					const first = yield* makeDaemon();
					const incumbent = yield* startServe(
						first,
						DaemonMode.onDemand('30 seconds'),
					);
					yield* awaitServing(first);
					const second = {
						config: first.config,
						state: yield* makeServeState,
					};
					const duplicate = yield* startServe(
						second,
						DaemonMode.onDemand('30 seconds'),
					);
					const exit = yield* finishesWithin(duplicate, '3 seconds');
					expect(Option.isSome(exit) && Exit.isSuccess(exit.value)).toBe(true);
					expect(
						Option.isNone(yield* finishesWithin(incumbent, '10 millis')),
					).toBe(true);
					expect(Option.isSome(yield* probe(first.config))).toBe(true);
				}),
			),
	);

	it.live('an OnDemand process leaves an AlwaysOn incumbent alone', () =>
		run(
			Effect.gen(function* () {
				const first = yield* makeDaemon();
				const incumbent = yield* startServe(first, DaemonMode.alwaysOn);
				yield* awaitServing(first);
				const duplicate = yield* startServe(
					{ config: first.config, state: yield* makeServeState },
					DaemonMode.onDemand('30 seconds'),
				);
				const exit = yield* finishesWithin(duplicate, '3 seconds');
				expect(Option.isSome(exit) && Exit.isSuccess(exit.value)).toBe(true);
				expect(
					Option.isNone(yield* finishesWithin(incumbent, '10 millis')),
				).toBe(true);
			}),
		),
	);

	it.live('a second AlwaysOn returns normally', () =>
		run(
			Effect.gen(function* () {
				const first = yield* makeDaemon();
				yield* startServe(first, DaemonMode.alwaysOn);
				yield* awaitServing(first);
				const duplicate = yield* startServe(
					{ config: first.config, state: yield* makeServeState },
					DaemonMode.alwaysOn,
				);
				const exit = yield* finishesWithin(duplicate, '3 seconds');
				expect(Option.isSome(exit) && Exit.isSuccess(exit.value)).toBe(true);
			}),
		),
	);

	it.live('AlwaysOn displaces an OnDemand incumbent', () =>
		run(
			Effect.gen(function* () {
				const first = yield* makeDaemon({ startTimeout: '5 seconds' });
				const incumbent = yield* startServe(
					first,
					DaemonMode.onDemand('30 seconds'),
				);
				yield* awaitServing(first);
				const replacement = yield* startServe(
					{ config: first.config, state: yield* makeServeState },
					DaemonMode.alwaysOn,
				);
				const incumbentExit = yield* finishesWithin(incumbent, '3 seconds');
				expect(
					Option.isSome(incumbentExit) && Exit.isSuccess(incumbentExit.value),
				).toBe(true);
				const reported = yield* probe(first.config).pipe(
					Effect.flatMap((reply) =>
						Option.isSome(reply) && reply.value.mode._tag === 'AlwaysOn'
							? Effect.void
							: Effect.fail('replacement not serving yet'),
					),
					Effect.retry(poll),
				);
				expect(reported).toBeUndefined();
				expect(
					Option.isNone(yield* finishesWithin(replacement, '10 millis')),
				).toBe(true);
			}),
		),
	);

	it.live(
		'AlwaysOn waits out an incumbent draining keepAwake work longer than startTimeout',
		() =>
			run(
				Effect.gen(function* () {
					const first = yield* makeDaemon({
						startTimeout: '500 millis',
						shutdownGrace: '5 seconds',
					});
					const incumbent = yield* startServe(
						first,
						DaemonMode.onDemand('30 seconds'),
					);
					yield* awaitServing(first);
					yield* Effect.forkChild(
						keepAwake(first.state)(Effect.sleep('1500 millis')),
					);
					const replacement = yield* startServe(
						{ config: first.config, state: yield* makeServeState },
						DaemonMode.alwaysOn,
					);
					const incumbentExit = yield* finishesWithin(incumbent, '4 seconds');
					expect(
						Option.isSome(incumbentExit) && Exit.isSuccess(incumbentExit.value),
					).toBe(true);
					yield* awaitServing(first);
					expect(
						Option.isNone(yield* finishesWithin(replacement, '10 millis')),
					).toBe(true);
				}),
			),
	);

	it.live(
		'shutdownAndWait outlasts startTimeout while keepAwake work drains within the grace',
		() =>
			run(
				Effect.gen(function* () {
					const daemon = yield* makeDaemon({
						startTimeout: '500 millis',
						shutdownGrace: '5 seconds',
					});
					yield* startServe(daemon, DaemonMode.onDemand('30 seconds'));
					yield* awaitServing(daemon);
					yield* Effect.forkChild(
						keepAwake(daemon.state)(Effect.sleep('1500 millis')),
					);
					const waited = yield* timed(shutdownAndWait(daemon.config));
					expect(waited.millis).toBeGreaterThan(1_000);
					expect(Option.isNone(yield* probe(daemon.config))).toBe(true);
				}),
			),
	);

	it.live(
		'two OnDemand serves started together: the loser returns instead of timing out on the lock',
		() =>
			run(
				Effect.gen(function* () {
					const first = yield* makeDaemon({ startTimeout: '3 seconds' });
					const modes = DaemonMode.onDemand('30 seconds');
					const a = yield* startServe(first, modes);
					const b = yield* startServe(
						{ config: first.config, state: yield* makeServeState },
						modes,
					);
					const finished = yield* Effect.raceFirst(
						Fiber.await(a).pipe(Effect.as(a)),
						Fiber.await(b).pipe(Effect.as(b)),
					).pipe(Effect.timeoutOption('2 seconds'));
					expect(Option.isSome(finished)).toBe(true);
					if (Option.isSome(finished)) {
						const exit = yield* Fiber.await(finished.value);
						expect(Exit.isSuccess(exit)).toBe(true);
					}
					expect(Option.isSome(yield* probe(first.config))).toBe(true);
				}),
			),
	);

	it.live(
		'AlwaysOn and OnDemand serves started together end with AlwaysOn serving',
		() =>
			run(
				Effect.gen(function* () {
					const first = yield* makeDaemon({ startTimeout: '3 seconds' });
					const onDemand = yield* startServe(
						first,
						DaemonMode.onDemand('30 seconds'),
					);
					yield* startServe(
						{ config: first.config, state: yield* makeServeState },
						DaemonMode.alwaysOn,
					);
					const onDemandExit = yield* finishesWithin(onDemand, '3 seconds');
					expect(
						Option.isSome(onDemandExit) && Exit.isSuccess(onDemandExit.value),
					).toBe(true);
					const reported = yield* probe(first.config).pipe(
						Effect.flatMap((reply) =>
							Option.isSome(reply) && reply.value.mode._tag === 'AlwaysOn'
								? Effect.void
								: Effect.fail('AlwaysOn not serving yet'),
						),
						Effect.retry(poll),
					);
					expect(reported).toBeUndefined();
				}),
			),
	);

	it.live('takes over a stale socket file left by a dead daemon', () =>
		run(
			Effect.gen(function* () {
				const fs = yield* FileSystem.FileSystem;
				const daemon = yield* makeDaemon();
				yield* fs.writeFileString(daemon.config.paths.socketPath, 'stale');
				yield* startServe(daemon, DaemonMode.alwaysOn);
				yield* awaitServing(daemon);
				const dialed = yield* dialDaemon(daemon);
				expect(dialed.reply._tag).toBe('Ok');
			}),
		),
	);
});
