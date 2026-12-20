import * as BunFileSystem from '@effect/platform-bun/BunFileSystem';
import { describe, expect, it, vi } from '@effect/vitest';
import type { SupportedMessagePort } from '@orpc/client/message-port';
import { Deferred, Effect, Fiber, FileSystem, Option, Queue } from 'effect';
import {
	type DaemonConnection,
	type DaemonPort,
	daemonSocketHandlers,
} from '../src/daemon/port.ts';
import { FrameTooLarge, Hello, Ping } from '../src/daemon/protocol.ts';

/** Typecheck-only: fails `check:type` if `DaemonPort` stops being a valid oRPC message port. */
const assignableToOrpc = (port: DaemonPort): SupportedMessagePort => port;

type Pair = {
	readonly server: DaemonConnection;
	readonly client: DaemonConnection;
};

const makeSocketPath = Effect.gen(function* () {
	const fs = yield* FileSystem.FileSystem;
	const dir = yield* fs.makeTempDirectoryScoped({ prefix: 'dkp-' });
	return `${dir}/s.sock`;
});

/** A connected pair over a real unix socket, handshake-free: both sides `openApp` themselves. */
const connectedPair = Effect.gen(function* () {
	const path = yield* makeSocketPath;
	const serverSide = Deferred.makeUnsafe<DaemonConnection>();
	const clientSide = Deferred.makeUnsafe<DaemonConnection>();

	yield* Effect.acquireRelease(
		Effect.sync(() =>
			Bun.listen({
				unix: path,
				data: undefined as DaemonConnection | undefined,
				socket: daemonSocketHandlers((connection) =>
					Deferred.doneUnsafe(serverSide, Effect.succeed(connection)),
				),
			}),
		),
		(listener) => Effect.sync(() => listener.stop(true)),
	);

	yield* Effect.acquireRelease(
		Effect.promise(() =>
			Bun.connect({
				unix: path,
				data: undefined as DaemonConnection | undefined,
				socket: daemonSocketHandlers((connection) =>
					Deferred.doneUnsafe(clientSide, Effect.succeed(connection)),
				),
			}),
		),
		(socket) => Effect.sync(() => socket.terminate()),
	);

	return {
		server: yield* Deferred.await(serverSide),
		client: yield* Deferred.await(clientSide),
	} satisfies Pair;
});

/** Collects every message arriving on `port` into a promise-backed list. */
const collect = (port: DaemonPort, count: number) =>
	Effect.callback<ReadonlyArray<string | Uint8Array>>((resume) => {
		const received: Array<string | Uint8Array> = [];
		port.addEventListener('message', (event) => {
			received.push(event.data);
			if (received.length === count) resume(Effect.succeed(received));
		});
	});

const pattern = (length: number, seed: number) => {
	const bytes = new Uint8Array(length);
	for (let i = 0; i < length; i++) bytes[i] = (i * 31 + seed) & 0xff;
	return bytes;
};

describe('DaemonPort over a unix socket', () => {
	it('is assignable to oRPC SupportedMessagePort', () => {
		expect(assignableToOrpc).toBeTypeOf('function');
	});

	it.live('moves a 5 MiB frame each way', () =>
		Effect.gen(function* () {
			const pair = yield* connectedPair;
			yield* pair.server.openApp;
			yield* pair.client.openApp;

			const big = pattern(5 * 1024 * 1024, 7);
			const bigText = 'x'.repeat(5 * 1024 * 1024);

			const atServer = yield* Effect.forkChild(collect(pair.server.port, 1));
			const atClient = yield* Effect.forkChild(collect(pair.client.port, 1));
			pair.client.port.postMessage(big);
			pair.server.port.postMessage(bigText);

			const serverGot = yield* Fiber.join(atServer);
			const clientGot = yield* Fiber.join(atClient);
			expect(Buffer.compare(serverGot[0] as Uint8Array, big)).toBe(0);
			expect(clientGot[0] === bigText).toBe(true);
		}).pipe(Effect.scoped, Effect.provide(BunFileSystem.layer)),
	);

	it.live('delivers 10k frames posted in one tick intact and in order', () =>
		Effect.gen(function* () {
			const pair = yield* connectedPair;
			yield* pair.server.openApp;
			yield* pair.client.openApp;

			const total = 10_000;
			const atServer = yield* Effect.forkChild(
				collect(pair.server.port, total),
			);
			for (let i = 0; i < total; i++) {
				if (i % 2 === 0) {
					pair.client.port.postMessage(`text-${i}`);
				} else {
					pair.client.port.postMessage(pattern(2000 + (i % 500), i));
				}
			}

			const result = yield* Fiber.join(atServer);
			expect(result).toHaveLength(total);
			for (let i = 0; i < total; i++) {
				const got = result[i];
				if (i % 2 === 0) {
					expect(got).toBe(`text-${i}`);
				} else {
					expect(
						Buffer.compare(got as Uint8Array, pattern(2000 + (i % 500), i)),
					).toBe(0);
				}
			}
		}).pipe(Effect.scoped, Effect.provide(BunFileSystem.layer)),
	);

	it.live('buffers messages until the first message listener attaches', () =>
		Effect.gen(function* () {
			const pair = yield* connectedPair;
			yield* pair.server.openApp;
			yield* pair.client.openApp;

			pair.client.port.postMessage('one');
			pair.client.port.postMessage(new Uint8Array([2]));
			pair.client.port.postMessage('three');
			yield* Effect.sleep('100 millis');

			const got = yield* collect(pair.server.port, 3);
			expect(got).toEqual(['one', new Uint8Array([2]), 'three']);
		}).pipe(Effect.scoped, Effect.provide(BunFileSystem.layer)),
	);

	it.live(
		'reports a throwing message listener and keeps delivering to the others',
		() =>
			Effect.gen(function* () {
				const reported: Array<unknown> = [];
				const spy = vi
					.spyOn(globalThis, 'reportError')
					.mockImplementation((error) => {
						reported.push(error);
					});
				yield* Effect.addFinalizer(() => Effect.sync(() => spy.mockRestore()));
				const pair = yield* connectedPair;
				yield* pair.server.openApp;
				yield* pair.client.openApp;

				const boom = new Error('listener failed');
				const received: Array<string | Uint8Array> = [];
				pair.server.port.addEventListener('message', () => {
					throw boom;
				});
				pair.server.port.addEventListener('message', (event) => {
					received.push(event.data);
				});
				pair.client.port.postMessage('one');
				pair.client.port.postMessage('two');
				yield* Effect.sleep('100 millis');

				expect(received).toEqual(['one', 'two']);
				expect(reported).toEqual([boom, boom]);
			}).pipe(Effect.scoped, Effect.provide(BunFileSystem.layer)),
	);

	it.live('holds app frames until openApp, then delivers them', () =>
		Effect.gen(function* () {
			const pair = yield* connectedPair;
			yield* pair.client.openApp;

			const received: Array<string | Uint8Array> = [];
			pair.server.port.addEventListener('message', (event) => {
				received.push(event.data);
			});
			pair.client.port.postMessage('early');
			yield* Effect.sleep('100 millis');
			expect(received).toEqual([]);

			yield* pair.server.openApp;
			expect(received).toEqual(['early']);
		}).pipe(Effect.scoped, Effect.provide(BunFileSystem.layer)),
	);

	it.live('replays close to close listeners attached after it fired', () =>
		Effect.gen(function* () {
			const pair = yield* connectedPair;
			yield* pair.server.openApp;

			const closedEarly = Deferred.makeUnsafe<void>();
			pair.server.port.addEventListener('close', () =>
				Deferred.doneUnsafe(closedEarly, Effect.void),
			);
			yield* pair.client.close;
			yield* Deferred.await(closedEarly);
			expect(yield* pair.server.closed).toEqual(Option.none());

			let replayed = 0;
			pair.server.port.addEventListener('close', () => {
				replayed++;
			});
			expect(replayed).toBe(1);

			// A closed connection ignores posts instead of throwing.
			pair.server.port.postMessage('late');
		}).pipe(Effect.scoped, Effect.provide(BunFileSystem.layer)),
	);

	it.live('surfaces control frames on the control queue', () =>
		Effect.gen(function* () {
			const pair = yield* connectedPair;
			yield* pair.client.sendControl(
				new Hello({ protocol: 1, intent: 'app', buildId: 'b', buildTime: 1 }),
			);
			yield* pair.client.sendControl(new Ping());

			const hello = yield* Queue.take(pair.server.control);
			const ping = yield* Queue.take(pair.server.control);
			expect(hello._tag).toBe('Hello');
			expect(ping._tag).toBe('Ping');
		}).pipe(Effect.scoped, Effect.provide(BunFileSystem.layer)),
	);

	it.live(
		'closes with FrameTooLarge when the peer declares an over-cap frame',
		() =>
			Effect.gen(function* () {
				const path = yield* makeSocketPath;
				const accepted = Deferred.makeUnsafe<DaemonConnection>();
				yield* Effect.acquireRelease(
					Effect.sync(() =>
						Bun.listen({
							unix: path,
							data: undefined as DaemonConnection | undefined,
							socket: daemonSocketHandlers((connection) =>
								Deferred.doneUnsafe(accepted, Effect.succeed(connection)),
							),
						}),
					),
					(listener) => Effect.sync(() => listener.stop(true)),
				);
				const raw = yield* Effect.acquireRelease(
					Effect.promise(() =>
						Bun.connect({ unix: path, socket: { data() {} } }),
					),
					(socket) => Effect.sync(() => socket.terminate()),
				);
				const connection = yield* Deferred.await(accepted);
				raw.write(new Uint8Array([0xff, 0xff, 0xff, 0xff, 1]));

				const failure = yield* connection.closed;
				expect(Option.isSome(failure)).toBe(true);
				if (Option.isSome(failure)) {
					expect(failure.value).toBeInstanceOf(FrameTooLarge);
				}
			}).pipe(Effect.scoped, Effect.provide(BunFileSystem.layer)),
	);

	it.live(
		'throws FrameTooLarge for an oversized post and keeps the connection',
		() =>
			Effect.gen(function* () {
				const pair = yield* connectedPair;
				yield* pair.server.openApp;
				yield* pair.client.openApp;

				const tooBig = new Uint8Array(64 * 1024 * 1024);
				expect(() => pair.client.port.postMessage(tooBig)).toThrow();

				const atServer = yield* Effect.forkChild(collect(pair.server.port, 1));
				pair.client.port.postMessage('still alive');
				const result = yield* Fiber.join(atServer);
				expect(result).toEqual(['still alive']);
			}).pipe(Effect.scoped, Effect.provide(BunFileSystem.layer)),
	);
});
