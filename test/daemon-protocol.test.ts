import { describe, expect, it } from '@effect/vitest';
import { Duration, Effect, Result, Schema } from 'effect';
import * as DaemonMode from '../src/daemon/DaemonMode.ts';
import {
	controlCodec,
	encodeFrame,
	type Frame,
	FrameMalformed,
	FrameTooLarge,
	Hello,
	MAX_FRAME_LENGTH,
	Mismatch,
	makeFrameDecoder,
	Ok,
	Ping,
	SetMode,
	Shutdown,
} from '../src/daemon/protocol.ts';

const concat = (parts: ReadonlyArray<Uint8Array>) => {
	const out = new Uint8Array(parts.reduce((n, part) => n + part.length, 0));
	let offset = 0;
	for (const part of parts) {
		out.set(part, offset);
		offset += part.length;
	}
	return out;
};

const rawFrame = (length: number, kind: number, payload: Uint8Array) => {
	const out = new Uint8Array(4 + 1 + payload.length);
	new DataView(out.buffer).setUint32(0, length);
	out[4] = kind;
	out.set(payload, 5);
	return out;
};

describe('DaemonMode', () => {
	it.effect('round-trips both modes through the JSON codec', () =>
		Effect.gen(function* () {
			for (const mode of [
				DaemonMode.onDemand('10 minutes'),
				DaemonMode.onDemand(1500),
				DaemonMode.alwaysOn,
			]) {
				const json = yield* Schema.encodeEffect(DaemonMode.jsonCodec)(mode);
				const decoded = yield* Schema.decodeUnknownEffect(DaemonMode.jsonCodec)(
					json,
				);
				expect(decoded).toEqual(mode);
			}
		}),
	);

	it.effect('keeps the Duration value across the codec', () =>
		Effect.gen(function* () {
			const json = yield* Schema.encodeEffect(DaemonMode.jsonCodec)(
				DaemonMode.onDemand('10 minutes'),
			);
			const decoded = yield* Schema.decodeUnknownEffect(DaemonMode.jsonCodec)(
				json,
			);
			expect(decoded._tag).toBe('OnDemand');
			if (decoded._tag === 'OnDemand') {
				expect(Duration.toMillis(decoded.idleTimeout)).toBe(600_000);
			}
		}),
	);

	it('rejects zero, negative and infinite idle timeouts', () => {
		expect(() => DaemonMode.onDemand(0)).toThrow();
		expect(() => DaemonMode.onDemand(-1000)).toThrow();
		expect(() => DaemonMode.onDemand(Duration.infinity)).toThrow();
	});

	it.effect('rejects invalid durations arriving over the codec', () =>
		Effect.gen(function* () {
			for (const idleTimeout of [
				{ _tag: 'Millis', value: 0 },
				{ _tag: 'Millis', value: -5 },
				{ _tag: 'Infinity' },
			]) {
				const result = yield* Schema.decodeUnknownEffect(DaemonMode.jsonCodec)(
					JSON.stringify({ _tag: 'OnDemand', idleTimeout }),
				).pipe(Effect.result);
				expect(Result.isFailure(result)).toBe(true);
			}
		}),
	);
});

describe('control messages', () => {
	it.effect('round-trip through the control codec', () =>
		Effect.gen(function* () {
			const mode = DaemonMode.onDemand('5 seconds');
			for (const message of [
				new Hello({ protocol: 1, intent: 'app', buildId: 'b', buildTime: 1 }),
				new Ok({ pid: 42, buildId: 'b', buildTime: 1, mode }),
				new Mismatch({
					pid: 42,
					buildId: 'b',
					buildTime: 1,
					mode: DaemonMode.alwaysOn,
				}),
				new Ping(),
				new Shutdown(),
				new SetMode({ mode: DaemonMode.onDemand('1 minute') }),
			]) {
				const json = yield* Schema.encodeEffect(controlCodec)(message);
				const decoded = yield* Schema.decodeUnknownEffect(controlCodec)(json);
				expect(decoded).toEqual(message);
			}
		}),
	);

	it.effect('decodes a Hello from a future protocol', () =>
		Effect.gen(function* () {
			const hello = new Hello({
				protocol: 7,
				intent: 'app',
				buildId: 'b',
				buildTime: 1,
			});
			const json = yield* Schema.encodeEffect(controlCodec)(hello);
			expect(yield* Schema.decodeUnknownEffect(controlCodec)(json)).toEqual(
				hello,
			);
		}),
	);

	it.effect('rejects a Hello whose protocol is not a positive integer', () =>
		Effect.gen(function* () {
			for (const protocol of [0, -1, 1.5, '1']) {
				const result = yield* Schema.decodeUnknownEffect(controlCodec)(
					JSON.stringify({
						_tag: 'Hello',
						protocol,
						intent: 'app',
						buildId: 'b',
						buildTime: 1,
					}),
				).pipe(Effect.result);
				expect(Result.isFailure(result)).toBe(true);
			}
		}),
	);

	it.effect('SetMode refuses AlwaysOn on the wire', () =>
		Effect.gen(function* () {
			const result = yield* Schema.decodeUnknownEffect(controlCodec)(
				JSON.stringify({ _tag: 'SetMode', mode: { _tag: 'AlwaysOn' } }),
			).pipe(Effect.result);
			expect(Result.isFailure(result)).toBe(true);
		}),
	);
});

describe('frame decoder', () => {
	const frames: ReadonlyArray<Frame> = [
		{ kind: 'control', message: new Ping() },
		{ kind: 'text', data: 'héllo wörld ✓' },
		{ kind: 'binary', data: new Uint8Array([0, 1, 2, 254, 255]) },
		{ kind: 'text', data: '' },
		{ kind: 'binary', data: new Uint8Array(0) },
		{
			kind: 'control',
			message: new SetMode({ mode: DaemonMode.onDemand('30 minutes') }),
		},
	];

	const encodeAll = Effect.forEach(frames, encodeFrame).pipe(
		Effect.map(concat),
	);

	it.effect('encodes length = 1 + payload, big-endian, then kind', () =>
		Effect.gen(function* () {
			const bytes = yield* encodeFrame({
				kind: 'binary',
				data: new Uint8Array([9, 8, 7]),
			});
			expect(Array.from(bytes)).toEqual([0, 0, 0, 4, 2, 9, 8, 7]);
		}),
	);

	it.effect('keeps a leading byte-order mark in text frames', () =>
		Effect.gen(function* () {
			const bytes = yield* encodeFrame({ kind: 'text', data: '\uFEFFhi' });
			const decoded = yield* makeFrameDecoder().push(bytes);
			expect(decoded).toEqual([{ kind: 'text', data: '\uFEFFhi' }]);
		}),
	);

	it.effect('decodes many frames from one chunk', () =>
		Effect.gen(function* () {
			const decoder = makeFrameDecoder();
			const decoded = yield* decoder.push(yield* encodeAll);
			expect(decoded).toEqual(frames);
		}),
	);

	it.effect('decodes frames fed one byte at a time', () =>
		Effect.gen(function* () {
			const bytes = yield* encodeAll;
			const decoder = makeFrameDecoder();
			const decoded: Array<Frame> = [];
			for (const byte of bytes) {
				decoded.push(...(yield* decoder.push(new Uint8Array([byte]))));
			}
			expect(decoded).toEqual(frames);
		}),
	);

	it.effect('decodes frames split at arbitrary boundaries', () =>
		Effect.gen(function* () {
			const bytes = yield* encodeAll;
			for (const size of [2, 3, 5, 7, 13]) {
				const decoder = makeFrameDecoder();
				const decoded: Array<Frame> = [];
				for (let offset = 0; offset < bytes.length; offset += size) {
					decoded.push(
						...(yield* decoder.push(bytes.subarray(offset, offset + size))),
					);
				}
				expect(decoded).toEqual(frames);
			}
		}),
	);

	it.effect('returns binary payloads that outlive the receive buffer', () =>
		Effect.gen(function* () {
			const bytes = yield* encodeFrame({
				kind: 'binary',
				data: new Uint8Array([1, 2, 3]),
			});
			const decoder = makeFrameDecoder();
			const decoded = yield* decoder.push(bytes);
			bytes.fill(0);
			expect(decoded).toEqual([
				{ kind: 'binary', data: new Uint8Array([1, 2, 3]) },
			]);
		}),
	);

	it.effect('round-trips a large binary payload', () =>
		Effect.gen(function* () {
			const data = new Uint8Array(3 * 1024 * 1024).map((_, i) => i % 251);
			const bytes = yield* encodeFrame({ kind: 'binary', data });
			const decoder = makeFrameDecoder();
			const decoded: Array<Frame> = [];
			for (let offset = 0; offset < bytes.length; offset += 8192) {
				decoded.push(
					...(yield* decoder.push(bytes.subarray(offset, offset + 8192))),
				);
			}
			expect(decoded).toHaveLength(1);
			expect(decoded[0]).toEqual({ kind: 'binary', data });
		}),
	);

	it.effect(
		'fails with FrameTooLarge as soon as an over-cap length arrives',
		() =>
			Effect.gen(function* () {
				const decoder = makeFrameDecoder();
				const header = new Uint8Array(4);
				new DataView(header.buffer).setUint32(0, MAX_FRAME_LENGTH + 1);
				const error = yield* decoder.push(header).pipe(Effect.flip);
				expect(error).toBeInstanceOf(FrameTooLarge);
				expect(error._tag === 'FrameTooLarge' && error.length).toBe(
					MAX_FRAME_LENGTH + 1,
				);
			}),
	);

	it.effect('accepts a frame exactly at the cap header', () =>
		Effect.gen(function* () {
			const decoder = makeFrameDecoder();
			const header = new Uint8Array(4);
			new DataView(header.buffer).setUint32(0, MAX_FRAME_LENGTH);
			expect(yield* decoder.push(header)).toEqual([]);
		}),
	);

	it.effect('refuses to encode an over-cap frame', () =>
		Effect.gen(function* () {
			const error = yield* encodeFrame({
				kind: 'binary',
				data: new Uint8Array(MAX_FRAME_LENGTH),
			}).pipe(Effect.flip);
			expect(error).toBeInstanceOf(FrameTooLarge);
		}),
	);

	it.effect(
		'fails with FrameMalformed on zero length, unknown kind, bad UTF-8, bad control JSON',
		() =>
			Effect.gen(function* () {
				const bad = [
					new Uint8Array(4),
					rawFrame(1, 9, new Uint8Array(0)),
					rawFrame(3, 1, new Uint8Array([0xff, 0xfe])),
					rawFrame(3, 0, new TextEncoder().encode('{}')),
				];
				for (const bytes of bad) {
					const error = yield* makeFrameDecoder().push(bytes).pipe(Effect.flip);
					expect(error).toBeInstanceOf(FrameMalformed);
				}
			}),
	);
});
