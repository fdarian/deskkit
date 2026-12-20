import { Effect, Schema } from 'effect';
import * as DaemonMode from './DaemonMode.ts';

/** The wire protocol this build speaks; a peer announcing any other is answered `Mismatch`. */
export const PROTOCOL_VERSION = 1;

export class Hello extends Schema.TaggedClass<Hello>()('Hello', {
	/**
	 * Any positive integer, not just `PROTOCOL_VERSION`: a daemon already running
	 * must still decode a future client's `Hello` so it can answer `Mismatch`
	 * (and be replaced) rather than look unreachable. Don't narrow this.
	 */
	protocol: Schema.Int.check(Schema.isGreaterThan(0)),
	/** Only `'app'` connections count as open (and keep an OnDemand daemon awake); `'control'` ones are status probes and Shutdown/SetMode senders. */
	intent: Schema.Literals(['app', 'control']),
	buildId: Schema.String,
	buildTime: Schema.Number,
}) {}

export class Ok extends Schema.TaggedClass<Ok>()('Ok', {
	pid: Schema.Number,
	buildId: Schema.String,
	buildTime: Schema.Number,
	mode: DaemonMode.schema,
}) {}

export class Mismatch extends Schema.TaggedClass<Mismatch>()('Mismatch', {
	pid: Schema.Number,
	buildId: Schema.String,
	buildTime: Schema.Number,
	mode: DaemonMode.schema,
}) {}

export class Ping extends Schema.TaggedClass<Ping>()('Ping', {}) {}

export class Shutdown extends Schema.TaggedClass<Shutdown>()('Shutdown', {}) {}

/** OnDemand only: switching to AlwaysOn goes through launchd, never the wire. */
export class SetMode extends Schema.TaggedClass<SetMode>()('SetMode', {
	mode: DaemonMode.OnDemand,
}) {}

export const ControlMessage = Schema.Union([
	Hello,
	Ok,
	Mismatch,
	Ping,
	Shutdown,
	SetMode,
]);
export type ControlMessage = typeof ControlMessage.Type;

export const controlCodec = Schema.fromJsonString(
	Schema.toCodecJson(ControlMessage),
);

export const FRAME_KIND_CONTROL = 0;
export const FRAME_KIND_TEXT = 1;
export const FRAME_KIND_BINARY = 2;

/** Largest allowed `length` field (kind byte + payload). */
export const MAX_FRAME_LENGTH = 64 * 1024 * 1024;

const HEADER_BYTES = 4;

export type Frame =
	| { readonly kind: 'control'; readonly message: ControlMessage }
	| { readonly kind: 'text'; readonly data: string }
	| { readonly kind: 'binary'; readonly data: Uint8Array };

/** The peer declared (or we tried to send) a frame over `MAX_FRAME_LENGTH`. The caller closes the connection. */
export class FrameTooLarge extends Schema.TaggedError<FrameTooLarge>()(
	'FrameTooLarge',
	{ length: Schema.Number },
) {}

/** Zero length, unknown kind, invalid UTF-8, or a control payload that isn't a `ControlMessage`. The caller closes the connection. */
export class FrameMalformed extends Schema.TaggedError<FrameMalformed>()(
	'FrameMalformed',
	{ cause: Schema.Defect() },
) {}

export type FrameError = FrameTooLarge | FrameMalformed;

// `ignoreBOM` keeps a leading U+FEFF in the output; by default the decoder drops it, corrupting app text.
const utf8Decoder = new TextDecoder('utf-8', { fatal: true, ignoreBOM: true });
const utf8Encoder = new TextEncoder();

const decodePayload = (
	kind: number,
	payload: Uint8Array,
): Effect.Effect<Frame, FrameError> => {
	switch (kind) {
		case FRAME_KIND_CONTROL:
			return Effect.gen(function* () {
				const json = yield* decodeUtf8(payload);
				const message = yield* Schema.decodeUnknownEffect(controlCodec)(
					json,
				).pipe(Effect.mapError((cause) => new FrameMalformed({ cause })));
				return { kind: 'control', message } satisfies Frame;
			});
		case FRAME_KIND_TEXT:
			return decodeUtf8(payload).pipe(
				Effect.map((data) => ({ kind: 'text', data }) satisfies Frame),
			);
		case FRAME_KIND_BINARY:
			// Copy: `payload` is a view into the decoder's receive buffer.
			return Effect.succeed({
				kind: 'binary',
				data: payload.slice(),
			} satisfies Frame);
		default:
			return new FrameMalformed({
				cause: new Error(`unknown frame kind ${kind}`),
			});
	}
};

const decodeUtf8 = (bytes: Uint8Array) =>
	Effect.try({
		try: () => utf8Decoder.decode(bytes),
		catch: (cause) => new FrameMalformed({ cause }),
	});

export interface FrameDecoder {
	/**
	 * Feed the next chunk off the wire (any size: split frames, many frames per
	 * chunk) and get back every frame it completed, in order. After a failure
	 * the decoder is out of sync with the stream — close the connection.
	 */
	readonly push: (
		chunk: Uint8Array,
	) => Effect.Effect<ReadonlyArray<Frame>, FrameError>;
}

export const makeFrameDecoder = (): FrameDecoder => {
	let chunks: Array<Uint8Array> = [];
	let buffered = 0;
	/** Total size (header included) of the frame being waited on, once its header is read. */
	let expected: number | undefined;

	const coalesce = () => {
		if (chunks.length === 1) return chunks[0] as Uint8Array;
		const joined = new Uint8Array(buffered);
		let offset = 0;
		for (const chunk of chunks) {
			joined.set(chunk, offset);
			offset += chunk.length;
		}
		chunks = [joined];
		return joined;
	};

	const push = (chunk: Uint8Array) =>
		Effect.gen(function* () {
			if (chunk.length > 0) {
				chunks.push(chunk);
				buffered += chunk.length;
			}

			const frames: Array<Frame> = [];
			while (true) {
				if (expected === undefined) {
					if (buffered < HEADER_BYTES) break;
					const head = coalesce();
					const length = new DataView(
						head.buffer,
						head.byteOffset,
						head.byteLength,
					).getUint32(0);
					if (length > MAX_FRAME_LENGTH) {
						return yield* new FrameTooLarge({ length });
					}
					if (length === 0) {
						return yield* new FrameMalformed({
							cause: new Error('frame has no kind byte'),
						});
					}
					expected = HEADER_BYTES + length;
				}
				if (buffered < expected) break;

				const buffer = coalesce();
				const kind = buffer[HEADER_BYTES] as number;
				const payload = buffer.subarray(HEADER_BYTES + 1, expected);
				const rest = buffer.subarray(expected);
				chunks = rest.length > 0 ? [rest] : [];
				buffered = rest.length;
				expected = undefined;

				frames.push(yield* decodePayload(kind, payload));
			}
			return frames;
		});

	return { push };
};

const withHeader = (kind: number, payload: Uint8Array) =>
	Effect.gen(function* () {
		const length = 1 + payload.length;
		if (length > MAX_FRAME_LENGTH) {
			return yield* new FrameTooLarge({ length });
		}
		const out = new Uint8Array(HEADER_BYTES + length);
		new DataView(out.buffer).setUint32(0, length);
		out[HEADER_BYTES] = kind;
		out.set(payload, HEADER_BYTES + 1);
		return out;
	});

export const encodeFrame = (
	frame: Frame,
): Effect.Effect<Uint8Array, FrameError> => {
	switch (frame.kind) {
		case 'control':
			return Schema.encodeEffect(controlCodec)(frame.message).pipe(
				Effect.mapError((cause) => new FrameMalformed({ cause })),
				Effect.flatMap((json) =>
					withHeader(FRAME_KIND_CONTROL, utf8Encoder.encode(json)),
				),
			);
		case 'text':
			return withHeader(FRAME_KIND_TEXT, utf8Encoder.encode(frame.data));
		case 'binary':
			return withHeader(FRAME_KIND_BINARY, frame.data);
	}
};
