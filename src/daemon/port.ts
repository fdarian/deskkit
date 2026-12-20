import { type Cause, Deferred, Effect, Option, Queue, Result } from 'effect';
import {
	type ControlMessage,
	encodeFrame,
	type Frame,
	type FrameError,
	makeFrameDecoder,
} from './protocol.ts';

export type DaemonMessageEvent = {
	readonly data: string | Uint8Array;
};

/**
 * What an app hands to oRPC's message-port adapter. Deliberately the narrow
 * two-overload shape: it is what stays assignable to oRPC's
 * `SupportedMessagePort`.
 *
 * `postMessage` after the connection closed is a silent no-op, like a closed
 * `MessagePort`; observe the `close` event instead. A message over the frame
 * cap throws `FrameTooLarge` and sends nothing, leaving the connection intact.
 */
export type DaemonPort = {
	addEventListener(
		type: 'message',
		listener: (event: DaemonMessageEvent) => void,
	): void;
	addEventListener(type: 'close', listener: () => void): void;
	postMessage(data: string | Uint8Array): void;
};

/** The slice of a Bun `Socket` a connection uses; a real `Socket` satisfies it. */
export type SocketLike = {
	write(data: Uint8Array): number;
	/** Graceful: FIN after what the kernel already accepted. */
	end(): void;
	terminate(): void;
};

/** Sync entry points the Bun socket handlers call into. */
export type SocketEvents = {
	readonly data: (chunk: Uint8Array) => void;
	/** The socket is writable again: flush the outbound queue. */
	readonly drain: () => void;
	/** The peer half-closed. */
	readonly end: () => void;
	readonly close: () => void;
	readonly error: () => void;
};

export type DaemonConnection = {
	/** Hand to the app, typically after `openApp`; frames 1/2 only reach it once that has run. */
	readonly port: DaemonPort;
	/** Incoming control frames (handshake, Ping, Shutdown, SetMode). Ends when the connection closes. */
	readonly control: Queue.Dequeue<ControlMessage, Cause.Done>;
	/** A closed connection drops the message. */
	readonly sendControl: (
		message: ControlMessage,
	) => Effect.Effect<void, FrameError>;
	/**
	 * The handshake succeeded: start delivering app frames to `port`. Frames
	 * that arrived earlier are held, not dropped, so a peer that sends its first
	 * app frame the instant it sees `Ok` can't race the local `openApp`.
	 */
	readonly openApp: Effect.Effect<void>;
	/** Flushes the outbound queue, then half-closes; the connection is closed once the peer closes too. */
	readonly close: Effect.Effect<void>;
	/** Resolves when the connection is gone; `Some` when a `FrameError` made us close it. */
	readonly closed: Effect.Effect<Option.Option<FrameError>>;
	readonly socketEvents: SocketEvents;
};

const throwFrameError = (error: FrameError): never => {
	throw error;
};

export const makeDaemonConnection = (
	socket: SocketLike,
): Effect.Effect<DaemonConnection> =>
	Effect.gen(function* () {
		const decoder = makeFrameDecoder();
		const control = yield* Queue.make<ControlMessage, Cause.Done>();
		const closedSignal = Deferred.makeUnsafe<Option.Option<FrameError>>();

		let isClosed = false;
		let closing = false;
		let appOpen = false;
		let delivering = false;

		let outbound: Array<Uint8Array> = [];
		let outboundHead = 0;

		const inbound: Array<string | Uint8Array> = [];
		const messageListeners = new Set<(event: DaemonMessageEvent) => void>();
		const closeListeners = new Set<() => void>();

		const settle = (failure: Option.Option<FrameError>) => {
			if (isClosed) return;
			isClosed = true;
			outbound = [];
			outboundHead = 0;
			Queue.endUnsafe(control);
			Deferred.doneUnsafe(closedSignal, Effect.succeed(failure));
			for (const listener of [...closeListeners]) listener();
		};

		const abort = (failure: Option.Option<FrameError>) => {
			if (isClosed) return;
			// Settle first: `terminate()` may fire the socket's `close` handler
			// synchronously, which would settle with no failure and lose this one.
			settle(failure);
			socket.terminate();
		};

		const closeGracefully = () => {
			if (isClosed || closing) return;
			closing = true;
			if (outboundHead >= outbound.length) socket.end();
		};

		const flush = () => {
			while (outboundHead < outbound.length) {
				const chunk = outbound[outboundHead] as Uint8Array;
				const written = socket.write(chunk);
				if (written < 0) return settle(Option.none());
				if (written < chunk.length) {
					outbound[outboundHead] = chunk.subarray(written);
					return;
				}
				outboundHead++;
			}
			outbound = [];
			outboundHead = 0;
			if (closing) socket.end();
		};

		const enqueueOutbound = (bytes: Uint8Array) => {
			if (isClosed || closing) return;
			if (outboundHead < outbound.length) {
				outbound.push(bytes);
				return;
			}
			const written = socket.write(bytes);
			if (written < 0) return settle(Option.none());
			if (written < bytes.length) {
				outbound.push(bytes.subarray(written));
			}
		};

		const deliver = () => {
			if (delivering || !appOpen) return;
			delivering = true;
			try {
				while (messageListeners.size > 0 && inbound.length > 0) {
					const data = inbound.shift() as string | Uint8Array;
					for (const listener of [...messageListeners]) {
						// Like a DOM MessagePort: a throwing listener is reported, never
						// allowed to stop the other listeners or later messages.
						try {
							listener({ data });
						} catch (error) {
							globalThis.reportError(error);
						}
					}
				}
			} finally {
				delivering = false;
			}
		};

		const sendFrame = (frame: Frame) =>
			encodeFrame(frame).pipe(Effect.map(enqueueOutbound));

		function addEventListener(
			type: 'message',
			listener: (event: DaemonMessageEvent) => void,
		): void;
		function addEventListener(type: 'close', listener: () => void): void;
		function addEventListener(
			type: 'message' | 'close',
			listener: ((event: DaemonMessageEvent) => void) | (() => void),
		): void {
			if (type === 'message') {
				messageListeners.add(listener as (event: DaemonMessageEvent) => void);
				deliver();
				return;
			}
			if (isClosed) {
				(listener as () => void)();
				return;
			}
			closeListeners.add(listener as () => void);
		}

		const port: DaemonPort = {
			addEventListener,
			postMessage: (data) => {
				const frame: Frame =
					typeof data === 'string'
						? { kind: 'text', data }
						: { kind: 'binary', data };
				const sent = Effect.runSync(Effect.result(sendFrame(frame)));
				if (Result.isFailure(sent)) throwFrameError(sent.failure);
			},
		};

		const socketEvents: SocketEvents = {
			data: (chunk) => {
				if (isClosed) return;
				// Bun hands out a Buffer whose memory it may reuse once this callback
				// returns, and the decoder keeps partial frames and slices out views.
				const decoded = Effect.runSync(
					Effect.result(decoder.push(new Uint8Array(chunk))),
				);
				if (Result.isFailure(decoded)) {
					return abort(Option.some(decoded.failure));
				}
				for (const frame of decoded.success) {
					if (frame.kind === 'control') {
						Queue.offerUnsafe(control, frame.message);
					} else {
						inbound.push(frame.data);
					}
				}
				deliver();
			},
			drain: flush,
			end: closeGracefully,
			close: () => settle(Option.none()),
			error: () => abort(Option.none()),
		};

		return {
			port,
			control,
			sendControl: (message) => sendFrame({ kind: 'control', message }),
			openApp: Effect.sync(() => {
				appOpen = true;
				deliver();
			}),
			close: Effect.sync(closeGracefully),
			closed: Deferred.await(closedSignal),
			socketEvents,
		};
	});

/** Per-socket state: what `Bun.listen`/`Bun.connect` should be given as `data` (i.e. nothing), filled in on `open`. */
export type DaemonSocketData = DaemonConnection | undefined;

type HandlerSocket = SocketLike & { data: DaemonSocketData };

const connectionOf = (socket: HandlerSocket) => {
	if (socket.data === undefined) {
		throw new Error('socket event before open: no DaemonConnection on socket');
	}
	return socket.data;
};

/**
 * The `socket` option of `Bun.listen`/`Bun.connect` (`{ unix }`), generic over
 * the socket type so it type-checks against Bun's `SocketHandler`. The
 * connection lives in `socket.data` (listeners share one `data` object across
 * every accepted socket, so it is assigned per socket on `open`, not passed in
 * the options). `onOpen` runs sync, right after the connection exists, before
 * any `data` event.
 */
export const daemonSocketHandlers = (
	onOpen: (connection: DaemonConnection) => void,
) => ({
	open: (socket: HandlerSocket) => {
		const connection = Effect.runSync(makeDaemonConnection(socket));
		socket.data = connection;
		onOpen(connection);
	},
	data: (socket: HandlerSocket, chunk: Uint8Array) =>
		connectionOf(socket).socketEvents.data(chunk),
	drain: (socket: HandlerSocket) => connectionOf(socket).socketEvents.drain(),
	end: (socket: HandlerSocket) => connectionOf(socket).socketEvents.end(),
	close: (socket: HandlerSocket) => connectionOf(socket).socketEvents.close(),
	error: (socket: HandlerSocket) => connectionOf(socket).socketEvents.error(),
});
