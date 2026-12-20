import {
	Deferred,
	Duration,
	Effect,
	Option,
	Queue,
	Schema,
	type Scope,
} from 'effect';
import type { DaemonConfig } from './config.ts';
import type * as DaemonMode from './DaemonMode.ts';
import { type BuildInfo, HandshakeError } from './errors.ts';
import {
	type DaemonConnection,
	type DaemonSocketData,
	daemonSocketHandlers,
} from './port.ts';
import { Hello, Mismatch, Ok, PROTOCOL_VERSION } from './protocol.ts';

export const HANDSHAKE_TIMEOUT = Duration.seconds(5);

/**
 * Nothing is serving the socket yet: it is missing, refused or reset the
 * connection, had a full backlog, or closed it before answering `Hello` (a daemon on its way out refuses like
 * this). Internal — `connect` turns it into "start one" or `DaemonNotRunning`.
 */
export class DaemonUnreachable extends Schema.TaggedError<DaemonUnreachable>()(
	'DaemonUnreachable',
	{
		reason: Schema.Literals([
			'missing',
			'refused',
			'busy',
			'reset',
			'closed-before-reply',
		]),
	},
) {}

export type HandshakeReply = Ok | Mismatch;

export type HandshakeIntent = Hello['intent'];

/** What a daemon reports about itself in `Ok` and `Mismatch`. */
export interface DaemonIdentity {
	readonly pid: number;
	readonly build: BuildInfo;
	readonly mode: DaemonMode.DaemonMode;
}

const timedOut = <A, E, R>(effect: Effect.Effect<A, E, R>) =>
	effect.pipe(
		Effect.timeout(HANDSHAKE_TIMEOUT),
		Effect.catchTag('TimeoutError', (cause) =>
			Effect.fail(new HandshakeError({ cause })),
		),
	);

/** Sends `Hello` and waits (5s) for `Ok` or `Mismatch`. */
export const clientHandshake = (
	connection: DaemonConnection,
	build: BuildInfo,
	intent: HandshakeIntent,
): Effect.Effect<HandshakeReply, HandshakeError | DaemonUnreachable> =>
	Effect.gen(function* () {
		yield* connection
			.sendControl(
				new Hello({
					protocol: PROTOCOL_VERSION,
					intent,
					buildId: build.buildId,
					buildTime: build.buildTime,
				}),
			)
			.pipe(Effect.mapError((cause) => new HandshakeError({ cause })));
		const reply = yield* Queue.take(connection.control).pipe(
			Effect.mapError(
				() => new DaemonUnreachable({ reason: 'closed-before-reply' }),
			),
		);
		if (reply._tag === 'Ok' || reply._tag === 'Mismatch') return reply;
		return yield* new HandshakeError({
			cause: new Error(`expected Ok or Mismatch, got ${reply._tag}`),
		});
	}).pipe(timedOut);

/** The server half, step one: waits (5s) for the peer's `Hello`. */
export const awaitHello = (
	connection: DaemonConnection,
): Effect.Effect<Hello, HandshakeError> =>
	Queue.take(connection.control).pipe(
		Effect.mapError(
			() =>
				new HandshakeError({
					cause: new Error('connection closed before Hello'),
				}),
		),
		Effect.flatMap((message) =>
			message._tag === 'Hello'
				? Effect.succeed(message)
				: Effect.fail(
						new HandshakeError({
							cause: new Error(`expected Hello, got ${message._tag}`),
						}),
					),
		),
		timedOut,
	);

/** The server half, step two. Split from `awaitHello` so the server can decide admission in between. */
export const sendReply = (
	connection: DaemonConnection,
	verdict: 'Ok' | 'Mismatch',
	identity: DaemonIdentity,
): Effect.Effect<HandshakeReply, HandshakeError> => {
	const fields = {
		pid: identity.pid,
		buildId: identity.build.buildId,
		buildTime: identity.build.buildTime,
		mode: identity.mode,
	};
	const reply = verdict === 'Ok' ? new Ok(fields) : new Mismatch(fields);
	return connection.sendControl(reply).pipe(
		Effect.as(reply),
		Effect.mapError((cause) => new HandshakeError({ cause })),
	);
};

const errorCode = (cause: unknown) =>
	typeof cause === 'object' && cause !== null && 'code' in cause
		? cause.code
		: undefined;

/** EAGAIN is a full unix-socket backlog on Linux; ECONNRESET a peer that dropped mid-connect. Both pass, so a retry can succeed. */
export const dialError = (cause: unknown) => {
	switch (errorCode(cause)) {
		case 'ENOENT':
			return new DaemonUnreachable({ reason: 'missing' });
		case 'ECONNREFUSED':
			return new DaemonUnreachable({ reason: 'refused' });
		case 'EAGAIN':
			return new DaemonUnreachable({ reason: 'busy' });
		case 'ECONNRESET':
			return new DaemonUnreachable({ reason: 'reset' });
		default:
			return new HandshakeError({ cause });
	}
};

/** Closing the scope flushes what was sent, half-closes, then drops the socket. */
const connectSocket = (socketPath: string) =>
	Effect.acquireRelease(
		Effect.gen(function* () {
			const opened = Deferred.makeUnsafe<DaemonConnection>();
			const socket = yield* Effect.tryPromise({
				try: () =>
					Bun.connect({
						unix: socketPath,
						data: undefined as DaemonSocketData,
						socket: daemonSocketHandlers((connection) =>
							Deferred.doneUnsafe(opened, Effect.succeed(connection)),
						),
					}),
				catch: dialError,
			});
			const connection = yield* Deferred.await(opened);
			return { socket, connection };
		}),
		(opened) =>
			opened.connection.close.pipe(
				Effect.andThen(
					Effect.timeoutOption(opened.connection.closed, Duration.seconds(1)),
				),
				Effect.andThen(Effect.sync(() => opened.socket.terminate())),
			),
	).pipe(Effect.map((opened) => opened.connection));

export interface Dialed {
	readonly connection: DaemonConnection;
	readonly reply: HandshakeReply;
}

/**
 * The one client entry point: opens the socket and handshakes. The connection
 * is open (and the daemon counts it, on `Ok`) until the scope closes.
 * `DaemonUnreachable` means nothing is serving; `HandshakeError` means
 * something answered wrongly or too slowly.
 */
export const dial = (
	socketPath: string,
	build: BuildInfo,
	intent: HandshakeIntent,
): Effect.Effect<Dialed, HandshakeError | DaemonUnreachable, Scope.Scope> =>
	Effect.gen(function* () {
		const connection = yield* connectSocket(socketPath);
		const reply = yield* clientHandshake(connection, build, intent);
		return { connection, reply };
	});

/** One short-lived `'control'` handshake: never counted by the daemon, so it can't keep it awake. `None` when nothing is serving. */
export const probe = (
	config: DaemonConfig,
): Effect.Effect<Option.Option<HandshakeReply>, HandshakeError> =>
	dial(config.paths.socketPath, config.build, 'control').pipe(
		Effect.map((dialed) => Option.some(dialed.reply)),
		Effect.catchTag('DaemonUnreachable', () => Effect.succeedNone),
		Effect.scoped,
	);
