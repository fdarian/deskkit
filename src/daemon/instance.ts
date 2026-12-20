import type { Scope } from 'effect';
import { Context, Effect, FileSystem, Path } from 'effect';
import { type DaemonOptions, resolveConfig } from './config.ts';
import { type ConnectOptions, connect } from './connect.ts';
import type * as DaemonMode from './DaemonMode.ts';
import { Launchctl } from './launchd.ts';
import { type DaemonStatus, setMode, status } from './mode.ts';
import type { DaemonPort } from './port.ts';
import {
	keepAwake,
	makeServeState,
	type ServeOptions,
	serve,
} from './serve.ts';

export type ConnectError = Effect.Error<ReturnType<typeof connect>>;
export type ServeError = Effect.Error<ReturnType<typeof serve>>;
export type StatusError = Effect.Error<ReturnType<typeof status>>;
export type SetModeError = Effect.Error<ReturnType<typeof setMode>>;

/**
 * One daemon's client and server halves, bound to the options it was made
 * with. Every method's requirements were captured when it was made, so a
 * caller only supplies what is genuinely its own.
 */
export interface Daemon {
	/** Closing the scope closes the connection. */
	readonly connect: (
		options?: ConnectOptions,
	) => Effect.Effect<DaemonPort, ConnectError, Scope.Scope>;
	/** Runs the daemon in this process; returns on idle exit or `Shutdown`. */
	readonly serve: <R>(
		options: ServeOptions<R>,
	) => Effect.Effect<void, ServeError, R>;
	/** Keeps an on-demand daemon from idling out while `self` runs. */
	readonly keepAwake: <A, E, R>(
		self: Effect.Effect<A, E, R>,
	) => Effect.Effect<A, E, R>;
	readonly status: Effect.Effect<DaemonStatus, StatusError>;
	/** Client-only. */
	readonly setMode: (
		mode: DaemonMode.DaemonMode,
	) => Effect.Effect<void, SetModeError>;
}

export const makeDaemon = (options: DaemonOptions) =>
	Effect.gen(function* () {
		// Picked, not the whole context: a `Scope` that happened to be in it would
		// be provided to `connect` below and outlive the caller's own scope.
		const services = (yield* Effect.context<
			FileSystem.FileSystem | Path.Path | Launchctl
		>()).pipe(Context.pick(FileSystem.FileSystem, Path.Path, Launchctl));
		const config = yield* resolveConfig(options);
		const state = yield* makeServeState;
		const daemon: Daemon = {
			connect: (connectOptions) =>
				connect(config, connectOptions).pipe(Effect.provideContext(services)),
			serve: (serveOptions) =>
				serve(config, state, serveOptions).pipe(
					Effect.provideContext(services),
				),
			keepAwake: keepAwake(state),
			status: status(config).pipe(Effect.provideContext(services)),
			setMode: (mode) =>
				setMode(config, state, mode).pipe(Effect.provideContext(services)),
		};
		return daemon;
	});
