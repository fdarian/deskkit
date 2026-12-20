import { type Config, Duration, Effect, Option, type Path } from 'effect';
import type { BuildInfo } from './errors.ts';
import {
	type DaemonPaths,
	defaultLabel,
	type PathOverrides,
	resolvePaths,
} from './paths.ts';

/** What the app hands to `Daemon.make`. */
export interface DaemonOptions {
	readonly name: string;
	readonly buildId: string;
	/** Epoch milliseconds; only a strictly newer client replaces a running daemon. */
	readonly buildTime: number;
	/** Full absolute argv; never a bunx/npx cache path. */
	readonly command: ReadonlyArray<string>;
	/** The daemon's whole environment, besides `HOME` and `DESKKIT_DAEMON_MODE`. */
	readonly env: Readonly<Record<string, string>>;
	/** Defaults to `dev.<name>.daemon`. */
	readonly label?: string | undefined;
	/** launchd `ProcessType`; unset by default. */
	readonly processType?: string | undefined;
	/** How long a client waits for a freshly started daemon to answer. Default 15s. */
	readonly startTimeout?: Duration.Input | undefined;
	/** How long a shutting-down daemon lets `keepAwake` work finish. Default 30s. */
	readonly shutdownGrace?: Duration.Input | undefined;
	readonly paths?: PathOverrides | undefined;
}

export const DEFAULT_START_TIMEOUT = Duration.seconds(15);
export const DEFAULT_SHUTDOWN_GRACE = Duration.seconds(30);

/** After `shutdownGrace`, how long interrupted `keepAwake` work gets to unwind before `serve` returns anyway. */
export const INTERRUPTED_HOLDS_UNWIND = Duration.seconds(5);

/** `DaemonOptions` with every default applied and the paths resolved. */
export interface DaemonConfig {
	readonly name: string;
	readonly build: BuildInfo;
	readonly command: ReadonlyArray<string>;
	readonly env: Readonly<Record<string, string>>;
	readonly label: string;
	readonly processType: Option.Option<string>;
	readonly startTimeout: Duration.Duration;
	readonly shutdownGrace: Duration.Duration;
	readonly paths: DaemonPaths;
}

/** A defect, like `DaemonMode.onDemand`'s: a bad option is a programmer error, not something to recover from. */
const requirePositiveFinite = (name: string, input: Duration.Input) =>
	Effect.gen(function* () {
		const duration = Duration.fromInputUnsafe(input);
		if (!Duration.isPositive(duration) || !Duration.isFinite(duration)) {
			return yield* Effect.die(
				new Error(`${name} must be a positive, finite duration`),
			);
		}
		return duration;
	});

/** Pure: resolves paths without touching the filesystem. */
export const resolveConfig = (
	options: DaemonOptions,
): Effect.Effect<
	DaemonConfig,
	Effect.Error<ReturnType<typeof resolvePaths>> | Config.ConfigError,
	Path.Path
> =>
	Effect.gen(function* () {
		const startTimeout = yield* requirePositiveFinite(
			'startTimeout',
			options.startTimeout ?? DEFAULT_START_TIMEOUT,
		);
		const shutdownGrace = yield* requirePositiveFinite(
			'shutdownGrace',
			options.shutdownGrace ?? DEFAULT_SHUTDOWN_GRACE,
		);
		const label = options.label ?? defaultLabel(options.name);
		const paths = yield* resolvePaths({
			name: options.name,
			label,
			paths: options.paths,
		});
		return {
			name: options.name,
			build: { buildId: options.buildId, buildTime: options.buildTime },
			command: options.command,
			env: options.env,
			label,
			processType: Option.fromNullishOr(options.processType),
			startTimeout,
			shutdownGrace,
			paths,
		} satisfies DaemonConfig;
	});

/**
 * The longest a daemon told to shut down can still hold `daemon.lock`: a full
 * `shutdownGrace` of `keepAwake` work, the time that work gets to unwind once
 * interrupted, and `startTimeout` of slack for the rest of its teardown.
 * Every wait for a daemon to be gone is bounded by this, not `startTimeout`.
 */
export const daemonExitTimeout = (config: DaemonConfig) =>
	Duration.sum(
		Duration.sum(config.shutdownGrace, INTERRUPTED_HOLDS_UNWIND),
		config.startTimeout,
	);
