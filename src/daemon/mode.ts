import { Effect, Option, Ref, Schedule } from 'effect';
import type { DaemonConfig } from './config.ts';
import type * as DaemonMode from './DaemonMode.ts';
import {
	DaemonStartTimeout,
	SetModeInsideDaemon,
	UnsupportedPlatform,
} from './errors.ts';
import { type HandshakeReply, probe } from './handshake.ts';
import {
	inspect,
	kickstart,
	type LaunchdJob,
	installed as plistInstalled,
	loaded as plistLoaded,
	plistMatches,
	reload,
	uninstall,
	validateJob,
	writePlist,
} from './launchd.ts';
import {
	controlLockTimeout,
	mapControlLockErrors,
	sendControlMessage,
	shutdownAndWait,
} from './lifecycle.ts';
import { LOCK_RETRY_INTERVAL, lockScoped } from './lock.ts';
import { ensureLogDir, ensureRuntimeDir, homeDir } from './paths.ts';
import { SetMode } from './protocol.ts';
import type { ServeState } from './serve.ts';
import { spawnDetached } from './spawn.ts';

export interface RunningDaemon {
	readonly pid: number;
	readonly buildId: string;
	readonly buildTime: number;
	readonly mode: DaemonMode.DaemonMode;
}

export interface DaemonStatus {
	/** The plist file exists. */
	readonly installed: boolean;
	/** launchd has the job loaded, running or not. Always false off macOS. */
	readonly loaded: boolean;
	/** Something answers on the socket — `Ok` or `Mismatch`, both say who it is. */
	readonly running: Option.Option<RunningDaemon>;
}

const runningOf = (reply: HandshakeReply): RunningDaemon => ({
	pid: reply.pid,
	buildId: reply.buildId,
	buildTime: reply.buildTime,
	mode: reply.mode,
});

/**
 * What launchd knows about the job. launchd doesn't exist off macOS, so
 * nothing can be loaded there; a plist file on disk is still reported as it is.
 */
const inspectLaunchd = (config: DaemonConfig) =>
	Effect.suspend(() =>
		process.platform === 'darwin'
			? inspect(config.label, config.paths.plistPath)
			: plistInstalled(config.paths.plistPath).pipe(
					Effect.map((installed) => ({ installed, loaded: false })),
				),
	);

/** Whether a launchd job is there for `setMode` to boot out; never off macOS, where there is no launchd to ask. */
const launchdManages = (config: DaemonConfig) =>
	Effect.suspend(() =>
		process.platform === 'darwin'
			? inspect(config.label, config.paths.plistPath).pipe(
					Effect.map((state) => state.installed || state.loaded),
				)
			: Effect.succeed(false),
	);

/** Reports only; `setMode`'s reload and uninstall sequences are what bring a half-installed job back in line. */
export const status = (config: DaemonConfig) =>
	Effect.gen(function* () {
		const launchd = yield* inspectLaunchd(config);
		const reply = yield* probe(config);
		return {
			installed: launchd.installed,
			loaded: launchd.loaded,
			running: Option.map(reply, runningOf),
		} satisfies DaemonStatus;
	});

const launchdJob = (config: DaemonConfig) =>
	Effect.gen(function* () {
		return {
			label: config.label,
			plistPath: config.paths.plistPath,
			command: config.command,
			env: config.env,
			home: yield* homeDir,
			runtimeDir: config.paths.runtimeDir,
			logFile: config.paths.logFile,
			processType: Option.getOrUndefined(config.processType),
		} satisfies LaunchdJob;
	});

const requireMacOS = Effect.suspend(() =>
	process.platform === 'darwin'
		? Effect.void
		: Effect.fail(
				new UnsupportedPlatform({
					platform: process.platform,
					operation: 'always-on mode (launchd)',
				}),
			),
);

export interface ApplyModeOptions {
	/**
	 * Replace the running daemon even when it is already AlwaysOn under an
	 * identical plist — for a client that replaces a daemon of another build
	 * which runs from the same command line.
	 */
	readonly restart?: boolean;
}

/** Hands the AlwaysOn plist to launchd: write first, then stop what runs, then (re)load. */
const installAlwaysOn = (config: DaemonConfig, job: LaunchdJob) =>
	Effect.gen(function* () {
		yield* ensureLogDir(config.paths);
		yield* writePlist(job);
		yield* shutdownAndWait(config);
		yield* reload(job.label, job.plistPath);
	});

const toAlwaysOn = (config: DaemonConfig, options: ApplyModeOptions) =>
	Effect.gen(function* () {
		yield* requireMacOS;
		yield* ensureLogDir(config.paths);
		const job = yield* launchdJob(config);
		yield* validateJob(job);
		const incumbent = yield* probe(config);
		const alreadyAlwaysOn =
			Option.isSome(incumbent) && incumbent.value.mode._tag === 'AlwaysOn';
		if (options.restart !== true && (yield* plistMatches(job))) {
			if (alreadyAlwaysOn) return;
			if (Option.isNone(incumbent)) {
				// The job is current; only launchd has to start it.
				if (yield* plistLoaded(job.label)) {
					yield* kickstart(job.label, { kill: true });
				} else {
					yield* reload(job.label, job.plistPath);
				}
				return;
			}
		}
		yield* installAlwaysOn(config, job);
	});

const toOnDemand = (config: DaemonConfig, target: DaemonMode.OnDemand) =>
	Effect.gen(function* () {
		const job = yield* launchdJob(config);
		const managed = yield* launchdManages(config);
		const before = yield* probe(config);
		if (managed) {
			// bootout SIGTERMs the job, which would skip `shutdownGrace` for its
			// `keepAwake` work; a clean exit 0 also keeps `KeepAlive` from
			// restarting it before the bootout lands. Only an AlwaysOn daemon
			// can be launchd's, so an on-demand one is left to be retuned.
			if (Option.isSome(before) && before.value.mode._tag === 'AlwaysOn') {
				yield* shutdownAndWait(config);
			}
			// bootout stops the job, so a daemon of its own that is still
			// answering afterwards is not launchd's.
			yield* uninstall(job.label, job.plistPath);
		} else if (Option.isNone(before)) {
			// Nothing is running or installed: the timeout applies through the
			// next `connect`'s `ifNotRunning`.
			return;
		}
		const after = yield* probe(config);
		if (Option.isSome(after) && after.value.mode._tag === 'OnDemand') {
			yield* sendControlMessage(config, new SetMode({ mode: target }));
			return;
		}
		if (Option.isSome(after)) yield* shutdownAndWait(config);
		if (Option.isSome(before)) yield* spawnDetached(config, target);
	});

/**
 * The mode transitions, on the assumption that the caller holds
 * `control.lock` — `setMode` takes it; a `connect` replacing a daemon of
 * another build already has it and calls this directly.
 */
export const applyMode = (
	config: DaemonConfig,
	target: DaemonMode.DaemonMode,
	options: ApplyModeOptions = {},
) =>
	target._tag === 'AlwaysOn'
		? toAlwaysOn(config, options)
		: toOnDemand(config, target);

/**
 * Polls until something answers a handshake, up to `startTimeout`. Under
 * `control.lock`, so that a `connect` queued behind `setMode` finds the job
 * booted rather than taking it for dead and `kickstart -k`ing it.
 */
const awaitAnswering = (config: DaemonConfig) =>
	probe(config).pipe(
		Effect.repeat({
			schedule: Schedule.spaced(LOCK_RETRY_INTERVAL).pipe(
				Schedule.upTo({ duration: config.startTimeout }),
			),
			until: Option.isSome,
		}),
		Effect.flatMap((reply) =>
			Option.isSome(reply)
				? Effect.void
				: Effect.fail(
						new DaemonStartTimeout({ startTimeout: config.startTimeout }),
					),
		),
	);

/**
 * Client-only; drops the connections of a daemon that has to be restarted for
 * the change (any AlwaysOn⇄OnDemand switch) and interrupts its `keepAwake`
 * work after `shutdownGrace`.
 */
export const setMode = (
	config: DaemonConfig,
	state: ServeState,
	target: DaemonMode.DaemonMode,
) =>
	Effect.gen(function* () {
		if (yield* Ref.get(state.serving)) return yield* new SetModeInsideDaemon();
		if (target._tag === 'AlwaysOn') yield* requireMacOS;
		yield* ensureRuntimeDir(config.paths);
		yield* lockScoped(
			config.paths.controlLockPath,
			LOCK_RETRY_INTERVAL,
			controlLockTimeout(config),
		).pipe(mapControlLockErrors);
		yield* applyMode(config, target);
		// The lock is held until the loaded job answers: `applyMode` returns as
		// soon as launchd has it, while it is still booting.
		if (target._tag === 'AlwaysOn') yield* awaitAnswering(config);
	}).pipe(Effect.scoped);
