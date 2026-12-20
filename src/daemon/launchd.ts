import {
	Context,
	Effect,
	FileSystem,
	Layer,
	Option,
	Path,
	Schedule,
	Schema,
	Stream,
} from 'effect';
import { ChildProcess, ChildProcessSpawner } from 'effect/process';
import * as DaemonMode from './DaemonMode.ts';
import {
	DaemonFileError,
	InvalidLaunchdValue,
	LaunchctlError,
	UnsupportedPlatform,
} from './errors.ts';
import { currentUid } from './paths.ts';

/** `launchctl print` on a label that isn't loaded. */
const EXIT_SERVICE_NOT_FOUND = 113;
/** `launchctl bootout` on a label that isn't loaded ("No such process"). */
const EXIT_NO_SUCH_PROCESS = 3;

const LAUNCHCTL_TIMEOUT = '10 seconds';
const UNLOAD_TIMEOUT = '5 seconds';
const UNLOAD_POLL_INTERVAL = '50 millis';

export type LaunchdError = LaunchctlError | UnsupportedPlatform;

export interface LaunchctlResult {
	readonly exitCode: number;
	readonly stdout: string;
	readonly stderr: string;
}

/**
 * The one place that executes `launchctl`, so tests swap in a fake layer and
 * never reach the real gui domain. It reports the exit code instead of
 * failing on non-zero: launchctl's exit codes are part of its protocol
 * (113 = not loaded), and only the caller knows which ones are expected.
 */
export class Launchctl extends Context.Service<Launchctl>()(
	'deskkit/daemon/Launchctl',
	{
		make: Effect.gen(function* () {
			const spawner = yield* ChildProcessSpawner.ChildProcessSpawner;
			return {
				run: (
					args: ReadonlyArray<string>,
				): Effect.Effect<LaunchctlResult, LaunchdError> =>
					Effect.gen(function* () {
						if (process.platform !== 'darwin') {
							return yield* new UnsupportedPlatform({
								platform: process.platform,
								operation: 'launchctl',
							});
						}
						return yield* Effect.scoped(
							Effect.gen(function* () {
								const handle = yield* spawner.spawn(
									ChildProcess.make('launchctl', args),
								);
								const [stdout, stderr, exitCode] = yield* Effect.all(
									[
										handle.stdout.pipe(Stream.decodeText(), Stream.mkString),
										handle.stderr.pipe(Stream.decodeText(), Stream.mkString),
										handle.exitCode,
									],
									{ concurrency: 'unbounded' },
								);
								return { exitCode, stdout, stderr };
							}),
						).pipe(
							Effect.timeout(LAUNCHCTL_TIMEOUT),
							Effect.mapError(
								(cause) =>
									new LaunchctlError({
										message: `could not run launchctl ${args.join(' ')}`,
										args,
										cause,
									}),
							),
						);
					}),
			};
		}),
	},
) {
	static readonly layer = Layer.effect(Launchctl, Launchctl.make);
}

const launchctl = (
	args: ReadonlyArray<string>,
	acceptedExitCodes: ReadonlyArray<number> = [0],
) =>
	Effect.gen(function* () {
		const result = yield* (yield* Launchctl).run(args);
		if (!acceptedExitCodes.includes(result.exitCode)) {
			return yield* new LaunchctlError({
				message: `launchctl ${args.join(' ')} exited ${result.exitCode}: ${result.stderr.trim()}`,
				args,
				exitCode: result.exitCode,
				stderr: result.stderr,
			});
		}
		return result;
	});

const guiDomain = Effect.map(currentUid, (uid) => `gui/${uid}`);
const serviceTarget = (label: string) =>
	Effect.map(guiDomain, (domain) => `${domain}/${label}`);

export const isNotLoadedError = (error: unknown) =>
	error instanceof LaunchctlError && error.exitCode === EXIT_SERVICE_NOT_FOUND;

/** `launchctl print` succeeds only for a loaded job — whether or not it is running. */
export const loaded = (label: string) =>
	Effect.gen(function* () {
		const target = yield* serviceTarget(label);
		const result = yield* launchctl(
			['print', target],
			[0, EXIT_SERVICE_NOT_FOUND],
		);
		return result.exitCode === 0;
	});

/** The job's own `pid = N` line is indented one tab; nested blocks mentioning a pid are indented deeper. */
export const parseJobPid = (printOutput: string) => {
	const match = /^\tpid = (\d+)\s*$/m.exec(printOutput);
	return match?.[1] === undefined
		? Option.none()
		: Option.some(Number(match[1]));
};

/** None when the job isn't loaded or is loaded but not running. */
export const jobPid = (label: string) =>
	Effect.gen(function* () {
		const target = yield* serviceTarget(label);
		const result = yield* launchctl(
			['print', target],
			[0, EXIT_SERVICE_NOT_FOUND],
		);
		return result.exitCode === 0
			? parseJobPid(result.stdout)
			: Option.none<number>();
	});

/**
 * `bootout` returns before the job is gone, and `bootstrap` over a job that
 * is still loaded fails with errno 5, so every bootout is followed by this.
 */
const awaitUnloaded = (label: string) =>
	loaded(label).pipe(
		Effect.repeat({
			schedule: Schedule.spaced(UNLOAD_POLL_INTERVAL),
			until: (isLoaded) => !isLoaded,
		}),
		Effect.timeout(UNLOAD_TIMEOUT),
		Effect.catchTag('TimeoutError', () =>
			Effect.fail(
				new LaunchctlError({
					message: `${label} was still loaded ${UNLOAD_TIMEOUT} after bootout`,
					args: ['print', label],
				}),
			),
		),
		Effect.asVoid,
	);

const bootoutAndAwait = (label: string) =>
	Effect.gen(function* () {
		const target = yield* serviceTarget(label);
		yield* launchctl(
			['bootout', target],
			[0, EXIT_NO_SUCH_PROCESS, EXIT_SERVICE_NOT_FOUND],
		);
		yield* awaitUnloaded(label);
	});

const bootstrap = (plistPath: string) =>
	Effect.gen(function* () {
		const domain = yield* guiDomain;
		yield* launchctl(['bootstrap', domain, plistPath]);
	});

/** The (re)load sequence. Never bootstraps over a loaded job. */
export const reload = (label: string, plistPath: string) =>
	Effect.gen(function* () {
		yield* bootoutAndAwait(label);
		yield* bootstrap(plistPath);
	});

/** Plain `kickstart` is a no-op while the job runs; `kill` makes launchd terminate it first. */
export const kickstart = (
	label: string,
	options?: { readonly kill: boolean },
) =>
	Effect.gen(function* () {
		const target = yield* serviceTarget(label);
		yield* launchctl([
			'kickstart',
			...(options?.kill === true ? ['-k'] : []),
			target,
		]);
	});

/** `kickstart`, loading the job first when launchd doesn't know it (exit 113). */
export const kickstartLoading = (
	label: string,
	plistPath: string,
	options?: { readonly kill: boolean },
) =>
	kickstart(label, options).pipe(
		Effect.catchIf(isNotLoadedError, () =>
			Effect.andThen(bootstrap(plistPath), kickstart(label, options)),
		),
	);

export const installed = (plistPath: string) =>
	Effect.gen(function* () {
		const fs = yield* FileSystem.FileSystem;
		return yield* fs.exists(plistPath).pipe(
			Effect.mapError(
				(cause) =>
					new DaemonFileError({
						path: plistPath,
						operation: 'check plist',
						cause,
					}),
			),
		);
	});

export const inspect = (label: string, plistPath: string) =>
	Effect.gen(function* () {
		return {
			installed: yield* installed(plistPath),
			loaded: yield* loaded(label),
		};
	});

export const uninstall = (label: string, plistPath: string) =>
	Effect.gen(function* () {
		const fs = yield* FileSystem.FileSystem;
		yield* bootoutAndAwait(label);
		yield* fs.remove(plistPath, { force: true }).pipe(
			Effect.mapError(
				(cause) =>
					new DaemonFileError({
						path: plistPath,
						operation: 'remove plist',
						cause,
					}),
			),
		);
	});

export interface LaunchdJob {
	readonly label: string;
	readonly plistPath: string;
	readonly command: ReadonlyArray<string>;
	readonly env: Readonly<Record<string, string>>;
	readonly home: string;
	readonly runtimeDir: string;
	readonly logFile: string;
	readonly processType?: string | undefined;
}

/** XML 1.0 `Char`: tab, LF, CR, and everything from U+0020 up except the surrogate block, U+FFFE and U+FFFF. */
const isXmlChar = (codePoint: number) =>
	codePoint === 0x9 ||
	codePoint === 0xa ||
	codePoint === 0xd ||
	(codePoint >= 0x20 && codePoint <= 0xd7ff) ||
	(codePoint >= 0xe000 && codePoint <= 0xfffd) ||
	(codePoint >= 0x10000 && codePoint <= 0x10ffff);

/**
 * Every string `renderPlist` embeds, keyed for the error message. A character
 * XML 1.0 forbids can't be escaped (`&#1;` is just as invalid), so launchd
 * would reject the plist — after `setMode` had already shut the daemon down.
 * Lone surrogates show up as code points in the surrogate block when iterated.
 */
export const validateJob = (job: LaunchdJob) =>
	Effect.gen(function* () {
		const entries: ReadonlyArray<readonly [string, string]> = [
			['label', job.label],
			...job.command.map(
				(argument, index) => [`command[${index}]`, argument] as const,
			),
			...Object.entries(job.env).flatMap(([key, value]) => [
				[`env key ${key}`, key] as const,
				[`env.${key}`, value] as const,
			]),
			['home', job.home],
			['runtimeDir', job.runtimeDir],
			['logFile', job.logFile],
			...(job.processType === undefined
				? []
				: [['processType', job.processType] as const]),
		];
		for (const [key, value] of entries) {
			for (const character of value) {
				const codePoint = character.codePointAt(0);
				if (codePoint === undefined) {
					return yield* Effect.die(
						new Error('string iteration yielded an empty character'),
					);
				}
				if (!isXmlChar(codePoint)) {
					return yield* new InvalidLaunchdValue({ key, codePoint });
				}
			}
		}
	});

const escapeXml = (value: string) =>
	value
		.replaceAll('&', '&amp;')
		.replaceAll('<', '&lt;')
		.replaceAll('>', '&gt;')
		.replaceAll('"', '&quot;')
		.replaceAll("'", '&apos;');

const string = (value: string) => `<string>${escapeXml(value)}</string>`;

const alwaysOnEnvValue = Schema.encodeSync(DaemonMode.jsonCodec)(
	DaemonMode.alwaysOn,
);

/**
 * The same job always renders the same bytes — environment keys are sorted
 * — so "is the installed plist current" is a string comparison.
 * `KeepAlive.SuccessfulExit = false` relaunches a crashed or killed daemon
 * but leaves one that returned from `serve` (idle or `Shutdown`) down.
 */
export const renderPlist = (job: LaunchdJob) => {
	const env = {
		...job.env,
		HOME: job.home,
		[DaemonMode.envVar]: alwaysOnEnvValue,
	};
	const lines = [
		'<?xml version="1.0" encoding="UTF-8"?>',
		'<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">',
		'<plist version="1.0">',
		'<dict>',
		'\t<key>Label</key>',
		`\t${string(job.label)}`,
		'\t<key>ProgramArguments</key>',
		'\t<array>',
		...job.command.map((argument) => `\t\t${string(argument)}`),
		'\t</array>',
		'\t<key>RunAtLoad</key>',
		'\t<true/>',
		'\t<key>KeepAlive</key>',
		'\t<dict>',
		'\t\t<key>SuccessfulExit</key>',
		'\t\t<false/>',
		'\t</dict>',
		'\t<key>WorkingDirectory</key>',
		`\t${string(job.runtimeDir)}`,
		'\t<key>StandardOutPath</key>',
		`\t${string(job.logFile)}`,
		'\t<key>StandardErrorPath</key>',
		`\t${string(job.logFile)}`,
		'\t<key>EnvironmentVariables</key>',
		'\t<dict>',
		...Object.entries(env)
			.sort(([left], [right]) => (left < right ? -1 : left > right ? 1 : 0))
			.flatMap(([key, value]) => [
				`\t\t<key>${escapeXml(key)}</key>`,
				`\t\t${string(value)}`,
			]),
		'\t</dict>',
		...(job.processType === undefined
			? []
			: ['\t<key>ProcessType</key>', `\t${string(job.processType)}`]),
		'</dict>',
		'</plist>',
		'',
	];
	return lines.join('\n');
};

/**
 * Stage + rename in the same directory, so launchd never reads a half-written
 * plist. Written `0600`: it embeds the app's `env`, which may hold secrets, and
 * launchd only requires the file not be group- or world-writable. The staging area is a scoped temp directory because
 * `makeTempFile` creates its file inside a directory of its own, which
 * `rename` would leave behind.
 */
const writePlistFile = (job: LaunchdJob) =>
	Effect.scoped(
		Effect.gen(function* () {
			const fs = yield* FileSystem.FileSystem;
			const path = yield* Path.Path;
			const directory = path.dirname(job.plistPath);
			yield* fs.makeDirectory(directory, { recursive: true });
			const stagingDir = yield* fs.makeTempDirectoryScoped({
				directory,
				prefix: `.${path.basename(job.plistPath)}.`,
			});
			const staging = path.join(stagingDir, 'plist');
			yield* fs.writeFileString(staging, renderPlist(job));
			yield* fs.chmod(staging, 0o600);
			yield* fs.rename(staging, job.plistPath);
		}),
	).pipe(
		Effect.mapError(
			(cause) =>
				new DaemonFileError({
					path: job.plistPath,
					operation: 'write plist',
					cause,
				}),
		),
	);

/** Refuses a job `renderPlist` can't express as valid XML before touching the file. */
export const writePlist = (job: LaunchdJob) =>
	Effect.andThen(validateJob(job), writePlistFile(job));

/** Whether the file on disk is byte-identical to what `job` renders now. */
export const plistMatches = (job: LaunchdJob) =>
	Effect.gen(function* () {
		const fs = yield* FileSystem.FileSystem;
		if (!(yield* installed(job.plistPath))) return false;
		const existing = yield* fs.readFileString(job.plistPath).pipe(
			Effect.mapError(
				(cause) =>
					new DaemonFileError({
						path: job.plistPath,
						operation: 'read plist',
						cause,
					}),
			),
		);
		return existing === renderPlist(job);
	});
