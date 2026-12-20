import { existsSync } from 'node:fs';
import { basename } from 'node:path';
import { Effect, Layer } from 'effect';
import { Launchctl } from '../../src/daemon/launchd.ts';

export interface FakeLaunchctlOptions {
	/** Labels that start out loaded. */
	readonly loaded?: ReadonlyArray<string>;
	/** How many `print`s keep seeing a booted-out job before it reports 113. */
	readonly unloadLag?: number;
	/** What `bootout` of a job that isn't loaded exits with; real launchd has used both. */
	readonly bootoutMissingExitCode?: 3 | 113;
	/**
	 * Runs when `bootout` takes a loaded job down, where real launchd would
	 * SIGTERM its process: a test stops the daemon it stands in for here.
	 */
	readonly onBootout?: (label: string) => Effect.Effect<void>;
	/**
	 * Runs when `bootstrap` or `kickstart` starts the job's process, where real
	 * launchd would exec it: a test starts the daemon it stands in for here.
	 */
	readonly onStart?: (label: string) => Effect.Effect<void>;
}

/**
 * A state machine over the launchctl subcommands the daemon uses, with the
 * failure modes that matter: `print` exits 113 for a job that isn't loaded,
 * and `bootstrap` over a loaded job (or a missing plist) fails with errno 5.
 * Labels are taken from the plist's file name, matching `<label>.plist`.
 */
export const makeFakeLaunchctl = (options?: FakeLaunchctlOptions) => {
	const calls: Array<string> = [];
	const loaded = new Set(options?.loaded);
	const running = new Map<string, number>();
	const unloading = new Map<string, number>();
	let nextPid = 1000;

	const result = (exitCode: number, stdout = '', stderr = '') =>
		Effect.succeed({ exitCode, stdout, stderr });

	const requireArg = (
		args: ReadonlyArray<string>,
		index: number,
		subcommand: string,
	) => {
		const arg = args[index];
		if (arg === undefined) {
			throw new Error(
				`fake launchctl: ${subcommand} is missing argument ${index}`,
			);
		}
		return arg;
	};

	const started = (label: string) =>
		(options?.onStart?.(label) ?? Effect.void).pipe(Effect.andThen(result(0)));

	const labelOf = (target: string) => target.split('/').slice(2).join('/');

	const run = (args: ReadonlyArray<string>) => {
		calls.push(args.join(' '));
		const [subcommand, ...rest] = args;
		switch (subcommand) {
			case 'print': {
				const label = labelOf(requireArg(rest, 0, subcommand));
				const remaining = unloading.get(label);
				if (remaining !== undefined) {
					if (remaining > 0) {
						unloading.set(label, remaining - 1);
						return result(0, `${label} = {\n}\n`);
					}
					unloading.delete(label);
				}
				if (!loaded.has(label)) {
					return result(113, '', 'Could not find service');
				}
				const pid = running.get(label);
				return result(
					0,
					`${label} = {\n\tstate = running\n${pid === undefined ? '' : `\tpid = ${pid}\n`}\tendpoints = {\n\t\tpid = 1\n\t}\n}\n`,
				);
			}
			case 'bootout': {
				const label = labelOf(requireArg(rest, 0, subcommand));
				if (!loaded.has(label)) {
					return result(options?.bootoutMissingExitCode ?? 113);
				}
				loaded.delete(label);
				running.delete(label);
				if (options?.unloadLag !== undefined) {
					unloading.set(label, options.unloadLag);
				}
				return (options?.onBootout?.(label) ?? Effect.void).pipe(
					Effect.andThen(result(0)),
				);
			}
			case 'bootstrap': {
				const plistPath = requireArg(rest, 1, subcommand);
				const label = basename(plistPath, '.plist');
				if (loaded.has(label) || !existsSync(plistPath)) {
					return result(5, '', 'Bootstrap failed: 5: Input/output error');
				}
				loaded.add(label);
				running.set(label, nextPid++);
				return started(label);
			}
			case 'kickstart': {
				const kill = rest[0] === '-k';
				const label = labelOf(requireArg(rest, kill ? 1 : 0, subcommand));
				if (!loaded.has(label)) {
					return result(113, '', 'Could not find service');
				}
				if (!kill && running.has(label)) return result(0);
				running.set(label, nextPid++);
				return started(label);
			}
			default:
				return result(64, '', `unknown subcommand ${subcommand}`);
		}
	};

	return {
		calls,
		loaded,
		running,
		layer: Layer.succeed(
			Launchctl,
			Launchctl.of({ run: (args) => Effect.suspend(() => run(args)) }),
		),
	};
};
