import { readdirSync, readFileSync, statSync } from 'node:fs';
import { dirname } from 'node:path';
import * as BunServices from '@effect/platform-bun/BunServices';
import { describe, expect, it } from '@effect/vitest';
import {
	Effect,
	Exit,
	FileSystem,
	Layer,
	Option,
	type Path,
	Schema,
} from 'effect';
import * as DaemonMode from '../src/daemon/DaemonMode.ts';
import {
	inspect,
	jobPid,
	kickstart,
	kickstartLoading,
	Launchctl,
	type LaunchdJob,
	loaded,
	plistMatches,
	reload,
	renderPlist,
	uninstall,
	validateJob,
	writePlist,
} from '../src/daemon/launchd.ts';
import { makeFakeLaunchctl } from './support/fake-launchctl.ts';

const uid = process.getuid?.() as number;
const label = 'dev.deskkit-test.daemon';
const domain = `gui/${uid}`;
const target = `${domain}/${label}`;

/** Writes the plist, then loads it — what `setMode`'s AlwaysOn path does. */
const installJob = (job: LaunchdJob) =>
	Effect.andThen(writePlist(job), reload(job.label, job.plistPath));

const makeJob = Effect.gen(function* () {
	const fs = yield* FileSystem.FileSystem;
	const root = yield* fs.makeTempDirectoryScoped({
		prefix: 'deskkit-launchd-',
	});
	return {
		label,
		plistPath: `${root}/agents/${label}.plist`,
		command: ['/usr/local/bin/bun', '/opt/app/serve.ts'],
		env: { PATH: '/usr/bin:/bin' },
		home: '/Users/me',
		runtimeDir: `${root}/run`,
		logFile: `${root}/logs/daemon.log`,
	} satisfies LaunchdJob;
});

/** Runs `body` with a fresh fake and temp dir; the fake is returned to the body for call assertions. */
const withFake = <A, E>(
	options: Parameters<typeof makeFakeLaunchctl>[0],
	body: (
		fake: ReturnType<typeof makeFakeLaunchctl>,
		job: LaunchdJob,
	) => Effect.Effect<A, E, FileSystem.FileSystem | Path.Path | Launchctl>,
) =>
	Effect.gen(function* () {
		const fake = makeFakeLaunchctl(options);
		const job = yield* makeJob;
		return yield* body(fake, job).pipe(Effect.provide(fake.layer));
	}).pipe(Effect.scoped, Effect.provide(BunServices.layer));

describe('renderPlist', () => {
	const job: LaunchdJob = {
		label: 'dev.demo.daemon',
		plistPath: '/agents/dev.demo.daemon.plist',
		command: ['/usr/local/bin/bun', 'serve'],
		env: { PATH: '/usr/bin' },
		home: '/Users/me',
		runtimeDir: '/Users/me/run',
		logFile: '/Users/me/logs/daemon.log',
	};

	it('renders the full document', () => {
		expect(renderPlist(job)).toBe(
			[
				'<?xml version="1.0" encoding="UTF-8"?>',
				'<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">',
				'<plist version="1.0">',
				'<dict>',
				'\t<key>Label</key>',
				'\t<string>dev.demo.daemon</string>',
				'\t<key>ProgramArguments</key>',
				'\t<array>',
				'\t\t<string>/usr/local/bin/bun</string>',
				'\t\t<string>serve</string>',
				'\t</array>',
				'\t<key>RunAtLoad</key>',
				'\t<true/>',
				'\t<key>KeepAlive</key>',
				'\t<dict>',
				'\t\t<key>SuccessfulExit</key>',
				'\t\t<false/>',
				'\t</dict>',
				'\t<key>WorkingDirectory</key>',
				'\t<string>/Users/me/run</string>',
				'\t<key>StandardOutPath</key>',
				'\t<string>/Users/me/logs/daemon.log</string>',
				'\t<key>StandardErrorPath</key>',
				'\t<string>/Users/me/logs/daemon.log</string>',
				'\t<key>EnvironmentVariables</key>',
				'\t<dict>',
				'\t\t<key>DESKKIT_DAEMON_MODE</key>',
				'\t\t<string>{&quot;_tag&quot;:&quot;AlwaysOn&quot;}</string>',
				'\t\t<key>HOME</key>',
				'\t\t<string>/Users/me</string>',
				'\t\t<key>PATH</key>',
				'\t\t<string>/usr/bin</string>',
				'\t</dict>',
				'</dict>',
				'</plist>',
				'',
			].join('\n'),
		);
	});

	it('carries a mode value the daemon can decode', () => {
		const rendered = renderPlist(job);
		const value = rendered
			.split('<key>DESKKIT_DAEMON_MODE</key>\n\t\t<string>')[1]
			?.split('</string>')[0]
			?.replaceAll('&quot;', '"');
		expect(value).toBeDefined();
		expect(Schema.decodeUnknownSync(DaemonMode.jsonCodec)(value)._tag).toBe(
			'AlwaysOn',
		);
		expect(DaemonMode.envVar).toBe('DESKKIT_DAEMON_MODE');
	});

	it('XML-escapes every string', () => {
		const rendered = renderPlist({
			...job,
			label: 'a&b',
			command: ['/bin/x', `--flag=<"it's">`],
			env: { 'K<EY': 'v&"\'<>' },
			runtimeDir: '/r&d',
			logFile: '/l<>',
		});
		expect(rendered).toContain('<string>a&amp;b</string>');
		expect(rendered).toContain(
			'<string>--flag=&lt;&quot;it&apos;s&quot;&gt;</string>',
		);
		expect(rendered).toContain('<key>K&lt;EY</key>');
		expect(rendered).toContain('<string>v&amp;&quot;&apos;&lt;&gt;</string>');
		expect(rendered).toContain('<string>/r&amp;d</string>');
		expect(rendered).toContain('<string>/l&lt;&gt;</string>');
	});

	it('renders the same bytes whatever order the env was built in', () => {
		const forward = renderPlist({ ...job, env: { A: '1', B: '2', C: '3' } });
		const backward = renderPlist({ ...job, env: { C: '3', B: '2', A: '1' } });
		expect(forward).toBe(backward);
	});

	it('lets HOME and the mode override whatever the app put in env', () => {
		const rendered = renderPlist({
			...job,
			env: { HOME: '/elsewhere', DESKKIT_DAEMON_MODE: 'nope' },
		});
		expect(rendered).not.toContain('/elsewhere');
		expect(rendered).not.toContain('nope');
	});

	it('emits ProcessType only when set', () => {
		expect(renderPlist(job)).not.toContain('ProcessType');
		expect(renderPlist({ ...job, processType: 'Background' })).toContain(
			'\t<key>ProcessType</key>\n\t<string>Background</string>\n',
		);
	});
});

describe('validateJob', () => {
	const jobWith = (overrides: Partial<LaunchdJob>) =>
		makeJob.pipe(
			Effect.map((job) => ({ ...job, ...overrides })),
			Effect.scoped,
			Effect.provide(BunServices.layer),
		);

	const rejects = (overrides: Partial<LaunchdJob>) =>
		jobWith(overrides).pipe(
			Effect.flatMap((job) => Effect.flip(validateJob(job))),
		);

	it.effect('accepts tab, LF, CR and astral characters', () =>
		Effect.gen(function* () {
			const job = yield* jobWith({
				command: ['/bin/x', 'a\tb\nc\rd 😀 é'],
				env: { K: 'v\tw' },
			});
			yield* validateJob(job);
		}),
	);

	it.effect('names a control character in a command argument', () =>
		Effect.gen(function* () {
			const error = yield* rejects({ command: ['/bin/x', 'ok', 'a\u0001b'] });
			expect(error).toMatchObject({
				_tag: 'InvalidLaunchdValue',
				key: 'command[2]',
				codePoint: 1,
			});
		}),
	);

	it.effect('names the env key whose value is invalid', () =>
		Effect.gen(function* () {
			const error = yield* rejects({ env: { OK: 'fine', TOKEN: 'a\u0000b' } });
			expect(error).toMatchObject({ key: 'env.TOKEN', codePoint: 0 });
		}),
	);

	it.effect('rejects an invalid character in an env key and the label', () =>
		Effect.gen(function* () {
			expect(yield* rejects({ env: { 'A\u001bB': 'x' } })).toMatchObject({
				key: 'env key A\u001bB',
			});
			expect(yield* rejects({ label: 'a\u000bb' })).toMatchObject({
				key: 'label',
				codePoint: 0x0b,
			});
		}),
	);

	it.effect('rejects U+FFFE, U+FFFF and lone surrogates', () =>
		Effect.gen(function* () {
			for (const bad of ['\uFFFE', '\uFFFF', '\uD800', 'x\uDC00y']) {
				const error = yield* rejects({ command: ['/bin/x', bad] });
				expect(error._tag).toBe('InvalidLaunchdValue');
			}
		}),
	);

	it.effect('writePlist refuses and leaves no file behind', () =>
		withFake({}, (_fake, job) =>
			Effect.gen(function* () {
				const error = yield* writePlist({
					...job,
					command: [...job.command, '\u0002'],
				}).pipe(Effect.flip);
				expect(error._tag).toBe('InvalidLaunchdValue');
				const fs = yield* FileSystem.FileSystem;
				expect(yield* fs.exists(job.plistPath)).toBe(false);
			}),
		),
	);
});

describe('writePlist', () => {
	it.effect(
		'writes 0600 even under a restrictive umask, leaving no staging files',
		() =>
			withFake({}, (_fake, job) =>
				Effect.gen(function* () {
					const previous = process.umask(0o077);
					yield* writePlist(job).pipe(
						Effect.ensuring(Effect.sync(() => process.umask(previous))),
					);
					expect(statSync(job.plistPath).mode & 0o777).toBe(0o600);
					expect(readFileSync(job.plistPath, 'utf8')).toBe(renderPlist(job));
					expect(readdirSync(dirname(job.plistPath))).toEqual([
						`${label}.plist`,
					]);
				}),
			),
	);

	it.effect(
		'replaces an existing plist and reports whether it is current',
		() =>
			withFake({}, (_fake, job) =>
				Effect.gen(function* () {
					expect(yield* plistMatches(job)).toBe(false);
					yield* writePlist(job);
					expect(yield* plistMatches(job)).toBe(true);
					const changed = { ...job, command: [...job.command, '--extra'] };
					expect(yield* plistMatches(changed)).toBe(false);
					yield* writePlist(changed);
					expect(readFileSync(job.plistPath, 'utf8')).toBe(
						renderPlist(changed),
					);
					expect(yield* plistMatches(changed)).toBe(true);
				}),
			),
	);
});

describe('reload sequence', () => {
	it.effect('boots out, confirms it is gone, then bootstraps', () =>
		withFake({ loaded: [label] }, (fake, job) =>
			Effect.gen(function* () {
				yield* writePlist(job);
				yield* reload(job.label, job.plistPath);
				expect(fake.calls).toEqual([
					`bootout ${target}`,
					`print ${target}`,
					`bootstrap ${domain} ${job.plistPath}`,
				]);
				expect(fake.loaded.has(label)).toBe(true);
			}),
		),
	);

	it.effect(
		'tolerates a job that was not loaded, whichever exit code says so',
		() =>
			Effect.gen(function* () {
				for (const code of [3, 113] as const) {
					yield* withFake({ bootoutMissingExitCode: code }, (fake, job) =>
						Effect.gen(function* () {
							yield* writePlist(job);
							yield* reload(job.label, job.plistPath);
							expect(fake.loaded.has(label)).toBe(true);
						}),
					);
				}
			}),
	);

	it.live('keeps polling until launchd has really dropped the job', () =>
		withFake({ loaded: [label], unloadLag: 3 }, (fake, job) =>
			Effect.gen(function* () {
				yield* writePlist(job);
				yield* reload(job.label, job.plistPath);
				expect(
					fake.calls.filter((call) => call.startsWith('print')),
				).toHaveLength(4);
				expect(fake.calls.at(-1)).toBe(`bootstrap ${domain} ${job.plistPath}`);
			}),
		),
	);

	it.effect(
		'surfaces a bootstrap failure as a LaunchctlError carrying the exit code',
		() =>
			withFake({}, (_fake, job) =>
				Effect.gen(function* () {
					const error = yield* reload(job.label, job.plistPath).pipe(
						Effect.flip,
					);
					expect(error._tag).toBe('LaunchctlError');
					if (error._tag === 'LaunchctlError') {
						expect(error.exitCode).toBe(5);
						expect(error.args).toEqual(['bootstrap', domain, job.plistPath]);
					}
				}),
			),
	);
});

describe('fake launchctl', () => {
	it.effect(
		'fails with errno 5 when bootstrapping a job that is already loaded',
		() =>
			withFake({ loaded: [label] }, (fake, job) =>
				Effect.gen(function* () {
					yield* writePlist(job);
					const result = yield* (yield* Launchctl).run([
						'bootstrap',
						domain,
						job.plistPath,
					]);
					expect(result.exitCode).toBe(5);
					expect(fake.loaded.has(label)).toBe(true);
				}),
			),
	);

	it.effect('dies on a subcommand that is missing its target', () =>
		withFake({}, () =>
			Effect.gen(function* () {
				const launchctl = yield* Launchctl;
				for (const args of [['print'], ['bootout'], ['bootstrap', domain]]) {
					const exit = yield* Effect.exit(launchctl.run(args));
					expect(Exit.hasDies(exit)).toBe(true);
				}
			}),
		),
	);
});

describe('kickstart', () => {
	it.effect('passes -k only when asked', () =>
		withFake({ loaded: [label] }, (fake) =>
			Effect.gen(function* () {
				yield* kickstart(label);
				yield* kickstart(label, { kill: true });
				expect(fake.calls).toEqual([
					`kickstart ${target}`,
					`kickstart -k ${target}`,
				]);
			}),
		),
	);

	it.effect('-k gives a running job a new pid', () =>
		withFake({ loaded: [label] }, () =>
			Effect.gen(function* () {
				yield* kickstart(label);
				const first = yield* jobPid(label);
				yield* kickstart(label);
				expect(yield* jobPid(label)).toEqual(first);
				yield* kickstart(label, { kill: true });
				const killed = yield* jobPid(label);
				expect(Option.isSome(killed)).toBe(true);
				expect(killed).not.toEqual(first);
			}),
		),
	);

	it.effect('kickstartLoading bootstraps and retries on exit 113', () =>
		withFake({}, (fake, job) =>
			Effect.gen(function* () {
				yield* writePlist(job);
				yield* kickstartLoading(label, job.plistPath);
				expect(fake.calls).toEqual([
					`kickstart ${target}`,
					`bootstrap ${domain} ${job.plistPath}`,
					`kickstart ${target}`,
				]);
			}),
		),
	);

	it.effect('a plain kickstart of an unloaded job fails with exit 113', () =>
		withFake({}, () =>
			Effect.gen(function* () {
				const error = yield* kickstart(label).pipe(Effect.flip);
				expect(error._tag === 'LaunchctlError' && error.exitCode).toBe(113);
			}),
		),
	);
});

describe('installed vs loaded', () => {
	it.effect('reads each independently', () =>
		withFake({}, (_fake, job) =>
			Effect.gen(function* () {
				expect(yield* inspect(label, job.plistPath)).toEqual({
					installed: false,
					loaded: false,
				});
				yield* installJob(job);
				expect(yield* inspect(label, job.plistPath)).toEqual({
					installed: true,
					loaded: true,
				});
				expect(yield* loaded(label)).toBe(true);
			}),
		),
	);
});

describe('uninstall', () => {
	it.effect('boots out, waits for the job to go, then deletes the plist', () =>
		withFake({}, (fake, job) =>
			Effect.gen(function* () {
				yield* installJob(job);
				fake.calls.length = 0;
				yield* uninstall(label, job.plistPath);
				expect(fake.calls).toEqual([`bootout ${target}`, `print ${target}`]);
				expect(fake.loaded.has(label)).toBe(false);
				expect(readdirSync(dirname(job.plistPath))).toEqual([]);
			}),
		),
	);

	it.effect('is a no-op for a job that was never installed', () =>
		withFake({}, (_fake, job) => uninstall(label, job.plistPath)),
	);
});

describe('live Launchctl', () => {
	const live = Launchctl.layer.pipe(Layer.provide(BunServices.layer));

	it.effect.skipIf(process.platform !== 'darwin')(
		'reports exit 113 for a label launchd has never heard of',
		() =>
			Effect.gen(function* () {
				expect(yield* loaded('dev.deskkit-test.never-loaded')).toBe(false);
			}).pipe(Effect.provide(Layer.mergeAll(live, BunServices.layer))),
	);

	it.effect.skipIf(process.platform === 'darwin')(
		'is unsupported off macOS',
		() =>
			Effect.gen(function* () {
				const error = yield* loaded('x').pipe(Effect.flip);
				expect(error._tag).toBe('UnsupportedPlatform');
			}).pipe(Effect.provide(Layer.mergeAll(live, BunServices.layer))),
	);
});
