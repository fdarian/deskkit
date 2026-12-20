import { Effect } from 'effect';
import type { DaemonOptions } from './config.ts';
import { makeDaemon } from './instance.ts';
import { Launchctl } from './launchd.ts';

export type { DaemonOptions as Options } from './config.ts';
export type { ConnectOptions } from './connect.ts';
export type { Daemon } from './instance.ts';
export type { ServeOptions } from './serve.ts';

/**
 * Needs `BunServices.layer` from `@effect/platform-bun/BunServices`; the
 * `launchctl` plumbing is provided here.
 */
export const make = (options: DaemonOptions) =>
	makeDaemon(options).pipe(Effect.provide(Launchctl.layer));
