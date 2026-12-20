import * as BunRuntime from '@effect/platform-bun/BunRuntime';
import * as BunServices from '@effect/platform-bun/BunServices';
import { createORPCClient } from '@orpc/client';
import { RPCLink } from '@orpc/client/message-port';
import { RPCHandler } from '@orpc/server/message-port';
import { Console, Effect, FileSystem, Ref } from 'effect';
import { Daemon, DaemonMode } from '../../../src/daemon/index.ts';
import { daemonOptions, varsFromEnv } from './options.ts';
import { type DaemonClient, makeRouter } from './router.ts';

/**
 * One binary, two roles, picked by the first argument: `serve` is the daemon;
 * `connect` is a client process that starts or reuses it, asks who is serving
 * and prints the answer as JSON.
 */
const serve = Effect.gen(function* () {
	const vars = yield* varsFromEnv;
	const fs = yield* FileSystem.FileSystem;
	const daemon = yield* Daemon.make(
		daemonOptions({ ...vars, buildId: vars.daemonBuildId }),
	);
	const record = (event: 'start' | 'served') =>
		fs.writeFileString(`${vars.dir}/procs.log`, `${event} ${process.pid}\n`, {
			flag: 'a',
		});
	yield* record('start');

	if (vars.slowShutdownMs > 0) {
		yield* Effect.forkScoped(
			daemon.keepAwake(
				Effect.never.pipe(
					Effect.onInterrupt(() => Effect.sleep(vars.slowShutdownMs)),
				),
			),
		);
	}

	const handler = new RPCHandler(
		makeRouter({
			buildId: vars.daemonBuildId,
			holdAwake: (ms) => {
				Effect.runFork(daemon.keepAwake(Effect.sleep(ms)));
			},
		}),
	);
	const served = yield* Ref.make(false);
	yield* daemon.serve({
		onConnection: (port) =>
			Effect.gen(function* () {
				if (!(yield* Ref.getAndSet(served, true))) yield* record('served');
				handler.upgrade(port, { context: {} });
			}).pipe(Effect.orDie),
	});
}).pipe(Effect.scoped);

const connect = Effect.gen(function* () {
	const vars = yield* varsFromEnv;
	const daemon = yield* Daemon.make(daemonOptions(vars));
	const who = yield* Effect.scoped(
		Effect.gen(function* () {
			const port = yield* daemon.connect({
				ifNotRunning: DaemonMode.onDemand(vars.idleMs),
			});
			const client: DaemonClient = createORPCClient(new RPCLink({ port }));
			const answer = yield* Effect.tryPromise(() => client.whoami());
			yield* Effect.sleep(vars.holdMs);
			return answer;
		}),
	);
	yield* Console.log(JSON.stringify(who));
});

const roles: Record<
	string,
	Effect.Effect<void, unknown, BunServices.BunServices>
> = { serve, connect };

const role = process.argv[2];
const program =
	role === undefined
		? Effect.die(new Error('missing role argument'))
		: (roles[role] ?? Effect.die(new Error(`unknown role: ${role}`)));

BunRuntime.runMain(program.pipe(Effect.provide(BunServices.layer)));
