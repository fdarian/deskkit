import { os, type RouterClient, type } from '@orpc/server';

/** The daemon's whole API, as the e2e tests exercise it. */
export const makeRouter = (deps: {
	readonly buildId: string;
	/** Holds the daemon awake for this many milliseconds, without blocking the call. */
	readonly holdAwake: (ms: number) => void;
}) => ({
	whoami: os.handler(() => ({ pid: process.pid, buildId: deps.buildId })),
	echo: os.input(type<string>()).handler(({ input }) => input),
	count: os.input(type<number>()).handler(async function* ({ input }) {
		for (let n = 1; n <= input; n++) yield n;
	}),
	holdAwake: os.input(type<number>()).handler(({ input }) => {
		deps.holdAwake(input);
		return process.pid;
	}),
});

export type Router = ReturnType<typeof makeRouter>;
export type DaemonClient = RouterClient<Router>;
