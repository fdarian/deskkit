import { Schema } from 'effect';

/** One side of a version handshake. `buildTime` is epoch milliseconds. */
export const BuildInfo = Schema.Struct({
	buildId: Schema.String,
	buildTime: Schema.Number,
});
export type BuildInfo = typeof BuildInfo.Type;

/** `connect` found no daemon and wasn't given `ifNotRunning`. */
export class DaemonNotRunning extends Schema.TaggedError<DaemonNotRunning>()(
	'DaemonNotRunning',
	{},
) {}

/**
 * A spawned or kickstarted daemon never answered a handshake within `startTimeout`,
 * or the children spawned for it kept exiting before they could (`exitCode` and
 * `signal` are how the last one ended; absent when it never launched, in which
 * case `cause` is the spawn error).
 */
export class DaemonStartTimeout extends Schema.TaggedError<DaemonStartTimeout>()(
	'DaemonStartTimeout',
	{
		startTimeout: Schema.Duration,
		exitCode: Schema.optional(Schema.Number),
		signal: Schema.optional(Schema.String),
		cause: Schema.optional(Schema.Defect()),
	},
) {}

/** `control.lock` stayed held by another `connect`/`setMode` for `timeout`. */
export class ControlLockTimeout extends Schema.TaggedError<ControlLockTimeout>()(
	'ControlLockTimeout',
	{ timeout: Schema.Duration },
) {}

/** The old daemon was still holding `daemon.lock` after `timeout`, so it never finished exiting. */
export class DaemonStopTimeout extends Schema.TaggedError<DaemonStopTimeout>()(
	'DaemonStopTimeout',
	{ timeout: Schema.Duration },
) {}

/** The running daemon is a different build and this client may not (or could not) replace it. */
export class DaemonBuildMismatch extends Schema.TaggedError<DaemonBuildMismatch>()(
	'DaemonBuildMismatch',
	{ client: BuildInfo, daemon: BuildInfo },
) {}

/**
 * `launchctl` failed to run, or exited with a code the caller didn't expect.
 * `exitCode` and `stderr` are absent when the process never ran or
 * the failure is one of ours (a job that stayed loaded past a timeout).
 */
export class LaunchctlError extends Schema.TaggedError<LaunchctlError>()(
	'LaunchctlError',
	{
		message: Schema.String,
		args: Schema.Array(Schema.String),
		exitCode: Schema.optional(Schema.Number),
		stderr: Schema.optional(Schema.String),
		cause: Schema.optional(Schema.Defect()),
	},
) {}

/** `operation` needs launchd (or another facility) this platform doesn't have. */
export class UnsupportedPlatform extends Schema.TaggedError<UnsupportedPlatform>()(
	'UnsupportedPlatform',
	{ platform: Schema.String, operation: Schema.String },
) {}

/** `sockaddr_un.sun_path` holds 104 bytes on macOS, including the NUL. */
export class SocketPathTooLong extends Schema.TaggedError<SocketPathTooLong>()(
	'SocketPathTooLong',
	{ path: Schema.String, bytes: Schema.Number, limit: Schema.Number },
) {}

/** The peer didn't complete the `Hello` exchange (timeout, EOF, malformed reply). */
export class HandshakeError extends Schema.TaggedError<HandshakeError>()(
	'HandshakeError',
	{ cause: Schema.Defect() },
) {}

/** `serve` got neither `DESKKIT_DAEMON_MODE` nor a `mode` option. */
export class DaemonModeMissing extends Schema.TaggedError<DaemonModeMissing>()(
	'DaemonModeMissing',
	{},
) {}

/** `setMode` is client-only and was called from the process that is serving the daemon. */
export class SetModeInsideDaemon extends Schema.TaggedError<SetModeInsideDaemon>()(
	'SetModeInsideDaemon',
	{},
) {}

/** The runtime directory exists but isn't ours to put a socket in. */
export class UnsafeRuntimeDir extends Schema.TaggedError<UnsafeRuntimeDir>()(
	'UnsafeRuntimeDir',
	{ path: Schema.String, reason: Schema.String },
) {}

/** A filesystem operation on a daemon-owned path (runtime dir, log dir, plist) failed. */
export class DaemonFileError extends Schema.TaggedError<DaemonFileError>()(
	'DaemonFileError',
	{ path: Schema.String, operation: Schema.String, cause: Schema.Defect() },
) {}

/** A launchd job value (`key` names it, e.g. `command[1]` or `env.PATH`) holds a character XML 1.0 cannot carry, so no plist can be written for it. */
export class InvalidLaunchdValue extends Schema.TaggedError<InvalidLaunchdValue>()(
	'InvalidLaunchdValue',
	{ key: Schema.String, codePoint: Schema.Number },
) {}
