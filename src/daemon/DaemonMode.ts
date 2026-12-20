import { Duration, Schema } from 'effect';

const IdleTimeout = Schema.Duration.check(
	Schema.makeFilter(
		(duration: Duration.Duration) =>
			(Duration.isPositive(duration) && Duration.isFinite(duration)) ||
			'idleTimeout must be a positive, finite duration',
	),
);

export class OnDemand extends Schema.TaggedClass<OnDemand>()('OnDemand', {
	idleTimeout: IdleTimeout,
}) {}

export class AlwaysOn extends Schema.TaggedClass<AlwaysOn>()('AlwaysOn', {}) {}

export const schema = Schema.Union([OnDemand, AlwaysOn]);
export type DaemonMode = typeof schema.Type;

/** Throws (a constructor-validation defect) on a zero, negative or infinite duration. */
export const onDemand = (idleTimeout: Duration.Input) =>
	new OnDemand({ idleTimeout: Duration.fromInputUnsafe(idleTimeout) });

export const alwaysOn = new AlwaysOn();

/**
 * The `DESKKIT_DAEMON_MODE` env var and the wire both carry this. It must go
 * through `toCodecJson`: plain `Schema.fromJsonString(schema)` can't decode a
 * `Duration`.
 */
export const jsonCodec = Schema.fromJsonString(Schema.toCodecJson(schema));

/** The env var the daemon process reads its mode from, set by whoever starts it. */
export const envVar = 'DESKKIT_DAEMON_MODE';
