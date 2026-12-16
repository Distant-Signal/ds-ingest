# `trust-consumer`: the `trust-movements` freshness marker

`trust-consumer` reads the `movement-events` stream as its own consumer
group, matches TRUST messages to tracked trains and writes Postgres
directly. This page covers the one thing it records besides train events:
how recently the TRUST feed was alive.

## The marker

`ingest_freshness.fetched_at` for `source = 'trust-movements'`
(`common::trust_feed::FRESHNESS_SOURCE`) is the time `movement-relay`
published the newest stream entry that `trust-consumer` parsed to at least
one TRUST message. The api reads the row to say how fresh live train data
is.

- **The time** is `FeedEntry::received_at_or(now)`: the stream id's
  millisecond part (when the relay published the entry), capped at the
  consumer's own clock, so it is never in the future and does not move when
  the consumer lags. An entry without a known time counts as `now`.
- **What counts**: an entry that parsed to at least one message of any type
  (Activation, Cancellation, Movement, ...), whether or not it matched a
  tracked train and including a redelivered duplicate. An unparseable
  payload (dead-lettered) and an envelope the parser dropped do not.
  The newest such time of the batch is `ProcessorState::batch_newest_received`;
  `roll_back_batch` clears it.
- **Only this consumer writes it.** `trust-backlog-consumer` and
  `full-coverage-consumer` read the same stream and do not.
- **`GREATEST`**: `ds_store::freshness::record_ingest` never moves a marker
  back, so a replayed batch or an older time is harmless.

## When it is written

After the batch's train-event write succeeded (also when the `XACK` that
follows fails), on the consumer's own pooled connection, outside the batch
transaction, in the main loop (`freshness.rs`):

- at most one UPSERT per 10 s per pod (`freshness::MIN_INTERVAL`), and only
  for a time newer than the last one attempted. A time held back by the
  throttle is written on a later cycle, quiet or not.
- bounded by a 2 s timeout covering the connection and the statement. The
  role's `connection_limit` is 3 and the pool is 2; the loop is the pool's
  only user, so the marker never waits behind another connection.

## Failure mode

Best effort. A failed or timed out write is logged at `warn`
("failed to record the TRUST movements freshness marker") and counted in
`distant_signal_trust_consumer_errors_total{operation="record_freshness"}`
(registered at 0; deliberately not part of the `DbCallsFailing` operations).
It never fails or rolls back the batch, never delays the `XACK` and is not
retried inline: the next newer time carries the marker forward. If the
role lacks the grant (the image deployed before ds-core v0.22.4's grants),
every attempt fails this way, about one per 10 s, and nothing else changes.

## Metric

`ingest-writer` exports every `ingest_freshness` row as
`distant_signal_ingest_freshness_timestamp_seconds{source}` every minute
(`ingest-writer/src/telemetry.rs`), so the marker appears as
`{source="trust-movements"}` with no change there. Mind its natural gaps: a
quiet overnight feed and the Sunday gap around 02:10Z.

## Grants

The `trust_consumer` role has SELECT, INSERT and UPDATE on
`ingest_freshness` with a RESTRICTIVE write policy pinned to
`source = 'trust-movements'`, and no DELETE (ds-core's `db-grants.yaml`).
`crates/ingest-writer/tests/freshness_rls.rs` checks it as the role.
