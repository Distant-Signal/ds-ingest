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

## What the marker means

The time is when the relay PUBLISHED the entry (the stream id), not when
the movement happened. After a relay or Kafka outage the catch-up
republish reads as fresh while the movements in it are old (the relay lag
alerts cover that). So the api and the panel mean "the TRUST feed is
arriving at the consumer", not "the movements are current".

## Failure mode

The marker write is best effort once the consumer is running. A failed or
timed out write is logged at `warn`
("failed to record the TRUST movements freshness marker") and counted in
`distant_signal_trust_consumer_errors_total{operation="record_freshness"}`
(registered at 0; deliberately not part of the `DbCallsFailing` operations).
It never fails or rolls back the batch, never delays the `XACK` and is not
retried inline: the next newer time carries the marker forward. The UPSERT
runs in its own short transaction with `SET LOCAL statement_timeout` of
1.5 s (inside the 2 s bound on the whole write), so a lock wait ends on the
server too and the connection returns to the pool idle.

That policy only applies if the grant goes away AFTER startup. It does NOT
make it safe to deploy this image before the grants. The schema gate
(`ds_store::schema::wait_for_schema` in `connect_database`) is built from
ds-core v0.22.4's `db-grants.yaml`, which gives `trust_consumer` SIU on
`ingest_freshness`. A pod started without the grants waits in the gate, reading
nothing, up to its deadline (15 minutes) and then exits non-zero and
crash-loops. `trust-consumer` is a single Recreate pod, so TRUST processing
stops, entries pile up pending in `movement-events`, and a long outage
risks a MAXLEN trim (lost movements).

Safe order: pin this image only in a chart that already carries the
v0.22.4 grants AND whose pre-upgrade roles hook has run (ds-deploy chart 184,
PR #195). Never pin it on an older chart.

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
