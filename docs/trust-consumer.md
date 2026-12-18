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

## Verbatim bodies of pinned trains

`train_movement_events.raw_body` is `{}` for every event, except (owner
decision 2026-12-17, DS-980) the events of a train a journey leg is bound to,
when `TRUST_CAPTURE_PINNED_BODIES=true`. Those carry the TRUST message's
`body` as received, for auditing our delay numbers against TRUST's own
`timetable_variation` and as evidence in a Delay Repay dispute. The setting
is off by default (every `raw_body` stays `{}`).

- **Pinned** is the `pinned` column of the `ingest_active_tracked_trains`
  view (ds-core v0.22.6: a journey leg is bound to the subscription), read
  with the reference set (every `REFERENCE_RELOAD_SECS`, 60 by default) as
  the set of `trains.id`. The consumer has no grant on `journey_legs`; the
  view answers it. An event is pinned when its subscription's train is in
  the set, so every subscriber sharing a pinned train gets the body. The
  per-event cost for an unpinned train is two hash lookups
  (`trains_id_by_tracked_train_id`, then the pinned set) and one counter
  add (the counter handles are resolved once); the payload is re-read
  only for a pinned event.
- **What is stored**: the envelope's `body` only, never its `header`
  (JSONB: key order and whitespace are not kept; TRUST's fields are
  strings). It holds the feed's data about a train and no user data. A body
  over `TRUST_RAW_BODY_MAX_BYTES` (16384; a movement is about 0.7 KiB) stays
  `{}`.
- **Not recoverable**: an event written before the train was pinned stays
  `{}` (nothing keeps the body: the backlog table has no `raw_body`, and
  `trust-backlog-consumer`'s own copy of a movement and the backlog replays
  of a late-tracked train are `{}`). A train whose subscription has no
  `trains_id` yet (a pending pin) is not pinned either. The bodies kept are
  those received after the next reference reload that sees the pin.
- **Races with the backlog consumer**: `trust-backlog-consumer` writes every
  train's Arrival and Departure with `{}`, and both inserts are
  `ON CONFLICT DO NOTHING` on the same key. So after the batch's insert the
  consumer runs `UPDATE ... SET raw_body = $body WHERE raw_body = '{}'` for
  its pinned events (`sink::repair_empty_bodies`, in the batch transaction
  and its own savepoint). It never replaces a stored body, and the dedup
  key does not depend on the body, so a redelivery changes nothing.
- **Limitation: deferred events**: a resolution, cancellation or
  reinstatement, and the later events of that subscription, do not go to
  `train_movement_events` directly. They go into `train_event_outbox` and
  the ingest-writer's loop inserts them (within about 5 s). The repair
  covers them too, but only for a row that already exists when the batch is
  written: if the backlog consumer's `{}` copy of the same movement is
  already there, the body is filled. It is lost only if that copy lands
  after the batch and before the writer applies the event (the writer's
  insert then conflicts and does not run the repair). Such events are the
  minority (a train's first movement, a cancellation, a reinstatement and
  what follows them in that subscription).
- **Copies**: the body is not kept anywhere but `train_movement_events`,
  except transiently. A deferred event sits in `train_event_outbox.event`
  (the serialized message, `raw_body` included) until the writer applies it,
  and the row is then deleted. A row the writer rejects (a data error, or
  after its attempts) was kept 14 days; since ds-core v0.22.6
  its event's `raw_body` is emptied when it is rejected (in the
  ingest-writer, where the outbox loop runs), and the writer's data-error
  log line no longer carries it. This consumer keeps the body out of its
  own rejected-event log line and out of the dead letter it writes for a row
  the database refused (`body_capture::without_body`).
- **Retention**: the `train_movement_events` rows are the ordinary ones, so
  they follow the existing pinned-train retention (the aggregator's
  `PINNED_TRAINS_CTE` exemption: kept for the life of the journey). The cold
  archive strips `raw_body` by design (DQ14, unchanged).

### Metrics

- `trust_consumer_raw_body_total{outcome}` (registered only when on), one
  per event: `stored`, `skipped_unpinned`, `oversized`, `unmapped` (the
  payload's envelopes do not line up with the parsed messages, for example
  one envelope of an array failed to parse: left `{}`).
- `trust_consumer_raw_body_repaired_total`: rows whose empty body was
  replaced after the backlog consumer's copy got there first.
- `trust_consumer_pinned_trains`: size of the pinned set.
- `trust_consumer_errors_total{operation="reload_pinned_trains"}` and
  `{operation="raw_body_repair"}`: add-on reads and writes that failed and
  were skipped. They are not in the chart's DB-calls-failing operations: a
  failure never fails or holds a batch, it only leaves bodies `{}`.

### Deploying

1. ds-core v0.22.6 (migration
   `20261217120000_ingest_tracked_trains_pinned`: the view's `pinned`
   column; grants: `trust_consumer` column-level SELECT on `trains_id`,
   `dedup_key`, `raw_body` and UPDATE on `raw_body` of
   `train_movement_events`; `reject_row` emptying `raw_body`) is applied by
   the chart's migrate hook and roles Job. The image's schema gate is built
   from that release's grants, so pin the image only in a chart that
   carries them (as for the freshness grant above).
2. Roll BOTH ds-ingest images that carry it: `trust-consumer` and
   `ingest-writer`. ds-deploy pins each image separately, and the scrub of
   a rejected outbox row and the redacted data-error log run in the writer.
3. Set `TRUST_CAPTURE_PINNED_BODIES=true` (an env value on the
   trust-consumer in the chart) only after steps 1 and 2. With the flag on
   and the migration missing, the pinned read fails, is counted under
   `reload_pinned_trains`, and nothing is stored.

Size: a full movement body is about 0.7 KiB of JSON (29 string fields,
measured on a sample), stored as JSONB of about the same size, per event of
a pinned train. A train of 20 stops makes at most about 60 Movement events
(an Arrival, a Departure and the passes), so about 40 KiB a train.

**Check the real pinned-train count before turning the flag on.** Tracking
a train is a one-leg journey, so most tracked trains may be pinned, and the
estimate scales with them: 100 pinned trains a day is about 4 MB a day
(under 2 GB a year even if every journey were kept), 10,000 is about
400 MB a day. Read `trust_consumer_pinned_trains` (it is exported once the
flag is on) or count the trains a journey leg is bound to, and size from
that.
