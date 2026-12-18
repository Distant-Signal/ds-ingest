# `trust-backlog-consumer`: which Movements are stored

`trust-backlog-consumer` keeps a short backlog of TRUST events in
`trust_event_backlog`, so a train that is tracked late can be matched against
what it already did. It reads the `movement-events` stream as its own
consumer group and writes Postgres directly.

## What is stored

- Activation (`0001`) and Cancellation (`0002`): always.
- Movement (`0003`): only `ARRIVAL` and `DEPARTURE`, never `PASS`, at any
  station (see the scope below). A Movement is never dropped for being
  unmapped: see "Unmapped locations".
- ChangeOfOrigin, ChangeOfIdentity and unknown types: never.
- Rows are never given a `raw_body` (the table has no such column; the
  train events this consumer writes for every train carry `{}` too: only
  `trust-consumer` stores a pinned train's body, docs/trust-consumer.md), and are deleted after
  `TRUST_EVENT_BACKLOG_RETENTION_DAYS` (1 day in production).

## Scope: `TRUST_BACKLOG_ALL_STATIONS`

The default is `true` (the chart's `trustBacklogConsumer.allStationsEnabled`
is `true` too): a Movement is stored at any station. Set it to `false` and
restart for the older catalogue-only scope, where a Movement is stored only
at a CRS in the line catalogue's station index (Decision 2 of the
2026-09-05 trust event backlog design, a storage-ceiling choice). The
catalogue scope is by CRS, so it also drops a Movement whose STANOX has no
CRS. Nothing is deleted on a change; the extra rows age out with retention.
The consumer logs the active scope once at startup
(`TRUST backlog Movement scope`).

All stations measured about 7% more rows than the catalogue scope, roughly
40k rows a day, or 0.25 to 0.4 GB at the earlier retention.

## Unmapped locations

A Movement whose `loc_stanox` has no CRS in `stanox_to_crs` (absent from the
table, or left out of it because the STANOX is ambiguous) is stored, not
dropped: `crs` is NULL and the raw STANOX is kept in
`trust_event_backlog.loc_stanox` (ds-core v0.19.0), and the replay carries it
into `train_movement_events.loc_stanox`. A mapped Movement leaves
`loc_stanox` NULL, as before. The dedup key already includes the STANOX, so
two different unmapped STANOX at the same time stay two rows.

Readers tolerate the NULL `crs`: a match by CRS (`UPPER(crs) = UPPER($1)`)
never matches a NULL, and the movement apply path uses the CRS, else the
STANOX. Nothing in this repository reads `crs` from the backlog.

Only a Movement with no STANOX at all is still dropped, as there is nothing
to store.

## Metrics

- `trust_backlog_consumer_unmapped_stored_total`: Movements stored with a
  NULL `crs` and their raw STANOX.
- `trust_backlog_consumer_movement_no_location_dropped_total`: Movements
  dropped because they carry no STANOX.
- `trust_backlog_consumer_timestamp_correction_total{outcome}`: timestamp
  corrections, as before.

## Rollback

Set `TRUST_BACKLOG_ALL_STATIONS=false` and restart: the catalogue scope also
stops storing unmapped Movements. Rows already stored age out with
retention. The consumer writes `loc_stanox` only after the ds-migrate image
v0.19.0 has run.
