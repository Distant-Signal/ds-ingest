# Island-of-Ireland board history retention

`ingest-writer` records the Iarnrod Eireann boards by train
(`island_of_ireland_trains`, `island_of_ireland_train_calls`) and prunes them
at the end of every `ioi-station-samples/1` apply, at most 2,000 rows per
table per entry. A row's `train_date` decides how long it stays:

| Train | Kept until | Setting (default) |
|---|---|---|
| Not tracked | `train_date` older than the window | `IOI_TRAIN_HISTORY_RETENTION_DAYS` (14) |
| Tracked (an `ie:` `trains` row with a subscription) | `train_date` older than the window | `IOI_TRACKED_TRAIN_HISTORY_RETENTION_DAYS` (30) |
| In any version of a journey, tracked or not | the journey is deleted, but never past the hard bound | `IOI_TRAINS_SNAPSHOT_GUARD_MAX_DAYS` (600) |

A journey's versions are its current plan and every earlier one kept in its
history, so a train someone was moved off is held too, although nobody tracks
it any more (DS-1371). ds-core's view `journey_version_trains` lists those
trains by their own dates, and nothing about whose journey it is. This is the
same rule, and the same variable name and default, as ds-workers' aggregator
holds a GB `trains` row by, so a journey keeps an Irish train's history for as
long as it keeps a GB train's. The api deletes a journey at its 548-day
retention, which releases the train; 600 days is the bound for a retention
that stopped running. `IOI_TRAINS_SNAPSHOT_GUARD_MAX_DAYS=0` turns the hold
off (a train then goes at its own window). A value under the tracked window is
treated as that window.

**Forced prunes.** A row the hard bound deletes while a version of a journey
still has its train is history that journey loses, so the prune reports it
(ds-core v0.18.3, `prune_train_history_reporting_forced`): the writer logs a
WARN with `forced_calls` and `forced_trains` and adds the rows to
`distant_signal_ingest_writer_ioi_history_forced_total{table}`, a counter with
`table` `island_of_ireland_train_calls` or `island_of_ireland_trains`. Nothing
is exported while the count is zero, which is every ordinary prune (a train in
no journey goes at its window; the others are held until the journey goes), so
the series appears only after the first forced delete; alert on an increase.
With `IOI_TRAINS_SNAPSHOT_GUARD_MAX_DAYS=0` (hold off) the rows of a journey's
train count as forced too. The count is of rows deleted, not of trains or
journeys, and only for the rows the prune deleted in that entry (at most 2,000
per table).

The writer's role needs SELECT on the view `journey_version_trains`: ds-core's
migration and grants must be in place before this version rolls out.

No licence ceiling for these tables is written in this repository or in
ds-core: Iarnrod Eireann publishes no terms for the feed (the Irish rail
train-tracking design, section 7), so the 600-day bound is the only cap. The
300-day cap that applies to LDBWS-derived rows does not apply here.
