# Darwin Push Port and arrival boards (DS-152)

Pre-departure prediction phases 2 and 3
([spec](https://github.com/Distant-Signal/distant-signal/blob/main/docs/superpowers/specs/2026-10-21-pre-departure-prediction-design.md)):
live platforms with Darwin's confirmed and suppressed flags at every stop,
Darwin's live next-working links for the late-start prediction, the
timetable's joins and divides as a cap on the inferred links, and arrival
boards for the user's alighting stops. Everything that reads a new feed is
off by default.

## What runs

```text
RDM Push Port topic(s) (Kafka, SASL_SSL; JSON)
  -> darwin-relay            decode, keep, merge 30 s of messages
  -> ds:ingest:darwin        Redis stream, schema darwin-pushport/1
  -> ingest-writer           ds_store::darwin::apply
  -> darwin_services, darwin_calls, darwin_associations
  -> api (JourneyStop platforms), api + notifier (predictedStart)
```

- **darwin-relay** (`crates/darwin-relay`) is the one Kafka client of the
  topic, in movement-relay's shape: the RDM-issued consumer group, manual
  offset store and commit, readiness from the partition assignment. A
  record's value is a JSON envelope whose `bytes` field holds the Push Port
  document (the `Pport` element as JSON); either may be gzipped, and
  `bytes` may be base64. It keeps `schedule`, `TS`, `association` and
  `deactivated` from each update (`uR`, and a snapshot's `sR`), merges up
  to 30 seconds of them so each key appears once, and produces one entry.
  Offsets are committed only once Redis has the entry, and then only once
  that write is `KAFKA_COMMIT_DELAY_SECS` (10) old: Redis fsyncs its AOF
  about once a second, so an entry it has acknowledged can still be lost to
  a hard crash for a second or two (`crates/durable-offsets`). A restart
  re-reads the batch in flight and those still held, and every stored row
  is guarded by its Darwin timestamp, so a duplicate changes nothing. A record that cannot be
  decoded is logged, counted and skipped. Unlike movement-relay it rolls
  out with `Recreate`: the topic has one partition, so a surge pod can
  wait forever for the assignment the old pod holds (build 833's stalled
  rollout). The old pod stops first and the new one resumes from the
  committed offset, a gap of seconds that loses nothing. Each entry carries
  a dedup key naming the records it holds ([Batch keys](#batch-keys)).
- **ingest-writer** applies `darwin-pushport/1` (`ingestWriter.streams.darwin`)
  and records `ingest_freshness` source `darwin-pushport` at the batch's
  newest Darwin time, clamped to the writer's clock plus 2 minutes like
  every observed time, so a message stamped in the future cannot hold the
  marker ahead and silence the staleness alert
  ([The freshness marker](#the-freshness-marker)).
- **The api** lays each tracked train's Push Port locations over its stops
  (`crates/api/src/data/pushport_platform.rs`): a stop matches the Darwin
  location with its TIPLOC and working time. A confirmed platform is served
  as `platformBasis: "confirmed"`; a suppressed one is not served
  (`platformSuppressed: true`); `platformChanged` compares with the
  timetable's booked platform, else Darwin's planned one (which this feed never
  supplies, see [Schedule platforms](#schedule-platforms)).
- **The late-start prediction** (`ds_store::trains::predicted_start`) takes
  a train's previous working from Darwin's live next-working (NP) link
  (`darwin_previous_workings`) when there is one, and from the platform
  sequence otherwise. An inferred link where either train joins or divides
  that day (`schedule_associations`, from the CIF `AA` records) is capped
  at medium, so it never pushes.

### Batch keys

Every entry darwin-relay produces carries an idempotency key, and the
ingest-writer skips an entry whose key it has already applied on
`ds:ingest:darwin` (`ingest_dedup`, kept for 48 hours and pruned hourly).
The key names the Kafka records in the batch
(`crates/darwin-relay/src/relay.rs`, `Accumulator::key`):

```text
darwin-pushport:<topic>:<partition>@<first>-<last>~<ts>
```

one `<topic>:<partition>@...` part per topic partition the batch read,
comma-separated in topic and partition order, where `<first>` and `<last>`
are the lowest and highest offsets read and `<ts>` is the Kafka timestamp,
in milliseconds, of the record at `<first>`. When Kafka gives that record
no timestamp the `~<ts>` part is left out. For example
`darwin-pushport:t:0@10-12~1763294400010,t:1@7-7`. A batch over the 512 KiB
entry cap is split in halves keyed `<key>/1` and `<key>/2`, recursively
(`<key>/1/2` and so on).

A key must never name different records, or the writer would skip a batch
it has not applied. The topic tells a renamed topic's offsets from the
old one's, and the timestamp tells a recreated topic (same name, offsets
from 0 again) from the one before. The consumer group is deliberately not
in the key: offsets belong to the topic, so a different group reading the
same offsets reads the same records, and skipping them is right.

Keys of the older form (`darwin-pushport:0@120-180`, partition and offsets
only, before DS-534) can never equal a new one. Nothing migrates them; the
writer's hourly prune drops each one once it is 48 hours old. In the first window
after the deploy, the new relay resumes from the old one's committed
offset, so records the old relay had already sent to Redis but not yet
committed (up to `KAFKA_COMMIT_DELAY_SECS` of them, plus the batch in
flight) are sent again under a new-form key that does not match the old
one, and the writer applies them a second time. That is harmless: every
stored row is guarded by its Darwin timestamp, so the repeat writes
nothing, and the freshness marker only moves forward. The same holds for
any re-read whose batch boundaries differ from the first read.

### The freshness marker

The marker is the batch's newest Darwin `ts` (the entry's `produced_at` if
the batch has none), clamped to the writer's clock plus 2 minutes, with
the clamp counted (`crates/ingest-writer/src/handlers/darwin.rs`,
`freshness_at`). `ds_store::freshness::record_ingest` stores it with
`GREATEST`, so the clamp alone cannot pull back a marker that is already
in the future, for example one written before the clamp was deployed:
`GREATEST` would keep it until the clock caught up, and the staleness
alert would stay silent meanwhile. So in the same transaction, before
`record_ingest`, the writer heals it: if the stored `darwin-pushport`
marker is more than 2 minutes ahead of Postgres's `now()`, it is set to
the batch's clamped value first, and `GREATEST` then runs as usual. This is
the observed-time guard's healing arm, as for other observed times. It
runs on every non-empty batch, so a future marker is healed by the first
batch the writer applies; an empty batch records nothing.

## Data model

| Table | Key | What |
|---|---|---|
| `darwin_services` | `rid` | RID to CIF UID and scheduled start date (`ssd`), operator, headcode, RSID, deleted, deactivated |
| `darwin_calls` | `rid, tiploc, wta, wtd, wtp` | per location: the cancelled flag (schedule; `planned_platform` stays NULL, see below), the current platform with `platform_confirmed`, `platform_suppressed`, `platform_cis_suppressed`, `platform_source`, the generated `platform_basis` (`suppressed`, `confirmed`, `altered`, `planned`), forecasts and actuals (TS) |
| `darwin_associations` | `main_rid, assoc_rid, tiploc, category` | NP/JJ/VV/LK links, cancelled and deleted flags, both trains' working times there |
| `darwin_previous_workings` (view) | `service_date, uid` | each train's previous working by its newest live NP link, with the booked turnaround |
| `schedule_associations` | `service_date, main_uid, assoc_uid, tiploc` | the timetable's JJ/VV (and NP) associations per date, after the STP overlay |

A row joins DS's trains by `(uid, ssd)` = `(trains.train_uid,
trains.service_date)`. A TS location replaces only the groups it carries
(platform, arrival, departure, pass). The aggregator prunes all three
Darwin tables 14 days after their service date, and keeps a train that a
journey is bound to for longer.

## Switching on the Push Port

Prerequisites, already true in production: the ingest-writer connects as
its own role (`postgresql.roles.perService.writer.connect`), and the Redis
ACL rollout is at `stage: narrow` with `defaultUser: "on-unshared"`. The
Secret `distant-signal-darwin-pushport` exists in namespace
`distant-signal` (Ranma deploy tu99) with the keys `username`, `password`,
`consumer-group`, `kafka-bootstrap-server`, `sasl-mechanism`,
`security-protocol`, `sasl-config` and `kafka-topic`; the chart reads each
one by name and renders none of them.

`security-protocol` must be `SASL_SSL`: darwin-relay refuses to start on any
other value (`PLAINTEXT`, `SASL_PLAINTEXT`, `SSL`), so a wrong Secret cannot
send the SASL password or the feed unencrypted. For a local broker only, set
`KAFKA_ALLOW_INSECURE_PROTOCOL=true` on the relay to acknowledge it (it logs
a warning); never in production.

### Ranma steps

1. **The relay's Redis password.** Add a key `darwin-relay-password` to
   the Redis users Secret (`redis.acl.existingSecret`, a SealedSecret in
   Ranma-Config): letters and digits only, sealed byte-exact from a file
   with no trailing newline (`kubeseal --from-file`), and check its length
   after sealing.
2. **The broker port** (only if `networkPolicy.egress.internetPorts` is
   set): read the port of the Secret's `kafka-bootstrap-server` and set
   `darwinRelay.kafka.brokerPorts` to it (default `[9092]`).
3. **One release** with these values:

   ```yaml
   redis:
     acl:
       clients:
         darwinRelay: true      # renders the darwin-relay ACL user; Redis restarts once
   ingestWriter:
     streams:
       darwin: apply
   darwinRelay:
     enabled: true
   ```

   The render refuses `darwinRelay.enabled` without the other two, and
   `darwin: apply` without the writer's own role.
4. **Check** (within a few minutes):
   - the `darwin-relay` pod is Ready (partitions assigned) and its log shows
     no SASL error;
   - `distant_signal_darwin_relay_records_total{outcome="document"}` rises
     and `outcome="malformed"` stays near 0;
   - `redis-cli --user ds-admin XLEN ds:ingest:darwin` grows (it is capped
     near 240 entries) and the writer's `ds:ingest:darwin` lag stays low;
   - in Postgres: `SELECT count(*), max(updated_at) FROM darwin_calls;` and
     `SELECT fetched_at FROM ingest_freshness WHERE source =
     'darwin-pushport';` are current;
   - a tracked train's `GET /Train/{id}` shows `platformBasis: "confirmed"`
     at a stop once its platform is confirmed.
5. **Alerts** come with it: `DistantSignalDarwinPushPortStale`,
   `DistantSignalDarwinConsumerLagHigh` and
   `DistantSignalIngestSourceStale{source="darwin-pushport"}`
   ([runbooks](https://github.com/Distant-Signal/ds-deploy/blob/main/docs/alerts.md#darwin-push-port-darwin-relay)).

**Rollback:** `darwinRelay.enabled: false`. The api keeps serving the
stored rows until the aggregator prunes them, then falls back to the
boards. `ingestWriter.streams.darwin` and the ACL user may stay on.

**First start** of a new consumer group reads from where `auto.offset.reset`
says. The relay's own default is `latest` (trains already running fill in as
Darwin re-sends their state, schedules for later trains as Darwin publishes
them), but the chart's default is `autoOffsetReset: earliest`, which replays
the topic's retention through the one partition; a topic added later
(`DARWIN_TOPICS`) is a first start for that topic only and replays the same
way under `earliest` (see "Reading more than one topic"). The Push Port's
snapshot product (a full state, for a resync after a long outage) is not
built; it is the later option for a gap longer than Kafka's retention.

**Offset resets** are counted in
`distant_signal_darwin_relay_offset_resets_total{reason}`: `no_committed_offset`
when an assigned partition has no committed offset for the group (checked
after every assignment), `reset_after_error` when librdkafka resets a
position after an error (a committed offset older than the topic's
retention). Either means the relay started where `autoOffsetReset` says
rather than where it left off: with `latest`, the records in between were
skipped. The first start of a new consumer group counts one
`no_committed_offset` per partition.

## Reading more than one topic

Added when the JSON topic (`...-IIII2_0-JSON`) went quiet while another
Push Port topic (no `-JSON` suffix) carried data. Topic names are deployment
configuration (the Secret's `kafka-topic`, and the new `DARWIN_TOPICS`);
none is written in the code beyond what the Secret says.

| Env | Default | Meaning |
|---|---|---|
| `KAFKA_TOPIC` | (required, the Secret's `kafka-topic`) | the topic read when `DARWIN_TOPICS` is unset or empty |
| `DARWIN_TOPICS` | unset | comma-separated topics to read; when it names any it **replaces** `KAFKA_TOPIC`. Names are trimmed, repeats dropped; letters, digits, `.`, `_`, `-` only (a `^` prefix would be a regex subscription and is refused), at most 8. An illegal name **does** stop the relay starting: unlike a formats entry it changes what is read (a typo would subscribe to nothing, or to a regex), so failing loudly at the deploy is right |
| `DARWIN_TOPIC_FORMATS` | unset (`auto` for every topic) | comma-separated `topic=format`: `auto` (JSON or XML, from the first bytes), `json` (the JSON rendering; XML is skipped and counted `xml`) or `jms-json-xml` (the JMS envelope with base64 XML; a JSON document is refused). A bad entry (no `=`, a topic not read, an unknown format, a repeat) is **ignored, not fatal**: logged at ERROR once at start, counted in `config_errors_total{kind}` (`malformed_entry`, `unknown_topic`, `unknown_format`, `duplicate_topic`), and that topic stays `auto` (the first entry for a topic stands). The relay is one replica rolled with `Recreate`, so refusing to start on a typo in an optional setting would be a full outage, and the rollback below (unset `DARWIN_TOPICS`) leaves a formats entry naming a topic no longer read |
| `KAFKA_AUTO_OFFSET_RESET` | `latest` in the relay, **`earliest` in the chart** | unchanged; one value for every topic with no committed offset for the group (see below: a new topic replays its retention under `earliest`) |

Modes, all with the same Secret, group and credentials:

| Mode | `DARWIN_TOPICS` |
|---|---|
| current only (default, unchanged) | unset |
| new only | `<new topic>` |
| both at once | `<current topic>,<new topic>` |

One consumer, one subscription to the list, **one consumer group**. Offsets
are committed per topic partition, so each topic resumes where it left off
whatever the others do. Per-topic groups would need a second RDM-issued group
(the group id is a Secret value and its ACLs are RDM's), and would make the
rebuild and readiness logic per consumer for no gain: nothing here depends
on the topics sharing a group. Changing `DARWIN_TOPICS` is a rolling change
of the subscription: the group rebalances, nothing else.

**Why both at once is safe.** The same Darwin message may arrive on both
topics, and a topic may replay about an hour after a burst. Nothing needs
a dedupe step, and none was added:

- The batch key names `<topic>:<partition>@<offsets>`, so the two topics'
  entries have different keys and the writer applies both. The second
  changes nothing.
- Every stored row is guarded by its Darwin `ts` (ds-core's
  `ds_store::darwin`: schedules, TS locations and associations are written
  only when the stored time is not newer; a service's `message_ts` and a
  deactivation take the `GREATEST`). An older or equal copy cannot replace
  newer data, in either order.
- The `darwin-pushport` freshness marker is `GREATEST` of the stored value
  and the batch's newest Darwin `ts`: it is the newest message across
  topics, and a replay cannot pull it back.
- Within the relay, a batch that holds both topics' copies merges to the
  same rows whatever the order (`Batch::merge` keeps the newest per key).

Tests: `relay::tests::a_message_on_both_topics_merges_to_one_copy`,
`an_older_copy_from_the_other_topic_never_wins`, and the database test
`the_same_messages_from_two_topics_in_any_order_change_nothing_backwards`
(`crates/ingest-writer/tests/darwin_handler.rs`: duplicate and out-of-order
entries from two topics, rows and marker never move back).

**The two payload formats.** Observed from a real message of each topic
(2026-12-14):

| | `...-IIII2_0-JSON` (current) | `...-IIII2_0` (new) |
|---|---|---|
| Kafka value | JMS-style envelope: `{"destination":..,"messageID":..,"properties":..,"bytes":"..."}` | the same envelope wrapped: `{"type":"json","data":{ ...envelope... }}` |
| `bytes` | the `Pport` document as **JSON text** (may be gzipped/base64) | **base64** of the Push Port v18 **XML** document (optionally gzipped) |
| Document | JSON rendering (attributes and children as keys) | XML, `xmlns` v18 plus Schedules, Forecasts (`fc:`), ... namespaces |
| Message time | `Pport.ts` | `Pport@ts` (same instant as the envelope's `timestamp`, which is epoch ms) |
| Sequence | `properties.PushPortSequence.string` | `data.properties.PushPortSequence.string` |
| Kafka key | the envelope's `messageID` | the envelope's `messageID` (also inside `data`, which is what is read) |

Both decode to the same rows (`crates/darwin-relay/src/pushport.rs`,
`pushport_xml.rs`), proved by a test that feeds the same logical update
through both. The decoder is chosen per topic by `DARWIN_TOPIC_FORMATS`
(default `auto`: decided from the value, so an unconfigured topic works
whichever it is). The message time of a row is the document's own `ts`,
as on the JSON path (it is what every stored row is guarded by, so both
topics order the same); the envelope's `timestamp` is used only when the
root has no valid `ts`.

**XML coverage** (namespaces matched by URI and local name, never by the
sender's prefix; any `.../rtti/PushPort/v<N>`, `Schedules/v<N>`,
`Forecasts/v<N>` is read, so a version bump is not a silent break; a root
that is not a `Pport` in the core namespace is not a Push Port document):

| Element | Handling |
|---|---|
| `Pport@ts` | message time |
| `uR`, `sR` | read (update, snapshot); a root with neither is a heartbeat |
| `schedule` (`rid uid ssd toc trainId rsid isPassengerSvc deleted`) | service with schedule fields |
| `OR OPOR IP OPIP PP DT OPDT` (`tpl wta wtd wtp pta ptd can plat`) | schedule calls (TIPLOC upper-cased) |
| `cancelReason` | service cancel reason |
| `TS` (`rid uid ssd`) | service without schedule fields |
| `Location` (`tpl wta wtd wtp pta ptd`) | status call |
| `arr`, `dep`, `pass` (`et at delayed`) | forecast and actual |
| `plat` (text, `conf platsup cisPlatsup platsrc`) | platform |
| `suppr` | location suppressed |
| `association` (`tiploc category isCancelled isDeleted`, `main`, `assoc`) | NP, JJ, VV, LK only; both sides needed |
| `deactivated` (`rid`) | deactivation |
| `wet`, `atClass`, `src`, `length`, `falseDest`, `LateReason` | read past: the shared row model (ds-core) has no field for them |
| `alarm`, `trainAlert`, `trainOrder`, `tsTimeOnly`, `formationLoading`, `scheduleFormations`, `OW`, `trackingID`, `FailureResp`, `serviceLoading`; and a Location's own `LateReason`, `uncertainty`, `affectedBy` | skipped, counted `xml_elements_skipped_total{element}` by name |
| any other child of the update, or of a `TS`, `Location`, `schedule` or `association` | skipped, counted as `element="other"` (the name is not a label: it is the sender's) |
| element in a non-Push-Port namespace | skipped as `other`, even if it is named `Location` |

Limits: the decoded document is capped at 8 MiB (the base64 text is refused
before it is decoded), nesting at 32, a `DOCTYPE` is refused, and the reader
is streaming (the rows being built plus a small stack are all that is held).
`LateReason` sampling (`DARWIN_LATE_REASON_SAMPLING`) reads the JSON
rendering only.

**Envelope details.** A leading UTF-8 byte order mark (on the value, or on
the decoded payload) is ignored. A text message (`messageType` `text`) has
`bytes` null and its payload in `text`: that is read in `bytes`' place, and
whether it is XML, JSON text or base64 is decided from its content, as for
`bytes`. A `bytes` that is neither a string nor null is an error. JSON and
XML read an XML Schema boolean the same way (`true` or `1`, any case; that
includes `suppr`'s text), so
copies at equal times cannot disagree on a flag. In XML text, the five
predefined entities and character references are resolved (`1&amp;2` is
`1&2`, `1&#65;` is `1A`); any other entity is an error.
`pport_version_info{topic,version} 1` shows the `Pport` version of the
newest XML document read on the topic; the label is `<n>.<n>` (one or two
digits each) or `other`, since it comes from the sender, and when the
version changes the previous series is set to 0. **Only XML documents report
it**: the JSON path does not.

**Sequence gaps.** The envelope's `PushPortSequence` counts up by one per
message at the source. Per topic, in the order read:
`last_sequence{topic}` (gauge), `sequence_gaps_total{topic}` (a forward
jump), `sequence_missed_total{topic}` (messages those jumps skipped) and
`sequence_regressions_total{topic}` (did not advance: a replay or a reset
at the source; the count then resumes from the new value). A gap never
blocks anything: it is only visible. The first message after a start is not
judged. The sequence is read even from a record whose payload does not
decode, so an undecodable record is not counted as missing.

**Format safety.** A record that does not decode is never fatal: not JSON,
not XML, not a Push Port root, an unknown envelope, bad base64 or gzip, a
truncated or over-deep document, the wrong format for a topic configured
for one, or over the size cap. It counts `records_total{outcome="malformed",topic}`
(`outcome="xml"` is XML on a topic configured `json`), is skipped, has its
offset committed, and logs a WARN at most once a minute per topic and
outcome with the topic, partition, offset, how many were swallowed since the
last line, the error and a 48-byte prefix of the record (printable ASCII,
everything else a `.`). JSON that has neither an update (`uR`, `sR`) nor a
`ts` is `malformed` now, not a heartbeat (it was counted as one before).
The first thing to look at after enabling a topic is `records_total{topic}`
by `outcome`: a topic whose data flows shows `document`, and no growth in
`malformed`.

**Offsets for a topic the group has never read: expect a replay.**
`auto.offset.reset` is one value for the whole consumer, and librdkafka
applies it to any assigned partition with no committed offset for the group,
which a newly added topic is. The relay's own default is `latest`, but the
**chart's default is `autoOffsetReset: earliest`** (ds-deploy `values.yaml`),
so in production adding the new topic reads **its whole retention** through
its single partition, in one burst, unless the deployment sets `latest`.
The default is not changed by multi-topic support. The owner accepts the replay: the
relay has handled 80k to 108k message bursts before, and every write is
guarded by its Darwin `ts`, so a replayed message changes nothing it should
not. What to expect when the topic is first added:

- `consumer_lag{topic="<new>"}` jumps, then drains; `DistantSignalDarwinConsumerLagHigh`
  fires until it has caught up.
- `offset_resets_total{reason="no_committed_offset",topic="<new>"}` rises by
  one per partition, and the OffsetReset alert fires once. Not a fault.
- `DistantSignalDarwinPushPortStale` and `DistantSignalIngestSourceStale{source="darwin-pushport"}`
  clear as the relay catches up (the marker only moves forward).
- Rows end up at the newest Darwin state per key; older replayed messages
  write nothing. The sequence metrics see regressions and, depending on
  where it starts, a jump.

Setting the global value to `latest` would avoid the replay, but would also
**silently skip messages if the old topic ever lost its committed offset**
(the same setting applies to it), which is why it is not recommended here.
There is no per-topic setting in one consumer.

**Rollout** (the deploy values are the ds-deploy follow-up below):

1. Release the relay image. Nothing changes: `DARWIN_TOPICS` is unset.
2. Set `DARWIN_TOPICS` to `<current topic>,<new topic>`. Watch
   `distant_signal_darwin_relay_records_total` by `topic` and `outcome`,
   `last_message_timestamp_seconds{topic}` (age =
   `time() - max by (topic) (...)`), `consumer_lag{topic}`, and that
   `outcome` is `document` on the new topic and `xml`/`malformed` stay 0.
   Set `DARWIN_TOPIC_FORMATS` once a topic's format is confirmed (the old
   topic `json`, the new `jms-json-xml`); until then `auto` reads either.
3. When the old topic is known to be dead, either leave it (it costs nothing)
   or set `DARWIN_TOPICS` to the new topic alone.

**Rollback:** unset `DARWIN_TOPICS` (the single-topic behaviour, from the
Secret's `kafka-topic`), or set it to the old topic. The new topic's
committed offsets stay with the group, so reading it again later resumes
there (or at `latest` if retention has passed them).

**Metrics.** Names are unchanged; these series gained a `topic` label (the
Kafka topic name): `records_total`, `last_message_timestamp_seconds`,
`consumer_lag` (with `partition`), `offset_resets_total`, and the stall
series below. Aggregating queries read the same numbers as before: the
`DistantSignalDarwinPushPortStale` style `max(distant_signal_darwin_relay_last_message_timestamp_seconds)`
is the newest message across topics, and a `sum by (outcome)` of records is
unchanged. A rule that selects the bare series without aggregating now sees
one series per topic, and so would alert for a topic that is quiet while the
other flows: aggregate it. `last_message_timestamp_seconds{topic}` no longer
moves backwards when a topic replays old messages. The per-minute
`heartbeat` log line stays one line for the process (records read and lag
summed over the topics); the per-topic view is the metrics and the
watchdog's log lines.

## Stall watchdog (DS-911)

From 2026-12-05 to 2026-12-11 the topic went completely silent (no
documents and no heartbeats) five times, each time starting in the normal
nightly gap (about 02:10 to 02:50 UTC) and not resuming for hours or days,
while the relay showed lag 0 and no errors. `/livez` treats a silent topic
as idle, so it passed. Two causes look the same from the relay: RDM stopped
producing, or the librdkafka consumer wedged. The watchdog tells them apart
by experiment. It is **off by default** and never fails `/livez` or
`/healthz` (a restart storm is worse); the silence age is only logged and
exported as a gauge.

| Env | Default | Meaning |
|---|---|---|
| `DARWIN_STALL_WATCHDOG_MODE` | `off` | `off`, `observe` or `rebuild` |
| `DARWIN_STALL_MINUTES` | `20` | no record of any kind (heartbeats count) for longer than this is a stall; clamped to 1..=1440 |
| `DARWIN_STALL_QUIET_START_UTC` | `02:00` | start of the nightly window, `HH:MM` UTC |
| `DARWIN_STALL_QUIET_END_UTC` | `03:00` | end of it (may wrap midnight; equal ends switch the window off) |
| `DARWIN_STALL_QUIET_MINUTES` | `90` | the stall limit inside the window; never below `DARWIN_STALL_MINUTES` |
| `DARWIN_STALL_REBUILD_MIN_INTERVAL_MINUTES` | `60` | at most one rebuild per this long |

**`observe`** logs one WARN per episode (`darwin-relay: STALLED ...`) with the
silence, the last record's time, whether the window applied, and librdkafka's
last statistics (every 30 s: group and join state, assignment size, rebalance
count, and per partition the fetch state, `rxmsgs`, `consumer_lag`, committed,
application and high offsets), then an INFO "still stalled" every 10 minutes
and an INFO line when records resume.

**`rebuild`** does that and also destroys and recreates the rdkafka consumer,
between batches, at most once per interval. The offsets already durable are
stored and committed through the old consumer first; the new consumer joins
the same group (`group.id`, `auto.offset.reset` unchanged) and resumes from the
committed offset, never `earliest`. Offsets still held for the AOF fsync
(`KAFKA_COMMIT_DELAY_SECS`) are not committed and are re-read: duplicates the
writer's Darwin timestamp guards absorb, never a gap. Offsets are committed
only after the batch is in Redis, as before.

**Per topic.** With more than one topic each has its own silence clock,
episodes, WARN lines and metrics (a `topic` label on every series below), so
a topic that RDM stopped producing is seen as that, not hidden by a busy
one. The consumer is one client for all the topics, so `rebuild` happens
only when **every** topic is stalled at once (a wedged client silences them
all); a single quiet topic is only observed, and does not have the healthy
topic's consumer rebuilt every hour. With one topic nothing differs.

Metrics (all `distant_signal_darwin_relay_`, all with `topic`; every series is registered at 0 for each topic):

- `stalls_total{action}`: `observe` counts episodes, `rebuild` counts
  rebuilds.
- `stalled`: 1 while a stall episode is open, until a record arrives.
- `stall_recovered_total{action="rebuild"}`: records resumed within 5 minutes
  of a rebuild. `{action="observe"}`: a stall ended with no rebuild made,
  upstream resumed alone.
- `stall_unrecovered_total{action="rebuild"}`: no record within 5 minutes of
  a rebuild.
- `silence_seconds`: time since the last record of any kind (only while the
  watchdog is on).

Reading it: run `rebuild` and watch the first stall after. `recovered{rebuild}`
rising soon after `stalls{rebuild}` means the client was wedged and a rebuild
un-wedges it. `unrecovered{rebuild}` rising with the rebuild's log showing the
new consumer assigned and no records means the topic is silent upstream. Only a
stall that ends with no rebuild (`recovered{observe}`) says nothing either way
about the client. **It cannot recover messages RDM never published**: a
silence upstream is a gap in Darwin's data that closes as Darwin re-sends each
running train's state (see "First start").

ds-deploy follow-up for several topics (a separate PR, after this image):
`darwinRelay.kafka.topics` (a list, default empty) rendered as `DARWIN_TOPICS`
(comma-joined; nothing rendered while the list is empty), the topic-aware
alerts (aggregate the per-topic series, or alert per topic), and the broker
port is unchanged. The stall-watchdog follow-up below is separate.

ds-deploy follow-up (a separate PR, after this image): `darwinRelay.stallWatchdog.*`
values (`mode`, `minutes`, `quietStartUtc`, `quietEndUtc`, `quietMinutes`,
`rebuildMinIntervalMinutes`) rendered as the six envs above on the darwin-relay
Deployment (nothing is rendered while `mode` is `off`), and an alert on
`distant_signal_darwin_relay_stalled == 1` for a few minutes, with a runbook in
its alerts doc.

## Sampling `LateReason` (DS-512)

DS keeps a service's cancel reason (`darwin_services.cancel_reason`) but not
its late reason, and no stored row shows whether the JSON topic carries
`LateReason` (the `TS` element's `LateReason`, a numeric reason code with
optional `tiploc` and `near` attributes). `DARWIN_LATE_REASON_SAMPLING=true`
(off by default; it changes nothing the relay publishes) counts `TS` elements
(`distant_signal_darwin_relay_status_elements_total`) and `LateReason`
elements by where they sat
(`distant_signal_darwin_relay_late_reasons_total{level="service"|"location"}`),
and logs up to 50 samples, at most one every 30 seconds, as
`sampled a Push Port LateReason` with `code`, `tiploc`, `near` and `level`
and no RID, UID or time. A day of data gives the share of `TS` elements that
carry a reason and the codes seen; turn it off afterwards.

## Schedule platforms

The Push Port `schedule` messages in this feed carry no platform. Measured
on 2026-11-28 (DS-638): of 14,191 schedule location elements (`OR`, `OPOR`,
`IP`, `OPIP`, `PP`, `DT`, `OPDT`), none had a `plat`. So
`darwin_calls.planned_platform` stays NULL, and the generated
`platform_basis` can never be `altered` from it. Live platforms come only
from `TS` locations; the booked platform comes from the CIF timetable
(`schedule_calling_points_full.platform`). The decoder still reads a
schedule location's `plat` (`parse_schedule`), in case a later feed version
carries it; until then treat the column as unpopulated.

## Switching on the arrival boards

poller-ldbws's tracked-stop lane can also poll the LDBWS arrivals product
for each tracked train's alighting stops (a journey leg's destination, or
the subscription's), where the train has a booked arrival: a terminating
or set-down-only stop, which departure boards never list. The boards ride
`ds:ingest:station-samples` as `tracked-stop-arrival-boards/1` into
`tracked_stop_arrival_boards` (targets: the `ingest_tracked_stop_arrival_targets`
view, which only `ldbws_ro` reads). The api sets `platform` (basis
`board`) on such a stop when it has no live platform yet; a Push Port
platform still wins. It has its own budget (`maxRequestsPerCycle`, 6 a
cycle, and 3 s of the cycle, taken from the departure lane's 10 s so the
45 s station rotation and both lanes stay under the 60 s interval) and is
switched on independently of the departure lane
(`pollers.ldbws.trackedStops`).

The connection is the Secret `distant-signal-ldbws-arrivals`: `url`,
`consumer-key` (sent as `x-apikey`, as every RDM API product takes it) and
`consumer-secret` (wired, optional, not sent). The request URL is built
from `url`: a `{crs}` placeholder is replaced by the station; a URL whose
last path segment starts with `Get` gets `/<CRS>` appended; any other gets
`/GetArrBoardWithDetails/<CRS>`.

### Ranma steps

1. Check the Secret `distant-signal-ldbws-arrivals` has `url` and
   `consumer-key` (`consumer-secret` is optional), and which of the three
   URL shapes above `url` is.
2. `ingestWriter.streams.station-samples` is `apply` (the default), and
   the writer runs this release (it has the new handler).
3. Set `pollers.ldbws.trackedStopArrivals.enabled: true` (and
   `maxRequestsPerCycle` if 6 a cycle is not right; it only has 3 s of
   the cycle).
4. If `url` is not on port 443 and `networkPolicy.egress.internetPorts`
   is set, add the port to `networkPolicy.components.poller-ldbws.internetPorts`.
5. Check: `distant_signal_ldbws_tracked_stop_arrival_polls_total{outcome="ok"}`
   rises, rows appear in `tracked_stop_arrival_boards`, and near arrival a
   tracked train's destination shows `platformBasis: "board"`.
