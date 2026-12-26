//! One relay cycle: read Kafka records into a batch for up to
//! `batch_max_secs` (from its first record) or `batch_max_records`, decode
//! each ([`crate::pushport`]), merge them ([`Batch::merge`]), produce the
//! batch on `ds:ingest:darwin` and wait until Redis has it, then commit the
//! records' offsets.
//!
//! **Nothing is committed before it is in Redis.** The sink is an
//! [`ingest_stream::Producer`] with the event policy: it buffers and
//! retries a Redis outage for as long as it lasts, and resolves its
//! receipt once the entry is written. A sink error (the producer closed,
//! or a batch that cannot be encoded) ends the process instead of
//! committing past the batch; the restart re-reads it from the last
//! commit. A record that cannot be decoded is permanent for its bytes: it
//! is logged, counted and committed past, as movement-relay does.
//!
//! **Duplicates** (a re-read after a restart or a rebalance) are harmless:
//! every stored row is guarded by its Darwin timestamp.
//!
//! **Several topics** (`DARWIN_TOPICS`) change nothing here: a record names
//! its topic, a batch may hold records of more than one, and the batch key
//! and the offsets to commit are per topic partition. The same Darwin
//! message arriving on two topics, or in either order, merges to the same
//! rows ([`Batch::merge`] keeps the newest per key, order-independently)
//! and, across batches, is absorbed by the writer's timestamp guards and
//! its `GREATEST` freshness marker; the keys differ (different topics), so
//! the writer applies both and the second changes nothing.
//!
//! **A record that is not a JSON Push Port document** (a topic's format is
//! only known once it is read) is counted per topic
//! (`records_total{outcome="xml"|"malformed"}`), logged at most once per
//! [`SKIP_LOG_EVERY`] per topic and outcome with a short safe prefix, and
//! committed past like any record that can never decode.
//!
//! **The batch key** ([`Accumulator::key`]) names the records it holds:
//! per topic partition, the offset range and the Kafka timestamp of its
//! first record. The writer keeps applied keys for 48 hours and skips an
//! entry whose key it has seen, so a key must never name different
//! records: the topic tells a renamed topic's offsets from the old one's,
//! and the timestamp a recreated topic's (same name, offsets from 0 again).
//! The consumer group is left out on purpose: offsets belong to the topic,
//! so another group reading the same offsets reads the same records, and
//! skipping them is right. Keys of the older form
//! (`darwin-pushport:0@120-180`, before DS-534) cannot match a new key;
//! they age out of the writer's dedup table on their own.

use std::collections::{BTreeMap, HashMap};
use std::sync::{Mutex, PoisonError};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use common::darwin::Batch;
use common::time;
use ingest_stream::{EncodedEntry, Envelope, EnvelopeError, SchemaId};

use crate::kafka::{Record, RecordSource};
use crate::metrics;
use crate::pushport::{self, Decoded, Format};

/// The payload format expected of each topic (`DARWIN_TOPIC_FORMATS`);
/// `auto` for a topic with no entry.
#[derive(Debug, Default, Clone)]
pub(crate) struct Formats(HashMap<String, Format>);

impl Formats {
    /// Sets `topic`'s format unless it already has one (the first entry
    /// for a topic stands). Returns whether it was set.
    pub(crate) fn set(&mut self, topic: &str, format: Format) -> bool {
        match self.0.entry(topic.to_owned()) {
            std::collections::hash_map::Entry::Vacant(v) => {
                v.insert(format);
                true
            }
            std::collections::hash_map::Entry::Occupied(_) => false,
        }
    }

    pub(crate) fn get(&self, topic: &str) -> Format {
        self.0.get(topic).copied().unwrap_or_default()
    }
}

/// Where a batch goes; [`ProducerSink`] in production, a fake in tests.
#[async_trait]
pub(crate) trait BatchSink: Send {
    /// Writes `batch` under idempotency key `key`, returning once it is in
    /// Redis.
    async fn publish(&mut self, key: &str, batch: &Batch) -> anyhow::Result<()>;
}

/// What one cycle did.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Cycle {
    /// Records were read (and, if any held rows, published) and committed.
    Committed { records: usize, rows: usize },
}

/// Limits of one batch.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Limits {
    pub max_age: Duration,
    pub max_records: usize,
}

/// At most one skip log line per topic and outcome per this long, with the
/// number suppressed since the last: a topic in another format would
/// otherwise write a line per record.
const SKIP_LOG_EVERY: Duration = Duration::from_secs(60);
/// How many leading bytes of a skipped record a log line shows.
const PREFIX_BYTES: usize = 48;

/// Decides which skips get a log line.
#[derive(Default)]
struct SkipLog {
    seen: HashMap<(String, &'static str), (Instant, u64)>,
}

impl SkipLog {
    /// `Some(suppressed)` when a line should be written now, with the
    /// number of skips since the last line; `None` when this one is
    /// swallowed (and counted).
    fn check(&mut self, topic: &str, outcome: &'static str, now: Instant) -> Option<u64> {
        let slot = self.seen.entry((topic.to_owned(), outcome));
        match slot {
            std::collections::hash_map::Entry::Vacant(v) => {
                v.insert((now, 0));
                Some(0)
            }
            std::collections::hash_map::Entry::Occupied(mut o) => {
                let (last, suppressed) = o.get_mut();
                if now.saturating_duration_since(*last) >= SKIP_LOG_EVERY {
                    let n = *suppressed;
                    *last = now;
                    *suppressed = 0;
                    Some(n)
                } else {
                    *suppressed += 1;
                    None
                }
            }
        }
    }
}

static SKIP_LOG: Mutex<Option<SkipLog>> = Mutex::new(None);

fn skip_log_due(topic: &str, outcome: &'static str) -> Option<u64> {
    SKIP_LOG
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .get_or_insert_with(SkipLog::default)
        .check(topic, outcome, Instant::now())
}

/// The first bytes of a record for a log line: printable ASCII as it is,
/// anything else (gzip, Avro or Protobuf framing, a multi-byte character cut
/// in half) as `.`, so the line stays one line of plain text. A record is
/// public feed data, never a credential.
fn safe_prefix(payload: &[u8]) -> String {
    payload
        .iter()
        .take(PREFIX_BYTES)
        .map(|&b| {
            if (0x20..0x7f).contains(&b) {
                char::from(b)
            } else {
                '.'
            }
        })
        .collect()
}

#[derive(Default)]
struct Accumulator {
    batch: Batch,
    /// Per `(topic, partition)`: the offset range read, and the Kafka
    /// timestamp of its first record.
    offsets: BTreeMap<(String, i32), Range>,
    records: usize,
    /// The newest Darwin `ts` per topic.
    newest: BTreeMap<String, DateTime<Utc>>,
}

impl Accumulator {
    fn add(&mut self, record: &Record, formats: &Formats) {
        self.add_at(record, formats, Utc::now());
    }

    /// [`Self::add`] with the clock given: a message time more than the
    /// writer's skew past `now` is a future time.
    fn add_at(&mut self, record: &Record, formats: &Formats, now: DateTime<Utc>) {
        self.records += 1;
        self.offsets
            .entry((record.topic.clone(), record.partition))
            .and_modify(|range| range.add(record))
            .or_insert(Range {
                first: record.offset,
                last: record.offset,
                first_timestamp_ms: record.timestamp_ms,
            });
        let message = pushport::decode_message(&record.payload, formats.get(&record.topic));
        if let Some(sequence) = message.meta.sequence {
            metrics::sequence(&record.topic, sequence);
        }
        if let Some(version) = &message.meta.version {
            metrics::pport_version(&record.topic, version);
        }
        for (element, n) in &message.meta.skipped {
            metrics::xml_skipped(&record.topic, element, *n);
        }
        match message.decoded {
            Ok(Decoded::Document(batch)) => {
                metrics::record("document", &record.topic);
                // A message stamped in the future is counted and left out of
                // the newest time, before the max: it must not discard the
                // batch's valid newest time. It is still merged and published.
                if let Some(ts) = batch.newest_ts() {
                    if metrics::is_future(ts, now) {
                        metrics::future_timestamp(&record.topic);
                    } else {
                        self.newest
                            .entry(record.topic.clone())
                            .and_modify(|newest| *newest = (*newest).max(ts))
                            .or_insert(ts);
                    }
                }
                self.batch.merge(batch);
            }
            Ok(Decoded::Heartbeat) => metrics::record("heartbeat", &record.topic),
            Ok(Decoded::Xml) => {
                metrics::record("xml", &record.topic);
                if let Some(suppressed) = skip_log_due(&record.topic, "xml") {
                    tracing::warn!(
                        topic = %record.topic,
                        partition = record.partition,
                        offset = record.offset,
                        suppressed,
                        prefix = %safe_prefix(&record.payload),
                        "skipping an XML Push Port record: this relay reads JSON"
                    );
                }
            }
            Err(err) => {
                metrics::record("malformed", &record.topic);
                if let Some(suppressed) = skip_log_due(&record.topic, "malformed") {
                    tracing::warn!(
                        topic = %record.topic,
                        partition = record.partition,
                        offset = record.offset,
                        error = %err,
                        bytes = record.payload.len(),
                        suppressed,
                        prefix = %safe_prefix(&record.payload),
                        "skipping a record that is not a JSON Push Port document"
                    );
                }
            }
        }
    }

    /// The batch's idempotency key (see the module docs): the schema, then
    /// each topic partition's offset range and, when Kafka gave one, its
    /// first record's timestamp in milliseconds
    /// (`darwin-pushport:darwin-topic:0@120-180~1763294400000`).
    fn key(&self) -> String {
        let ranges: Vec<String> = self
            .offsets
            .iter()
            .map(|((topic, partition), range)| {
                let part = format!("{topic}:{partition}@{}-{}", range.first, range.last);
                match range.first_timestamp_ms {
                    Some(ms) => format!("{part}~{ms}"),
                    None => part,
                }
            })
            .collect();
        format!("{}:{}", common::darwin::SCHEMA, ranges.join(","))
    }

    fn commit_offsets(&self) -> Vec<(String, i32, i64)> {
        self.offsets
            .iter()
            .map(|((topic, partition), range)| (topic.clone(), *partition, range.last))
            .collect()
    }
}

/// The records read from one topic partition.
struct Range {
    first: i64,
    last: i64,
    /// The Kafka timestamp of the record at `first`.
    first_timestamp_ms: Option<i64>,
}

impl Range {
    fn add(&mut self, record: &Record) {
        if record.offset < self.first {
            self.first = record.offset;
            self.first_timestamp_ms = record.timestamp_ms;
        }
        self.last = self.last.max(record.offset);
    }
}

/// One cycle. See the module docs.
pub(crate) async fn run_cycle<S: RecordSource, K: BatchSink>(
    source: &mut S,
    sink: &mut K,
    limits: Limits,
    formats: &Formats,
) -> anyhow::Result<Cycle> {
    let mut acc = Accumulator::default();
    // The first record may take as long as the topic is quiet.
    if let Some(record) = source.recv(None).await? {
        acc.add(&record, formats);
    }
    let deadline = tokio::time::Instant::now() + limits.max_age;
    while acc.records > 0 && acc.records < limits.max_records {
        let left = deadline.saturating_duration_since(tokio::time::Instant::now());
        if left.is_zero() {
            break;
        }
        match source.recv(Some(left)).await {
            Ok(Some(record)) => acc.add(&record, formats),
            Ok(None) => break,
            // The records already read are good: publish and commit them,
            // and let the next cycle retry the receive.
            Err(err) => {
                tracing::warn!(error = ?err, "Kafka receive failed mid-batch; publishing what was read");
                metrics::error("kafka");
                break;
            }
        }
    }
    let rows = acc.batch.len();
    if !acc.batch.is_empty() {
        sink.publish(&acc.key(), &acc.batch).await?;
        metrics::batch_published();
        metrics::rows("services", acc.batch.services.len());
        metrics::rows("schedule_calls", acc.batch.schedule_calls.len());
        metrics::rows("status_calls", acc.batch.status_calls.len());
        metrics::rows("associations", acc.batch.associations.len());
        metrics::rows("deactivated", acc.batch.deactivated.len());
    }
    for (topic, newest) in &acc.newest {
        metrics::last_message(topic, *newest);
    }
    if acc.records > 0 {
        source.commit(&acc.commit_offsets())?;
    }
    Ok(Cycle::Committed {
        records: acc.records,
        rows,
    })
}

/// Encodes `batch` as one entry, or, when it is over the 512 KiB entry cap
/// after gzip, as halves (recursively), keyed `<key>/<i>`.
pub(crate) fn encode(
    schema: &SchemaId,
    producer: &str,
    key: &str,
    produced_at: time::Instant,
    batch: &Batch,
) -> anyhow::Result<Vec<EncodedEntry>> {
    let entry = Envelope::new(schema.clone(), producer, key, produced_at, batch)?;
    match entry.encode() {
        Ok(encoded) => Ok(vec![encoded]),
        Err(EnvelopeError::TooLarge { .. }) if batch.len() > 1 => {
            let (a, b) = split(batch);
            let mut parts = encode(schema, producer, &format!("{key}/1"), produced_at, &a)?;
            parts.extend(encode(
                schema,
                producer,
                &format!("{key}/2"),
                produced_at,
                &b,
            )?);
            Ok(parts)
        }
        Err(err) => Err(err.into()),
    }
}

/// Each kind's rows halved. Keys stay unique per half, so each half is a
/// valid batch on its own.
fn split(batch: &Batch) -> (Batch, Batch) {
    fn halves<T: Clone>(rows: &[T]) -> (Vec<T>, Vec<T>) {
        let (a, b) = rows.split_at(rows.len() / 2);
        (a.to_vec(), b.to_vec())
    }
    let (sa, sb) = halves(&batch.services);
    let (ca, cb) = halves(&batch.schedule_calls);
    let (ta, tb) = halves(&batch.status_calls);
    let (aa, ab) = halves(&batch.associations);
    let (da, db) = halves(&batch.deactivated);
    (
        Batch {
            services: sa,
            schedule_calls: ca,
            status_calls: ta,
            associations: aa,
            deactivated: da,
        },
        Batch {
            services: sb,
            schedule_calls: cb,
            status_calls: tb,
            associations: ab,
            deactivated: db,
        },
    )
}

/// The production sink: `ds:ingest:darwin` through an event-policy
/// producer.
pub(crate) struct ProducerSink {
    pub producer: ingest_stream::Producer,
    pub schema: SchemaId,
    pub producer_id: String,
    /// Waiting out a Redis outage is the process alive and retrying, not
    /// a stall.
    pub progress: health_http::Progress,
}

#[async_trait]
impl BatchSink for ProducerSink {
    async fn publish(&mut self, key: &str, batch: &Batch) -> anyhow::Result<()> {
        let parts = encode(
            &self.schema,
            &self.producer_id,
            key,
            time::Instant::now(),
            batch,
        )?;
        let receipt = self.progress.idle(self.producer.submit(parts)).await?;
        self.progress.idle(receipt.written()).await?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::collections::VecDeque;

    use super::*;

    struct FakeSource {
        records: VecDeque<Record>,
        committed: Vec<Vec<(String, i32, i64)>>,
    }

    #[async_trait]
    impl RecordSource for FakeSource {
        async fn recv(&mut self, timeout: Option<Duration>) -> anyhow::Result<Option<Record>> {
            match self.records.pop_front() {
                Some(record) => Ok(Some(record)),
                None if timeout.is_some() => Ok(None),
                None => anyhow::bail!("no more records (the real source would wait)"),
            }
        }

        fn commit(&mut self, offsets: &[(String, i32, i64)]) -> anyhow::Result<()> {
            self.committed.push(offsets.to_vec());
            Ok(())
        }
    }

    #[derive(Default)]
    struct FakeSink {
        published: Vec<(String, Batch)>,
        fail: bool,
    }

    #[async_trait]
    impl BatchSink for FakeSink {
        async fn publish(&mut self, key: &str, batch: &Batch) -> anyhow::Result<()> {
            if self.fail {
                anyhow::bail!("producer closed");
            }
            self.published.push((key.to_owned(), batch.clone()));
            Ok(())
        }
    }

    fn fixture(name: &str) -> Vec<u8> {
        std::fs::read(
            std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
                .join("tests/fixtures")
                .join(name),
        )
        .expect("fixture")
    }

    fn record(offset: i64, payload: Vec<u8>) -> Record {
        Record {
            topic: "t".to_owned(),
            partition: 0,
            offset,
            timestamp_ms: Some(1_763_294_400_000 + offset),
            payload,
        }
    }

    const LIMITS: Limits = Limits {
        max_age: Duration::from_secs(5),
        max_records: 3,
    };

    #[tokio::test]
    async fn a_batch_is_published_before_its_offsets_commit() {
        let mut source = FakeSource {
            records: VecDeque::from([
                record(10, fixture("schedule.json")),
                record(11, fixture("heartbeat.json")),
                record(12, fixture("ts.json")),
                record(13, fixture("association.json")),
            ]),
            committed: Vec::new(),
        };
        let mut sink = FakeSink::default();
        let cycle = run_cycle(&mut source, &mut sink, LIMITS, &Formats::default())
            .await
            .expect("cycle");
        assert!(matches!(cycle, Cycle::Committed { records: 3, .. }));
        assert_eq!(sink.published.len(), 1);
        let (key, batch) = &sink.published[0];
        assert_eq!(key, "darwin-pushport:t:0@10-12~1763294400010");
        // The schedule and the TS for the same RID merged to one service
        // that kept its schedule fields.
        assert_eq!(batch.services.len(), 1);
        assert!(batch.services[0].schedule.is_some());
        assert_eq!(source.committed, vec![vec![("t".to_owned(), 0, 12)]]);
        // The fourth record waits for the next cycle.
        assert_eq!(source.records.len(), 1);
    }

    #[tokio::test]
    async fn a_failed_publish_commits_nothing() {
        let mut source = FakeSource {
            records: VecDeque::from([record(10, fixture("ts.json"))]),
            committed: Vec::new(),
        };
        let mut sink = FakeSink {
            fail: true,
            ..FakeSink::default()
        };
        assert!(
            run_cycle(&mut source, &mut sink, LIMITS, &Formats::default())
                .await
                .is_err()
        );
        assert_eq!(source.committed, [] as [Vec<(String, i32, i64)>; 0]);
    }

    #[tokio::test]
    async fn records_with_nothing_to_keep_are_committed_without_a_publish() {
        let mut source = FakeSource {
            records: VecDeque::from([
                record(10, fixture("heartbeat.json")),
                record(11, b"not json".to_vec()),
                record(12, b"<Pport/>".to_vec()),
            ]),
            committed: Vec::new(),
        };
        let mut sink = FakeSink::default();
        run_cycle(&mut source, &mut sink, LIMITS, &Formats::default())
            .await
            .expect("cycle");
        assert_eq!(sink.published, []);
        assert_eq!(source.committed, vec![vec![("t".to_owned(), 0, 12)]]);
    }

    /// A record that inflates past the decode cap is skipped like any
    /// record that can never decode: its offset is committed, so it is not
    /// redelivered, and nothing is published for it.
    #[tokio::test]
    async fn a_record_over_the_decode_cap_is_skipped_and_its_offset_committed() {
        use std::io::Write;
        let mut gz = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::best());
        let zeros = vec![0_u8; 1024 * 1024];
        for _ in 0..9 {
            gz.write_all(&zeros).expect("gzip");
        }
        let bomb = gz.finish().expect("gzip");
        let mut source = FakeSource {
            records: VecDeque::from([record(20, bomb), record(21, fixture("heartbeat.json"))]),
            committed: Vec::new(),
        };
        let mut sink = FakeSink::default();
        run_cycle(&mut source, &mut sink, LIMITS, &Formats::default())
            .await
            .expect("cycle");
        assert_eq!(sink.published, []);
        assert_eq!(source.committed, vec![vec![("t".to_owned(), 0, 21)]]);
    }

    fn on(topic: &str, record: Record) -> Record {
        Record {
            topic: topic.to_owned(),
            ..record
        }
    }

    /// A TS message (fixture `ts.json`) re-stamped `seconds` later, so the
    /// same train location arrives with different Darwin times, as a
    /// duplicate or a stale copy would.
    fn ts_at(seconds: i64) -> Vec<u8> {
        let text = String::from_utf8(fixture("ts.json")).unwrap();
        // The fixture's own message time is 2099-01-01T09:01:00.1+00:00.
        let stamped = format!(
            "2099-01-01T09:{:02}:{:02}.1+00:00",
            1 + seconds / 60,
            seconds % 60
        );
        assert!(text.contains("2099-01-01T09:01:00.1+00:00"));
        text.replace("2099-01-01T09:01:00.1+00:00", &stamped)
            .into_bytes()
    }

    async fn relay(records: Vec<Record>) -> (FakeSource, FakeSink) {
        relay_with(records, &Formats::default()).await
    }

    async fn relay_with(records: Vec<Record>, formats: &Formats) -> (FakeSource, FakeSink) {
        let mut source = FakeSource {
            records: VecDeque::from(records),
            committed: Vec::new(),
        };
        let mut sink = FakeSink::default();
        let limits = Limits {
            max_age: Duration::from_secs(5),
            max_records: 100,
        };
        run_cycle(&mut source, &mut sink, limits, formats)
            .await
            .expect("cycle");
        (source, sink)
    }

    /// The same message on both topics (offsets differ, bytes are equal)
    /// merges to exactly the rows one copy gives, and each topic's offsets
    /// are committed separately, and the key names both.
    #[tokio::test]
    async fn a_message_on_both_topics_merges_to_one_copy() {
        let (_, single) = relay(vec![on("old", record(10, ts_at(0)))]).await;
        let (source, both) = relay(vec![
            on("old", record(10, ts_at(0))),
            on("new", record(500, ts_at(0))),
        ])
        .await;
        assert_eq!(both.published.len(), 1);
        assert_eq!(both.published[0].1, single.published[0].1);
        assert_eq!(
            both.published[0].0,
            "darwin-pushport:new:0@500-500~1763294400500,old:0@10-10~1763294400010"
        );
        assert_eq!(
            source.committed,
            vec![vec![("new".to_owned(), 0, 500), ("old".to_owned(), 0, 10)]]
        );
    }

    /// An older copy that arrives after a newer one (the other topic lags,
    /// or replays its last hour) never replaces the newer rows, whichever
    /// order the topics deliver in.
    #[tokio::test]
    async fn an_older_copy_from_the_other_topic_never_wins() {
        let newer = ts_at(30);
        let older = ts_at(5);
        let (_, a) = relay(vec![
            on("old", record(1, newer.clone())),
            on("new", record(1, older.clone())),
        ])
        .await;
        let (_, b) = relay(vec![
            on("new", record(1, older)),
            on("old", record(1, newer)),
        ])
        .await;
        let rows = |sink: &FakeSink| sink.published[0].1.clone();
        assert_eq!(rows(&a), rows(&b), "delivery order changed the rows");
        let ts = rows(&a).status_calls[0].ts;
        assert_eq!(ts.to_rfc3339(), "2099-01-01T09:01:30.100+00:00");
    }

    /// Each topic keeps its own newest message time, and a replay on one
    /// topic does not touch the other's.
    #[tokio::test]
    async fn the_newest_message_is_tracked_per_topic() {
        let mut acc = Accumulator::default();
        // The fixture times are in 2099: take the clock there too.
        let now = DateTime::parse_from_rfc3339("2099-01-01T09:05:00Z")
            .unwrap()
            .to_utc();
        let formats = Formats::default();
        acc.add_at(&on("old", record(1, ts_at(30))), &formats, now);
        acc.add_at(&on("old", record(2, ts_at(5))), &formats, now);
        acc.add_at(&on("new", record(1, ts_at(10))), &formats, now);
        let at = |s: &str| DateTime::parse_from_rfc3339(s).unwrap().to_utc();
        assert_eq!(acc.newest["old"], at("2099-01-01T09:01:30.1+00:00"));
        assert_eq!(acc.newest["new"], at("2099-01-01T09:01:10.1+00:00"));
    }

    /// One future-stamped message in a batch is counted once and left out
    /// of the newest time, but is still published and committed; the
    /// batch's valid newest message sets the gauge.
    #[tokio::test]
    async fn a_future_message_in_a_batch_does_not_discard_the_valid_newest_time() {
        let recorder = metrics_exporter_prometheus::PrometheusBuilder::new().build_recorder();
        let handle = recorder.handle();
        let _guard = ::metrics::set_default_local_recorder(&recorder);
        let normal = DateTime::from_timestamp(Utc::now().timestamp() - 60, 0).unwrap();
        let stamp = |ts: &str| {
            String::from_utf8(fixture("ts.json"))
                .unwrap()
                .replace("2099-01-01T09:01:00.1+00:00", ts)
                .into_bytes()
        };
        let (source, sink) = relay(vec![
            on("fut", record(1, stamp(&normal.to_rfc3339()))),
            // 2099: far past the skew. Its time is the batch's newest row.
            on("fut", record(2, ts_at(0))),
        ])
        .await;
        assert_eq!(
            sink.published.len(),
            1,
            "the future message is still published"
        );
        assert_eq!(source.committed, vec![vec![("fut".to_owned(), 0, 2)]]);
        let rendered = handle.render();
        let name = "distant_signal_darwin_relay_last_message_timestamp_seconds";
        assert!(
            rendered.contains(&format!("{name}{{topic=\"fut\"}} {}", normal.timestamp())),
            "{rendered}"
        );
        assert!(
            rendered
                .contains("distant_signal_darwin_relay_future_timestamps_total{topic=\"fut\"} 1\n"),
            "{rendered}"
        );
    }

    /// A topic in another format: XML, binary, empty and non-Push-Port
    /// JSON are each skipped without an error, counted per topic and
    /// committed past, and a good record after them still gets through.
    #[tokio::test]
    async fn a_topic_in_another_format_is_counted_skipped_and_committed() {
        let recorder = metrics_exporter_prometheus::PrometheusBuilder::new().build_recorder();
        let handle = recorder.handle();
        let _guard = ::metrics::set_default_local_recorder(&recorder);
        let (source, sink) = relay(vec![
            on(
                "odd",
                record(1, b"<Pport ts=\"2099-01-01T09:01:00Z\"/>".to_vec()),
            ),
            on("odd", record(2, b"\x00\x00\x00\x00\x01\x0aavro".to_vec())),
            on("odd", record(3, Vec::new())),
            on("odd", record(4, br#"{"not":"pushport"}"#.to_vec())),
            on("odd", record(5, ts_at(0))),
        ])
        .await;
        assert_eq!(sink.published.len(), 1);
        assert_eq!(source.committed, vec![vec![("odd".to_owned(), 0, 5)]]);
        let rendered = handle.render();
        for series in [
            "distant_signal_darwin_relay_records_total{outcome=\"malformed\",topic=\"odd\"} 4",
            "distant_signal_darwin_relay_records_total{outcome=\"document\",topic=\"odd\"} 1",
            // The fixture is stamped 2099: ignored by the last-message gauge.
            "distant_signal_darwin_relay_future_timestamps_total{topic=\"odd\"} 1",
        ] {
            assert!(
                rendered.contains(series),
                "{series} missing from {rendered}"
            );
        }
    }

    /// A topic configured for JSON only counts XML as `xml` and skips it.
    #[tokio::test]
    async fn xml_on_a_json_only_topic_is_counted_as_xml() {
        let recorder = metrics_exporter_prometheus::PrometheusBuilder::new().build_recorder();
        let handle = recorder.handle();
        let _guard = ::metrics::set_default_local_recorder(&recorder);
        let mut formats = Formats::default();
        formats.set("jsononly", Format::Json);
        let xml = std::fs::read(
            std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/xml/real-ts.xml"),
        )
        .unwrap();
        let (source, sink) = relay_with(
            vec![
                on("jsononly", record(1, xml.clone())),
                on("jsononly", record(2, ts_at(0))),
            ],
            &formats,
        )
        .await;
        assert_eq!(sink.published.len(), 1);
        assert_eq!(source.committed, vec![vec![("jsononly".to_owned(), 0, 2)]]);
        let rendered = handle.render();
        assert!(
            rendered.contains(
                "distant_signal_darwin_relay_records_total{outcome=\"xml\",topic=\"jsononly\"} 1"
            ),
            "{rendered}"
        );
    }

    /// The real topic-3 envelope, relayed: rows published, sequence gaps
    /// and skipped XML elements counted per topic, offsets committed.
    #[tokio::test]
    async fn xml_envelopes_are_relayed_with_sequence_and_skipped_element_counts() {
        let recorder = metrics_exporter_prometheus::PrometheusBuilder::new().build_recorder();
        let handle = recorder.handle();
        let _guard = ::metrics::set_default_local_recorder(&recorder);
        let envelope = |sequence: u64, inner: &str| {
            use base64::Engine as _;
            serde_json::json!({ "type": "json", "data": {
                "messageID": "ID:x", "timestamp": 1_797_239_779_591_i64,
                "properties": { "PushPortSequence": { "string": sequence.to_string() } },
                "bytes": base64::engine::general_purpose::STANDARD.encode(inner) } })
            .to_string()
            .into_bytes()
        };
        let real = String::from_utf8(
            std::fs::read(
                std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
                    .join("tests/fixtures/xml/real-ts.xml"),
            )
            .unwrap(),
        )
        .unwrap();
        let with_alarm = real.replace(
            "<uR updateOrigin=\"Darwin\">",
            "<uR updateOrigin=\"Darwin\"><alarm/>",
        );
        let (source, sink) = relay(vec![
            on("x3", record(1, envelope(100, &real))),
            on("x3", record(2, envelope(101, &with_alarm))),
            // 102 to 104 never arrive.
            on("x3", record(3, envelope(105, &real))),
        ])
        .await;
        assert_eq!(sink.published.len(), 1);
        assert_eq!(
            sink.published[0].1.status_calls.len(),
            4,
            "three copies merged to one set"
        );
        assert_eq!(source.committed, vec![vec![("x3".to_owned(), 0, 3)]]);
        let rendered = handle.render();
        for series in [
            "distant_signal_darwin_relay_records_total{outcome=\"document\",topic=\"x3\"} 3",
            "distant_signal_darwin_relay_last_sequence{topic=\"x3\"} 105",
            "distant_signal_darwin_relay_sequence_gaps_total{topic=\"x3\"} 1",
            "distant_signal_darwin_relay_sequence_missed_total{topic=\"x3\"} 3",
            "distant_signal_darwin_relay_xml_elements_skipped_total{topic=\"x3\",element=\"alarm\"} 1",
        ] {
            assert!(
                rendered.contains(series),
                "{series} missing from {rendered}"
            );
        }
    }

    /// The old topic delivers a JSON update and the new one the same update
    /// as XML (different Darwin times for the same locations), in either
    /// order: the batch holds the same rows, the newest per key.
    #[tokio::test]
    async fn json_on_one_topic_and_xml_on_the_other_give_the_same_final_rows() {
        let at = |s: &str| format!("2026-12-14T09:{s}+00:00");
        let json_update = |ts: &str, platform: &str, et: &str| {
            let doc = serde_json::json!({ "ts": at(ts), "version": "18.0", "uR": { "TS": {
                "rid": "202612148918459", "uid": "Y18459", "ssd": "2026-12-14",
                "Location": { "tpl": "QUENBRO", "wtd": "09:07", "dep": { "et": et, "src": "Darwin" },
                              "plat": { "": platform, "conf": "true" } } } } });
            serde_json::json!({ "bytes": doc.to_string() })
                .to_string()
                .into_bytes()
        };
        let xml_update = |ts: &str, platform: &str, et: &str| {
            use base64::Engine as _;
            let xml = format!(
                "<Pport xmlns=\"http://www.thalesgroup.com/rtti/PushPort/v18\" \
                 xmlns:fc=\"http://www.thalesgroup.com/rtti/PushPort/Forecasts/v4\" ts=\"{}\">\
                 <uR><TS rid=\"202612148918459\" uid=\"Y18459\" ssd=\"2026-12-14\">\
                 <fc:Location tpl=\"QUENBRO\" wtd=\"09:07\"><fc:dep et=\"{et}\" src=\"Darwin\"/>\
                 <fc:plat conf=\"true\">{platform}</fc:plat></fc:Location></TS></uR></Pport>",
                at(ts)
            );
            serde_json::json!({ "type": "json", "data": {
                "bytes": base64::engine::general_purpose::STANDARD.encode(xml) } })
            .to_string()
            .into_bytes()
        };
        let mut formats = Formats::default();
        formats.set("old", Format::Json);
        formats.set("new", Format::JmsJsonXml);
        // Newer update on the XML topic, an older one on the JSON topic.
        let order_a = vec![
            on("old", record(1, json_update("16:00", "2", "16"))),
            on("new", record(1, xml_update("17:00", "3", "18"))),
        ];
        let order_b = vec![order_a[1].clone(), order_a[0].clone()];
        let (_, a) = relay_with(order_a, &formats).await;
        let (_, b) = relay_with(order_b, &formats).await;
        assert_eq!(a.published[0].1, b.published[0].1, "order changed the rows");
        let call = &a.published[0].1.status_calls[0];
        assert_eq!(
            call.platform.as_ref().unwrap().number,
            "3",
            "the newer update wins"
        );
        assert_eq!(call.departure.as_ref().unwrap().et.as_deref(), Some("18"));
        // And the same update on both topics, whichever format: one set of rows.
        let (_, same) = relay_with(
            vec![
                on("old", record(2, json_update("17:00", "3", "18"))),
                on("new", record(2, xml_update("17:00", "3", "18"))),
            ],
            &formats,
        )
        .await;
        assert_eq!(same.published[0].1, a.published[0].1);
    }

    #[test]
    fn skip_logs_are_rate_limited_per_topic_and_outcome() {
        let start = Instant::now();
        let mut log = SkipLog::default();
        assert_eq!(log.check("a", "xml", start), Some(0));
        assert_eq!(log.check("a", "xml", start + Duration::from_secs(1)), None);
        assert_eq!(log.check("a", "xml", start + Duration::from_secs(2)), None);
        // Another topic, and another outcome, have their own allowance.
        assert_eq!(
            log.check("b", "xml", start + Duration::from_secs(2)),
            Some(0)
        );
        assert_eq!(
            log.check("a", "malformed", start + Duration::from_secs(2)),
            Some(0)
        );
        // After the interval the line returns with the count it swallowed.
        assert_eq!(log.check("a", "xml", start + SKIP_LOG_EVERY), Some(2));
        assert_eq!(log.check("a", "xml", start + SKIP_LOG_EVERY), None);
    }

    #[test]
    fn the_logged_prefix_is_short_and_plain_text() {
        assert_eq!(safe_prefix(b"<Pport ts=\"x\">"), "<Pport ts=\"x\">");
        assert_eq!(
            safe_prefix(&[0x1f, 0x8b, 0x08, b'a', b'\n', 0xff]),
            "...a.."
        );
        let long = vec![b'x'; 500];
        assert_eq!(safe_prefix(&long).len(), PREFIX_BYTES);
    }

    fn key_of(records: &[Record]) -> String {
        let mut acc = Accumulator::default();
        for record in records {
            acc.add(record, &Formats::default());
        }
        acc.key()
    }

    #[test]
    fn the_key_tells_a_renamed_or_recreated_topic_from_the_old_one() {
        let old = key_of(&[record(10, b"x".to_vec()), record(12, b"x".to_vec())]);
        // The same records read again (a restart): the same key.
        assert_eq!(
            old,
            key_of(&[record(10, b"x".to_vec()), record(12, b"x".to_vec())])
        );
        // Another topic at the same offsets.
        let renamed = key_of(&[
            Record {
                topic: "u".to_owned(),
                ..record(10, b"x".to_vec())
            },
            Record {
                topic: "u".to_owned(),
                ..record(12, b"x".to_vec())
            },
        ]);
        assert_ne!(old, renamed);
        // The topic recreated: offsets from the start again, new times.
        let recreated = key_of(&[
            Record {
                timestamp_ms: Some(1_800_000_000_000),
                ..record(10, b"x".to_vec())
            },
            record(12, b"x".to_vec()),
        ]);
        assert_ne!(old, recreated);
    }

    #[test]
    fn the_key_names_each_partition_and_takes_the_lowest_offsets_time() {
        let key = key_of(&[
            record(12, b"x".to_vec()),
            record(10, b"x".to_vec()),
            Record {
                partition: 1,
                timestamp_ms: None,
                ..record(7, b"x".to_vec())
            },
        ]);
        assert_eq!(key, "darwin-pushport:t:0@10-12~1763294400010,t:1@7-7");
    }

    #[test]
    fn an_oversized_batch_is_split_into_entries_that_fit() {
        let mut batch = Batch::default();
        let Decoded::Document(ts) = pushport::decode_record(&fixture("ts.json")).expect("ts")
        else {
            panic!("a document");
        };
        // Enough calls with pseudo-random keys to pass 512 KiB gzipped.
        let mut state: u64 = 0x2545_f491_4f6c_dd1d;
        let mut noise = || {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            format!("{state:016x}")
        };
        for _ in 0..30_000 {
            let mut call = ts.status_calls[0].clone();
            call.key.rid = format!("{}{}", noise(), noise());
            call.key.tiploc = noise();
            batch.status_calls.push(call);
        }
        let schema = SchemaId::new(common::darwin::SCHEMA, 1).expect("schema");
        let parts = encode(
            &schema,
            "darwin-relay/test",
            "darwin-pushport:0@1-2",
            time::Instant::now(),
            &batch,
        )
        .expect("encodes");
        assert!(parts.len() >= 2, "split into {} parts", parts.len());
    }
}
