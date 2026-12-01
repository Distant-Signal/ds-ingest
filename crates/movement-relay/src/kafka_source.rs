//! Raw Kafka source for movement-relay. Structurally close to
//! `trust-consumer/src/feed/kafka.rs` (same `ClientConfig` shape, same
//! store-then-commit offset discipline) but deliberately NOT shared via
//! `crates/movement-feed` -- see
//! docs/superpowers/plans/2026-09-04-movement-relay-plan.md Task 6 for why:
//! `movement-feed` is scoped to the two downstream Redis Streams *readers*,
//! while this crate is a raw-Kafka-payload consumer / Redis *producer*, a
//! structurally different role (Decision 3's own tree sketch: "movement-relay's
//! OWN Kafka consume loop does NOT depend on this crate"). Do not "fix" this
//! duplication by merging it into `movement-feed` -- it is a small,
//! deliberate exception to this repo's usual DRY instinct, justified by
//! crate-boundary purity. `trust-consumer`'s own copy is deleted in Deploy C
//! (Task 13); this crate's copy is permanent.
//!
//! Returns RAW record payloads (unclassified) -- classification into
//! confirmed/unknown message types happens in `main.rs` via
//! `trust_schema::schema::confirmed_envelope_bodies`, not here.

use std::collections::VecDeque;
use std::time::Duration;

use async_trait::async_trait;
use durable_offsets::DurableOffsets;
use rdkafka::consumer::{Consumer, StreamConsumer};
use rdkafka::message::Message;
use rdkafka::{ClientConfig, TopicPartitionList};

use crate::config::Config;
use crate::health::RelayContext;

#[async_trait]
pub(crate) trait RawKafkaSource: Send {
    async fn next_batch(&mut self) -> anyhow::Result<Vec<String>>;

    /// Hands a batch whose downstream write failed back to the source, so
    /// the NEXT `next_batch` call re-delivers exactly that batch instead of
    /// fetching anything new.
    ///
    /// This exists because `recv()`-then-`store_offset()` is a
    /// receive/confirm split with NO rollback of its own: every
    /// `consumer.recv()` advances librdkafka's own fetch position and
    /// overwrites `last_received`, whether or not the previously received
    /// record was ever confirmed. Without this hand-back, a cycle that
    /// returned `Cycle::Failed` because a downstream XADD failed would have
    /// its record silently skipped -- the next cycle's `recv()` moves the
    /// fetch position past it, and the next SUCCESSFUL `commit()` stores
    /// that later offset, implicitly committing past the record that never
    /// made it into `movement-events`. During a Redis outage that is one
    /// permanently dropped record per retry cycle, from the single feed
    /// `trust-consumer`, `full-coverage-consumer` and `trust-event-backlog`
    /// all read.
    ///
    /// Retaining the batch in memory (rather than `seek()`ing the consumer
    /// back to `last_received`) keeps the re-delivery synchronous and
    /// independent of librdkafka's asynchronous seek/fetch-position
    /// machinery: the payload we already have is exactly the payload we
    /// need, and `last_received` still points at it, so a later successful
    /// `commit()` stores the right offset.
    fn retain_for_retry(&mut self, batch: Vec<String>);

    /// Confirms the batch `next_batch` last returned as published in full.
    /// Its offset is committed once its `XADD`s are durable (see
    /// `KafkaRawSource::commit`). An `Err` leaves the batch unconfirmed: the
    /// caller hands it back with `retain_for_retry`.
    async fn commit(&mut self) -> anyhow::Result<()>;

    /// Shutdown: waits out the durability delay of the offsets still held
    /// (bounded), stores them, then a SYNCHRONOUS commit of the offsets
    /// stored (every one belongs to a record published in full; a retained
    /// or in-flight record never had its offset stored), then the consumer
    /// is closed so
    /// it leaves the group at once instead of holding its partitions until
    /// the session timeout. Blocking: call it off the async runtime
    /// (`main::close_within`).
    fn close(self) -> anyhow::Result<()>
    where
        Self: Sized;
}

/// The handful of librdkafka consumer operations `KafkaRawSource` needs,
/// split out so the retry / pause / rebalance logic can be unit-tested
/// against a fake consumer that models partition assignment, pausing and
/// revocation -- none of which a real `StreamConsumer` can exercise without
/// a broker. The production implementation (`StreamConsumer<RelayContext>`
/// below) is a thin pass-through.
#[async_trait]
pub(crate) trait ConsumerOps: Send + Sync {
    /// The next record, with its payload copied out (the borrowed
    /// `BorrowedMessage` cannot outlive the call). Rebalance callbacks are
    /// served inside this poll, so the assignment can change across it.
    async fn recv(&self) -> anyhow::Result<ReceivedRecord>;
    /// This consumer's CURRENT partition assignment.
    fn assignment(&self) -> anyhow::Result<Vec<TopicPartition>>;
    fn pause(&self, partitions: &[TopicPartition]) -> anyhow::Result<()>;
    fn resume(&self, partitions: &[TopicPartition]) -> anyhow::Result<()>;
    /// Stores `offset` as the LAST PROCESSED offset; librdkafka itself
    /// commits `offset + 1` (see `commit`'s doc on `KafkaRawSource`).
    fn store_offset(&self, topic: &str, partition: i32, offset: i64) -> anyhow::Result<()>;
    fn commit_stored(&self) -> anyhow::Result<()>;
    /// Commits the stored offsets and waits for the broker's answer. Nothing
    /// stored since the last commit is not an error.
    fn commit_stored_sync(&self) -> anyhow::Result<()>;
}

/// `(topic, partition)`.
pub(crate) type TopicPartition = (String, i32);

/// One Kafka record, owned.
pub(crate) struct ReceivedRecord {
    pub topic: String,
    pub partition: i32,
    pub offset: i64,
    pub payload: Option<Vec<u8>>,
}

fn to_tpl(partitions: &[TopicPartition]) -> TopicPartitionList {
    let mut tpl = TopicPartitionList::new();
    for (topic, partition) in partitions {
        tpl.add_partition(topic, *partition);
    }
    tpl
}

#[async_trait]
impl ConsumerOps for StreamConsumer<RelayContext> {
    async fn recv(&self) -> anyhow::Result<ReceivedRecord> {
        let message = StreamConsumer::recv(self).await?;
        Ok(ReceivedRecord {
            topic: message.topic().to_string(),
            partition: message.partition(),
            offset: message.offset(),
            payload: message.payload().map(<[u8]>::to_vec),
        })
    }

    fn assignment(&self) -> anyhow::Result<Vec<TopicPartition>> {
        Ok(Consumer::assignment(self)?
            .elements()
            .iter()
            .map(|elem| (elem.topic().to_string(), elem.partition()))
            .collect())
    }

    fn pause(&self, partitions: &[TopicPartition]) -> anyhow::Result<()> {
        Ok(Consumer::pause(self, &to_tpl(partitions))?)
    }

    fn resume(&self, partitions: &[TopicPartition]) -> anyhow::Result<()> {
        Ok(Consumer::resume(self, &to_tpl(partitions))?)
    }

    fn store_offset(&self, topic: &str, partition: i32, offset: i64) -> anyhow::Result<()> {
        Ok(Consumer::store_offset(self, topic, partition, offset)?)
    }

    fn commit_stored(&self) -> anyhow::Result<()> {
        Ok(self.commit_consumer_state(rdkafka::consumer::CommitMode::Async)?)
    }

    fn commit_stored_sync(&self) -> anyhow::Result<()> {
        match self.commit_consumer_state(rdkafka::consumer::CommitMode::Sync) {
            // "Local: No offset stored": everything stored was already
            // committed by the per-record async commits.
            Ok(())
            | Err(rdkafka::error::KafkaError::ConsumerCommit(
                rdkafka::types::RDKafkaErrorCode::NoOffset,
            )) => Ok(()),
            Err(err) => Err(err.into()),
        }
    }
}

pub(crate) struct KafkaRawSource<C = StreamConsumer<RelayContext>> {
    consumer: C,
    /// `(topic, partition, offset)` of the message the most recent
    /// successful `next_batch` returned, held until `commit` either stores
    /// it or it's replaced by the next received message -- same
    /// receive/confirm split `trust-consumer/src/feed/kafka.rs`'s
    /// `KafkaMovementFeed::last_received` already established.
    last_received: Option<(String, i32, i64)>,
    /// Batches handed back by `retain_for_retry` because their downstream
    /// write failed, in redelivery order (front = next to redeliver). While
    /// this is non-empty, `next_batch` re-delivers its front entry instead
    /// of fetching anything new via a real `consumer.recv()` -- `last_received`
    /// must keep pointing at that entry's own offset until it is either
    /// committed or handed back again.
    ///
    /// A `VecDeque` rather than a single slot because of the keepalive poll
    /// `next_batch` performs while this is non-empty (see that function's
    /// own doc, and `paused`'s): partitions are paused for the whole time
    /// there is a retained batch, so that poll should never surface a real
    /// message, but librdkafka may still hand over one already buffered
    /// locally an instant before the pause took effect, or one fetched from
    /// a partition newly assigned by a rebalance before the next
    /// `reconcile_assignment` paused it. Rather than silently dropping one
    /// of those (this pipeline's whole point is that no movement is ever
    /// silently dropped), it is queued behind whatever is already retained
    /// and delivered once its turn comes, in the same order Kafka produced
    /// it. Bounded by `MAX_PENDING_RETRY`.
    ///
    /// Only ever holds records on partitions this consumer still owns:
    /// `reconcile_assignment` drops the rest after every keepalive poll
    /// (where rebalance callbacks run), since the partition's new owner
    /// re-reads them from the last committed offset anyway.
    pending_retry: VecDeque<PendingRecord>,
    /// Whether this consumer's partitions are currently paused because
    /// `pending_retry` holds (or recently held) a batch awaiting
    /// redelivery. Paused for the WHOLE time `pending_retry` is non-empty --
    /// set by `retain_for_retry` the moment it first has something to
    /// retain, cleared once `pending_retry` drains (a successful commit, or
    /// every retained record turning out to be on a revoked partition) --
    /// so the keepalive `consumer.recv()` call `next_batch` makes while
    /// retrying can never race a genuinely NEW message ahead of the
    /// batch(es) still waiting to be redelivered. While set, every
    /// keepalive cycle re-pauses the CURRENT assignment, which is what
    /// covers partitions newly assigned by a rebalance mid-retry (librdkafka
    /// starts fetching those unpaused).
    paused: bool,
    /// Liveness progress (`main`'s `/livez` watchdog). Waiting in
    /// `consumer.recv()` for the next record is idle time, not a stall: a
    /// quiet feed must never get the relay restarted.
    progress: health_http::Progress,
    /// Offsets of records published in full, held until their `XADD`s are
    /// durable (`durable_offsets`: Redis fsyncs its AOF about once a
    /// second, so an acknowledged `XADD` can still be lost to a hard
    /// crash). Only these are ever stored with librdkafka.
    durable: DurableOffsets,
}

/// One retained-or-incidentally-received Kafka record awaiting redelivery,
/// paired with the offset it must eventually be committed under.
struct PendingRecord {
    batch: Vec<String>,
    offset: (String, i32, i64),
}

/// Upper bound on the keepalive `consumer.recv()` call `next_batch` makes
/// while redelivering a retained batch. It only needs to touch `recv()`
/// once to service librdkafka's own `max.poll.interval.ms` liveness check
/// (see `MAX_POLL_INTERVAL_MS`'s own doc for why that budget exists and
/// what it is sized for) and to let rebalance callbacks run -- not actually
/// wait for a message, since partitions are paused for the whole retry
/// window (see `paused`'s doc). Short enough that it never meaningfully
/// delays redelivery of the retained batch relative to
/// `movement-relay::main::ERROR_BACKOFF`, the flat backoff between retry
/// cycles this keepalive call rides along with.
const KEEPALIVE_POLL_TIMEOUT: Duration = Duration::from_millis(200);

/// Cap on `pending_retry`. With partitions paused (and re-paused after every
/// rebalance) it should never hold more than a few records; the cap only
/// guards memory against a pause that silently is not taking effect. At the
/// cap the keepalive poll is skipped rather than receiving a record it would
/// have to drop: nothing is lost, the worst case is that
/// `max.poll.interval.ms` lapses and the group reassigns the partitions,
/// whose records `reconcile_assignment` then drops for the new owner to
/// redeliver.
const MAX_PENDING_RETRY: usize = 256;

/// How long the idle wait for the next record backs off after a failed
/// store or commit of durable offsets, before it tries them again.
const FLUSH_RETRY_BACKOFF: Duration = Duration::from_secs(1);

/// The longest `close` waits for held offsets to become durable before it
/// commits what is due and leaves the rest to be re-read (duplicates).
/// `main::CLOSE_TIMEOUT` leaves room for it.
const CLOSE_DURABILITY_WAIT_MAX: Duration = Duration::from_secs(15);

/// Worst-case time `run_cycle` can spend doing inline downstream work
/// between one `consumer.recv()` and the next, so librdkafka's own
/// `max.poll.interval.ms` liveness timeout is set to comfortably outlast it
/// instead of quietly relying on the library's raw `300_000ms` (5 minute)
/// default being enough.
///
/// **The shape of the risk**: `next_batch` fetches exactly ONE Kafka record
/// per call, but that record's body is a JSON array of individual TRUST
/// envelopes -- `main.rs::publish_batch` then issues one synchronous Redis
/// `XADD` per surviving envelope, sequentially, with no batching, all before
/// `run_cycle` returns control to the outer loop and `next_batch` (and so
/// `consumer.recv()`, which is this consumer's only "I'm alive" signal to
/// librdkafka) is called again. A real TRUST batch has been observed
/// containing on the order of ~218 envelopes in a single Kafka record. At a
/// (deliberately pessimistic, not average-case) 2 seconds per XADD under a
/// genuinely degraded-but-not-fully-down Redis -- a full outage instead
/// fails each XADD fast and is handled by `retain_for_retry`, not this path
/// -- that is ~436 seconds (~7.3 minutes) of inline work with no intervening
/// poll, which already exceeds librdkafka's stock `300_000ms`
/// `max.poll.interval.ms`. Once that timeout is exceeded mid-batch, the
/// broker considers this consumer dead and triggers a group rebalance,
/// which both interrupts the in-flight batch and briefly stops movement
/// data from flowing to every downstream consumer group.
///
/// `900_000ms` (15 minutes) is set explicitly here -- roughly double the
/// pessimistic worst-case estimate above -- so there is headroom for an even
/// slower downstream without depending on the library default happening to
/// be enough, and so the reasoning is visible next to the value rather than
/// left implicit.
const MAX_POLL_INTERVAL_MS: &str = "900000";

impl KafkaRawSource {
    /// Split out from `connect` so the config values themselves --
    /// `max.poll.interval.ms` in particular -- are unit-testable without a
    /// broker: `ClientConfig::set`/`get` only ever touch an in-memory map,
    /// and only `create_with_context` below actually talks to librdkafka.
    ///
    /// `auto.offset.reset` is `config.kafka_auto_offset_reset`, `earliest`
    /// by default (user decision, 2026-10-08), not librdkafka's `latest`:
    /// if the group's committed offset is ever lost, the relay replays from
    /// the oldest message Kafka retains instead of silently skipping to new
    /// ones. Replaying republishes messages already in `movement-events`,
    /// and that is safe because every consumer of the stream absorbs a
    /// duplicate by its dedup key:
    /// - trust-consumer and trust-backlog-consumer derive the same
    ///   `trust_schema::dedup::dedup_key` from a message's own bytes on every
    ///   delivery (its date comes from the message, not the processing day),
    ///   and api stores their events with
    ///   `ON CONFLICT (trains_id, dedup_key) DO NOTHING` into
    ///   `train_movement_events` (`ds_store::tracking::upsert_train_movement`)
    ///   and `ON CONFLICT (dedup_key) DO NOTHING` into `trust_event_backlog`
    ///   (`ds_store::backlog`). `train_current_state` only moves forward
    ///   (`event_time >=` guard in the same upsert). A replayed event may
    ///   append a `notifier_forward_queue` row, but that is only a "look at
    ///   this train again" signal: the notifier re-reads the train's current
    ///   state and only notifies when its severity rank rose above the last
    ///   one notified (`notifier::decision::decide_train_notification`);
    /// - full-coverage-consumer's per-train state is last-write-wins per
    ///   event, not additive (its `main.rs` module docs), so a replayed
    ///   message re-derives the same state.
    ///
    /// The cost is volume: a replay can be up to Kafka's retention of
    /// messages at once, which can exceed `movement-events`' MAXLEN and so
    /// show up downstream as a detected stream gap. That is still strictly
    /// better than `latest`, which loses the same messages undetected.
    fn client_config(config: &Config) -> ClientConfig {
        let mut client_config = ClientConfig::new();
        client_config
            .set("bootstrap.servers", &config.kafka.kafka_brokers)
            .set("group.id", &config.kafka_consumer_group)
            .set("security.protocol", "SASL_SSL")
            .set("sasl.mechanisms", &config.kafka.kafka_sasl_mechanism)
            .set("sasl.username", &config.kafka.kafka_sasl_username)
            .set("sasl.password", &config.kafka.kafka_sasl_password)
            .set("enable.auto.commit", "false")
            .set("enable.auto.offset.store", "false")
            .set("max.poll.interval.ms", MAX_POLL_INTERVAL_MS)
            // The consumer-lag gauge (`crate::kafka_metrics::CONSUMER_LAG`).
            .set(
                "statistics.interval.ms",
                crate::kafka_metrics::STATISTICS_INTERVAL_MS,
            )
            // A lost group offset replays rather than skips; see above.
            .set("auto.offset.reset", &config.kafka_auto_offset_reset);
        client_config
    }

    /// Readiness is entirely owned by `RelayContext`'s rebalance callback
    /// (Task 5), NOT by an `Err` path in this module's own `next_batch` the
    /// way `trust-consumer`'s `KafkaMovementFeed` uses its
    /// `connection_state` flag -- the one structural divergence from that
    /// crate's copy beyond the return-shape difference.
    pub(crate) fn connect(
        config: &Config,
        ready: health_http::ConnectionState,
        progress: health_http::Progress,
    ) -> anyhow::Result<Self> {
        let context = RelayContext { ready };
        let consumer: StreamConsumer<RelayContext> =
            Self::client_config(config).create_with_context(context)?;

        consumer.subscribe(&[&config.kafka.kafka_topic])?;

        Ok(Self::with_consumer(
            consumer,
            progress,
            Duration::from_secs(config.kafka_commit_delay_secs),
        ))
    }
}

impl<C: ConsumerOps> KafkaRawSource<C> {
    fn with_consumer(consumer: C, progress: health_http::Progress, commit_delay: Duration) -> Self {
        Self {
            consumer,
            last_received: None,
            pending_retry: VecDeque::new(),
            paused: false,
            progress,
            durable: DurableOffsets::new(commit_delay),
        }
    }

    /// Stores, then commits, the held offsets that are durable at `now`
    /// (`DurableOffsets::flush`). An offset on a partition revoked since is
    /// skipped: the partition's new owner re-reads from the last commit
    /// (duplicates, never a gap).
    fn flush_durable(&mut self, now: tokio::time::Instant) -> anyhow::Result<()> {
        let flushed = self.durable.flush(&StoreOn(&self.consumer), now)?;
        for (topic, partition, offset) in flushed.revoked {
            tracing::warn!(
                topic,
                partition,
                offset,
                "Kafka partition was revoked before its offset could be stored; leaving the \
                 records to the partition's new owner"
            );
        }
        Ok(())
    }

    /// [`Self::flush_durable`] where its failure must not fail the caller:
    /// logged and counted, and the offsets are tried again later.
    fn flush_durable_logged(&mut self) -> bool {
        match self.flush_durable(tokio::time::Instant::now()) {
            Ok(()) => true,
            Err(err) => {
                tracing::error!(error = ?err, "failed to store or commit durable Kafka offsets; retrying");
                metrics::counter!(
                    ds_runtime::metrics::metric_name("movement_relay_errors_total"),
                    "operation" => "commit_offsets"
                )
                .increment(1);
                false
            }
        }
    }

    /// The next record from Kafka, committing held offsets as they become
    /// durable while it waits: on a quiet feed nothing else would.
    async fn recv_flushing(&mut self) -> anyhow::Result<ReceivedRecord> {
        /// What woke the wait.
        enum Woke {
            Record(anyhow::Result<ReceivedRecord>),
            Due,
        }
        let mut backoff_until = None;
        loop {
            let wake_at = match (self.durable.next_due(), backoff_until) {
                (None, _) => return self.progress.idle(self.consumer.recv()).await,
                (Some(due), None) => due,
                (Some(due), Some(until)) => due.max(until),
            };
            let woke = tokio::select! {
                biased;
                record = self.progress.idle(self.consumer.recv()) => Woke::Record(record),
                () = tokio::time::sleep_until(wake_at) => Woke::Due,
            };
            match woke {
                Woke::Record(record) => return record,
                Woke::Due => {
                    backoff_until = (!self.flush_durable_logged())
                        .then(|| tokio::time::Instant::now() + FLUSH_RETRY_BACKOFF);
                }
            }
        }
    }

    /// Pauses fetching on this consumer's CURRENT partition assignment --
    /// best-effort, logged rather than propagated, since a failure here
    /// should not itself abort the retry it's meant to protect (worst case
    /// without it: the keepalive poll receives new records, which
    /// `pending_retry` queues up to `MAX_PENDING_RETRY`).
    fn pause_partitions(&self, assignment: &[TopicPartition]) {
        if let Err(err) = self.consumer.pause(assignment) {
            tracing::warn!(error = ?err, "failed to pause Kafka partitions for a Redis retry; a new message could race the retained batch");
        }
    }

    fn pause_assigned_partitions(&self) {
        match self.consumer.assignment() {
            Ok(assignment) => self.pause_partitions(&assignment),
            Err(err) => {
                tracing::warn!(error = ?err, "failed to read Kafka partition assignment to pause for a Redis retry");
            }
        }
    }

    /// Ends the retry window once nothing is left to redeliver: resumes
    /// fetching on the current assignment -- same best-effort posture as
    /// `pause_partitions`: a failure here means this consumer stays paused
    /// (a stall, caught by the existing stream-lag alerting) rather than
    /// something worse.
    fn resume_if_drained(&mut self) {
        if !self.paused || !self.pending_retry.is_empty() {
            return;
        }
        match self.consumer.assignment() {
            Ok(assignment) => {
                if let Err(err) = self.consumer.resume(&assignment) {
                    tracing::warn!(error = ?err, "failed to resume Kafka partitions after a Redis retry");
                }
            }
            Err(err) => {
                tracing::warn!(error = ?err, "failed to read Kafka partition assignment to resume after a Redis retry");
            }
        }
        self.paused = false;
    }

    /// Run after every keepalive poll, which is where rebalance callbacks
    /// are served:
    ///
    /// - drops retained records on partitions this consumer no longer owns.
    ///   Their offsets can no longer be stored (librdkafka refuses with
    ///   `__STATE`), which used to fail `commit`, re-retain the batch and
    ///   loop forever; the partition's new owner re-reads them from the
    ///   last committed offset, so dropping them here loses nothing.
    /// - re-pauses the current assignment, so a partition newly assigned
    ///   mid-retry (which librdkafka starts fetching unpaused) cannot feed
    ///   the keepalive poll.
    fn reconcile_assignment(&mut self) {
        let assignment = match self.consumer.assignment() {
            Ok(assignment) => assignment,
            Err(err) => {
                tracing::warn!(error = ?err, "failed to read Kafka partition assignment during a Redis retry; keeping retained records");
                return;
            }
        };
        let before = self.pending_retry.len();
        self.pending_retry
            .retain(|record| is_assigned(&assignment, &record.offset.0, record.offset.1));
        let dropped = before - self.pending_retry.len();
        if dropped > 0 {
            tracing::warn!(
                dropped,
                "Kafka partitions were revoked during a Redis retry; dropping their retained \
                 records, which the partitions' new owner redelivers from the committed offset"
            );
        }
        if self.paused && !self.pending_retry.is_empty() {
            self.pause_partitions(&assignment);
        }
    }

    /// The keepalive `recv()` made while redelivering a retained batch. See
    /// `next_batch`.
    async fn keepalive_poll(&mut self) {
        if self.pending_retry.len() >= MAX_PENDING_RETRY {
            tracing::warn!(
                queued = self.pending_retry.len(),
                "skipping the keepalive Kafka poll during a Redis retry: the retry queue is full"
            );
            return;
        }
        match tokio::time::timeout(KEEPALIVE_POLL_TIMEOUT, self.consumer.recv()).await {
            Ok(Ok(message)) => {
                let offset = (message.topic, message.partition, message.offset);
                match message.payload {
                    Some(payload) => {
                        let payload = String::from_utf8_lossy(&payload).into_owned();
                        tracing::warn!(
                            ?offset,
                            "keepalive Kafka poll during a Redis retry received a message despite \
                             the pause (buffered before the pause took effect, or from a partition \
                             assigned since); queuing it behind the retained batch rather than \
                             dropping it"
                        );
                        self.pending_retry.push_back(PendingRecord {
                            batch: vec![payload],
                            offset,
                        });
                    }
                    None => {
                        tracing::error!(
                            ?offset,
                            "keepalive Kafka poll during a Redis retry received a message with \
                             an empty payload; dropping it (same as an ordinary empty-payload \
                             message, which `next_batch`'s normal path treats as unrecoverable)"
                        );
                    }
                }
            }
            Ok(Err(err)) => {
                tracing::warn!(error = ?err, "keepalive Kafka poll during a Redis retry failed; will retry next cycle");
            }
            Err(_timeout_elapsed) => {
                // Expected common case: partitions are paused, so there is
                // nothing to receive. The `recv()` call above still ran and
                // touched librdkafka's queue poll before this timeout fired,
                // which is all this keepalive needs to do.
            }
        }
    }
}

/// `DurableOffsets::flush`'s view of a consumer. A store refused because
/// the partition is no longer assigned (librdkafka's `__STATE`) is a
/// revocation, not an error.
struct StoreOn<'a, C>(&'a C);

impl<C: ConsumerOps> durable_offsets::OffsetSink for StoreOn<'_, C> {
    type Error = anyhow::Error;

    fn store(&self, (topic, partition, offset): &durable_offsets::Offset) -> anyhow::Result<bool> {
        match self.0.store_offset(topic, *partition, *offset) {
            Ok(()) => Ok(true),
            Err(err) => match self.0.assignment() {
                Ok(assignment) if !is_assigned(&assignment, topic, *partition) => Ok(false),
                _ => Err(err),
            },
        }
    }

    fn commit(&self) -> anyhow::Result<()> {
        self.0.commit_stored()
    }
}

fn is_assigned(assignment: &[TopicPartition], topic: &str, partition: i32) -> bool {
    assignment
        .iter()
        .any(|(t, p)| t == topic && *p == partition)
}

#[async_trait]
impl<C: ConsumerOps> RawKafkaSource for KafkaRawSource<C> {
    async fn next_batch(&mut self) -> anyhow::Result<Vec<String>> {
        // Held offsets that have become durable go out first, on every
        // path (a long Redis retry included).
        if self.durable.next_due().is_some() {
            self.flush_durable_logged();
        }
        // A previously-received batch whose downstream write failed is
        // re-delivered before anything new is fetched: a real `recv()` here
        // would advance the fetch position past it and overwrite
        // `last_received`, which is exactly how such a record used to be
        // dropped.
        if !self.pending_retry.is_empty() {
            // M5 (Repeater Signal review): this branch used to return
            // immediately, never touching `consumer.recv()` at all, so
            // across a Redis outage longer than `max.poll.interval.ms`
            // (`MAX_POLL_INTERVAL_MS`) librdkafka's liveness check went
            // unserviced and triggered a consumer-group rebalance for no
            // Kafka-related reason. The keepalive poll services it; with
            // partitions paused it returns nothing in the common case (see
            // `keepalive_poll` for the rare record it does catch).
            //
            // Rebalance callbacks run inside that poll, so the assignment
            // is reconciled straight after it: records on revoked
            // partitions are dropped, newly assigned ones are paused.
            self.keepalive_poll().await;
            self.reconcile_assignment();
            if let Some(record) = self.pending_retry.pop_front() {
                self.last_received = Some(record.offset);
                return Ok(record.batch);
            }
            // Every retained record was on a revoked partition: the retry
            // is over, so resume and fetch normally.
            self.resume_if_drained();
        }
        let message = self.recv_flushing().await?;
        let payload = message
            .payload
            .ok_or_else(|| anyhow::anyhow!("empty Kafka message payload"))?;
        let batch = String::from_utf8_lossy(&payload).into_owned();
        self.last_received = Some((message.topic, message.partition, message.offset));
        Ok(vec![batch])
    }

    #[expect(
        clippy::expect_used,
        reason = "the invariant is established just above; the expect message names it"
    )]
    fn retain_for_retry(&mut self, batch: Vec<String>) {
        let offset = self
            .last_received
            .take()
            .expect("retain_for_retry is only ever called with a batch next_batch just returned, and next_batch always records that batch's offset in last_received before returning it");
        self.pending_retry
            .push_front(PendingRecord { batch, offset });
        if !self.paused {
            self.pause_assigned_partitions();
            self.paused = true;
        }
    }

    /// Confirms `last_received` as published in full. Its offset is not
    /// stored straight away: it is held in `durable` until its `XADD`s are
    /// at least `--kafka-commit-delay-secs` old, so a hard Redis crash
    /// within the AOF's fsync window cannot lose records Kafka already
    /// counts as consumed (`durable_offsets`). Held offsets are stored and
    /// committed by `flush_durable`, here and while `next_batch` waits.
    ///
    /// Offsets are stored AS GIVEN, which is correct: rust-rdkafka 0.39's
    /// `Consumer::store_offset` calls the legacy
    /// `rd_kafka_offset_store(rkt, partition, offset)`, which itself stores
    /// `offset + 1` (librdkafka `rdkafka_offset.c`:
    /// `RD_KAFKA_FETCH_POS(offset + 1, -1)`), i.e. the next offset to
    /// consume. Only `rd_kafka_offsets_store` (`store_offsets`, a TPL)
    /// expects the caller to add 1 itself.
    ///
    /// The offsets already due are flushed BEFORE this record is
    /// confirmed, and a failure there is returned with `last_received`
    /// untouched, so a store that keeps failing still surfaces as
    /// `Cycle::CommitFailed` (no liveness beat) with the record handed
    /// back, as before. Once confirmed, a failure only delays its commit.
    ///
    /// A held offset whose partition is revoked by a rebalance before it is
    /// stored is dropped at the flush: the partition's new owner redelivers
    /// the records from the committed offset, a duplicate the at-least-once
    /// stream already tolerates.
    async fn commit(&mut self) -> anyhow::Result<()> {
        let now = tokio::time::Instant::now();
        self.flush_durable(now)?;
        let Some(received) = self.last_received.take() else {
            return Ok(());
        };
        self.durable.written(vec![received], now);
        // Only safe to resume once nothing is left awaiting redelivery --
        // `pending_retry` can still hold a keepalive-caught message even
        // after the originally retained batch commits (see `next_batch`'s
        // own doc).
        self.resume_if_drained();
        // With no delay configured the offset is due now.
        if self.durable.delay().is_zero() {
            self.flush_durable_logged();
        }
        Ok(())
    }

    /// See the trait. Dropping the consumer closes it: rust-rdkafka's
    /// `BaseConsumer` drop closes the consumer queue and polls until
    /// librdkafka reports it closed, which revokes the assignment and sends
    /// the `LeaveGroup`, so the group rebalances now rather than after
    /// `session.timeout.ms`. Records in `pending_retry` and an abandoned
    /// in-flight record were never stored, so they are not committed: the
    /// next owner re-reads them (duplicates at worst, never a gap).
    fn close(mut self) -> anyhow::Result<()> {
        // Held offsets are of records published in full: wait (bounded)
        // until they are durable, then store them. Any not durable by then
        // stay uncommitted and are re-read after the restart.
        if let Some(last_due) = self.durable.last_due() {
            let wait = last_due.saturating_duration_since(tokio::time::Instant::now());
            if wait > CLOSE_DURABILITY_WAIT_MAX {
                tracing::warn!(
                    held = self.durable.len(),
                    wait_secs = wait.as_secs(),
                    "held Kafka offsets will not be durable within the close budget; committing \
                     only those that are, the rest are re-read after the restart"
                );
            }
            std::thread::sleep(wait.min(CLOSE_DURABILITY_WAIT_MAX));
        }
        if let Err(err) = self.flush_durable(tokio::time::Instant::now()) {
            tracing::error!(error = ?err, "failed to store the durable Kafka offsets at shutdown; their records are re-read after the restart");
        }
        if !self.pending_retry.is_empty() {
            tracing::warn!(
                retained = self.pending_retry.len(),
                "closing with records still awaiting redelivery; their offsets are not \
                 committed, so they are re-read after the restart"
            );
        }
        let committed = self.consumer.commit_stored_sync();
        if let Err(err) = &committed {
            tracing::error!(error = ?err, "final synchronous Kafka offset commit failed; the records since the last commit are re-read after the restart");
        }
        drop(self.consumer);
        committed
    }
}

#[cfg(test)]
fn test_config() -> Config {
    Config {
        kafka: ds_runtime::service_args::KafkaConnectionArgs {
            kafka_brokers: "kafka.example:9094".to_string(),
            kafka_topic: "test-topic".to_string(),
            kafka_sasl_username: "user".to_string(),
            kafka_sasl_password: "pass".to_string(),
            kafka_sasl_mechanism: "PLAIN".to_string(),
        },
        kafka_consumer_group: "test-group".to_string(),
        kafka_auto_offset_reset: "earliest".to_string(),
        redis_url: "redis://localhost:6379".to_string(),
        redis_password: None,
        redis_username: None,
        health_bind_url: "0.0.0.0:8083".to_string(),
        progress_stall_secs: 900,
        metrics_port: 9094,
        metrics_enabled: false,
        heartbeat: heartbeat::HeartbeatArgs {
            heartbeat_interval_secs: 0,
        },
        stream_lag_poll_secs: 30,
        movement_stream_maxlen: crate::config::DEFAULT_STREAM_MAXLEN,
        movement_consumer_groups: Vec::new(),
        deadletter_max_age_secs: crate::deadletter::MAX_DEADLETTER_AGE_SECS,
        kafka_commit_delay_secs: durable_offsets::DEFAULT_DELAY_SECS,
    }
}

/// The lag gauge needs librdkafka's statistics callback, which is off
/// unless `statistics.interval.ms` is set.
#[test]
fn statistics_are_enabled_for_the_lag_gauge() {
    assert_eq!(
        KafkaRawSource::client_config(&test_config()).get("statistics.interval.ms"),
        Some(crate::kafka_metrics::STATISTICS_INTERVAL_MS)
    );
}

/// A lost group offset must replay from the earliest retained message, not
/// skip to librdkafka's default `latest`; the override reaches librdkafka.
#[test]
fn auto_offset_reset_is_set_explicitly_from_the_config() {
    let mut config = test_config();
    assert_eq!(
        KafkaRawSource::client_config(&config).get("auto.offset.reset"),
        Some("earliest")
    );
    config.kafka_auto_offset_reset = "latest".to_string();
    assert_eq!(
        KafkaRawSource::client_config(&config).get("auto.offset.reset"),
        Some("latest")
    );
}

/// Regression test for the Signal Box Audit's "no poll-interval override"
/// finding: no `max.poll.interval.ms` override meant this consumer relied
/// entirely on librdkafka's stock `300_000ms` default, which
/// `MAX_POLL_INTERVAL_MS`'s own doc comment shows a single slow-downstream
/// batch can plausibly exceed.
#[test]
#[expect(
    clippy::items_after_statements,
    reason = "a local type or import sits next to its only use"
)]
fn max_poll_interval_is_configured_with_headroom_over_the_librdkafka_default() {
    let config = test_config();
    let client_config = KafkaRawSource::client_config(&config);

    assert_eq!(
        client_config.get("max.poll.interval.ms"),
        Some(MAX_POLL_INTERVAL_MS),
        "must be set explicitly, not left to librdkafka's 300_000ms default"
    );

    let configured_ms: u64 = client_config
        .get("max.poll.interval.ms")
        .unwrap()
        .parse()
        .unwrap();
    const LIBRDKAFKA_DEFAULT_MS: u64 = 300_000;
    assert!(
        configured_ms > LIBRDKAFKA_DEFAULT_MS,
        "the override must be more generous than the default it replaces"
    );
}

/// Test double modelling librdkafka's real position semantics, not a
/// forgiving abstraction over them: every `next_batch` that actually
/// fetches advances an internal fetch position by one record and
/// OVERWRITES `last_received`, and `commit` stores only whatever
/// `last_received` currently holds. That is what makes the
/// dropped-record failure this fake is used to test reproducible at all --
/// a `run_cycle` that fails a downstream write and does not hand its batch
/// back will see the next cycle fetch record N+1 and then commit N+1's
/// offset, silently skipping N.
#[cfg(test)]
pub(crate) struct FakeRawSource {
    /// Records not yet fetched, in offset order -- one element per Kafka
    /// record. An empty element models a poll that returned nothing.
    batches: VecDeque<Vec<String>>,
    /// The offset the next fetched record will carry.
    next_offset: i64,
    /// Offset of the most recently fetched record, cleared by a successful
    /// `commit` -- the fake's stand-in for `KafkaRawSource::last_received`.
    last_received: Option<i64>,
    pending_retry: Option<Vec<String>>,
    /// When true, the next `commit` call fails (and leaves
    /// `last_received` in place, exactly as the real `store_offset`/
    /// `commit_consumer_state` error path does).
    pub fail_next_commit: bool,
    pub committed_count: usize,
    /// Every offset a successful `commit` stored, in order -- so a test can
    /// assert WHICH record's offset was committed, not merely how many
    /// commits happened.
    pub committed_offsets: Vec<i64>,
}

#[cfg(test)]
impl FakeRawSource {
    pub(crate) fn new(batches: Vec<Vec<String>>) -> Self {
        Self {
            batches: batches.into(),
            next_offset: 0,
            last_received: None,
            pending_retry: None,
            fail_next_commit: false,
            committed_count: 0,
            committed_offsets: Vec::new(),
        }
    }
}

#[cfg(test)]
#[async_trait]
impl RawKafkaSource for FakeRawSource {
    async fn next_batch(&mut self) -> anyhow::Result<Vec<String>> {
        if let Some(batch) = self.pending_retry.take() {
            return Ok(batch);
        }
        let batch = self.batches.pop_front().unwrap_or_default();
        if !batch.is_empty() {
            self.last_received = Some(self.next_offset);
            self.next_offset += 1;
        }
        Ok(batch)
    }

    fn retain_for_retry(&mut self, batch: Vec<String>) {
        self.pending_retry = Some(batch);
    }

    async fn commit(&mut self) -> anyhow::Result<()> {
        if self.fail_next_commit {
            self.fail_next_commit = false;
            return Err(anyhow::anyhow!("simulated offset commit failure"));
        }
        let Some(offset) = self.last_received else {
            return Ok(());
        };
        self.committed_offsets.push(offset);
        self.committed_count += 1;
        self.last_received = None;
        Ok(())
    }

    fn close(self) -> anyhow::Result<()> {
        Ok(())
    }
}

/// Fake librdkafka consumer for `KafkaRawSource`'s own retry logic: models
/// partition assignment, per-partition pausing and fetch positions, a
/// rebalance served inside `recv()` (where librdkafka runs rebalance
/// callbacks), new partitions arriving unpaused, and `store_offset`
/// refusing a partition that is no longer assigned (`__STATE`).
#[cfg(test)]
#[expect(
    clippy::cast_possible_wrap,
    reason = "test code: casts of small known test values"
)]
mod consumer_tests {
    use std::collections::{BTreeMap, HashSet};
    use std::sync::Mutex;

    use super::*;

    #[derive(Default)]
    struct FakeState {
        assignment: Vec<TopicPartition>,
        paused: HashSet<TopicPartition>,
        /// Unread records per partition, in offset order.
        log: BTreeMap<TopicPartition, VecDeque<(i64, String)>>,
        /// Applied at the start of the next `recv()`: the new assignment.
        next_rebalance: Option<Vec<TopicPartition>>,
        /// Models a pause that silently does not take effect.
        pause_is_noop: bool,
        stored: Vec<(String, i32, i64)>,
        /// What shutdown did, in order; shared so a test can read it after
        /// the consumer is dropped.
        journal: std::sync::Arc<Mutex<Vec<String>>>,
    }

    #[derive(Default)]
    struct FakeConsumer(Mutex<FakeState>);

    impl FakeConsumer {
        fn state(&self) -> std::sync::MutexGuard<'_, FakeState> {
            self.0.lock().unwrap()
        }
    }

    /// Dropping the real consumer closes it (leaves the group).
    impl Drop for FakeConsumer {
        fn drop(&mut self) {
            if let Ok(state) = self.0.get_mut() {
                state.journal.lock().unwrap().push("closed".to_string());
            }
        }
    }

    #[async_trait]
    impl ConsumerOps for FakeConsumer {
        async fn recv(&self) -> anyhow::Result<ReceivedRecord> {
            let found = {
                let mut state = self.state();
                if let Some(assignment) = state.next_rebalance.take() {
                    // Revoked partitions lose their pause; new ones start
                    // unpaused, as in librdkafka.
                    state.paused.retain(|tp| assignment.contains(tp));
                    state.assignment = assignment;
                }
                let readable = state
                    .assignment
                    .iter()
                    .find(|tp| {
                        !state.paused.contains(*tp)
                            && state.log.get(*tp).is_some_and(|log| !log.is_empty())
                    })
                    .cloned();
                readable.map(|tp| {
                    let (offset, payload) = state.log.get_mut(&tp).unwrap().pop_front().unwrap();
                    ReceivedRecord {
                        topic: tp.0,
                        partition: tp.1,
                        offset,
                        payload: Some(payload.into_bytes()),
                    }
                })
            };
            match found {
                Some(record) => Ok(record),
                None => std::future::pending().await,
            }
        }

        fn assignment(&self) -> anyhow::Result<Vec<TopicPartition>> {
            Ok(self.state().assignment.clone())
        }

        fn pause(&self, partitions: &[TopicPartition]) -> anyhow::Result<()> {
            let mut state = self.state();
            if !state.pause_is_noop {
                state.paused.extend(partitions.iter().cloned());
            }
            Ok(())
        }

        fn resume(&self, partitions: &[TopicPartition]) -> anyhow::Result<()> {
            let mut state = self.state();
            for tp in partitions {
                state.paused.remove(tp);
            }
            Ok(())
        }

        fn store_offset(&self, topic: &str, partition: i32, offset: i64) -> anyhow::Result<()> {
            let mut state = self.state();
            if !is_assigned(&state.assignment, topic, partition) {
                anyhow::bail!("Local: Erroneous state");
            }
            state.stored.push((topic.to_string(), partition, offset));
            Ok(())
        }

        fn commit_stored(&self) -> anyhow::Result<()> {
            Ok(())
        }

        fn commit_stored_sync(&self) -> anyhow::Result<()> {
            let state = self.state();
            let last = state
                .stored
                .iter()
                .map(|(_, partition, offset)| format!("{partition}@{offset}"))
                .collect::<Vec<_>>()
                .join(",");
            state
                .journal
                .lock()
                .unwrap()
                .push(format!("sync commit [{last}]"));
            Ok(())
        }
    }

    fn tp(partition: i32) -> TopicPartition {
        ("t".to_string(), partition)
    }

    /// A source that commits offsets at once (no durability delay), as the
    /// relay did before it held them.
    fn source_with(
        assignment: Vec<TopicPartition>,
        log: Vec<(TopicPartition, Vec<(i64, &str)>)>,
    ) -> KafkaRawSource<FakeConsumer> {
        source_with_delay(assignment, log, Duration::ZERO)
    }

    fn source_with_delay(
        assignment: Vec<TopicPartition>,
        log: Vec<(TopicPartition, Vec<(i64, &str)>)>,
        commit_delay: Duration,
    ) -> KafkaRawSource<FakeConsumer> {
        let consumer = FakeConsumer::default();
        {
            let mut state = consumer.state();
            state.assignment = assignment;
            for (tp, records) in log {
                state.log.insert(
                    tp,
                    records
                        .into_iter()
                        .map(|(offset, payload)| (offset, payload.to_string()))
                        .collect(),
                );
            }
        }
        KafkaRawSource::with_consumer(
            consumer,
            health_http::Progress::new(Duration::from_secs(900)),
            commit_delay,
        )
    }

    const DELAY: Duration = Duration::from_secs(10);

    /// The loss window: an offset committed the moment its XADD returned
    /// could cover records Redis had not yet fsynced. It is now stored
    /// only once the write is `DELAY` old.
    #[tokio::test(start_paused = true)]
    async fn an_offset_is_stored_only_once_its_writes_are_durable() {
        let mut source =
            source_with_delay(vec![tp(0)], vec![(tp(0), vec![(0, "A"), (1, "B")])], DELAY);

        assert_eq!(source.next_batch().await.unwrap(), vec!["A"]);
        source.commit().await.unwrap();
        assert_eq!(source.consumer.state().stored, [], "held, not stored");
        assert!(source.last_received.is_none(), "confirmed");

        tokio::time::advance(Duration::from_millis(9_999)).await;
        assert_eq!(source.next_batch().await.unwrap(), vec!["B"]);
        assert_eq!(source.consumer.state().stored, [], "not durable yet");
        source.commit().await.unwrap();

        tokio::time::advance(Duration::from_millis(1)).await;
        source.commit().await.unwrap();
        assert_eq!(
            source.consumer.state().stored,
            vec![("t".to_string(), 0, 0)],
            "A is durable; B, written later, is still held"
        );
    }

    /// On a quiet feed nothing calls `commit` again: the wait for the next
    /// record commits the held offsets once they are durable.
    #[tokio::test(start_paused = true)]
    async fn a_quiet_feed_still_commits_held_offsets() {
        let mut source = source_with_delay(vec![tp(0)], vec![(tp(0), vec![(0, "A")])], DELAY);

        assert_eq!(source.next_batch().await.unwrap(), vec!["A"]);
        source.commit().await.unwrap();
        let waited =
            tokio::time::timeout(DELAY + Duration::from_secs(1), source.next_batch()).await;
        assert!(waited.is_err(), "no record arrives");
        assert_eq!(
            source.consumer.state().stored,
            vec![("t".to_string(), 0, 0)]
        );
        assert!(source.durable.is_empty());
    }

    /// A held offset whose partition is revoked before it is durable is
    /// left to the new owner (a re-read), not retried forever.
    #[tokio::test(start_paused = true)]
    async fn a_held_offset_on_a_revoked_partition_is_dropped() {
        let mut source = source_with_delay(
            vec![tp(0), tp(1)],
            vec![(tp(0), vec![(0, "A")]), (tp(1), vec![(4, "B")])],
            DELAY,
        );

        assert_eq!(source.next_batch().await.unwrap(), vec!["A"]);
        source.commit().await.unwrap();
        source.consumer.state().assignment = vec![tp(1)];
        tokio::time::advance(DELAY).await;
        assert_eq!(source.next_batch().await.unwrap(), vec!["B"]);
        assert_eq!(source.consumer.state().stored, []);
        assert!(source.durable.is_empty(), "dropped, not requeued");
    }

    /// Shutdown waits for the held offsets to become durable, then commits
    /// them, so a clean restart does not re-read them.
    #[tokio::test]
    async fn close_waits_for_held_offsets_to_become_durable() {
        let delay = Duration::from_millis(200);
        let mut source = source_with_delay(vec![tp(0)], vec![(tp(0), vec![(0, "A")])], delay);
        let journal = std::sync::Arc::clone(&source.consumer.state().journal);

        assert_eq!(source.next_batch().await.unwrap(), vec!["A"]);
        source.commit().await.unwrap();
        let started = std::time::Instant::now();
        source.close().expect("close");

        assert!(started.elapsed() >= delay / 2, "waited for the delay");
        assert_eq!(
            *journal.lock().unwrap(),
            vec!["sync commit [0@0]".to_string(), "closed".to_string()]
        );
    }

    /// The wedge: a retained record whose partition was revoked used to fail
    /// `store_offset` with `__STATE` on every commit, be re-retained, and
    /// loop forever. Now the commit leaves it to the partition's new owner
    /// and the retry window ends.
    #[tokio::test(start_paused = true)]
    async fn a_record_on_a_partition_revoked_before_commit_is_dropped_not_retried_forever() {
        let mut source = source_with(vec![tp(0)], vec![(tp(0), vec![(0, "A")])]);

        assert_eq!(source.next_batch().await.unwrap(), vec!["A"]);
        source.retain_for_retry(vec!["A".to_string()]);
        assert_eq!(source.next_batch().await.unwrap(), vec!["A"]);

        source.consumer.state().assignment = Vec::new();
        source
            .commit()
            .await
            .expect("a revoked partition must not fail the commit");

        assert_eq!(source.consumer.state().stored, []);
        assert!(source.last_received.is_none());
        assert!(source.pending_retry.is_empty());
        assert!(!source.paused, "the retry window is over");
    }

    /// A rebalance served inside the keepalive poll revokes the retained
    /// record's partition and assigns a new one: the retained record is
    /// dropped (never stored), and the record the keepalive caught on the
    /// new partition is delivered and committed under its own offset.
    #[tokio::test(start_paused = true)]
    async fn a_rebalance_during_a_retry_drops_revoked_records_and_keeps_assigned_ones() {
        let mut source = source_with(
            vec![tp(0)],
            vec![(tp(0), vec![(0, "A")]), (tp(1), vec![(5, "B")])],
        );

        assert_eq!(source.next_batch().await.unwrap(), vec!["A"]);
        source.retain_for_retry(vec!["A".to_string()]);
        source.consumer.state().next_rebalance = Some(vec![tp(1)]);

        assert_eq!(source.next_batch().await.unwrap(), vec!["B"]);
        source.commit().await.unwrap();

        assert_eq!(
            source.consumer.state().stored,
            vec![("t".to_string(), 1, 5)],
            "A's revoked offset is never stored; B's is"
        );
        assert!(!source.paused);
        assert!(source.consumer.state().paused.is_empty(), "resumed");
    }

    /// Every retained record on a revoked partition, and nothing caught by
    /// the keepalive: the retry window ends and the source fetches normally
    /// from the new assignment instead of redelivering a dead record.
    #[tokio::test(start_paused = true)]
    async fn when_every_retained_record_is_revoked_the_source_resumes_fetching() {
        let mut source = source_with(
            vec![tp(0), tp(1)],
            vec![(tp(0), vec![(0, "A")]), (tp(1), vec![(7, "C")])],
        );

        assert_eq!(source.next_batch().await.unwrap(), vec!["A"]);
        source.retain_for_retry(vec!["A".to_string()]);
        assert!(source.consumer.state().paused.contains(&tp(1)));
        // Revoke t0, keep t1 (still paused, so the keepalive finds nothing).
        source.consumer.state().next_rebalance = Some(vec![tp(1)]);

        assert_eq!(
            source.next_batch().await.unwrap(),
            vec!["C"],
            "A is dropped, t1 is resumed, and C is fetched normally"
        );
        assert!(!source.paused);
        assert!(source.pending_retry.is_empty());
        source.commit().await.unwrap();
        assert_eq!(
            source.consumer.state().stored,
            vec![("t".to_string(), 1, 7)]
        );
    }

    /// A partition assigned mid-retry starts unpaused in librdkafka; it must
    /// be paused at the next keepalive so the retry queue stays at the one
    /// record caught before the pause, however long the outage lasts, and
    /// every record is still delivered in per-partition order afterwards.
    #[tokio::test(start_paused = true)]
    async fn a_partition_assigned_mid_retry_is_paused_and_the_queue_does_not_grow() {
        let mut source = source_with(
            vec![tp(0)],
            vec![
                (tp(0), vec![(0, "A")]),
                (tp(1), vec![(0, "B0"), (1, "B1"), (2, "B2")]),
            ],
        );

        assert_eq!(source.next_batch().await.unwrap(), vec!["A"]);
        source.retain_for_retry(vec!["A".to_string()]);
        source.consumer.state().next_rebalance = Some(vec![tp(0), tp(1)]);

        // A long Redis outage: A keeps failing to publish.
        for _ in 0..20 {
            assert_eq!(source.next_batch().await.unwrap(), vec!["A"]);
            source.retain_for_retry(vec!["A".to_string()]);
            assert!(source.consumer.state().paused.contains(&tp(1)));
        }
        assert_eq!(
            source.pending_retry.len(),
            2,
            "A plus only B0, caught before the new partition was paused"
        );

        // Redis is back.
        for expected in ["A", "B0", "B1", "B2"] {
            assert_eq!(source.next_batch().await.unwrap(), vec![expected]);
            source.commit().await.unwrap();
        }
        assert_eq!(
            source.consumer.state().stored,
            vec![
                ("t".to_string(), 0, 0),
                ("t".to_string(), 1, 0),
                ("t".to_string(), 1, 1),
                ("t".to_string(), 1, 2),
            ]
        );
    }

    /// Even if pausing silently does nothing, the keepalive queue is
    /// bounded: at the cap the keepalive poll is skipped rather than
    /// receiving (and having to drop) another record.
    #[tokio::test(start_paused = true)]
    async fn the_keepalive_queue_is_bounded_even_if_pausing_fails() {
        let many: VecDeque<(i64, String)> = (0..2 * MAX_PENDING_RETRY as i64)
            .map(|offset| (offset, format!("B{offset}")))
            .collect();
        let mut source = source_with(vec![tp(0), tp(1)], vec![(tp(0), vec![(0, "A")])]);
        {
            let mut state = source.consumer.state();
            state.pause_is_noop = true;
            state.log.insert(tp(1), many);
        }

        assert_eq!(source.next_batch().await.unwrap(), vec!["A"]);
        source.retain_for_retry(vec!["A".to_string()]);
        for _ in 0..(MAX_PENDING_RETRY + 50) {
            let batch = source.next_batch().await.unwrap();
            source.retain_for_retry(batch);
            assert!(source.pending_retry.len() <= MAX_PENDING_RETRY);
        }
        assert_eq!(source.pending_retry.len(), MAX_PENDING_RETRY);
        assert_eq!(
            source.pending_retry.front().unwrap().batch,
            vec!["A"],
            "still redelivering the original record first"
        );
    }

    /// Shutdown commits synchronously what was stored -- the published
    /// record, not the retained one whose XADD failed -- and only then
    /// closes the consumer.
    #[tokio::test(start_paused = true)]
    async fn close_commits_stored_offsets_synchronously_then_leaves_the_group() {
        let mut source = source_with(vec![tp(0)], vec![(tp(0), vec![(0, "A"), (1, "B")])]);
        let journal = std::sync::Arc::clone(&source.consumer.state().journal);

        assert_eq!(source.next_batch().await.unwrap(), vec!["A"]);
        source.commit().await.unwrap();
        assert_eq!(source.next_batch().await.unwrap(), vec!["B"]);
        source.retain_for_retry(vec!["B".to_string()]);

        source.close().expect("close");

        assert_eq!(
            *journal.lock().unwrap(),
            vec!["sync commit [0@0]".to_string(), "closed".to_string()],
            "B was never published, so its offset is not committed"
        );
    }

    /// A record received but not yet published (shutdown abandoned it) has
    /// no stored offset either.
    #[tokio::test(start_paused = true)]
    async fn close_does_not_commit_a_record_in_flight() {
        let mut source = source_with(vec![tp(0)], vec![(tp(0), vec![(0, "A")])]);
        let journal = std::sync::Arc::clone(&source.consumer.state().journal);

        assert_eq!(source.next_batch().await.unwrap(), vec!["A"]);
        source.close().expect("close");

        assert_eq!(
            *journal.lock().unwrap(),
            vec!["sync commit []".to_string(), "closed".to_string()]
        );
    }
}
