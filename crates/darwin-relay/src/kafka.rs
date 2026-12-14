//! The Kafka side: a librdkafka consumer on the Push Port topic(s)
//! (`DARWIN_TOPICS`, else `KAFKA_TOPIC`: one subscription, one group), in
//! the same shape as movement-relay's (SASL, the RDM-issued group, manual
//! offset store and commit, readiness from the partition assignment), plus
//! a consumer-lag gauge from librdkafka's statistics.
//!
//! Offsets are committed only after the batch holding their records is in
//! Redis ([`crate::relay`]), and then only once that write is
//! `--kafka-commit-delay-secs` old, so durable in the AOF
//! (`durable_offsets`). A crash or restart re-reads the records of the
//! batch in flight and of the batches still held; their rows are
//! idempotent (Darwin timestamp guards in the writer).

use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use durable_offsets::DurableOffsets;
use rdkafka::config::RDKafkaLogLevel;
use rdkafka::consumer::{BaseConsumer, Consumer, ConsumerContext, Rebalance, StreamConsumer};
use rdkafka::message::Message;
use rdkafka::{ClientConfig, ClientContext, Offset, Statistics, TopicPartitionList};
use tokio::sync::Notify;

use crate::config::Config;
use crate::metrics;
use crate::watchdog;

/// One record, owned.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Record {
    pub topic: String,
    pub partition: i32,
    pub offset: i64,
    /// The record's Kafka timestamp (milliseconds since the epoch), when
    /// the broker gives one. Part of the batch key
    /// ([`crate::relay`]): it tells a recreated topic's offsets from the
    /// old topic's.
    pub timestamp_ms: Option<i64>,
    pub payload: Vec<u8>,
}

/// What [`crate::relay`] needs of a consumer; a fake in its tests.
#[async_trait]
pub(crate) trait RecordSource: Send {
    /// The next record; `None` if none arrives within `timeout`.
    async fn recv(&mut self, timeout: Option<Duration>) -> anyhow::Result<Option<Record>>;
    /// Marks `offsets` as processed: each is stored (the commit is
    /// `offset + 1`) and committed once the batch's write is durable. A
    /// partition revoked in the meantime is skipped: its new owner re-reads
    /// from the last commit.
    fn commit(&mut self, offsets: &[(String, i32, i64)]) -> anyhow::Result<()>;
}

/// Readiness from the partition assignment (movement-relay's rule), the
/// lag gauge from librdkafka's statistics, and offset-reset detection
/// ([`metrics::OFFSET_RESETS`]): after each assignment, the partitions with
/// no committed offset; from librdkafka's log, a reset after an error.
pub(crate) struct RelayContext {
    pub ready: health_http::ConnectionState,
    /// `auto.offset.reset`, for the reset log lines.
    pub auto_offset_reset: String,
}

/// How long the committed-offset lookup after an assignment may block the
/// poll it runs in (once per rebalance).
const COMMITTED_LOOKUP_TIMEOUT: Duration = Duration::from_secs(10);

/// Whether a librdkafka log line is a partition's position being reset
/// after an error (`rd_kafka_offset_reset`, facility `OFFSET`, logged at
/// warning level; a reset for "no committed offset" is only debug-logged,
/// which is why assignments are checked as well).
fn is_offset_reset_log(fac: &str, message: &str) -> bool {
    fac == "OFFSET" && message.contains(": offset reset (")
}

/// The topic a librdkafka offset log line is about: its message starts
/// `<topic> [<partition>]: ...`.
fn topic_of_offset_log(message: &str) -> Option<&str> {
    message.split_once(" [").map(|(topic, _)| topic)
}

/// The `(topic, partition)`s in `committed` (an `OffsetFetch` answer) that
/// have no committed offset, so `auto.offset.reset` decides where they
/// start. A topic the group has never read (a newly added one) is wholly
/// in this list.
fn partitions_without_committed_offset(committed: &TopicPartitionList) -> Vec<(String, i32)> {
    committed
        .elements()
        .iter()
        .filter(|elem| elem.offset() == Offset::Invalid)
        .map(|elem| (elem.topic().to_owned(), elem.partition()))
        .collect()
}

impl RelayContext {
    /// Counts and logs the newly assigned partitions that have no committed
    /// offset. A failed lookup is logged and counted as an error, not as a
    /// reset.
    fn check_committed_offsets(
        &self,
        consumer: &BaseConsumer<Self>,
        assigned: &TopicPartitionList,
    ) {
        match consumer.committed_offsets(assigned.clone(), COMMITTED_LOOKUP_TIMEOUT) {
            Ok(committed) => {
                let missing = partitions_without_committed_offset(&committed);
                if !missing.is_empty() {
                    let mut per_topic: std::collections::BTreeMap<&str, usize> =
                        std::collections::BTreeMap::new();
                    for (topic, _) in &missing {
                        *per_topic.entry(topic).or_default() += 1;
                    }
                    for (topic, count) in per_topic {
                        metrics::offset_resets(
                            metrics::RESET_NO_COMMITTED_OFFSET,
                            Some(topic),
                            count,
                        );
                    }
                    tracing::error!(
                        partitions = ?missing,
                        auto_offset_reset = %self.auto_offset_reset,
                        "darwin-relay: assigned Kafka partitions have no committed offset for the \
                         group; they start where auto.offset.reset says (with latest, everything \
                         before now is skipped)"
                    );
                }
            }
            Err(err) => {
                tracing::warn!(error = ?err, "darwin-relay: could not read the committed offsets of the assigned partitions");
                metrics::error("committed_offsets");
            }
        }
    }
}

impl ClientContext for RelayContext {
    fn stats(&self, statistics: Statistics) {
        watchdog::record_stats(&statistics);
        let mut total_lag: Option<i64> = None;
        for (name, topic) in &statistics.topics {
            for (partition, stats) in &topic.partitions {
                // -1 is librdkafka's internal UA partition; a lag of -1 is
                // "not known yet".
                if *partition >= 0 && stats.consumer_lag >= 0 {
                    metrics::set_consumer_lag(name, *partition, stats.consumer_lag);
                    total_lag = Some(total_lag.unwrap_or(0).saturating_add(stats.consumer_lag));
                }
            }
        }
        // The heartbeat's lag: the sum over the partitions, when any is known.
        if let Some(total) = total_lag {
            heartbeat::set_lag(total);
        }
    }

    /// librdkafka's log, to tracing (target `librdkafka`, as rust-rdkafka's
    /// default does through `log`), counting offset resets on the way.
    fn log(&self, level: RDKafkaLogLevel, fac: &str, log_message: &str) {
        if is_offset_reset_log(fac, log_message) {
            metrics::offset_resets(
                metrics::RESET_AFTER_ERROR,
                topic_of_offset_log(log_message),
                1,
            );
            tracing::error!(
                target: "librdkafka",
                auto_offset_reset = %self.auto_offset_reset,
                "librdkafka: {fac} {log_message}"
            );
            return;
        }
        match level {
            RDKafkaLogLevel::Emerg
            | RDKafkaLogLevel::Alert
            | RDKafkaLogLevel::Critical
            | RDKafkaLogLevel::Error => {
                tracing::error!(target: "librdkafka", "librdkafka: {fac} {log_message}");
            }
            RDKafkaLogLevel::Warning => {
                tracing::warn!(target: "librdkafka", "librdkafka: {fac} {log_message}");
            }
            RDKafkaLogLevel::Notice | RDKafkaLogLevel::Info => {
                tracing::info!(target: "librdkafka", "librdkafka: {fac} {log_message}");
            }
            RDKafkaLogLevel::Debug => {
                tracing::debug!(target: "librdkafka", "librdkafka: {fac} {log_message}");
            }
        }
    }
}

impl ConsumerContext for RelayContext {
    fn post_rebalance(&self, consumer: &BaseConsumer<Self>, rebalance: &Rebalance<'_>) {
        match rebalance {
            Rebalance::Assign(partitions) if !partitions.elements().is_empty() => {
                health_http::set_connected(&self.ready, metrics::READY, true);
                tracing::info!(
                    partitions = partitions.elements().len(),
                    "darwin-relay: Kafka partitions assigned; ready"
                );
                self.check_committed_offsets(consumer, partitions);
            }
            Rebalance::Revoke(_) => {
                health_http::set_connected(&self.ready, metrics::READY, false);
                tracing::warn!("darwin-relay: Kafka partitions revoked; not ready");
            }
            Rebalance::Error(err) => {
                health_http::set_connected(&self.ready, metrics::READY, false);
                tracing::error!(error = ?err, "darwin-relay: Kafka rebalance error; not ready");
            }
            Rebalance::Assign(_) => {}
        }
    }
}

/// librdkafka's `max.poll.interval.ms`: a batch waits for its Redis write
/// before the next poll, and the producer retries a Redis outage for as
/// long as it lasts. Past this the group reassigns the partitions and the
/// records are re-read from the last commit, which is safe.
const MAX_POLL_INTERVAL_MS: &str = "900000";
/// How often librdkafka reports statistics (the lag gauge).
const STATISTICS_INTERVAL_MS: &str = "30000";

/// The client settings, split out so they are testable without a broker.
pub(crate) fn client_config(config: &Config) -> anyhow::Result<ClientConfig> {
    if !config
        .kafka_security_protocol
        .trim()
        .eq_ignore_ascii_case("SASL_SSL")
    {
        anyhow::ensure!(
            config.kafka_allow_insecure_protocol,
            "KAFKA_SECURITY_PROTOCOL is {:?}, not SASL_SSL: refusing to send the SASL \
             credentials and the feed without TLS (set KAFKA_ALLOW_INSECURE_PROTOCOL=true \
             to allow it, for a local broker only)",
            config.kafka_security_protocol
        );
        tracing::warn!(
            protocol = %config.kafka_security_protocol,
            "KAFKA_ALLOW_INSECURE_PROTOCOL is set: connecting without SASL_SSL"
        );
    }
    let mut client = ClientConfig::new();
    client
        .set("bootstrap.servers", &config.kafka_brokers)
        .set("group.id", &config.kafka_consumer_group)
        .set("security.protocol", &config.kafka_security_protocol)
        .set("enable.auto.commit", "false")
        .set("enable.auto.offset.store", "false")
        .set("max.poll.interval.ms", MAX_POLL_INTERVAL_MS)
        .set("statistics.interval.ms", STATISTICS_INTERVAL_MS)
        .set("auto.offset.reset", &config.kafka_auto_offset_reset);
    if config
        .kafka_security_protocol
        .to_ascii_uppercase()
        .starts_with("SASL")
    {
        let (username, password) = config.sasl_credentials().ok_or_else(|| {
            anyhow::anyhow!(
                "KAFKA_SECURITY_PROTOCOL is {} but no SASL user name and password are set \
                 (KAFKA_SASL_USERNAME/KAFKA_SASL_PASSWORD, or KAFKA_SASL_JAAS_CONFIG)",
                config.kafka_security_protocol
            )
        })?;
        client
            .set("sasl.mechanisms", &config.kafka_sasl_mechanism)
            .set("sasl.username", username)
            .set("sasl.password", password.expose());
    }
    Ok(client)
}

/// Subscribes a new consumer to the topics.
fn create_consumer(
    client: &ClientConfig,
    topics: &[String],
    auto_offset_reset: &str,
    ready: &health_http::ConnectionState,
) -> Result<StreamConsumer<RelayContext>, rdkafka::error::KafkaError> {
    let consumer: StreamConsumer<RelayContext> = client.create_with_context(RelayContext {
        ready: ready.clone(),
        auto_offset_reset: auto_offset_reset.to_owned(),
    })?;
    consumer.subscribe(&topics.iter().map(String::as_str).collect::<Vec<_>>())?;
    Ok(consumer)
}

/// Sleeps until `at`, or for ever when there is none.
async fn sleep_until_opt(at: Option<tokio::time::Instant>) {
    match at {
        Some(at) => tokio::time::sleep_until(at).await,
        None => std::future::pending().await,
    }
}

pub(crate) struct KafkaSource {
    /// `None` only while a rebuild (stall watchdog) has no new consumer
    /// yet; the next receive tries again.
    consumer: Option<StreamConsumer<RelayContext>>,
    progress: health_http::Progress,
    /// Offsets of published batches, held until the writes are durable.
    durable: DurableOffsets,
    /// What a rebuild needs to create the consumer again: the same
    /// settings, so the same group and committed offsets.
    client: ClientConfig,
    topics: Vec<String>,
    auto_offset_reset: String,
    ready: health_http::ConnectionState,
    commit_delay: Duration,
    /// Signalled by the stall watchdog to ask for a rebuild.
    rebuild: Arc<Notify>,
}

/// The longest a rebuild waits for the old consumer to commit and close
/// (a wedged one may never).
const REBUILD_CLOSE_MAX: Duration = Duration::from_secs(30);

/// What ended one wait in [`KafkaSource::recv_idle`].
enum Wake {
    Message(Result<rdkafka::message::OwnedMessage, rdkafka::error::KafkaError>),
    FlushDue,
    Rebuild,
}

/// How long the wait for a batch's first record backs off after a failed
/// store or commit of held offsets.
const FLUSH_RETRY_BACKOFF: Duration = Duration::from_secs(1);

/// The longest [`KafkaSource::finish`] waits for held offsets to become
/// durable.
const FINISH_WAIT_MAX: Duration = Duration::from_secs(15);

/// `DurableOffsets::flush`'s view of the consumer: a partition no longer
/// assigned is skipped.
struct StoreOn<'a>(&'a StreamConsumer<RelayContext>);

impl durable_offsets::OffsetSink for StoreOn<'_> {
    type Error = anyhow::Error;

    fn store(&self, (topic, partition, offset): &durable_offsets::Offset) -> anyhow::Result<bool> {
        let assigned = self
            .0
            .assignment()?
            .elements()
            .iter()
            .any(|e| e.topic() == topic && e.partition() == *partition);
        if !assigned {
            return Ok(false);
        }
        self.0.store_offset(topic, *partition, *offset)?;
        Ok(true)
    }

    fn commit(&self) -> anyhow::Result<()> {
        Ok(self
            .0
            .commit_consumer_state(rdkafka::consumer::CommitMode::Async)?)
    }
}

impl KafkaSource {
    pub(crate) fn connect(
        config: &Config,
        ready: health_http::ConnectionState,
        progress: health_http::Progress,
        rebuild: Arc<Notify>,
    ) -> anyhow::Result<Self> {
        let client = client_config(config)?;
        let topics = config.topics()?;
        let consumer = create_consumer(&client, &topics, &config.kafka_auto_offset_reset, &ready)?;
        let commit_delay = Duration::from_secs(config.kafka_commit_delay_secs);
        Ok(Self {
            consumer: Some(consumer),
            progress,
            durable: DurableOffsets::new(commit_delay),
            client,
            topics,
            auto_offset_reset: config.kafka_auto_offset_reset.clone(),
            ready,
            commit_delay,
            rebuild,
        })
    }

    /// The consumer, creating it again first if a rebuild left none.
    fn consumer(&mut self) -> Result<&StreamConsumer<RelayContext>, rdkafka::error::KafkaError> {
        if self.consumer.is_none() {
            self.consumer = Some(create_consumer(
                &self.client,
                &self.topics,
                &self.auto_offset_reset,
                &self.ready,
            )?);
        }
        self.consumer
            .as_ref()
            .ok_or_else(|| rdkafka::error::KafkaError::ClientCreation("no consumer".to_owned()))
    }

    /// Destroys the consumer and creates a new one in the same group (the
    /// stall watchdog's `rebuild`). Called between batches only, so no
    /// batch is in flight.
    ///
    /// **Nothing is lost and nothing is committed twice.** The offsets
    /// already durable are stored and committed through the old consumer
    /// (synchronously, bounded), then it is closed; the held offsets that
    /// are not yet durable are forgotten, and the new consumer, in the same
    /// group with the same `auto.offset.reset`, resumes from the committed
    /// offset: it re-reads those records (duplicates the writer's guards
    /// absorb), never skips one. The held offsets are not carried over: an
    /// older offset stored on the new consumer could move the commit back.
    async fn rebuild_consumer(&mut self) {
        let held = self.durable.len();
        tracing::warn!(
            held_batches = held,
            "darwin-relay: rebuilding the Kafka consumer: committing the durable offsets,              closing the old consumer"
        );
        if self.consumer.is_some()
            && let Err(err) = self.flush(tokio::time::Instant::now())
        {
            tracing::error!(error = ?err, "failed to store the durable Kafka offsets before the rebuild; their records are re-read");
        }
        self.durable = DurableOffsets::new(self.commit_delay);
        health_http::set_connected(&self.ready, metrics::READY, false);
        if let Some(old) = self.consumer.take() {
            let close = tokio::task::spawn_blocking(move || {
                match old.commit_consumer_state(rdkafka::consumer::CommitMode::Sync) {
                    Ok(())
                    | Err(rdkafka::error::KafkaError::ConsumerCommit(
                        rdkafka::types::RDKafkaErrorCode::NoOffset,
                    )) => {}
                    Err(err) => {
                        tracing::error!(error = ?err, "final Kafka offset commit before the rebuild failed; the records since the last commit are re-read");
                    }
                }
                // Dropping closes the consumer: it leaves the group.
                drop(old);
            });
            if tokio::time::timeout(REBUILD_CLOSE_MAX, close)
                .await
                .is_err()
            {
                tracing::error!(
                    "the old Kafka consumer did not close in time; creating the new one anyway"
                );
                metrics::error("rebuild_close");
            }
        }
        match self.consumer() {
            Ok(_) => tracing::warn!(
                group_resumes_from = "the committed offset",
                "darwin-relay: Kafka consumer rebuilt; waiting for partitions to be assigned"
            ),
            Err(err) => {
                tracing::error!(error = ?err, "darwin-relay: could not create the Kafka consumer; the next receive tries again");
                metrics::error("kafka");
            }
        }
    }

    /// Stores and commits the held offsets durable at `now`.
    fn flush(&mut self, now: tokio::time::Instant) -> anyhow::Result<()> {
        let consumer = self
            .consumer
            .as_ref()
            .ok_or_else(|| anyhow::anyhow!("no Kafka consumer"))?;
        let flushed = self.durable.flush(&StoreOn(consumer), now)?;
        for (topic, partition, offset) in flushed.revoked {
            tracing::warn!(
                topic,
                partition,
                offset,
                "Kafka partition revoked before its offset was stored; its new owner re-reads it"
            );
        }
        Ok(())
    }

    /// The first record of a batch, however long the topic is quiet,
    /// committing held offsets as they become durable meanwhile, and
    /// rebuilding the consumer when the stall watchdog asks.
    async fn recv_idle(
        &mut self,
    ) -> Result<rdkafka::message::OwnedMessage, rdkafka::error::KafkaError> {
        let mut backoff_until = None;
        loop {
            let wake_at = match (self.durable.next_due(), backoff_until) {
                (None, _) => None,
                (Some(due), None) => Some(due),
                (Some(due), Some(until)) => Some(due.max(until)),
            };
            let rebuild = Arc::clone(&self.rebuild);
            let progress = self.progress.clone();
            let consumer = self.consumer()?;
            let wake = tokio::select! {
                biased;
                () = rebuild.notified() => Wake::Rebuild,
                message = progress.idle(consumer.recv()) => Wake::Message(message.map(|m| m.detach())),
                () = sleep_until_opt(wake_at) => Wake::FlushDue,
            };
            match wake {
                Wake::Message(message) => return message,
                Wake::Rebuild => {
                    self.rebuild_consumer().await;
                    backoff_until = None;
                }
                Wake::FlushDue => {
                    backoff_until = match self.flush(tokio::time::Instant::now()) {
                        Ok(()) => None,
                        Err(err) => {
                            tracing::error!(error = ?err, "failed to store or commit durable Kafka offsets; retrying");
                            metrics::error("commit");
                            Some(tokio::time::Instant::now() + FLUSH_RETRY_BACKOFF)
                        }
                    };
                }
            }
        }
    }

    /// Shutdown: waits (bounded) for the held offsets to become durable,
    /// then stores them and commits synchronously, so a clean restart does
    /// not re-read them. Offsets not durable in time stay uncommitted and
    /// are re-read (duplicates the writer absorbs).
    pub(crate) async fn finish(&mut self) {
        if let Some(last_due) = self.durable.last_due() {
            let wait = last_due.saturating_duration_since(tokio::time::Instant::now());
            tokio::time::sleep(wait.min(FINISH_WAIT_MAX)).await;
        }
        if let Err(err) = self.flush(tokio::time::Instant::now()) {
            tracing::error!(error = ?err, "failed to store the durable Kafka offsets at shutdown; their records are re-read");
        }
        let Some(consumer) = &self.consumer else {
            return;
        };
        match consumer.commit_consumer_state(rdkafka::consumer::CommitMode::Sync) {
            Ok(())
            | Err(rdkafka::error::KafkaError::ConsumerCommit(
                rdkafka::types::RDKafkaErrorCode::NoOffset,
            )) => {}
            Err(err) => {
                tracing::error!(error = ?err, "final Kafka offset commit failed; the records since the last commit are re-read");
            }
        }
    }
}

#[async_trait]
impl RecordSource for KafkaSource {
    async fn recv(&mut self, timeout: Option<Duration>) -> anyhow::Result<Option<Record>> {
        let received = match timeout {
            // Waiting for the first record of a batch is idle time, not a
            // stall: a quiet topic must not get the relay restarted.
            None => Some(self.recv_idle().await),
            Some(timeout) => {
                let consumer = self.consumer()?;
                tokio::time::timeout(timeout, consumer.recv())
                    .await
                    .ok()
                    .map(|message| message.map(|m| m.detach()))
            }
        };
        let Some(message) = received else {
            return Ok(None);
        };
        let message = message?;
        // Any record, a heartbeat too, is the feed being alive.
        watchdog::note_record(message.topic());
        Ok(Some(Record {
            topic: message.topic().to_owned(),
            partition: message.partition(),
            offset: message.offset(),
            timestamp_ms: message.timestamp().to_millis(),
            payload: message.payload().map(<[u8]>::to_vec).unwrap_or_default(),
        }))
    }

    fn commit(&mut self, offsets: &[(String, i32, i64)]) -> anyhow::Result<()> {
        let now = tokio::time::Instant::now();
        self.durable.written(offsets.to_vec(), now);
        self.flush(now)
    }
}

#[cfg(test)]
mod tests {
    use clap::Parser;

    use super::*;

    fn config(extra: &[&str]) -> Config {
        let mut args = vec![
            "darwin-relay",
            "--kafka-brokers",
            "kafka.example:9093",
            "--kafka-topic",
            "example-topic",
            "--kafka-consumer-group",
            "example-group",
        ];
        args.extend_from_slice(extra);
        Config::try_parse_from(args).expect("parses")
    }

    #[test]
    fn offsets_are_committed_by_hand_and_sasl_is_set_from_the_secret() {
        let client = client_config(&config(&[
            "--kafka-sasl-username",
            "user",
            "--kafka-sasl-password",
            "fake-password",
        ]))
        .expect("config");
        assert_eq!(client.get("enable.auto.commit"), Some("false"));
        assert_eq!(client.get("enable.auto.offset.store"), Some("false"));
        assert_eq!(client.get("auto.offset.reset"), Some("latest"));
        assert_eq!(client.get("security.protocol"), Some("SASL_SSL"));
        assert_eq!(client.get("sasl.mechanisms"), Some("PLAIN"));
        assert_eq!(client.get("sasl.username"), Some("user"));
        assert_eq!(client.get("group.id"), Some("example-group"));
        assert_eq!(
            client.get("max.poll.interval.ms"),
            Some(MAX_POLL_INTERVAL_MS)
        );
    }

    /// The warning `rd_kafka_offset_reset` logs for a reset after an error
    /// (librdkafka 2.12's format), and lines that are not one.
    #[test]
    fn an_offset_reset_after_an_error_is_recognised_in_the_log() {
        assert!(is_offset_reset_log(
            "OFFSET",
            "darwin-topic [0]: offset reset (at offset 120 (leader epoch 3), broker 2) to \
             BEGINNING: fetch failed due to requested offset not available on the broker: \
             Broker: Offset out of range"
        ));
        assert!(!is_offset_reset_log(
            "OFFSET",
            "darwin-topic [0]: committed offset 120"
        ));
        assert!(!is_offset_reset_log("FETCH", "offset reset (at 1)"));
    }

    /// An `OffsetFetch` answer: -1001 (`Offset::Invalid`) is "no committed
    /// offset"; a real offset is not.
    #[test]
    fn partitions_without_a_committed_offset_are_found() {
        let mut committed = TopicPartitionList::new();
        committed
            .add_partition_offset("t", 0, Offset::Offset(120))
            .unwrap();
        committed
            .add_partition_offset("t", 1, Offset::Invalid)
            .unwrap();
        committed
            .add_partition_offset("t", 2, Offset::Offset(0))
            .unwrap();
        assert_eq!(
            partitions_without_committed_offset(&committed),
            vec![("t".to_owned(), 1)]
        );
    }

    /// A topic the group has never read has no committed offset on any
    /// partition, whatever the other topics have.
    #[test]
    fn a_newly_added_topic_is_reported_without_committed_offsets() {
        let mut committed = TopicPartitionList::new();
        committed
            .add_partition_offset("old", 0, Offset::Offset(5))
            .unwrap();
        committed
            .add_partition_offset("new", 0, Offset::Invalid)
            .unwrap();
        assert_eq!(
            partitions_without_committed_offset(&committed),
            vec![("new".to_owned(), 0)]
        );
    }

    #[test]
    fn the_topic_of_an_offset_reset_log_line_is_found() {
        assert_eq!(
            topic_of_offset_log("some-topic [0]: offset reset (at offset 1) to BEGINNING"),
            Some("some-topic")
        );
        assert_eq!(topic_of_offset_log("no brackets"), None);
    }

    #[test]
    fn sasl_without_credentials_is_refused() {
        assert!(client_config(&config(&[])).is_err());
        let plain = client_config(&config(&[
            "--kafka-security-protocol",
            "SSL",
            "--kafka-allow-insecure-protocol",
        ]))
        .expect("ok");
        assert_eq!(plain.get("sasl.username"), None);
    }

    #[test]
    fn a_protocol_other_than_sasl_ssl_needs_the_explicit_acknowledgement() {
        for protocol in ["PLAINTEXT", "SASL_PLAINTEXT", "SSL", "bogus", ""] {
            let args = [
                "--kafka-security-protocol",
                protocol,
                "--kafka-sasl-username",
                "user",
                "--kafka-sasl-password",
                "fake-password",
            ];
            assert!(
                client_config(&config(&args)).is_err(),
                "{protocol:?} was accepted"
            );
            let mut allowed = args.to_vec();
            allowed.push("--kafka-allow-insecure-protocol");
            assert!(
                client_config(&config(&allowed)).is_ok(),
                "{protocol:?} was refused with the acknowledgement"
            );
        }
        // The default and a differently cased SASL_SSL need nothing.
        for protocol in ["SASL_SSL", "sasl_ssl"] {
            let args = [
                "--kafka-security-protocol",
                protocol,
                "--kafka-sasl-username",
                "user",
                "--kafka-sasl-password",
                "fake-password",
            ];
            assert!(client_config(&config(&args)).is_ok(), "{protocol:?}");
        }
    }
}
