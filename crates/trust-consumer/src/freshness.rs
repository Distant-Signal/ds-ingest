//! The `trust-movements` freshness marker (`ingest_freshness`, source
//! `common::trust_feed::FRESHNESS_SOURCE`): how recently the relay
//! published a TRUST entry this consumer could parse. The time is
//! `FeedEntry::received_at_or(now)` of the newest such entry in a batch
//! (`ProcessorState::batch_newest_received`), so it is the relay's publish
//! time, never the future and never this consumer's lag.
//!
//! BEST EFFORT. A batch is `XACKed` whether or not the marker was written:
//! the write runs after the batch's write succeeded, outside its
//! transaction, on a pooled connection with a short timeout, throttled to
//! one UPSERT per [`MIN_INTERVAL`] per pod, and a failure is logged at warn
//! and counted in `trust_consumer_errors_total{operation="record_freshness"}`,
//! never retried inline and never failing the batch. The next batch's newer
//! time carries the marker forward; `GREATEST` in `record_ingest` makes
//! replays harmless.

use std::time::{Duration, Instant};

use chrono::{DateTime, Utc};
use sqlx::PgPool;

/// At most one marker UPSERT per pod per this long.
pub(crate) const MIN_INTERVAL: Duration = Duration::from_secs(10);

/// Bound on the whole write (acquiring a connection and the UPSERT). The
/// role's `connection_limit` is 3 and the pool 2, and this loop is the
/// only user, so it never waits for a free connection in practice.
pub(crate) const WRITE_TIMEOUT: Duration = Duration::from_secs(2);

/// The server-side `statement_timeout` of the UPSERT (`SET LOCAL`), a
/// little under [`WRITE_TIMEOUT`] so the server gives up first and the
/// connection goes back to the pool idle rather than busy.
pub(crate) const STATEMENT_TIMEOUT: Duration = Duration::from_millis(1500);

/// The `trust_consumer_errors_total` operation of a failed marker write.
/// Not in `API_CALL_OPERATIONS`: the marker is best effort and must not
/// trip `DistantSignalConsumerDbCallsFailing`.
pub(crate) const OPERATION: &str = "record_freshness";

/// Registers the marker's error series at 0.
pub(crate) fn register_metrics() {
    ds_runtime::metrics::register_operation_counters("trust_consumer_errors_total", &[OPERATION]);
}

/// Decides when the marker is written. Pure: the caller supplies the
/// clock, so the decision is testable without one.
#[derive(Debug, Default)]
pub(crate) struct Throttle {
    /// When the last write was attempted (succeeded or not).
    last_attempt: Option<Instant>,
    /// The newest time passed to [`Throttle::note`] not yet attempted.
    pending: Option<DateTime<Utc>>,
    /// The newest time already attempted.
    attempted: Option<DateTime<Utc>>,
}

impl Throttle {
    /// A batch's newest time (`None`: it had no parsed entry).
    pub(crate) fn note(&mut self, newest: Option<DateTime<Utc>>) {
        // Only a time newer than the last attempt can change the marker.
        if let Some(newest) = newest.filter(|n| self.attempted.is_none_or(|a| *n > a)) {
            self.pending = self.pending.max(Some(newest));
        }
    }

    /// The time to write now, if any: a time is pending and no attempt was
    /// made in the last [`MIN_INTERVAL`]. Taking it counts as the attempt
    /// (a failure is not retried; the next newer time is).
    pub(crate) fn take_due(&mut self, now: Instant) -> Option<DateTime<Utc>> {
        let pending = self.pending?;
        if self
            .last_attempt
            .is_some_and(|at| now.saturating_duration_since(at) < MIN_INTERVAL)
        {
            return None;
        }
        self.pending = None;
        self.last_attempt = Some(now);
        self.attempted = Some(pending);
        Some(pending)
    }
}

/// The main loop's step after each cycle: notes the batch's newest time and
/// writes the marker through `write` if the throttle says it is due.
/// Returns whether a write was attempted and what it returned. `write` is
/// [`record_best_effort`] in production.
pub(crate) async fn after_cycle(
    throttle: &mut Throttle,
    newest: Option<DateTime<Utc>>,
    now: Instant,
    write: impl AsyncFnOnce(DateTime<Utc>) -> bool,
) -> Option<bool> {
    throttle.note(newest);
    let at = throttle.take_due(now)?;
    Some(write(at).await)
}

/// Writes the marker once, bounded by [`WRITE_TIMEOUT`]. Returns whether it
/// was written; a failure is logged and counted, never propagated.
pub(crate) async fn record_best_effort(pool: &PgPool, at: DateTime<Utc>) -> bool {
    let failure =
        match tokio::time::timeout(WRITE_TIMEOUT, crate::sink::record_freshness(pool, at)).await {
            Ok(Ok(())) => return true,
            Ok(Err(err)) => format!("{err:#}"),
            Err(_) => format!("timed out after {WRITE_TIMEOUT:?}"),
        };
    tracing::warn!(
        error = %failure,
        source = common::trust_feed::FRESHNESS_SOURCE,
        "failed to record the TRUST movements freshness marker; the batch is unaffected"
    );
    metrics::counter!(
        ds_runtime::metrics::metric_name("trust_consumer_errors_total"),
        "operation" => OPERATION
    )
    .increment(1);
    false
}

#[cfg(test)]
mod tests {
    use super::*;

    fn at(s: &str) -> DateTime<Utc> {
        s.parse().unwrap()
    }

    #[test]
    fn nothing_is_due_until_a_time_is_noted() {
        let mut throttle = Throttle::default();
        assert_eq!(throttle.take_due(Instant::now()), None);
        throttle.note(None);
        assert_eq!(throttle.take_due(Instant::now()), None);
    }

    #[test]
    fn the_first_time_is_written_at_once_then_throttled() {
        let mut throttle = Throttle::default();
        let t0 = Instant::now();
        throttle.note(Some(at("2026-12-16T10:00:00Z")));
        assert_eq!(throttle.take_due(t0), Some(at("2026-12-16T10:00:00Z")));

        throttle.note(Some(at("2026-12-16T10:00:03Z")));
        assert_eq!(throttle.take_due(t0 + Duration::from_secs(3)), None);
        assert_eq!(throttle.take_due(t0 + Duration::from_millis(9_999)), None);
        // Due once the interval has passed, with the newest pending time.
        throttle.note(Some(at("2026-12-16T10:00:07Z")));
        assert_eq!(
            throttle.take_due(t0 + MIN_INTERVAL),
            Some(at("2026-12-16T10:00:07Z"))
        );
        assert_eq!(throttle.take_due(t0 + MIN_INTERVAL * 5), None, "taken");
    }

    #[test]
    fn an_unchanged_or_older_time_is_never_written_again() {
        let mut throttle = Throttle::default();
        let t0 = Instant::now();
        throttle.note(Some(at("2026-12-16T10:00:00Z")));
        throttle.take_due(t0).unwrap();
        throttle.note(Some(at("2026-12-16T10:00:00Z")));
        throttle.note(Some(at("2026-12-16T09:59:00Z")));
        assert_eq!(throttle.take_due(t0 + MIN_INTERVAL * 3), None);
    }

    #[test]
    fn a_failed_attempt_is_not_retried_but_the_next_time_is_written() {
        let mut throttle = Throttle::default();
        let t0 = Instant::now();
        throttle.note(Some(at("2026-12-16T10:00:00Z")));
        // The caller's write failed: nothing to tell the throttle, which
        // already counted the attempt.
        throttle.take_due(t0).unwrap();
        assert_eq!(throttle.take_due(t0 + MIN_INTERVAL * 2), None);
        throttle.note(Some(at("2026-12-16T10:00:30Z")));
        assert_eq!(
            throttle.take_due(t0 + MIN_INTERVAL * 2),
            Some(at("2026-12-16T10:00:30Z"))
        );
    }

    #[test]
    fn a_throttled_time_is_flushed_by_a_later_quiet_cycle() {
        let mut throttle = Throttle::default();
        let t0 = Instant::now();
        throttle.note(Some(at("2026-12-16T10:00:00Z")));
        throttle.take_due(t0).unwrap();
        throttle.note(Some(at("2026-12-16T10:00:04Z")));
        assert_eq!(throttle.take_due(t0 + Duration::from_secs(4)), None);
        // The feed goes quiet (no newer time): the pending one still lands.
        throttle.note(None);
        assert_eq!(
            throttle.take_due(t0 + MIN_INTERVAL + Duration::from_secs(1)),
            Some(at("2026-12-16T10:00:04Z"))
        );
    }

    fn failing_pool() -> PgPool {
        sqlx::postgres::PgPoolOptions::new()
            .acquire_timeout(Duration::from_millis(300))
            .connect_lazy("postgres://nobody:nothing@127.0.0.1:1/none")
            .unwrap()
    }

    /// A marker write that fails is logged and counted, and returns
    /// `false` rather than an error.
    /// The loop wiring (`after_cycle` after a real `run_cycle`): a batch
    /// with a parsed message records its relay publish time; a second batch
    /// inside the window is held back and flushed by a later quiet cycle;
    /// and a failing write leaves the batch committed.
    #[tokio::test]
    async fn the_loop_records_holds_back_and_flushes_and_a_failed_write_leaves_the_batch_committed()
    {
        use crate::process::ProcessorState;
        let published = |secs: i64| Utc::now() - chrono::Duration::seconds(secs);
        let (t1, t2) = (published(30), published(20));
        let entry = |at| movement_feed::FeedEntry {
            payload: r#"[{"header":{"msg_type":"0002"},"body":{"train_id":"1"}}]"#.to_owned(),
            received_at: Some(at),
        };
        let mut feed = crate::feed::FakeMovementFeed::with_entries(vec![
            vec![entry(t1)],
            vec![entry(t2)],
            vec![],
            vec![],
        ]);
        let reference = crate::process::Reference {
            pending: Vec::new(),
            by_train_uid: std::collections::HashMap::new(),
            trains_id_by_tracked_train_id: std::collections::HashMap::new(),
            destination_crs_by_trains_id: std::collections::HashMap::new(),
        };
        let table = std::sync::RwLock::new(crate::stanox_crs::StanoxCrsTable::default());
        let mut state = ProcessorState::default();
        let mut throttle = Throttle::default();
        let t0 = Instant::now();
        let written = std::cell::RefCell::new(Vec::new());
        let mut step =
            async |fail: bool, since: Duration, feed: &mut crate::feed::FakeMovementFeed| {
                let outcome = crate::run_cycle(
                    feed,
                    &reference,
                    &mut state,
                    &table,
                    &crate::sink::DB_OPERATIONS,
                    async |_| Ok(Vec::new()),
                )
                .await;
                assert_eq!(outcome, crate::Cycle::Committed);
                after_cycle(
                    &mut throttle,
                    state.batch_newest_received,
                    t0 + since,
                    async |at| {
                        written.borrow_mut().push(at);
                        !fail
                    },
                )
                .await
            };

        // The first batch records at once, though the write fails: the
        // batch is committed regardless.
        assert_eq!(step(true, Duration::ZERO, &mut feed).await, Some(false));
        assert_eq!(feed.committed_count, 1);
        // A second inside the window is held back ...
        assert_eq!(step(false, Duration::from_secs(3), &mut feed).await, None);
        // ... and flushed by a later cycle that saw nothing.
        assert_eq!(step(false, Duration::from_secs(5), &mut feed).await, None);
        assert_eq!(
            step(false, Duration::from_secs(11), &mut feed).await,
            Some(true)
        );
        assert_eq!(*written.borrow(), [t1, t2]);
    }

    #[tokio::test]
    async fn a_failed_marker_write_is_counted_not_propagated() {
        let recorder = metrics_exporter_prometheus::PrometheusBuilder::new().build_recorder();
        let handle = recorder.handle();
        let _guard = metrics::set_default_local_recorder(&recorder);
        register_metrics();
        let series = r#"distant_signal_trust_consumer_errors_total{operation="record_freshness"}"#;
        assert!(
            handle.render().contains(&format!("{series} 0")),
            "registered at 0: {}",
            handle.render()
        );

        let written = record_best_effort(&failing_pool(), at("2026-12-16T10:00:00Z")).await;

        assert!(!written);
        assert!(
            handle.render().contains(&format!("{series} 1")),
            "{}",
            handle.render()
        );
    }
}
