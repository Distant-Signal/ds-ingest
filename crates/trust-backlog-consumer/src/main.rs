//! `trust-backlog-consumer`: a third, independent Redis Streams consumer
//! group on the `movement-events` stream, retaining a short,
//! catalogued-line-scoped (when `TRUST_BACKLOG_ALL_STATIONS` is off; it is on by default, which
//! widens Movements to every station, storing an unmapped STANOX with a NULL
//! CRS and the raw STANOX; see
//! docs/trust-backlog-consumer.md), key-journey-point-only backlog of TRUST
//! events for late-tracking pins. See
//! docs/superpowers/specs/2026-09-05-trust-event-backlog-design.md and
//! docs/superpowers/plans/2026-09-05-trust-event-backlog-plan.md.
//!
//! Loop shape mirrors `full-coverage-consumer/src/main.rs`'s own
//! multi-cadence-in-one-loop shape (`stanox_crs` reload / consume-and-filter
//! / batch POST, each on its own timer or per-iteration, all checked once
//! per loop) -- this crate needs no population/stats-write cadence of its
//! own, so it is simpler than that crate's loop, not a copy of it.

mod config;
mod crs_index;
mod labels;
mod process;
mod reasons;
mod sink;
mod stanox_crs;

use std::sync::RwLock;
use std::time::Duration;

use clap::Parser;
use config::Config;
use movement_feed::ActiveFeed;
use movement_feed::MovementFeed;
use movement_feed::redis_stream::RedisStreamMovementFeed;
use movement_feed::shutdown::{DRAIN_TIMEOUT, Finished, Shutdown, finish_within};
use movement_feed::{DeadLetter, DeadLetterSink};
use sink::{BacklogSink, DbSink, Operations};

/// Every `trust_backlog_consumer_errors_total` operation that is a failed
/// write or read through the sink (not a data rejection, which is
/// `post_rejected`), registered at 0 and summed by the chart's
/// `DistantSignalConsumerDbCallsFailing` alert (2026-10-01: ~2,200 failed
/// backlog POSTs raised nothing). `db_*` are the sink's (ingest
/// architecture plan 3b.2; `sink::Operations`); the HTTP sink's `post_*`
/// went in release B. The chart's template lists the same operations; a
/// test below keeps the two in step.
const API_CALL_OPERATIONS: &[&str] = &["reload_stanox_crs", "db_write", "db_write_reasons"];

/// `pg_stat_activity.application_name` of the sink's pool.
const APPLICATION_NAME: &str = "distant-signal-trust-backlog-consumer";
/// Spec §6.6: pool 3, role limit 4. One batch is written at a time.
const DEFAULT_MAX_CONNECTIONS: u32 = 3;

/// What `--print-config-defaults` prints (`ds_runtime::service_args`).
fn config_defaults() -> ds_runtime::service_args::ConfigDefaults {
    ds_runtime::service_args::ConfigDefaults::for_config::<Config>("trust-backlog-consumer")
        .postgres_pool(DEFAULT_MAX_CONNECTIONS)
        .env(
            ds_store::corpus::FALLBACK_ENV,
            Some(&ds_store::corpus::parse_fallback_flag(None).unwrap_or_default().to_string()),
        )
        .db_role(ds_store::schema::DbRole::TrustBacklog.key())
        // The chart's DistantSignalConsumerDbCallsFailing sums exactly these.
        .contract("api_call_operations", API_CALL_OPERATIONS.to_vec())
}

#[tokio::main]
async fn main() -> std::process::ExitCode {
    ds_runtime::service_args::exit_if_print_config_defaults(config_defaults);
    ds_runtime::logging::exit_code(run().await)
}

async fn run() -> anyhow::Result<()> {
    dotenvy::dotenv().ok();
    ds_runtime::logging::init("trust-backlog-consumer");
    let config = Config::parse();
    config.validate()?;
    if config.metrics.metrics_enabled {
        ds_runtime::metrics::install(config.metrics_port)?;
    }
    // One INFO line per interval: alive, items done, idle time (docs/ingest-heartbeat.md).
    let _heartbeat = heartbeat::spawn(config.heartbeat.interval());
    // Register the stream-gap counter at 0 so the DistantSignalStreamGap
    // alert can use a plain `increase()`: a counter that only appears on its
    // first increment has no increase to see.
    metrics::counter!(ds_runtime::metrics::metric_name(
        "trust_backlog_consumer_stream_gap_detected_total"
    ))
    .increment(0);
    // Same for every parse_envelope series, for
    // DistantSignalTrustEnvelopeParseDrops (R-097).
    for msg_type in trust_schema::schema::ENVELOPE_FAILURE_MSG_TYPES {
        metrics::counter!(
            ds_runtime::metrics::metric_name("trust_backlog_consumer_errors_total"),
            "operation" => "parse_envelope",
            "msg_type" => msg_type
        )
        .increment(0);
    }
    ds_runtime::metrics::register_operation_counters(
        "trust_backlog_consumer_errors_total",
        API_CALL_OPERATIONS,
    );
    metrics::counter!(ds_runtime::metrics::metric_name(OUTSIDE_RETENTION_METRIC)).increment(0);
    let (connection_state, progress) = health_http::spawn_with_progress(
        config.health_bind_url.clone(),
        "connected",
        "disconnected",
        Duration::from_secs(config.progress_stall_secs),
    );

    // Postgres and the schema gate come before the first read from the
    // feed, so nothing is consumed that cannot be written.
    let pool = connect_database(&config, &progress).await?;

    // Built once: purely static-catalogue-derived, needs no reload at
    // runtime (config.lines doesn't change without a restart).
    let scope = crs_index::StationScope::new(config.trust_backlog_all_stations, &config.lines);
    tracing::info!(
        all_stations = config.trust_backlog_all_stations,
        scope = scope.describe(),
        "TRUST backlog Movement scope"
    );

    // Wrapped in `ActiveFeed::RedisStream`, not used bare -- this is what
    // actually threads `connection_state` through to flip the /healthz
    // readiness flag and the `trust_backlog_consumer_ready` gauge on every
    // `next_batch` call, exactly `full-coverage-consumer/src/main.rs`'s own
    // established pattern for a Redis-Streams backend
    // (`crates/movement-feed/src/active_feed.rs`'s own `ActiveFeed::RedisStream`
    // variant already does this generically -- see that module's doc
    // comment).
    let mut feed: ActiveFeed = ActiveFeed::RedisStream(
        // Redis down at startup is waited for (each attempt logged, beating
        // progress so /livez stays 200); afterwards every Redis command is
        // bounded and a failure is retried by this loop. See
        // `ds_runtime::redis_conn`.
        Box::new(
            RedisStreamMovementFeed::connect_until_ready(
                ds_runtime::redis_auth::redis_url_with_credentials(
                    &config.redis_url,
                    config.redis_username.as_deref(),
                    config.redis_password.as_ref(),
                )?
                .expose(),
                "trust-event-backlog",
                "trust-event-backlog-1",
                Duration::from_secs(config.redis_autoclaim_min_idle_secs),
                ds_runtime::startup::CONNECT_BACKOFF,
                &progress,
            )
            .await?,
        ),
        connection_state,
        "trust_backlog_consumer_ready",
    );

    tracing::info!("writing the TRUST backlog to Postgres directly");
    sink::register_db_write_metrics(config.train_service_labels_enabled);
    consume(&config, &scope, &mut feed, &progress, &DbSink { pool }).await
}

/// Waits for Postgres (INF-5), connects the pool (with the `db_pool_*`
/// metrics) and passes the schema gate as the `trust_backlog` role (spec
/// §12.2). The api's CORPUS fallback setting (`CORPUS_FALLBACK_ENABLED`,
/// which the chart passes on) is read so `list_stanox_crs` returns what the
/// api's retired `GET /private/stanox-crs` did.
async fn connect_database(
    config: &Config,
    progress: &health_http::Progress,
) -> anyhow::Result<sqlx::PgPool> {
    let url = &config.database_url;
    ds_store::corpus::init_fallback_from_env()?;
    ds_store::pool::register_metrics();
    let pool = ds_store::pool::PoolSettings::from_env(APPLICATION_NAME, DEFAULT_MAX_CONNECTIONS)?
        .connect_until_ready(url.expose(), Some(progress))
        .await?;
    ds_store::schema::wait_for_schema(
        &pool,
        ds_store::schema::DbRole::TrustBacklog,
        Some(progress),
    )
    .await?;
    Ok(pool)
}

/// The consume loop. Returns only on shutdown (SIGTERM).
#[expect(
    clippy::expect_used,
    reason = "a poisoned lock means another thread already panicked"
)]
async fn consume<S: BacklogSink>(
    config: &Config,
    scope: &crs_index::StationScope,
    feed: &mut ActiveFeed,
    progress: &health_http::Progress,
    sink: &S,
) -> anyhow::Result<()> {
    let stanox = RwLock::new(config.stanox_crs.clone());
    let mut process_state = process::ProcessorState {
        trust_timestamp_correction_enabled: config.trust_timestamp_correction_enabled,
        ..process::ProcessorState::default()
    };

    let stanox_crs_reload_interval = Duration::from_secs(config.stanox_crs_reload_secs);
    let mut last_stanox_crs_reload = tokio::time::Instant::now() - stanox_crs_reload_interval;
    // Which rail day the parked-Activation maps were last aged out for
    // (finding #5). Pruning is a retain over two maps that can hold the whole
    // day's national Activation stream, so it runs when the rail day actually
    // rolls over rather than on every cycle -- within one rail day those maps
    // only grow by that day's own activations, which is exactly what they are
    // for.
    let mut last_pruned_rail_day: Option<chrono::NaiveDate> = None;
    let redis_gap_check_interval = Duration::from_secs(config.redis_gap_check_secs);
    let mut last_redis_gap_check = tokio::time::Instant::now() - redis_gap_check_interval;

    // Consecutive failed deliveries and feed reads; see `delivery_wait`.
    let mut delivery_failures = ds_runtime::backoff::FailureStreak::new(DELIVERY_RETRY_BACKOFF);
    let mut feed_failures = ds_runtime::backoff::FailureStreak::new(FEED_RETRY_BACKOFF);

    // SIGTERM is handled from here on: the cycle in flight finishes (write,
    // then XACK) and the loop stops (`movement_feed::shutdown`). Before
    // this, the default action exits, which is safe: nothing is ACKed.
    let mut shutdown = Shutdown::on_sigterm();

    loop {
        if shutdown.is_requested() {
            tracing::info!("shutdown requested between cycles; stopping");
            break;
        }
        // 1. stanox_crs reload.
        if last_stanox_crs_reload.elapsed() >= stanox_crs_reload_interval {
            match sink.stanox_crs().await {
                Ok(records) if !records.is_empty() => {
                    *stanox.write().expect("stanox lock poisoned") =
                        stanox_crs::StanoxCrsTable::from_records(records);
                }
                Ok(_) => {
                    tracing::warn!(
                        "live stanox_crs table is empty; keeping the currently loaded table"
                    );
                }
                Err(err) => {
                    tracing::error!(error = ?err, "failed to reload stanox_crs table; keeping previous snapshot");
                    metrics::counter!(
                        ds_runtime::metrics::metric_name("trust_backlog_consumer_errors_total"),
                        "operation" => "reload_stanox_crs"
                    )
                    .increment(1);
                }
            }
            last_stanox_crs_reload = tokio::time::Instant::now();
        }

        // 2. redis-stream gap check.
        if last_redis_gap_check.elapsed() >= redis_gap_check_interval {
            match feed.check_gap().await {
                Ok(Some(gap)) => {
                    tracing::error!(
                        last_delivered = %gap.group_last_delivered_id,
                        new_first_entry = %gap.stream_first_entry_id,
                        "movement-events stream gap detected: some events between these IDs were \
                         trimmed before trust-backlog-consumer ever read them"
                    );
                    metrics::counter!(ds_runtime::metrics::metric_name(
                        "trust_backlog_consumer_stream_gap_detected_total"
                    ))
                    .increment(1);
                }
                Ok(None) => {}
                Err(err) => {
                    tracing::warn!(error = ?err, "failed to check movement-events stream for a gap");
                }
            }
            last_redis_gap_check = tokio::time::Instant::now();
        }

        // 3. consume + filter + write.
        let cycle_start = std::time::Instant::now();
        let cycle = consume_cycle(
            config,
            scope,
            feed,
            sink,
            &mut process_state,
            &stanox,
            &mut last_pruned_rail_day,
            &mut delivery_failures,
            &mut feed_failures,
        );
        let wait = match finish_within(&mut shutdown, DRAIN_TIMEOUT, cycle).await {
            Finished::Ran(wait) => wait,
            stopped => {
                movement_feed::shutdown::log_stop("trust-backlog-consumer", &stopped);
                break;
            }
        };
        // Beats while it waits: a long backoff is not a stall.
        if let Some(wait) = wait
            && !shutdown
                .wait_unless_requested(progress.idle(tokio::time::sleep(wait)))
                .await
        {
            tracing::info!("shutdown requested during the retry backoff; stopping");
            break;
        }
        metrics::histogram!(ds_runtime::metrics::metric_name(
            "trust_backlog_consumer_cycle_duration_seconds"
        ))
        .record(cycle_start.elapsed().as_secs_f64());
        // One loop iteration completed, however it went -- see
        // `health_http::Progress`.
        progress.beat();
    }
    Ok(())
}

/// One consume + filter + write cycle: read a batch, write it, ACK it (or
/// leave it pending). Returns the backoff to wait before the next one, if
/// any. Split out so the loop can let it finish on SIGTERM
/// (`movement_feed::shutdown::finish_within`).
#[expect(
    clippy::expect_used,
    clippy::too_many_arguments,
    reason = "a poisoned lock means another thread already panicked; the loop's state, borrowed for one cycle"
)]
async fn consume_cycle<S: BacklogSink>(
    config: &Config,
    scope: &crs_index::StationScope,
    feed: &mut ActiveFeed,
    sink: &S,
    process_state: &mut process::ProcessorState,
    stanox: &RwLock<stanox_crs::StanoxCrsTable>,
    last_pruned_rail_day: &mut Option<chrono::NaiveDate>,
    delivery_failures: &mut ds_runtime::backoff::FailureStreak,
    feed_failures: &mut ds_runtime::backoff::FailureStreak,
) -> Option<Duration> {
    let operations = S::OPERATIONS;
    match feed.next_batch().await {
        Ok(batch) => {
            feed_failures.succeeded();
            let now = chrono::Utc::now();
            let today = current_rail_day(now);
            // Age out parked Activations once per rail day (finding #5):
            // before this, `pending_service_dates`/`pending_train_uids`
            // were never pruned at all, so they grew without bound AND
            // could misfile a recycled `train_id`'s movements under a
            // long-dead train's service_date/train_uid. See
            // `process::prune_stale_activations`.
            if *last_pruned_rail_day != Some(today) {
                let before = process_state.pending_service_dates.len();
                process::prune_stale_activations(process_state, today);
                let dropped = before - process_state.pending_service_dates.len();
                if dropped > 0 {
                    tracing::info!(
                        dropped,
                        retained = process_state.pending_service_dates.len(),
                        "pruned parked Activations that no live train can still be matched to"
                    );
                }
                *last_pruned_rail_day = Some(today);
            }
            let snapshot = stanox.read().expect("stanox lock poisoned").clone();
            let CollectedBatch {
                events,
                reasons,
                labels,
                unparseable,
            } = collect_batch(
                &batch,
                process_state,
                &snapshot,
                scope,
                now,
                config.trust_event_backlog_retention_days,
                config.train_service_labels_enabled,
            );

            // Reasons first, best-effort: a failure is logged and
            // counted, never allowed to hold up the backlog batch (a
            // reason is enrichment). The common failure, Postgres being
            // down, also fails the backlog write below,
            // which leaves the batch un-ACKed, so the reasons are
            // re-sent on redelivery. The upsert is idempotent.
            if let Err(err) = sink.write_reasons(&reasons).await {
                tracing::warn!(error = ?err, count = reasons.len(), "failed to write train reasons; continuing with the backlog batch");
                metrics::counter!(
                    ds_runtime::metrics::metric_name("trust_backlog_consumer_errors_total"),
                    "operation" => operations.write_reasons
                )
                .increment(1);
            }

            let delivery =
                deliver_batch(feed, &events, &unparseable, &operations, async |events| {
                    let response = sink.write_backlog(events).await?;
                    // After the backlog write, which makes the `trains`
                    // rows the labels attach to. Best effort: a label is
                    // internal enrichment, so a failure is logged and
                    // counted (`db_writes_total` (operation train_service_labels))
                    // and never holds the batch. A redelivered batch
                    // writes them again, which is harmless.
                    if let Err(err) = sink.write_labels(&labels).await {
                        tracing::warn!(error = ?err, count = labels.len(), "failed to write train service labels; continuing");
                    }
                    Ok(response)
                })
                .await;
            let wait = delivery_wait(&delivery, delivery_failures);
            if let Some(wait) = wait {
                tracing::warn!(
                    failures = delivery_failures.failures(),
                    retry_in_ms = u64::try_from(wait.as_millis()).unwrap_or(u64::MAX),
                    "trust-event-backlog batch not delivered; backing off before the redelivery"
                );
            }
            wait
        }
        Err(err) => {
            tracing::error!(error = ?err, "error receiving from movement feed");
            metrics::counter!(
                ds_runtime::metrics::metric_name("trust_backlog_consumer_errors_total"),
                "operation" => "movement_feed_receive"
            )
            .increment(1);
            Some(feed_failures.failed(None))
        }
    }
}

/// A payload that does not parse as TRUST can never succeed on retry: it is
/// dead-lettered (not silently dropped) so it can be recovered once
/// whatever produced it, or the parser, is fixed.
fn unparseable_payload(raw: &str, err: &impl std::fmt::Debug) -> DeadLetter {
    DeadLetter {
        reason: "unparseable_payload",
        source_id: None,
        delivery_count: None,
        payload: raw.to_string(),
        detail: format!("{err:?}"),
    }
}

/// Wait after a batch that was not delivered (the write failed, its data
/// was refused, or a dead-letter write failed): 1s doubling to 60s,
/// jittered (spec R1, plan 3b.1). A transient DB failure pauses reading;
/// the batch stays pending in `movement-events`, which holds about 28
/// hours. A flat 2s through the 2026-10-01 Postgres outage re-sent the
/// pending batch every 2s for six hours (~2,200 failures).
const DELIVERY_RETRY_BACKOFF: ds_runtime::backoff::Backoff =
    ds_runtime::backoff::Backoff::new(Duration::from_secs(1), Duration::from_secs(60));

/// Wait after a failed read from the movement feed (Redis): 1s doubling to
/// 30s, jittered.
const FEED_RETRY_BACKOFF: ds_runtime::backoff::Backoff =
    ds_runtime::backoff::Backoff::new(Duration::from_secs(1), Duration::from_secs(30));

/// How long to wait after `delivery` before the next batch, if at all: a
/// committed batch resets the streak; a batch left pending (nothing
/// `XACKed`, so it is redelivered: at-least-once) waits the streak's next
/// backoff. A failed XACK does not wait: the batch landed, and its
/// redelivery is a harmless duplicate.
fn delivery_wait(
    delivery: &Delivery,
    failures: &mut ds_runtime::backoff::FailureStreak,
) -> Option<Duration> {
    match delivery {
        Delivery::Committed => {
            failures.succeeded();
            None
        }
        Delivery::CommitFailed => None,
        Delivery::PostFailed | Delivery::Rejected | Delivery::DeadLetterFailed => {
            Some(failures.failed(None))
        }
    }
}

/// What [`deliver_batch`] did with one batch.
#[derive(Debug, PartialEq, Eq)]
enum Delivery {
    /// Written (any rows the sink rejected were dead-lettered) and `XACKed`.
    Committed,
    /// The write failed transiently (anything but a per-row data error;
    /// the transaction rolled back):
    /// nothing `XACKed` and nothing dead-lettered, so the batch is
    /// redelivered later -- however long the outage lasts.
    PostFailed,
    /// The whole batch's data was refused ([`common::ingest::FailureClass::Rejected`]): handed to
    /// `MovementFeed::reject_batch`, which narrows it down to the poison
    /// entry and dead-letters only that.
    Rejected,
    /// Rows were refused but could not be dead-lettered: nothing `XACKed`,
    /// so the refused rows are not lost. The retry writes the batch again;
    /// the good rows then conflict harmlessly on `dedup_key`.
    DeadLetterFailed,
    /// Written, but the XACK itself failed; the batch will be redelivered
    /// and written again harmlessly.
    CommitFailed,
}

/// Write -> dead-letter rejected rows -> XACK, extracted from the main loop
/// so it can be tested against `FakeMovementFeed` without Redis or Postgres.
///
/// **Rejected rows do not hold a batch hostage.** When the write returns a
/// non-empty `rejected` list, those rows failed a constraint or were
/// invalid input and will fail identically on every retry, while every other
/// row has already landed. So the batch is `ACKed` like any success, and the
/// rejected rows go to the dead-letter stream (see
/// `movement_feed::DeadLetterSink`) with the SQLSTATE and message, where an
/// operator can inspect them and re-inject them once the cause is fixed.
/// Only a failed write (transient) or a failed dead-letter write leaves the
/// batch un-ACKed. A write whose data was refused outright (see
/// `common::ingest::classify_failure`) is handed to
/// `MovementFeed::reject_batch` instead.
///
/// `unparseable` (payloads in this batch that did not parse at all) are
/// dead-lettered first; if that fails, nothing is written or `ACKed`.
///
/// `post` is `sink::BacklogSink::write_backlog` (ingest architecture plan
/// 3b.1), which returns only after its transaction committed. `operations`
/// names the counters and the dead-letter reason.
async fn deliver_batch<F, P>(
    feed: &mut F,
    events: &[common::TrustBacklogEventMessage],
    unparseable: &[DeadLetter],
    operations: &Operations,
    post: P,
) -> Delivery
where
    F: MovementFeed + DeadLetterSink,
    P: AsyncFnOnce(
        &[common::TrustBacklogEventMessage],
    ) -> anyhow::Result<common::TrustBacklogIngestResponse>,
{
    if let Err(err) = feed.dead_letter(unparseable).await {
        tracing::error!(error = ?err, "failed to dead-letter unparseable payloads; leaving the batch un-ACKed to retry");
        metrics::counter!(
            ds_runtime::metrics::metric_name("trust_backlog_consumer_errors_total"),
            "operation" => "dead_letter"
        )
        .increment(1);
        return Delivery::DeadLetterFailed;
    }

    let response = match post(events).await {
        Ok(response) => response,
        Err(err)
            if common::ingest::classify_failure(&err) == common::ingest::FailureClass::Rejected =>
        {
            tracing::error!(error = ?err, "the trust-event-backlog batch's data was refused; isolating the poison entry");
            metrics::counter!(
                ds_runtime::metrics::metric_name("trust_backlog_consumer_errors_total"),
                "operation" => "post_rejected"
            )
            .increment(1);
            if let Err(reject_err) = feed.reject_batch(&format!("{err:#}")).await {
                tracing::error!(error = ?reject_err, "failed to handle the rejected batch; it stays pending");
                return Delivery::DeadLetterFailed;
            }
            return Delivery::Rejected;
        }
        Err(err) => {
            tracing::error!(error = ?err, "failed to write the trust-event-backlog batch; will retry next cycle");
            metrics::counter!(
                ds_runtime::metrics::metric_name("trust_backlog_consumer_errors_total"),
                "operation" => operations.write
            )
            .increment(1);
            // Deliberately does NOT commit on a failed write -- same
            // "only ack after a successful downstream write" posture as
            // trust-consumer's own main loop, since this consumer's whole
            // reason to exist is not losing events a late-tracking pin
            // might need.
            return Delivery::PostFailed;
        }
    };

    if !response.rejected.is_empty() {
        let records: Vec<DeadLetter> = response
            .rejected
            .iter()
            .map(|rejected| DeadLetter {
                reason: operations.rejected,
                source_id: None,
                delivery_count: None,
                payload: events
                    .get(rejected.index)
                    .and_then(|event| serde_json::to_string(event).ok())
                    .unwrap_or_default(),
                detail: format!(
                    "{} {} (constraint {}): {} [dedup_key {}]",
                    rejected.sqlstate,
                    rejected.reason,
                    rejected.constraint.as_deref().unwrap_or("-"),
                    rejected.message,
                    rejected.dedup_key,
                ),
            })
            .collect();
        if let Err(err) = feed.dead_letter(&records).await {
            tracing::error!(
                error = ?err,
                rejected = records.len(),
                "failed to dead-letter the refused rows; leaving the batch un-ACKed to retry"
            );
            metrics::counter!(
                ds_runtime::metrics::metric_name("trust_backlog_consumer_errors_total"),
                "operation" => "dead_letter"
            )
            .increment(1);
            return Delivery::DeadLetterFailed;
        }
        metrics::counter!(
            ds_runtime::metrics::metric_name("trust_backlog_consumer_deadlettered_total"),
            "reason" => operations.rejected
        )
        .increment(records.len() as u64);
    }
    metrics::counter!(ds_runtime::metrics::metric_name(
        "trust_backlog_consumer_events_stored_total"
    ))
    .increment(events.len().saturating_sub(response.rejected.len()) as u64);

    if let Err(err) = feed.commit().await {
        tracing::error!(error = ?err, "failed to commit Redis Streams offsets");
        metrics::counter!(
            ds_runtime::metrics::metric_name("trust_backlog_consumer_errors_total"),
            "operation" => "commit_offsets"
        )
        .increment(1);
        return Delivery::CommitFailed;
    }
    Delivery::Committed
}

/// The Europe/London rail day `at` falls on -- the calendar date the
/// process.rs/migration doc comments already promise ("falls back to the
/// current Europe/London rail day"), NOT a bare UTC calendar date. Using
/// `chrono::Utc::now().date_naive()` directly would be plain UTC and
/// ignore both the Europe/London timezone offset AND this codebase's own
/// established 02:00 rail-day cutoff convention.
///
/// Now a one-line delegation to `common::rail_day::current_rail_day`. This
/// used to be a crate-local duplication of that 02:00 cutoff, with its own
/// doc comment naming "add it to `common::rail_day` instead" as the right
/// follow-up; the 2026-09-25 review's findings #2 and #5 gave
/// `trust-consumer` the same need (dating an Activation, and ageing parked
/// Activations out against the current rail day), so the shared version now
/// exists and a third copy would be indefensible. Kept as a named wrapper
/// rather than inlined at the call site purely so this module's own
/// `rail_day_tests` keep testing the behaviour this crate depends on.
fn current_rail_day(at: chrono::DateTime<chrono::Utc>) -> chrono::NaiveDate {
    common::rail_day::current_rail_day(at)
}

/// The instant and rail day a feed entry's messages are dated by
/// (`process::process_message`'s `received_at`/`today`): when the entry
/// ARRIVED -- the relay's `XADD`, see `movement_feed::FeedEntry::received_at`
/// -- not when this possibly-lagging consumer reads it. Otherwise an
/// Activation with no `tp_origin_timestamp` that arrived at 23:59 London
/// would be filed under the next day's `service_date` when processed after
/// midnight, and a message with no date of its own that arrived at 01:59
/// would get the next rail day as its `event_date` when processed after
/// 02:00. `now` stands in only when the arrival time is unknown.
fn arrival(
    entry: &movement_feed::FeedEntry,
    now: chrono::DateTime<chrono::Utc>,
) -> (chrono::DateTime<chrono::Utc>, chrono::NaiveDate) {
    let received_at = entry.received_at_or(now);
    (received_at, current_rail_day(received_at))
}

/// What one feed batch yields: the backlog events to write, the reason
/// codes, and the payloads to dead-letter.
struct CollectedBatch {
    events: Vec<common::TrustBacklogEventMessage>,
    reasons: Vec<common::TrainReasonMessage>,
    /// An Activation's class and operator code, only when
    /// `train_service_labels_enabled`.
    labels: Vec<labels::TrainLabel>,
    unparseable: Vec<DeadLetter>,
}

/// Parses and processes every entry of `batch`, dating each message by its
/// arrival ([`arrival`]). Events of an entry outside `trust_event_backlog`'s
/// `retention_days` ([`outside_backlog_retention`]) are processed but not
/// returned.
fn collect_batch(
    batch: &[movement_feed::FeedEntry],
    process_state: &mut process::ProcessorState,
    snapshot: &stanox_crs::StanoxCrsTable,
    scope: &crs_index::StationScope,
    now: chrono::DateTime<chrono::Utc>,
    retention_days: i64,
    label_trains: bool,
) -> CollectedBatch {
    let mut events = Vec::new();
    let mut reasons = Vec::new();
    let mut labels = Vec::new();
    let mut unparseable = Vec::new();
    for entry in batch {
        let raw = &entry.payload;
        // `now`/`today` above stay the wall clock, for pruning;
        // each message is dated by when it arrived (`arrival`).
        let (received_at, arrival_rail_day) = arrival(entry, now);
        let outside_retention = outside_backlog_retention(entry.received_at, now, retention_days);
        match trust_schema::schema::parse_batch_detailed(raw) {
            Ok(parsed) => {
                // PL-8: count every envelope the parser dropped.
                for failure in &parsed.failures {
                    metrics::counter!(
                        ds_runtime::metrics::metric_name("trust_backlog_consumer_errors_total"),
                        "operation" => "parse_envelope",
                        "msg_type" => failure.msg_type.clone()
                    )
                    .increment(1);
                }
                for message in parsed.messages {
                    if let Some(reason) = reasons::reason_message(
                        &message,
                        process_state,
                        arrival_rail_day,
                        received_at,
                    ) {
                        reasons.push(reason);
                    }
                    if let Some(event) = process::process_message(
                        &message,
                        process_state,
                        snapshot,
                        scope,
                        arrival_rail_day,
                        received_at,
                    ) {
                        // Still processed above (an old
                        // Activation parks the identity a newer
                        // Movement in the same replay needs),
                        // just not written.
                        if outside_retention {
                            metrics::counter!(ds_runtime::metrics::metric_name(
                                OUTSIDE_RETENTION_METRIC
                            ))
                            .increment(1);
                        } else {
                            if label_trains && let Some(label) = labels::label_for(&message, &event)
                            {
                                labels.push(label);
                            }
                            events.push(event);
                        }
                    }
                }
            }
            Err(err) => {
                tracing::error!(error = ?err, raw = %raw, "failed to parse TRUST batch; dead-lettering this payload");
                metrics::counter!(
                    ds_runtime::metrics::metric_name("trust_backlog_consumer_errors_total"),
                    "operation" => "parse_batch"
                )
                .increment(1);
                unparseable.push(unparseable_payload(raw, &err));
            }
        }
    }
    CollectedBatch {
        events,
        reasons,
        labels,
        unparseable,
    }
}

/// `trust_backlog_consumer_events_outside_retention_total`: events not
/// written because their entry arrived longer ago than
/// `trust_event_backlog`'s retention (see [`outside_backlog_retention`]).
const OUTSIDE_RETENTION_METRIC: &str = "trust_backlog_consumer_events_outside_retention_total";

/// Whether an entry that arrived at `received_at` (its stream id's time) is
/// older than `trust_event_backlog`'s `retention_days` at `now`, so its
/// events must not be written (2026-10-09 redelivery review).
///
/// `trust_event_backlog.received_at` is the row's insert time, and the
/// aggregator prunes on it. A consumer-group rewind (a Redis restart that
/// lost the group's position, an operator's `XGROUP SETID`) re-reads
/// entries that may be days old; stored again, each would live for another
/// full retention window, which defeats the TRUST licensing safeguard the
/// 1-day retention exists for. Such an entry has been written already, or
/// was never written in time, so dropping it loses nothing the retention
/// would have kept.
///
/// An entry with no known arrival time is kept (nothing to judge it by),
/// and `retention_days == 0` turns the check off.
fn outside_backlog_retention(
    received_at: Option<chrono::DateTime<chrono::Utc>>,
    now: chrono::DateTime<chrono::Utc>,
    retention_days: i64,
) -> bool {
    match received_at {
        Some(received_at) if retention_days > 0 => {
            received_at < now - chrono::TimeDelta::days(retention_days)
        }
        _ => false,
    }
}

#[cfg(test)]
mod rail_day_tests {
    use super::*;

    #[test]
    fn well_after_the_0200_cutoff_is_that_calendar_days_rail_day() {
        let at: chrono::DateTime<chrono::Utc> = "2026-09-05T13:00:00Z".parse().unwrap();
        assert_eq!(
            current_rail_day(at),
            "2026-09-05".parse::<chrono::NaiveDate>().unwrap()
        );
    }

    #[test]
    fn just_before_the_0200_cutoff_is_still_the_previous_calendar_days_rail_day() {
        // 00:30 UTC = 01:30 BST (September is daylight saving), clearly
        // before the 02:00 Europe/London cutoff.
        let at: chrono::DateTime<chrono::Utc> = "2026-09-05T00:30:00Z".parse().unwrap();
        assert_eq!(
            current_rail_day(at),
            "2026-09-04".parse::<chrono::NaiveDate>().unwrap()
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashSet;

    #[test]
    fn a_batch_with_a_pass_and_a_departure_keeps_only_the_departure() {
        let activation_and_movements = r#"[
            {"header":{"msg_type":"0003"},"body":{
                "train_id":"221832406","event_type":"PASS",
                "planned_timestamp":"1787941920000","actual_timestamp":"1787941920000",
                "loc_stanox":"87212","variation_status":"ON TIME"
            }},
            {"header":{"msg_type":"0003"},"body":{
                "train_id":"221832406","event_type":"DEPARTURE",
                "planned_timestamp":"1787942000000","actual_timestamp":"1787942000000",
                "loc_stanox":"87212","variation_status":"ON TIME"
            }}
        ]"#;
        let messages = trust_schema::schema::parse_batch(activation_and_movements).unwrap();

        let stanox = stanox_crs::StanoxCrsTable::from_records(vec![common::StanoxCrsRecord {
            stanox: "87212".to_string(),
            crs: "WAT".to_string(),
            tiploc: "WATRLMN".to_string(),
            station_name: "LONDON WATERLOO".to_string(),
            source_sequence: 1,
            change_time_minutes: None,
        }]);
        let scope = crs_index::StationScope::Catalogue(["WAT".to_string()].into_iter().collect());
        let mut state = process::ProcessorState::default();
        let today: chrono::NaiveDate = "2026-09-05".parse().unwrap();
        // Safely after the raw timestamp fixtures below (2026-08-28) -- this
        // test isn't about the plausibility guard, see
        // `process.rs`'s own `test_received_at` for that coverage.
        let received_at: chrono::DateTime<chrono::Utc> = "2099-01-01T00:00:00Z".parse().unwrap();

        let events: Vec<_> = messages
            .iter()
            .filter_map(|m| {
                process::process_message(m, &mut state, &stanox, &scope, today, received_at)
            })
            .collect();

        assert_eq!(
            events.len(),
            1,
            "the PASS event must be dropped, only the DEPARTURE kept"
        );
        assert_eq!(events[0].event_type, Some("DEPARTURE".to_string()));
    }

    fn utc(s: &str) -> chrono::DateTime<chrono::Utc> {
        s.parse().unwrap()
    }

    #[test]
    fn only_an_arrival_older_than_the_retention_is_outside_it() {
        let now = utc("2026-08-28T18:34:00Z");
        let day = 1;
        assert!(!outside_backlog_retention(
            Some(utc("2026-08-28T18:33:00Z")),
            now,
            day
        ));
        assert!(
            !outside_backlog_retention(Some(utc("2026-08-27T18:34:00Z")), now, day),
            "exactly at the boundary, still inside"
        );
        assert!(outside_backlog_retention(
            Some(utc("2026-08-27T18:33:59Z")),
            now,
            day
        ));
        assert!(
            !outside_backlog_retention(None, now, day),
            "an unknown arrival is kept"
        );
        assert!(
            !outside_backlog_retention(Some(utc("2020-01-01T00:00:00Z")), now, 0),
            "0 turns the check off"
        );
        assert!(!outside_backlog_retention(
            Some(utc("2026-08-26T18:34:00Z")),
            now,
            3
        ));
    }

    /// A deep rewind re-reads an entry from two days ago next to a fresh
    /// one: only the fresh entry's event is written.
    #[test]
    fn a_rewound_entry_older_than_the_retention_is_not_written() {
        let departure = |millis: &str| {
            format!(
                r#"{{"header":{{"msg_type":"0003"}},"body":{{
                    "train_id":"221832406","event_type":"DEPARTURE",
                    "planned_timestamp":"{millis}","actual_timestamp":"{millis}",
                    "loc_stanox":"87212","variation_status":"ON TIME"}}}}"#
            )
        };
        let stanox = stanox_crs::StanoxCrsTable::from_records(vec![common::StanoxCrsRecord {
            stanox: "87212".to_string(),
            crs: "WAT".to_string(),
            tiploc: "WATRLMN".to_string(),
            station_name: "LONDON WATERLOO".to_string(),
            source_sequence: 1,
            change_time_minutes: None,
        }]);
        let scope = crs_index::StationScope::Catalogue(["WAT".to_string()].into_iter().collect());
        let batch = [
            movement_feed::FeedEntry {
                payload: departure("1787769200000"),
                received_at: Some(utc("2026-08-26T18:33:30Z")),
            },
            movement_feed::FeedEntry {
                payload: departure("1787942000000"),
                received_at: Some(utc("2026-08-28T18:33:30Z")),
            },
        ];
        let now = utc("2026-08-28T18:34:00Z");

        let mut state = process::ProcessorState::default();
        let collected = collect_batch(&batch, &mut state, &stanox, &scope, now, 1, false);
        assert_eq!(collected.events.len(), 1, "{:?}", collected.events);
        // The fresh one (its timestamp after the Europe/London correction).
        assert_eq!(
            collected.events[0]
                .actual_timestamp
                .map(|at| at.date_naive().to_string())
                .as_deref(),
            Some("2026-08-28")
        );
        assert_eq!(collected.unparseable, []);

        let mut state = process::ProcessorState::default();
        let collected = collect_batch(&batch, &mut state, &stanox, &scope, now, 0, false);
        assert_eq!(collected.events.len(), 2, "0 turns the check off");
    }

    /// A departure at a station outside the catalogue is collected only
    /// with the all-stations scope; PASS is dropped under both; an unmapped
    /// STANOX is kept (NULL CRS, raw STANOX) under the all-stations scope.
    #[test]
    fn all_stations_collects_a_departure_outside_the_catalogue() {
        let payload = r#"[
            {"header":{"msg_type":"0003"},"body":{
                "train_id":"221832406","event_type":"PASS",
                "planned_timestamp":"1787941920000","actual_timestamp":"1787941920000",
                "loc_stanox":"87212","variation_status":"ON TIME"
            }},
            {"header":{"msg_type":"0003"},"body":{
                "train_id":"221832406","event_type":"DEPARTURE",
                "planned_timestamp":"1787942000000","actual_timestamp":"1787942000000",
                "loc_stanox":"99999","variation_status":"ON TIME"
            }},
            {"header":{"msg_type":"0003"},"body":{
                "train_id":"221832406","event_type":"DEPARTURE",
                "planned_timestamp":"1787942000000","actual_timestamp":"1787942000000",
                "loc_stanox":"87212","variation_status":"ON TIME"
            }}
        ]"#;
        let batch = [movement_feed::FeedEntry {
            payload: payload.to_string(),
            received_at: Some(utc("2026-08-28T18:33:30Z")),
        }];
        let stanox = stanox_crs::StanoxCrsTable::from_records(vec![common::StanoxCrsRecord {
            stanox: "87212".to_string(),
            crs: "WAT".to_string(),
            tiploc: "WATRLMN".to_string(),
            station_name: "LONDON WATERLOO".to_string(),
            source_sequence: 1,
            change_time_minutes: None,
        }]);
        let now = utc("2026-08-28T18:34:00Z");

        let catalogue = crs_index::StationScope::Catalogue(HashSet::new());
        let mut state = process::ProcessorState::default();
        let off = collect_batch(&batch, &mut state, &stanox, &catalogue, now, 1, false);
        assert!(off.events.is_empty(), "WAT is not in the catalogue");

        let mut state = process::ProcessorState::default();
        let on = collect_batch(
            &batch,
            &mut state,
            &stanox,
            &crs_index::StationScope::AllMapped,
            now,
            1,
            false,
        );
        assert_eq!(on.events.len(), 2, "{:?}", on.events);
        let unmapped = on.events.iter().find(|e| e.crs.is_none()).unwrap();
        assert_eq!(unmapped.loc_stanox.as_deref(), Some("99999"));
        let mapped = on.events.iter().find(|e| e.crs.is_some()).unwrap();
        assert_eq!(mapped.crs.as_deref(), Some("WAT"));
        assert_eq!(mapped.loc_stanox, None);
        assert_eq!(mapped.event_type.as_deref(), Some("DEPARTURE"));
    }

    /// A freight Activation is labelled only with the flag on, with the
    /// class from its headcode and the operator code from the message; the
    /// backlog events are the same either way.
    #[test]
    fn labels_are_collected_only_with_the_flag_on() {
        let payload = r#"[{"header":{"msg_type":"0001"},"body":{
            "train_id":"126X20AC15","train_uid":"C12345","toc_id":"55",
            "tp_origin_timestamp":"2026-08-28"
        }}]"#;
        let batch = [movement_feed::FeedEntry {
            payload: payload.to_string(),
            received_at: Some(utc("2026-08-28T18:33:30Z")),
        }];
        let stanox = stanox_crs::StanoxCrsTable::from_records(Vec::new());
        let scope = crs_index::StationScope::Catalogue(HashSet::new());
        let now = utc("2026-08-28T18:34:00Z");

        let mut state = process::ProcessorState::default();
        let off = collect_batch(&batch, &mut state, &stanox, &scope, now, 1, false);
        assert_eq!(off.labels, []);

        let mut state = process::ProcessorState::default();
        let on = collect_batch(&batch, &mut state, &stanox, &scope, now, 1, true);
        assert_eq!(
            serde_json::to_string(&on.events).unwrap(),
            serde_json::to_string(&off.events).unwrap(),
            "the backlog is unchanged by the flag"
        );
        assert_eq!(on.labels.len(), 1);
        assert_eq!(on.labels[0].train_uid, "C12345");
        assert_eq!(on.labels[0].service_date.to_string(), "2026-08-28");
        assert_eq!(
            on.labels[0].service_class,
            labels::ServiceClass::FreightOrEngineering
        );
        assert_eq!(on.labels[0].toc_id.as_deref(), Some("55"));
    }

    fn entry_arrived_at(at: &str) -> movement_feed::FeedEntry {
        movement_feed::FeedEntry {
            payload: String::new(),
            received_at: Some(utc(at)),
        }
    }

    /// A message that arrived at 01:59 London but is processed at 02:05 (a
    /// lagging consumer) is dated by the earlier rail day it arrived in.
    #[test]
    fn an_entry_that_arrived_before_0200_is_dated_by_the_earlier_rail_day() {
        // 00:59Z / 01:05Z on 2026-10-01 are 01:59 / 02:05 BST.
        let (received_at, rail_day) = arrival(
            &entry_arrived_at("2026-10-01T00:59:00Z"),
            utc("2026-10-01T01:05:00Z"),
        );
        assert_eq!(received_at, utc("2026-10-01T00:59:00Z"));
        assert_eq!(rail_day, "2026-09-30".parse::<chrono::NaiveDate>().unwrap());
    }

    #[test]
    fn an_entry_with_no_known_arrival_time_is_dated_by_now() {
        let now = utc("2026-10-01T01:05:00Z");
        let (received_at, rail_day) = arrival(&movement_feed::FeedEntry::new("p"), now);
        assert_eq!(received_at, now);
        assert_eq!(rail_day, "2026-10-01".parse::<chrono::NaiveDate>().unwrap());
    }

    /// End to end through `process_message`: an Activation with no
    /// `tp_origin_timestamp` that arrived at 23:59 London, processed at
    /// 00:05, keeps the `service_date` of the day it arrived on (processing
    /// time would put it in the post-midnight window and file it a day
    /// later).
    #[test]
    fn a_lagging_activation_keeps_the_service_date_of_its_arrival() {
        let activation =
            trust_schema::schema::TrustMessage::Activation(trust_schema::schema::Activation {
                train_id: "221832406".to_string(),
                train_uid: "C21373".to_string(),
                toc_id: Some("SW".to_string()),
                train_service_code: None,
                schedule_wtt_id: None,
                schedule_start_date: Some("2026-08-01".to_string()),
                schedule_end_date: Some("2026-12-01".to_string()),
                tp_origin_timestamp: None,
            });
        let stanox = stanox_crs::StanoxCrsTable::from_records(Vec::new());
        let scope = crs_index::StationScope::Catalogue(HashSet::new());
        // 22:59Z on 2026-09-30 is 23:59 BST; 23:05Z is 00:05 BST on 10-01.
        let (received_at, rail_day) = arrival(
            &entry_arrived_at("2026-09-30T22:59:00Z"),
            utc("2026-09-30T23:05:00Z"),
        );
        let event = process::process_message(
            &activation,
            &mut process::ProcessorState::default(),
            &stanox,
            &scope,
            rail_day,
            received_at,
        )
        .unwrap();
        assert_eq!(
            event.service_date,
            "2026-09-30".parse::<chrono::NaiveDate>().unwrap()
        );
    }
}

#[cfg(test)]
mod deliver_batch_tests {
    use movement_feed::FakeMovementFeed;

    use super::*;

    fn event(msg_type: &str, dedup_key: &str) -> common::TrustBacklogEventMessage {
        common::TrustBacklogEventMessage {
            crs: Some("WAT".to_string()),
            train_uid: None,
            train_id: "221832406".to_string(),
            service_date: "2026-09-05".parse().unwrap(),
            msg_type: msg_type.to_string(),
            event_type: Some("DEPARTURE".to_string()),
            planned_timestamp: None,
            actual_timestamp: None,
            variation_status: None,
            delay_minutes: None,
            dedup_key: dedup_key.to_string(),
            gbtt_timestamp: None,
            platform: None,
            loc_stanox: None,
        }
    }

    /// A feed that has handed out one batch, so `commit` has something to
    /// confirm (see `FakeMovementFeed::committed_count`).
    async fn feed_with_one_batch() -> FakeMovementFeed {
        let mut feed = FakeMovementFeed::new(vec![vec!["entry".to_string()]]);
        feed.next_batch().await.unwrap();
        feed
    }

    fn rejection(index: usize, dedup_key: &str) -> common::RejectedTrustBacklogRow {
        common::RejectedTrustBacklogRow {
            index,
            dedup_key: dedup_key.to_string(),
            sqlstate: "23514".to_string(),
            reason: "check_violation".to_string(),
            constraint: Some("trust_event_backlog_msg_type_check".to_string()),
            message: "new row violates check constraint".to_string(),
        }
    }

    /// The production incident's fix, consumer half: a batch where the write
    /// rejected a row is `ACKed` like any success, and the rejected row goes
    /// to the dead-letter sink with enough to recover it.
    #[tokio::test]
    async fn rejected_rows_are_dead_lettered_and_the_batch_is_acked() {
        let mut feed = feed_with_one_batch().await;
        let events = vec![event("0003", "good"), event("0009", "bad")];

        let outcome = deliver_batch(&mut feed, &events, &[], &sink::DB_OPERATIONS, async |_| {
            Ok(common::TrustBacklogIngestResponse {
                upserted: 1,
                rejected: vec![rejection(1, "bad")],
            })
        })
        .await;

        assert_eq!(outcome, Delivery::Committed);
        assert_eq!(feed.committed_count, 1, "the batch must be ACKed");
        assert_eq!(feed.dead_lettered.len(), 1);
        let letter = &feed.dead_lettered[0];
        assert_eq!(letter.reason, "rejected_by_db");
        let payload: common::TrustBacklogEventMessage =
            serde_json::from_str(&letter.payload).expect("payload is the rejected row as JSON");
        assert_eq!(payload.dedup_key, "bad");
        assert_eq!(payload.msg_type, "0009");
        assert!(letter.detail.contains("23514"), "{}", letter.detail);
        assert!(
            letter.detail.contains("trust_event_backlog_msg_type_check"),
            "{}",
            letter.detail
        );
    }

    #[tokio::test]
    async fn a_clean_batch_is_acked_with_nothing_dead_lettered() {
        let mut feed = feed_with_one_batch().await;
        let events = vec![event("0003", "good")];

        let outcome = deliver_batch(&mut feed, &events, &[], &sink::DB_OPERATIONS, async |_| {
            Ok(common::TrustBacklogIngestResponse {
                upserted: 1,
                rejected: vec![],
            })
        })
        .await;

        assert_eq!(outcome, Delivery::Committed);
        assert_eq!(feed.committed_count, 1);
        assert_eq!(feed.dead_lettered, []);
    }

    /// SIGTERM mid-write: the write finishes, then the batch is `ACKed`.
    #[tokio::test(start_paused = true)]
    async fn sigterm_mid_write_finishes_the_write_then_acks() {
        let mut feed = feed_with_one_batch().await;
        let events = vec![event("0003", "good")];
        let (trigger, mut shutdown) = Shutdown::manual();
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_secs(1)).await;
            trigger.trigger();
        });

        let delivery = deliver_batch(&mut feed, &events, &[], &sink::DB_OPERATIONS, async |_| {
            tokio::time::sleep(Duration::from_secs(3)).await;
            Ok(common::TrustBacklogIngestResponse {
                upserted: 1,
                rejected: vec![],
            })
        });
        let finished = finish_within(&mut shutdown, DRAIN_TIMEOUT, delivery).await;

        assert_eq!(finished, Finished::Drained(Delivery::Committed));
        assert_eq!(feed.committed_count, 1);
    }

    /// A write that outlasts the drain window is dropped and the batch is
    /// not `ACKed`: it stays pending for the next pod.
    #[tokio::test(start_paused = true)]
    async fn sigterm_with_a_write_that_outlasts_the_drain_acks_nothing() {
        let mut feed = feed_with_one_batch().await;
        let events = vec![event("0003", "good")];
        let (trigger, mut shutdown) = Shutdown::manual();
        trigger.trigger();

        let delivery = deliver_batch(&mut feed, &events, &[], &sink::DB_OPERATIONS, async |_| {
            std::future::pending::<()>().await;
            Ok(common::TrustBacklogIngestResponse {
                upserted: 1,
                rejected: vec![],
            })
        });
        let finished = finish_within(&mut shutdown, DRAIN_TIMEOUT, delivery).await;

        assert_eq!(finished, Finished::Abandoned);
        assert_eq!(feed.committed_count, 0);
        assert_eq!(feed.dead_lettered, []);
    }

    /// A transient failure must still leave the batch un-ACKed so it is
    /// retried.
    #[tokio::test]
    async fn a_failed_post_is_not_acked_or_dead_lettered() {
        let mut feed = feed_with_one_batch().await;
        let events = vec![event("0003", "good")];

        let outcome = deliver_batch(&mut feed, &events, &[], &sink::DB_OPERATIONS, async |_| {
            Err(anyhow::anyhow!("connection refused"))
        })
        .await;

        assert_eq!(outcome, Delivery::PostFailed);
        assert_eq!(feed.committed_count, 0);
        assert_eq!(feed.dead_lettered, []);
    }

    /// Consecutive undelivered batches wait longer and longer (1s, 2s, 4s,
    /// ... jittered, capped at 60s) instead of a flat 2s, and a delivered
    /// batch resets that.
    #[test]
    fn undelivered_batches_back_off_exponentially_and_reset_on_success() {
        let mut failures = ds_runtime::backoff::FailureStreak::new(DELIVERY_RETRY_BACKOFF);
        let mut previous_ceiling = Duration::ZERO;
        for attempt in 0..8 {
            let wait =
                delivery_wait(&Delivery::PostFailed, &mut failures).expect("a failed write waits");
            let ceiling = DELIVERY_RETRY_BACKOFF.ceiling(attempt);
            assert!(
                wait >= ceiling / 2 && wait <= ceiling,
                "{attempt}: {wait:?}"
            );
            assert!(ceiling >= previous_ceiling);
            previous_ceiling = ceiling;
        }
        assert_eq!(previous_ceiling, Duration::from_secs(60), "capped");
        assert!(delivery_wait(&Delivery::Rejected, &mut failures).is_some());
        assert!(delivery_wait(&Delivery::DeadLetterFailed, &mut failures).is_some());
        assert_eq!(delivery_wait(&Delivery::CommitFailed, &mut failures), None);
        assert_eq!(delivery_wait(&Delivery::Committed, &mut failures), None);
        assert_eq!(
            failures.failures(),
            0,
            "a delivered batch resets the streak"
        );
        let wait = delivery_wait(&Delivery::PostFailed, &mut failures).unwrap();
        assert!(wait <= Duration::from_secs(1), "{wait:?}");
    }

    /// If the rejected rows cannot be stored, `ACKing` would lose them: the
    /// batch stays pending and is retried instead.
    #[tokio::test]
    async fn a_failed_dead_letter_write_leaves_the_batch_un_acked() {
        let mut feed = feed_with_one_batch().await;
        feed.fail_next_dead_letter = true;
        let events = vec![event("0003", "good"), event("0009", "bad")];

        let outcome = deliver_batch(&mut feed, &events, &[], &sink::DB_OPERATIONS, async |_| {
            Ok(common::TrustBacklogIngestResponse {
                upserted: 1,
                rejected: vec![rejection(1, "bad")],
            })
        })
        .await;

        assert_eq!(outcome, Delivery::DeadLetterFailed);
        assert_eq!(feed.committed_count, 0);
    }

    /// PL-2: however many times the write fails transiently, nothing is
    /// dead-lettered, rejected or `ACKed` -- the batch just stays pending.
    #[tokio::test]
    async fn a_transient_failure_never_dead_letters_however_often_it_repeats() {
        let mut feed = feed_with_one_batch().await;
        let events = vec![event("0003", "good")];
        for kind in ["pool", "closed", "other"].into_iter().cycle().take(300) {
            let outcome =
                deliver_batch(&mut feed, &events, &[], &sink::DB_OPERATIONS, async |_| {
                    Err(match kind {
                        "pool" => anyhow::Error::new(sqlx::Error::PoolTimedOut),
                        "closed" => anyhow::Error::new(sqlx::Error::PoolClosed),
                        _ => anyhow::anyhow!("connection refused"),
                    })
                })
                .await;
            assert_eq!(outcome, Delivery::PostFailed, "{kind}");
        }
        assert_eq!(feed.committed_count, 0);
        assert_eq!(feed.dead_lettered, []);
        assert_eq!(feed.rejected_batches, [] as [String; 0]);
    }

    /// PL-2: an explicit data rejection of the batch goes to
    /// `reject_batch` (which isolates and dead-letters the poison entry).
    #[tokio::test]
    async fn a_refused_batch_goes_to_reject_batch() {
        let mut feed = feed_with_one_batch().await;
        let events = vec![event("0003", "good")];
        let outcome = deliver_batch(&mut feed, &events, &[], &sink::DB_OPERATIONS, async |_| {
            Err(common::ingest::DataRejected("bad row".to_string()).into())
        })
        .await;
        assert_eq!(outcome, Delivery::Rejected);
        assert_eq!(feed.committed_count, 0);
        assert_eq!(feed.rejected_batches.len(), 1);
        assert!(
            feed.rejected_batches[0].contains("bad row"),
            "{:?}",
            feed.rejected_batches
        );
    }

    /// A rejection under context layers -- `DataRejected` as the root, or
    /// attached as a context itself -- is still a rejection, and the
    /// dead-letter detail carries the whole chain, not just the outermost
    /// context (which named the write but not why it was refused).
    #[tokio::test]
    async fn a_refused_batch_under_context_keeps_its_cause_in_the_detail() {
        for wrap_as_context in [false, true] {
            let mut feed = feed_with_one_batch().await;
            let events = vec![event("0003", "good")];
            let outcome =
                deliver_batch(&mut feed, &events, &[], &sink::DB_OPERATIONS, async |_| {
                    let err = if wrap_as_context {
                        anyhow::anyhow!("SQLSTATE 23514")
                            .context(common::ingest::DataRejected("bad row".to_string()))
                    } else {
                        anyhow::Error::from(common::ingest::DataRejected("bad row".to_string()))
                    };
                    Err(err.context("writing the backlog batch"))
                })
                .await;
            assert_eq!(
                outcome,
                Delivery::Rejected,
                "wrap_as_context={wrap_as_context}"
            );
            assert_eq!(feed.rejected_batches.len(), 1);
            let detail = &feed.rejected_batches[0];
            assert!(detail.contains("writing the backlog batch"), "{detail}");
            assert!(detail.contains("data rejected: bad row"), "{detail}");
        }
    }

    /// Malformed input is dead-lettered, and the rest of the batch is still
    /// written and `ACKed`.
    #[tokio::test]
    async fn an_unparseable_payload_is_dead_lettered_and_the_batch_acked() {
        let mut feed = feed_with_one_batch().await;
        let raw = "{ not json";
        let err = trust_schema::schema::parse_batch(raw).unwrap_err();
        let events = vec![event("0003", "good")];
        let outcome = deliver_batch(
            &mut feed,
            &events,
            &[unparseable_payload(raw, &err)],
            &sink::DB_OPERATIONS,
            async |_| {
                Ok(common::TrustBacklogIngestResponse {
                    upserted: 1,
                    rejected: vec![],
                })
            },
        )
        .await;
        assert_eq!(outcome, Delivery::Committed);
        assert_eq!(feed.committed_count, 1);
        assert_eq!(feed.dead_lettered.len(), 1);
        assert_eq!(feed.dead_lettered[0].reason, "unparseable_payload");
        assert_eq!(feed.dead_lettered[0].payload, raw);
    }
}
