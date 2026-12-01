//! `ingest-writer` (spec §10, plan 1B.6 and 3a.3): connects as the writer
//! role, loads the line catalogue, serves health and metrics, (with
//! `INGEST_WRITER_LOOPS` on) runs the train-domain loops under their
//! advisory locks, and (with any `INGEST_WRITER_STREAMS` stream not `off`)
//! consumes the Redis ingest streams. See `loops.rs` and `stream.rs`.

use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;

use clap::Parser;
use ds_store::loops::{LockSession, LoopRunner};
use ingest_writer::config::Config;

/// jemalloc, not glibc malloc (DS-390). The writer runs on 16 tokio
/// workers, and a large one-off job (the CORPUS crosswalk comparison reads
/// every CORPUS row and the timetable, about 60 MiB) lands on whichever
/// worker polls it. glibc grows that thread's arena and does not shrink it,
/// so RSS stepped up with each run on a new thread and never came down.
/// jemalloc purges freed pages back to the OS ([`MALLOC_CONF`]).
#[global_allocator]
static GLOBAL: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;

/// jemalloc's options, which it reads from this symbol when it starts:
/// a background thread purges unused pages (without it, purging only
/// happens when memory is allocated or freed, so an idle writer keeps the
/// last job's pages). Freed pages go back to the OS about a second after a
/// job (`dirty_decay_ms`), skipping the lazy `MADV_FREE` stage
/// (`muzzy_decay_ms:0`), which would still count in the pod's RSS. On a
/// synthetic CORPUS-sized load run 24 times on 16 workers, idle RSS was
/// 125 MiB with glibc (148 MiB with `MALLOC_ARENA_MAX=2`) and 10 MiB with
/// this, and peak RSS 151 MiB against 81 MiB. `_RJEM_MALLOC_CONF` in the
/// environment still overrides it.
#[expect(
    unsafe_code,
    reason = "jemalloc reads its options from an exported C symbol"
)]
// SAFETY: a NUL-terminated byte string with 'static lifetime that nothing
// writes; jemalloc only reads it, as the `const char *` its
// `_rjem_malloc_conf` (tikv-jemalloc-sys' prefixed `malloc_conf`) is. No
// other symbol in the binary has this name.
#[unsafe(export_name = "_rjem_malloc_conf")]
static MALLOC_CONF: &[u8; 60] = b"background_thread:true,dirty_decay_ms:1000,muzzy_decay_ms:0\0";

const APPLICATION_NAME: &str = "distant-signal-ingest-writer";
/// The lock session's `pg_stat_activity.application_name`, so whoever holds
/// a loop lock is visible beside `pg_locks`.
const LOCK_APPLICATION_NAME: &str = "distant-signal-ingest-writer-locks";
/// Spec §6.6: pool 6, role limit 7 (the lock session is the seventh).
const DEFAULT_MAX_CONNECTIONS: u32 = 6;
/// How often `/livez`'s watchdog checks the loops.
const WATCHDOG_INTERVAL: Duration = Duration::from_secs(10);
/// How long the stream tasks get to finish their current entry on
/// shutdown, inside the pod's 30 s termination grace.
const STREAM_SHUTDOWN_GRACE: Duration = Duration::from_secs(20);

/// What `--print-config-defaults` prints (`ds_runtime::service_args`).
fn config_defaults() -> ds_runtime::service_args::ConfigDefaults {
    // Every budgeted ingest stream with the MAXLEN it is trimmed to: the
    // chart's ingestStreamBacklog and ingestStreamStalled alerts must name
    // exactly these.
    let streams: serde_json::Map<String, serde_json::Value> = ingest_stream::budget::INGEST_STREAMS
        .iter()
        .map(|decl| (decl.stream.to_owned(), decl.maxlen().into()))
        .collect();
    ds_runtime::service_args::ConfigDefaults::for_config::<Config>("ingest-writer")
        .postgres_pool(DEFAULT_MAX_CONNECTIONS)
        .db_role(ds_store::schema::DbRole::Writer.key())
        .contract("ingest_stream_maxlen", streams)
}

#[tokio::main]
async fn main() -> std::process::ExitCode {
    ds_runtime::service_args::exit_if_print_config_defaults(config_defaults);
    ds_runtime::logging::exit_code(run().await)
}

async fn run() -> anyhow::Result<()> {
    let config = Config::parse();
    config.validate()?;
    ds_runtime::logging::init("ingest-writer");

    if config.metrics.metrics_enabled {
        ds_runtime::metrics::install(config.metrics_port)?;
        ds_store::pool::register_metrics();
        // Every outcome at 0, so DistantSignalTrainEventOutboxRejected's
        // increase() sees the first rejection.
        ds_store::tracking::outbox::register_metrics();
    }
    // One INFO line per interval: alive, items done, idle time (docs/ingest-heartbeat.md).
    let _heartbeat = heartbeat::spawn(config.heartbeat.interval());
    ingest_writer::telemetry::export_stream_modes(&config.streams);

    let (ready, progress) = health_http::spawn_worker(&config.health);
    // INF-5: wait for Postgres instead of exiting into CrashLoopBackOff.
    // `/healthz` stays 503 until this returns; `/livez` stays 200.
    // ds_store's PoolSettings: ds_runtime::pg's, plus the db_pool_* metrics.
    let pool = ds_store::pool::PoolSettings::from_env(APPLICATION_NAME, DEFAULT_MAX_CONNECTIONS)?
        .connect_until_ready(config.database_url.expose(), Some(&progress))
        .await?;
    // The schema gate (spec §12.2, plan 1B.2): before readiness and before
    // any loop starts; exits after 15 minutes.
    ds_store::schema::wait_for_schema(&pool, ds_store::schema::DbRole::Writer, Some(&progress))
        .await?;
    ready.store(true, Ordering::Relaxed);
    // Every replica, outside the loop locks: it only reads.
    tokio::spawn(ingest_writer::telemetry::freshness_loop(pool.clone()));
    tracing::info!(
        lines = config.lines.len(),
        loops_enabled = config.loops_enabled,
        "ingest-writer started"
    );

    let streams = start_streams(&config, &pool)?;

    let mut runner = LoopRunner::new(pool.clone(), LockSession::new(pool, LOCK_APPLICATION_NAME));
    if config.loops_enabled {
        ingest_writer::loops::register(&mut runner, &config)?;
    }
    if config.streams.any_apply() {
        // Whatever INGEST_WRITER_LOOPS says: the keys belong to the streams.
        runner.register(ingest_writer::dedup::prune_loop(
            ingest_writer::dedup::PRUNE_INTERVAL,
        ))?;
    }
    let running = runner.spawn(config.health.stall_after());
    tracing::info!(loops = running.len(), "background loops started");

    // `/livez` follows the loops and the stream tasks: the shared Progress
    // is beaten only while none is stalled, so one wedged loop or stream
    // fails liveness even though the others keep ticking (spec §10,
    // Health).
    let shutdown = shutdown_signal();
    tokio::pin!(shutdown);
    let mut watchdog = tokio::time::interval(WATCHDOG_INTERVAL);
    loop {
        tokio::select! {
            () = &mut shutdown => break,
            _ = watchdog.tick() => {
                let mut stalled = running.stalled();
                if let Some(streams) = &streams {
                    stalled.extend(streams.stalled());
                }
                if stalled.is_empty() {
                    progress.beat();
                } else {
                    tracing::warn!(?stalled, "a background loop or ingest stream has made no progress within the stall window");
                }
            }
        }
    }
    tracing::info!("shutdown signal received; stopping the streams and releasing the loop locks");
    if let Some(streams) = streams {
        streams.shutdown(STREAM_SHUTDOWN_GRACE).await;
    }
    running.shutdown().await;
    Ok(())
}

/// Spawns the ingest stream consumers (plan 3a.3) when any stream is not
/// `off`; `None` otherwise (the default), without touching Redis.
fn start_streams(
    config: &Config,
    pool: &sqlx::PgPool,
) -> anyhow::Result<Option<ingest_writer::stream::RunningStreams>> {
    if !config.streams.any_active() {
        return Ok(None);
    }
    let registry =
        ingest_writer::handlers::registry_with(ingest_writer::handlers::snapshots::Options {
            changed_rows_only: config.changed_rows_only,
            ioi_train_history_retention_days: config.ioi_train_history_retention_days,
            ioi_tracked_train_history_retention_days: config
                .ioi_tracked_train_history_retention_days,
            ioi_trains_snapshot_guard_max_days: config.ioi_trains_snapshot_guard_max_days,
        });
    if config.changed_rows_only {
        tracing::info!(
            "INGEST_WRITER_CHANGED_ROWS_ONLY: station-full-coverage-samples writes changed rows only"
        );
    }
    let uncovered = config.streams.uncovered(&registry);
    anyhow::ensure!(
        uncovered.is_empty(),
        "INGEST_WRITER_STREAMS ({}) turns on streams whose schemas this writer has no handler \
         for ({}); every entry would be dead-lettered as an unknown schema. Set them to off.",
        config.streams,
        uncovered.join(", ")
    );
    // REDIS_USERNAME and REDIS_PASSWORD, when set, are applied here
    // (ds_runtime::redis_auth). The result carries the password: never log it.
    let redis_url = ds_runtime::redis_auth::redis_url_with_credentials(
        config.redis_url.as_deref().unwrap_or_default(),
        config.redis_username.as_deref(),
        config.redis_password.as_ref(),
    )?;
    let runtime = ingest_writer::stream::StreamRuntime {
        client: redis::Client::open(redis_url.expose())?,
        pool: pool.clone(),
        registry: Arc::new(registry),
        consumer: config.consumer_name(),
        stall_after: config.health.stall_after(),
        unsupported_deadline: config.unsupported_deadline(),
    };
    let streams = ingest_writer::stream::spawn(&runtime, &config.streams);
    tracing::info!(
        modes = %config.streams,
        consumer = %runtime.consumer,
        pod = config.pod_name.as_deref().unwrap_or_default(),
        tasks = streams.len(),
        "ingest stream consumers started"
    );
    Ok(Some(streams))
}

async fn shutdown_signal() {
    #[cfg(unix)]
    {
        match tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()) {
            Ok(mut sigterm) => {
                tokio::select! {
                    _ = sigterm.recv() => {}
                    _ = tokio::signal::ctrl_c() => {}
                }
            }
            Err(err) => {
                tracing::warn!(error = ?err, "could not install a SIGTERM handler; Ctrl-C only");
                let _ = tokio::signal::ctrl_c().await;
            }
        }
    }
    #[cfg(not(unix))]
    {
        let _ = tokio::signal::ctrl_c().await;
    }
}
