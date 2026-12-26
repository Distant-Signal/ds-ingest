//! The writer's stream half (spec §7.3, §10; plan 3a.3): one
//! [`StreamConsumer`] task per stream not `off`, whose [`Handler`] is
//! [`WriterHandler`], plus the hourly `MINID` trim of the dead-letter
//! streams.
//!
//! Modes (`INGEST_WRITER_STREAMS=station-samples:apply,full-coverage:apply`,
//! chart `ingestWriter.streams.<name>`; every stream `off` by default):
//!
//! - **`off`**: the stream is not read;
//! - **`apply`**: write, with the `ingest_dedup` insert in the same
//!   transaction.
//!
//! Release B (ingest phase 5) removed the cutover's `shadow` mode (decode,
//! validate and ACK, writing nothing, to compare with the api's `/private`
//! writes): a `shadow` now fails at startup ([`SHADOW_REMOVED`]).
//!
//! The Redis half (groups, PEL first, `XAUTOCLAIM`, dead letters, retries,
//! gauges) is `ingest_stream::consumer`.

use std::collections::BTreeMap;
use std::fmt;
use std::future::Future;
use std::str::FromStr;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, bail};
use chrono::{DateTime, Utc};
use ds_runtime::progress::Progress;
use ds_runtime::redis_conn::RedisConn;
use ingest_stream::{
    ConsumerConfig, Handled, Handler, HandlerError, SchemaId, StreamConsumer, StreamEntry, budget,
    streams,
};
use sqlx::PgPool;
use tokio::sync::watch;
use tokio::task::JoinSet;

use crate::dedup;
use crate::handlers::{Applied, Registry, SchemaHandler, classify};
use crate::observed::Observed;

/// A stream's mode.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Mode {
    #[default]
    Off,
    Apply,
}

/// Why `shadow` is refused: it only made sense while the api still wrote
/// the same rows through `/private`.
pub const SHADOW_REMOVED: &str = "the ingest stream mode \"shadow\" was removed in release B \
     (ingest phase 5, docs/ingest-phase5-runbook.md): with the api's /private routes gone \
     there is nothing to compare with; use \"apply\" or \"off\"";

impl FromStr for Mode {
    type Err = anyhow::Error;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "off" => Ok(Self::Off),
            "apply" => Ok(Self::Apply),
            "shadow" => bail!("{SHADOW_REMOVED}"),
            other => bail!("unknown ingest stream mode {other:?} (off or apply)"),
        }
    }
}

impl fmt::Display for Mode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Off => "off",
            Self::Apply => "apply",
        })
    }
}

/// One stream the writer can read: its short name (the mode key and chart
/// value), its key and the schemas it carries (spec §7.1).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct StreamSpec {
    pub name: &'static str,
    pub stream: &'static str,
    pub schemas: &'static [&'static str],
}

impl StreamSpec {
    /// The spec whose key is `stream`, if it is one of [`STREAMS`].
    pub fn by_stream(stream: &str) -> Option<Self> {
        STREAMS.iter().copied().find(|spec| spec.stream == stream)
    }

    /// Whether this stream carries schema `name` (spec §7.1). The writer
    /// applies nothing else from it, so a producer can only write the
    /// schemas of the streams its Redis ACL user may `XADD` to.
    pub fn carries(&self, name: &str) -> bool {
        self.schemas.contains(&name)
    }
}

/// The ingest streams (spec §7.1; D1: no `train-events`). Each
/// island-of-Ireland poller has its own stream, so its ACL user can produce
/// only its own schemas (2026-10-08 security review, H1).
pub const STREAMS: [StreamSpec; 12] = [
    StreamSpec {
        name: "station-samples",
        stream: streams::STATION_SAMPLES,
        // poller-ldbws's tracked-stop lane rides the same stream (DS-127),
        // and its arrivals sub-lane (DS-152); so do its failed board fetches
        // (DS-638).
        schemas: &[
            "station-samples",
            common::TRACKED_STOP_BOARDS_SCHEMA,
            common::TRACKED_STOP_ARRIVAL_BOARDS_SCHEMA,
            common::STATION_SAMPLE_FAILURES_SCHEMA,
        ],
    },
    StreamSpec {
        name: "full-coverage",
        stream: streams::FULL_COVERAGE,
        schemas: &[
            "full-coverage-stats",
            "full-coverage-window-stats",
            "station-full-coverage-samples",
        ],
    },
    StreamSpec {
        name: "tfl",
        stream: streams::TFL,
        schemas: &["tfl-line-status"],
    },
    // poller-tfl's daily stops job (TfL stop lookup, 2026-10-20) and its
    // route-sequences job (DS-151), both off by default.
    StreamSpec {
        name: "tfl-stops",
        stream: streams::TFL_STOPS,
        schemas: &[common::tfl_stops::SCHEMA, common::tfl_routes::SCHEMA],
    },
    StreamSpec {
        name: "reference",
        stream: streams::REFERENCE,
        schemas: &["tocs"],
    },
    StreamSpec {
        name: "ioi-gtfs",
        stream: streams::IOI_GTFS,
        schemas: &["ioi-stations", "ioi-lines"],
    },
    StreamSpec {
        name: "ioi-nir",
        stream: streams::IOI_NIR,
        schemas: &["ioi-stations", "ioi-lines"],
    },
    StreamSpec {
        name: "ioi-live",
        stream: streams::IOI_LIVE,
        schemas: &["ioi-station-samples", "ioi-live-stations"],
    },
    // One stream per transit network (transit spec §5, §9.1), off by
    // default.
    StreamSpec {
        name: "transit-metrolink",
        stream: streams::TRANSIT_METROLINK,
        schemas: &[
            common::transit::schema::TIMETABLE,
            common::transit::schema::TIMETABLE_COMMIT,
            common::transit::schema::SITUATIONS,
        ],
    },
    // darwin-relay's Darwin Push Port batches (DS-152), off by default.
    StreamSpec {
        name: "darwin",
        stream: streams::DARWIN,
        schemas: &[common::darwin::SCHEMA],
    },
    // Nottingham Express Transit (NET design §7): the same schemas, so
    // situations need no writer change if a source ever appears.
    StreamSpec {
        name: "transit-net",
        stream: streams::TRANSIT_NET,
        schemas: &[
            common::transit::schema::TIMETABLE,
            common::transit::schema::TIMETABLE_COMMIT,
            common::transit::schema::SITUATIONS,
        ],
    },
    // TfL's Underground, DLR and London Trams (the TfL design §9): the
    // same schemas; in practice only the timetable (its status comes from
    // the tfl stream).
    StreamSpec {
        name: "transit-tfl",
        stream: streams::TRANSIT_TFL,
        schemas: &[
            common::transit::schema::TIMETABLE,
            common::transit::schema::TIMETABLE_COMMIT,
            common::transit::schema::SITUATIONS,
        ],
    },
];

/// Every stream's mode (`INGEST_WRITER_STREAMS`): comma-separated
/// `<name>:<mode>`; a stream not listed is `off`, and the empty string
/// (the default) turns every stream off.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct StreamModes(BTreeMap<&'static str, Mode>);

impl FromStr for StreamModes {
    type Err = anyhow::Error;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        let mut modes = BTreeMap::new();
        for item in s.split(',').map(str::trim).filter(|item| !item.is_empty()) {
            let (name, mode) = item.split_once(':').with_context(|| {
                format!("INGEST_WRITER_STREAMS: {item:?} is not <stream>:<mode>")
            })?;
            let name = name.trim();
            let Some(spec) = STREAMS.iter().find(|spec| spec.name == name) else {
                bail!(
                    "INGEST_WRITER_STREAMS: unknown stream {name:?} (one of {})",
                    STREAMS.map(|spec| spec.name).join(", ")
                );
            };
            let mode: Mode = mode.trim().parse()?;
            if modes.insert(spec.name, mode).is_some() {
                bail!("INGEST_WRITER_STREAMS: {name:?} given twice");
            }
        }
        Ok(Self(modes))
    }
}

impl StreamModes {
    pub fn mode(&self, name: &str) -> Mode {
        self.0.get(name).copied().unwrap_or_default()
    }

    /// The streams not `off`, with their modes.
    pub fn active(&self) -> Vec<(StreamSpec, Mode)> {
        STREAMS
            .iter()
            .map(|spec| (*spec, self.mode(spec.name)))
            .filter(|(_, mode)| *mode != Mode::Off)
            .collect()
    }

    pub fn any_active(&self) -> bool {
        !self.active().is_empty()
    }

    /// Whether any stream writes (and so needs `ingest_dedup` pruned).
    pub fn any_apply(&self) -> bool {
        self.active().iter().any(|(_, mode)| *mode == Mode::Apply)
    }

    /// The active streams' schemas with no handler in `registry`, as
    /// `stream: schema`. Every entry of such a schema would be dead-lettered
    /// as an unknown name, so the writer refuses to start them.
    pub fn uncovered(&self, registry: &Registry) -> Vec<String> {
        self.active()
            .iter()
            .flat_map(|(spec, _)| {
                spec.schemas
                    .iter()
                    .filter(|schema| !registry.knows(schema))
                    .map(|schema| format!("{}: {schema}", spec.name))
            })
            .collect()
    }
}

impl fmt::Display for StreamModes {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let items: Vec<String> = STREAMS
            .iter()
            .map(|spec| format!("{}:{}", spec.name, self.mode(spec.name)))
            .collect();
        f.write_str(&items.join(","))
    }
}

/// The dead-letter reason of an entry whose schema its stream does not
/// carry ([`StreamSpec::schemas`]).
pub const SCHEMA_NOT_ALLOWED_ON_STREAM: &str = "schema_not_allowed_on_stream";

/// The dead-letter reason of an entry whose idempotency key does not start
/// with `<schema name>:` ([`ingest_stream::Envelope::snapshot_key`]).
pub const KEY_NOT_FOR_SCHEMA: &str = "key_not_for_schema";

/// The longest envelope `key` the writer admits, in bytes. A key is a schema
/// name, a producer's window and a counter or hash; darwin-relay's names
/// each topic partition it read (`<topic>:<partition>@<first>-<last>~<ms>`,
/// about 60 bytes plus the topic name, joined by commas, and a `/<i>` per
/// size split), so a batch spanning several partitions of a long-named
/// topic is a few hundred bytes. The limit leaves room for that and still
/// bounds the storage and log amplification an unbounded key would be (the
/// key is stored in `ingest_dedup` and logged) for any producer allowed to
/// `XADD`.
pub const MAX_KEY_LEN: usize = 2048;

/// The longest envelope `producer` (`<component>/<pod name>`) the writer
/// admits, in bytes: a Kubernetes pod name is at most 253.
pub const MAX_PRODUCER_LEN: usize = 512;

/// The `reason` prefix of an entry whose `key` or `producer` is too long.
pub const ENVELOPE_FIELD_TOO_LONG: &str = "envelope_field_too_long";

/// The writer's [`Handler`] for one stream in `apply`.
pub struct WriterHandler {
    pool: PgPool,
    registry: Arc<Registry>,
    spec: StreamSpec,
}

impl WriterHandler {
    pub fn new(pool: PgPool, registry: Arc<Registry>, spec: StreamSpec) -> Self {
        Self {
            pool,
            registry,
            spec,
        }
    }

    /// The entry's handler, once the entry may be applied from this stream
    /// at all. Checked before anything is written:
    ///
    /// - its schema must be one this stream carries, so a producer that may
    ///   `XADD` to one stream cannot write another stream's tables
    ///   ([`SCHEMA_NOT_ALLOWED_ON_STREAM`]);
    /// - its key must start with `<schema name>:`, as every producer's does
    ///   ([`ingest_stream::Envelope::snapshot_key`]), so one schema's entry
    ///   can never claim (and so suppress) another schema's dedup key
    ///   ([`KEY_NOT_FOR_SCHEMA`]);
    /// - its `key` and `producer` must be at most [`MAX_KEY_LEN`] and
    ///   [`MAX_PRODUCER_LEN`] bytes ([`ENVELOPE_FIELD_TOO_LONG`]).
    ///
    /// Any is [`HandlerError::Poison`]: dead-lettered with the reason.
    fn admit(&self, entry: &StreamEntry) -> Result<&dyn SchemaHandler, HandlerError> {
        let name = entry.envelope.schema.name();
        for (field, len, max) in [
            ("key", entry.envelope.key.len(), MAX_KEY_LEN),
            ("producer", entry.envelope.producer.len(), MAX_PRODUCER_LEN),
        ] {
            if len > max {
                return Err(HandlerError::Poison(format!(
                    "{ENVELOPE_FIELD_TOO_LONG}: {field} is {len} bytes (at most {max})"
                )));
            }
        }
        if !self.spec.carries(name) {
            return Err(HandlerError::Poison(format!(
                "{SCHEMA_NOT_ALLOWED_ON_STREAM}: {} does not carry schema {name:?} (only {})",
                self.spec.stream,
                self.spec.schemas.join(", ")
            )));
        }
        let key_schema = entry.envelope.key.split_once(':').map(|(prefix, _)| prefix);
        if key_schema != Some(name) {
            return Err(HandlerError::Poison(format!(
                "{KEY_NOT_FOR_SCHEMA}: key {:?} does not start with \"{name}:\"",
                entry.envelope.key
            )));
        }
        self.registry.lookup(&entry.envelope.schema)
    }

    async fn apply(&self, entry: &StreamEntry) -> Result<Handled, HandlerError> {
        let handler = self.admit(entry)?;
        let mut tx = self.pool.begin().await.map_err(|err| classify(&err))?;
        let claimed = dedup::claim(&mut tx, &entry.envelope.key, &entry.stream)
            .await
            .map_err(|err| classify(&err))?;
        if !claimed {
            // Rolled back on drop: nothing was written.
            return Ok(Handled::Duplicate);
        }
        let observed = Observed::for_entry(entry);
        let applied = handler.apply(&mut tx, entry, &observed).await?;
        tx.commit().await.map_err(|err| classify(&err))?;
        Ok(match applied {
            Applied::All => Handled::Applied,
            Applied::PartiallyRejected { reason, rejected } => {
                Handled::PartiallyRejected { reason, rejected }
            }
        })
    }
}

impl Handler for WriterHandler {
    async fn handle(&self, entry: &StreamEntry) -> Result<Handled, HandlerError> {
        let handled = self.apply(entry).await;
        if handled.is_ok() {
            heartbeat::record(1);
        }
        handled
    }

    /// A schema and version with a handler in the registry `handle` dispatches
    /// on: a bounded set, so its metric labels are safe from the first entry.
    /// A producer-chosen name or version stays unlabelled until accepted.
    fn knows_schema(&self, schema: &SchemaId) -> bool {
        self.registry.lookup(schema).is_ok()
    }
}

/// Dead-letter entries are kept 7 days (spec §7.1), as well as capped at
/// the source's `MAXLEN` on every XADD (I3).
pub const DEAD_LETTER_RETENTION: Duration = Duration::from_secs(7 * 24 * 3600);

/// How often the dead-letter streams are trimmed by age.
pub const DEAD_LETTER_TRIM_INTERVAL: Duration = Duration::from_secs(3600);

/// `XTRIM <dead-letter stream> MINID ~ <now - retention>`: drops dead-letter
/// entries older than `retention` (their ids are their dead-letter times).
/// Returns how many were removed.
pub async fn trim_dead_letters(
    conn: &mut RedisConn,
    dead_letter_stream: &str,
    now: DateTime<Utc>,
    retention: Duration,
) -> redis::RedisResult<u64> {
    let retention_ms = i64::try_from(retention.as_millis()).unwrap_or(i64::MAX);
    let min_id = now.timestamp_millis().saturating_sub(retention_ms).max(0);
    redis::cmd("XTRIM")
        .arg(dead_letter_stream)
        .arg("MINID")
        .arg("~")
        .arg(min_id)
        .query_async(conn)
        .await
}

/// What [`spawn`] needs.
pub struct StreamRuntime {
    pub client: redis::Client,
    pub pool: PgPool,
    pub registry: Arc<Registry>,
    /// This consumer's name in each group: fixed, not the pod name
    /// (`Config::stream_consumer`).
    pub consumer: String,
    pub stall_after: Duration,
    /// [`ConsumerConfig::unsupported_deadline`] for every stream
    /// (`INGEST_WRITER_UNSUPPORTED_DEADLINE_SECS`).
    pub unsupported_deadline: Option<Duration>,
}

/// The spawned stream tasks.
pub struct RunningStreams {
    tasks: JoinSet<()>,
    progress: Vec<(&'static str, Progress)>,
    shutdown: watch::Sender<bool>,
}

/// Spawns one consumer task per stream not `off` in `modes`, and the
/// dead-letter trim task. Each task connects to Redis itself (waiting for
/// it, beating its progress), so a Redis outage at startup does not hold
/// up the loops.
pub fn spawn(runtime: &StreamRuntime, modes: &StreamModes) -> RunningStreams {
    let (shutdown, _) = watch::channel(false);
    let mut tasks = JoinSet::new();
    let mut progress = Vec::new();
    let active = modes.active();
    for (spec, mode) in &active {
        let task_progress = Progress::new(runtime.stall_after);
        progress.push((spec.name, task_progress.clone()));
        let handler =
            WriterHandler::new(runtime.pool.clone(), Arc::clone(&runtime.registry), *spec);
        // Every stream is declared (`every_stream_is_declared_in_the_budget`);
        // the fallback is the spec's original dead-letter cap.
        let dead_letter_maxlen =
            budget::decl(spec.stream).map_or(10_000, budget::StreamDecl::dead_letter_maxlen);
        let mut config = ConsumerConfig::new(spec.stream, &runtime.consumer, dead_letter_maxlen);
        config.unsupported_deadline = runtime.unsupported_deadline;
        let client = runtime.client.clone();
        let stop = stopped(shutdown.subscribe());
        let mode = *mode;
        tasks.spawn(async move {
            let conn = ds_runtime::redis_conn::connect_until_ready(
                "Redis (ingest stream)",
                &client,
                ds_runtime::startup::CONNECT_BACKOFF,
                Some(&task_progress),
            )
            .await;
            tracing::info!(stream = %config.stream, %mode, "ingest stream consumer started");
            StreamConsumer::new(conn, config)
                .with_progress(task_progress)
                .run(&handler, stop)
                .await;
        });
    }
    if !active.is_empty() {
        let dead_letter_streams: Vec<String> = active
            .iter()
            .map(|(spec, _)| ingest_stream::dead_letter_stream(spec.stream))
            .collect();
        let client = runtime.client.clone();
        let stop = stopped(shutdown.subscribe());
        tasks.spawn(trim_task(client, dead_letter_streams, stop));
    }
    RunningStreams {
        tasks,
        progress,
        shutdown,
    }
}

/// Trims every dead-letter stream by age once an hour (the first right
/// after startup).
async fn trim_task(
    client: redis::Client,
    dead_letter_streams: Vec<String>,
    stop: impl Future<Output = ()>,
) {
    let mut stop = std::pin::pin!(stop);
    let connect = ds_runtime::redis_conn::connect_until_ready(
        "Redis (dead-letter trim)",
        &client,
        ds_runtime::startup::CONNECT_BACKOFF,
        None,
    );
    let mut conn = tokio::select! {
        () = stop.as_mut() => return,
        conn = connect => conn,
    };
    let mut interval = tokio::time::interval(DEAD_LETTER_TRIM_INTERVAL);
    interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    loop {
        tokio::select! {
            () = stop.as_mut() => return,
            _ = interval.tick() => {}
        }
        for dead_letter_stream in &dead_letter_streams {
            match trim_dead_letters(
                &mut conn,
                dead_letter_stream,
                Utc::now(),
                DEAD_LETTER_RETENTION,
            )
            .await
            {
                Ok(0) => {}
                Ok(removed) => {
                    tracing::info!(%dead_letter_stream, removed, "trimmed dead-letter entries older than 7 days");
                }
                Err(err) => {
                    tracing::warn!(%dead_letter_stream, error = %err, "dead-letter MINID trim failed; will retry next hour");
                }
            }
        }
    }
}

/// Resolves once `rx` sees `true` (or its sender is gone).
async fn stopped(mut rx: watch::Receiver<bool>) {
    let _ = rx.wait_for(|stop| *stop).await;
}

impl RunningStreams {
    /// The stream tasks that have made no progress within the stall window
    /// (a dead task stops beating, so it goes stalled too).
    pub fn stalled(&self) -> Vec<&'static str> {
        self.progress
            .iter()
            .filter(|(_, progress)| progress.is_stalled())
            .map(|(name, _)| *name)
            .collect()
    }

    pub fn len(&self) -> usize {
        self.progress.len()
    }

    pub fn is_empty(&self) -> bool {
        self.progress.is_empty()
    }

    /// Asks every task to stop between entries (a running handler is never
    /// cancelled), waits up to `grace`, then aborts what is left (an entry
    /// not yet acked is simply redelivered).
    pub async fn shutdown(mut self, grace: Duration) {
        let _ = self.shutdown.send(true);
        let drained = tokio::time::timeout(grace, async {
            while self.tasks.join_next().await.is_some() {}
        })
        .await;
        if drained.is_err() {
            tracing::warn!("ingest stream tasks did not stop within the grace period; aborting");
            self.tasks.shutdown().await;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn modes_parse_and_default_to_off() {
        let modes: StreamModes = "".parse().unwrap();
        assert!(!modes.any_active());
        assert_eq!(modes, StreamModes::default());
        assert_eq!(
            modes.to_string(),
            "station-samples:off,full-coverage:off,tfl:off,tfl-stops:off,reference:off,ioi-gtfs:off,ioi-nir:off,ioi-live:off,transit-metrolink:off,darwin:off,transit-net:off,transit-tfl:off"
        );

        let modes: StreamModes = " station-samples:apply, full-coverage : apply,tfl:off"
            .parse()
            .unwrap();
        assert_eq!(modes.mode("station-samples"), Mode::Apply);
        assert_eq!(modes.mode("full-coverage"), Mode::Apply);
        assert_eq!(modes.mode("tfl"), Mode::Off);
        assert_eq!(modes.mode("reference"), Mode::Off);
        assert!(modes.any_apply());
        let active: Vec<_> = modes
            .active()
            .iter()
            .map(|(spec, mode)| (spec.stream, *mode))
            .collect();
        assert_eq!(
            active,
            [
                ("ds:ingest:station-samples", Mode::Apply),
                ("ds:ingest:full-coverage", Mode::Apply)
            ]
        );
    }

    /// Release B removed `shadow`: it fails at startup, naming the reason.
    #[test]
    fn shadow_is_refused_with_the_reason() {
        let err = "tfl:shadow".parse::<StreamModes>().unwrap_err();
        assert!(
            format!("{err:#}").contains("removed in release B"),
            "{err:#}"
        );
    }

    #[test]
    fn bad_modes_are_refused() {
        for bad in [
            "station-samples",
            "station-samples:on",
            "train-events:apply",
            "tfl:apply,tfl:apply",
            "tfl:shadow",
        ] {
            assert!(bad.parse::<StreamModes>().is_err(), "{bad}");
        }
    }

    #[test]
    fn every_stream_is_declared_in_the_budget() {
        for spec in STREAMS {
            assert!(budget::decl(spec.stream).is_some(), "{}", spec.stream);
            assert_eq!(spec.stream, format!("ds:ingest:{}", spec.name));
        }
    }

    #[test]
    fn a_stream_with_no_handler_is_uncovered() {
        // Every stream has its handlers since 3a.6 and 3c.1, so an empty
        // registry shows the check.
        let modes: StreamModes = "tfl:apply".parse().unwrap();
        assert_eq!(modes.uncovered(&Registry::new()), ["tfl: tfl-line-status"]);
        // Plans 3a.6 and 3c.1: every stream is covered.
        let modes: StreamModes = "station-samples:apply,full-coverage:apply,tfl:apply,tfl-stops:apply,reference:apply,ioi-gtfs:apply,ioi-nir:apply,ioi-live:apply,transit-metrolink:apply,transit-net:apply,transit-tfl:apply"
            .parse()
            .unwrap();
        assert_eq!(
            modes.uncovered(&crate::handlers::registry()),
            [] as [String; 0]
        );
        let off = StreamModes::default();
        assert_eq!(
            off.uncovered(&crate::handlers::registry()),
            [] as [String; 0]
        );
    }

    /// Plan 3c.1: the tfl, reference and island-of-Ireland streams have a
    /// handler for every schema they carry.
    #[test]
    fn the_phase_3c_streams_are_covered() {
        let modes: StreamModes =
            "tfl:apply,reference:apply,ioi-gtfs:apply,ioi-nir:apply,ioi-live:apply"
                .parse()
                .unwrap();
        assert!(
            modes.uncovered(&crate::handlers::registry()).is_empty(),
            "{:?}",
            modes.uncovered(&crate::handlers::registry())
        );
    }

    /// Every stream key is a [`STREAMS`] entry's, and each schema the
    /// writer has a handler for is carried by some stream.
    #[test]
    fn streams_are_found_by_key() {
        for spec in STREAMS {
            assert_eq!(StreamSpec::by_stream(spec.stream), Some(spec));
        }
        assert_eq!(StreamSpec::by_stream("ds:ingest:island-of-ireland"), None);
        let live = StreamSpec::by_stream(streams::IOI_LIVE).unwrap();
        assert!(live.carries("ioi-station-samples"));
        assert!(live.carries("ioi-live-stations"));
        assert!(!live.carries("ioi-stations"));
        let transit = StreamSpec::by_stream(streams::TRANSIT_METROLINK).unwrap();
        assert_eq!(transit.name, "transit-metrolink");
        assert!(transit.carries("transit-timetable"));
        assert!(transit.carries("transit-timetable-commit"));
        assert!(transit.carries("transit-situations"));
        assert!(!transit.carries("tfl-line-status"));
        assert_eq!(
            "transit-metrolink:apply"
                .parse::<StreamModes>()
                .unwrap()
                .mode("transit-metrolink"),
            Mode::Apply
        );
        let net = StreamSpec::by_stream(streams::TRANSIT_NET).unwrap();
        assert_eq!(net.name, "transit-net");
        assert_eq!(net.schemas, transit.schemas);
        assert_eq!(
            crate::handlers::transit::stream_network(net.stream)
                .unwrap()
                .as_str(),
            "net"
        );
        let tfl = StreamSpec::by_stream(streams::TRANSIT_TFL).unwrap();
        assert_eq!(tfl.name, "transit-tfl");
        assert_eq!(tfl.schemas, transit.schemas);
        assert_eq!(
            crate::handlers::transit::stream_network(tfl.stream)
                .unwrap()
                .as_str(),
            "tfl"
        );
    }

    /// Security review H1 (2026-10-08): an entry whose schema its stream
    /// does not carry, or whose key is not `<schema name>:...`, is poison
    /// before any database work (this pool never connects).
    #[tokio::test]
    async fn an_entry_off_its_stream_or_its_key_is_poison() {
        use common::time::Instant;
        use ingest_stream::Envelope;

        let pool = sqlx::postgres::PgPoolOptions::new()
            .connect_lazy("postgres://nobody@localhost/none")
            .unwrap();
        let registry = Arc::new(crate::handlers::registry());
        let live = StreamSpec::by_stream(streams::IOI_LIVE).unwrap();
        let entry = |schema: &str, key: &str| StreamEntry {
            stream: live.stream.to_owned(),
            id: "1-0".to_owned(),
            envelope: Envelope::new(
                SchemaId::new(schema, 1).unwrap(),
                "test/pod",
                key,
                Instant::now(),
                &Vec::<u8>::new(),
            )
            .unwrap(),
        };
        let poison = |result: Result<Handled, HandlerError>, reason: &str| match result {
            Err(HandlerError::Poison(got)) => assert!(got.starts_with(reason), "{got}"),
            other => panic!("expected poison {reason}, got {other:?}"),
        };
        let handler = WriterHandler::new(pool, registry, live);
        // Another poller's schema on this poller's stream.
        poison(
            handler
                .handle(&entry("ioi-stations", "ioi-stations:b:1/1"))
                .await,
            SCHEMA_NOT_ALLOWED_ON_STREAM,
        );
        // A schema of another stream altogether.
        poison(
            handler.handle(&entry("tocs", "tocs:b:1/1")).await,
            SCHEMA_NOT_ALLOWED_ON_STREAM,
        );
        // An oversized key or producer, before anything touches the database.
        let long_key = format!("ioi-station-samples:{}", "k".repeat(MAX_KEY_LEN));
        poison(
            handler
                .handle(&entry("ioi-station-samples", &long_key))
                .await,
            ENVELOPE_FIELD_TOO_LONG,
        );
        let mut long_producer = entry("ioi-station-samples", "ioi-station-samples:b:1/1");
        long_producer.envelope.producer = "p".repeat(MAX_PRODUCER_LEN + 1);
        poison(
            handler.handle(&long_producer).await,
            ENVELOPE_FIELD_TOO_LONG,
        );
        // This stream's schema with another schema's key, or none.
        for key in [
            "tocs:b:1/1",
            "ioi-station-samples",
            "ioi-station-samples-x:b",
        ] {
            poison(
                handler.handle(&entry("ioi-station-samples", key)).await,
                KEY_NOT_FOR_SCHEMA,
            );
        }
    }

    /// Only a schema and version the registry has a handler for earns its
    /// metric labels before an entry of it is accepted.
    #[tokio::test]
    async fn only_a_registered_schema_is_known() {
        let pool = sqlx::postgres::PgPoolOptions::new()
            .connect_lazy("postgres://nobody@localhost/none")
            .unwrap();
        let live = StreamSpec::by_stream(streams::IOI_LIVE).unwrap();
        let handler = WriterHandler::new(pool, Arc::new(crate::handlers::registry()), live);
        let schema = |name: &str, version: u32| SchemaId::new(name, version).unwrap();
        assert!(handler.knows_schema(&schema("ioi-station-samples", 1)));
        assert!(handler.knows_schema(&schema("darwin-pushport", 1)));
        // An unregistered name, and a registered name at an unregistered version.
        assert!(!handler.knows_schema(&schema("made-up-by-a-producer", 1)));
        assert!(!handler.knows_schema(&schema("ioi-station-samples", 999)));
    }
}
