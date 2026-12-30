//! Plan 3c.1's handlers against a live database (`DATABASE_URL`, a
//! migrated database; `cargo test -p ingest-writer --test phase3c_handlers
//! -- --ignored --test-threads=1`), through [`WriterHandler`] in `apply`
//! mode with the writer's real [`registry`]: `tfl-line-status/1`, `tocs/1`
//! and the three island-of-Ireland schemas.
//!
//! CI also runs them as the writer's own role (the per-service step), where
//! `line_status`'s row policy (plan 3c.3) applies: they only write `TfL`
//! rows, and the one that seeds an aggregator row checks the policy's
//! refusal instead when it cannot.
//!
//! Fixture keys: line ids `TEST-3C-*`, TOC `9Z` (`atoc_code` is two
//! characters; no real ATOC code starts with a digit), island-of-Ireland
//! ids `TEST-3C-*`; `ingest_dedup` keys carry a random prefix. Note that a
//! `TfL` snapshot prunes every other `TfL` line, as on the api's route.

#![expect(
    clippy::unwrap_used,
    clippy::expect_used,
    reason = "test code: a panic is the right failure in a test"
)]

use std::sync::Arc;

use chrono::{DateTime, TimeDelta, Utc};
use common::island_of_ireland::{
    IslandOfIrelandLineDefinition, IslandOfIrelandLiveStation, IslandOfIrelandNetwork,
    IslandOfIrelandStation, IslandOfIrelandStationSample,
};
use common::{LineStatus, LineStatusReport, TocReference};
use ingest_stream::{Envelope, Handled, Handler, HandlerError, SchemaId, StreamEntry};
use ingest_writer::handlers::snapshots::Options;
use ingest_writer::handlers::{registry, registry_with};
use ingest_writer::stream::{StreamSpec, WriterHandler};
use serde::Serialize;
use sqlx::PgPool;

fn rand_suffix() -> String {
    use std::hash::{BuildHasher, Hasher};
    let mut hasher = std::collections::hash_map::RandomState::new().build_hasher();
    hasher.write_u128(
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos(),
    );
    format!("{:016x}", hasher.finish())
}

struct Db {
    pool: PgPool,
    /// Fixture cleanup: `MIGRATION_DATABASE_URL` (the owner, under
    /// scripts/test-postgres-roles.py) when set, since the narrow writer
    /// role may not delete what its handlers write; else `DATABASE_URL`.
    admin: PgPool,
    prefix: String,
}

impl Db {
    async fn new() -> Self {
        let url = std::env::var("DATABASE_URL").expect("DATABASE_URL must be set to run this test");
        let pool = sqlx::postgres::PgPoolOptions::new()
            .max_connections(2)
            .connect(&url)
            .await
            .expect("connect");
        let admin = match std::env::var("MIGRATION_DATABASE_URL") {
            Ok(admin_url) => sqlx::postgres::PgPoolOptions::new()
                .max_connections(1)
                .connect(&admin_url)
                .await
                .expect("connect MIGRATION_DATABASE_URL"),
            Err(_) => pool.clone(),
        };
        Self {
            pool,
            admin,
            prefix: format!("p3c-test-{}:", rand_suffix()),
        }
    }

    fn entry<T: Serialize>(
        &self,
        stream: &str,
        schema: &str,
        key: &str,
        produced_at: DateTime<Utc>,
        payload: &T,
    ) -> StreamEntry {
        StreamEntry {
            stream: stream.to_owned(),
            id: "1-0".to_owned(),
            envelope: Envelope::new(
                SchemaId::new(schema, 1).unwrap(),
                "test/pod",
                format!("{schema}:{}{key}", self.prefix),
                produced_at.into(),
                payload,
            )
            .unwrap(),
        }
    }

    async fn apply(&self, entry: &StreamEntry) -> Result<Handled, HandlerError> {
        // The entry's own stream's handler, as the writer runs one per
        // stream (security review H1: a stream applies only its schemas).
        let spec = StreamSpec::by_stream(&entry.stream).expect("a writer stream");
        WriterHandler::new(self.pool.clone(), Arc::new(registry()), spec)
            .handle(entry)
            .await
    }

    /// Applies `entry` with a registry built from `options`, which must be
    /// [`Handled::Applied`].
    async fn applied_with(&self, entry: &StreamEntry, options: Options) {
        let spec = StreamSpec::by_stream(&entry.stream).expect("a writer stream");
        let result = WriterHandler::new(self.pool.clone(), Arc::new(registry_with(options)), spec)
            .handle(entry)
            .await;
        assert!(
            matches!(result, Ok(Handled::Applied)),
            "{}: {result:?}",
            entry.envelope.key
        );
    }

    /// Applies `entry`, which must be [`Handled::Applied`].
    async fn applied(&self, entry: &StreamEntry) {
        let result = self.apply(entry).await;
        assert!(
            matches!(result, Ok(Handled::Applied)),
            "{}: {result:?}",
            entry.envelope.key
        );
    }

    /// Moves `source`'s freshness marker far into the past, so the marker
    /// a test then writes is its own (the marker never moves backwards).
    async fn age_freshness(&self, source: &str) {
        sqlx::query(
            "UPDATE ingest_freshness SET fetched_at = '2000-01-01T00:00:00Z' WHERE source = $1",
        )
        .bind(source)
        .execute(&self.pool)
        .await
        .unwrap();
    }

    async fn freshness(&self, source: &str) -> Option<DateTime<Utc>> {
        sqlx::query_scalar("SELECT fetched_at FROM ingest_freshness WHERE source = $1")
            .bind(source)
            .fetch_optional(&self.pool)
            .await
            .unwrap()
    }

    async fn cleanup(&self) {
        for sql in [
            "DELETE FROM ingest_dedup WHERE key LIKE '%:' || $1 || '%'",
            "DELETE FROM line_status_history WHERE line_id LIKE 'TEST-3C-%' AND $1 <> ''",
            "DELETE FROM line_status WHERE line_id LIKE 'TEST-3C-%' AND $1 <> ''",
            "DELETE FROM tocs WHERE atoc_code = '9Z' AND $1 <> ''",
            "DELETE FROM island_of_ireland_stations WHERE id LIKE 'TEST-3C-%' AND $1 <> ''",
            "DELETE FROM island_of_ireland_lines WHERE id LIKE 'TEST-3C-%' AND $1 <> ''",
            "DELETE FROM island_of_ireland_station_samples WHERE station_id LIKE 'TEST-3C-%' AND $1 <> ''",
            "DELETE FROM island_of_ireland_live_stations WHERE code LIKE 'TEST-3C-%' AND $1 <> ''",
            "DELETE FROM island_of_ireland_train_calls WHERE train_code LIKE 'Z3C%' AND $1 <> ''",
            "DELETE FROM island_of_ireland_trains WHERE train_code LIKE 'Z3C%' AND $1 <> ''",
            "DELETE FROM journeys WHERE user_id = 'test-3c-ioi-user' AND $1 <> ''",
            "DELETE FROM train_subscriptions WHERE user_id = 'test-3c-ioi-user' AND $1 <> ''",
            "DELETE FROM users WHERE id = 'test-3c-ioi-user' AND $1 <> ''",
            "DELETE FROM trains WHERE train_uid LIKE 'ie:Z3C%' AND $1 <> ''",
        ] {
            sqlx::query(sql)
                .bind(&self.prefix)
                .execute(&self.admin)
                .await
                .unwrap_or_else(|err| panic!("{sql}: {err}"));
        }
    }
}

/// A line with every optional field empty, for `..test_line()`.
fn test_line() -> IslandOfIrelandLineDefinition {
    IslandOfIrelandLineDefinition {
        id: String::new(),
        name: String::new(),
        network: IslandOfIrelandNetwork::RepublicOfIreland,
        stations: vec![],
        short_name: None,
        agency: None,
        color: None,
        text_color: None,
        replaces: vec![],
    }
}

/// The envelope's precision: milliseconds.
fn at_millis(at: DateTime<Utc>) -> DateTime<Utc> {
    DateTime::from_timestamp_millis(at.timestamp_millis()).unwrap()
}

fn statuses(severity: u8) -> Vec<LineStatus> {
    serde_json::from_value(serde_json::json!([{
        "severity": severity,
        "reason": format!("severity {severity}"),
        "validity": { "from_date": "2026-10-08T02:00:00Z", "to_date": null, "is_now": true },
        "data_quality": "tfl"
    }]))
    .unwrap()
}

fn report(id: &str, severity: u8) -> LineStatusReport {
    LineStatusReport {
        id: id.to_owned(),
        name: format!("{id} name"),
        mode_name: "tube".to_owned(),
        operators: vec!["TfL".to_owned()],
        statuses: statuses(severity),
    }
}

/// `(computed_at, source_updated_at, severity)` of a line.
async fn line(db: &Db, id: &str) -> Option<(DateTime<Utc>, Option<DateTime<Utc>>, String)> {
    sqlx::query_as(
        "SELECT computed_at, source_updated_at, statuses->0->>'severity' \
         FROM line_status WHERE line_id = $1",
    )
    .bind(id)
    .fetch_optional(&db.pool)
    .await
    .unwrap()
}

async fn history(db: &Db, id: &str) -> Vec<DateTime<Utc>> {
    sqlx::query_scalar("SELECT computed_at FROM line_status_history WHERE line_id = $1 ORDER BY id")
        .bind(id)
        .fetch_all(&db.pool)
        .await
        .unwrap()
}

fn tfl_entry(db: &Db, key: &str, at: DateTime<Utc>, reports: &[LineStatusReport]) -> StreamEntry {
    db.entry("ds:ingest:tfl", "tfl-line-status", key, at, &reports)
}

/// Plan 3c.1 (D13): a snapshot applied an hour late stamps
/// `line_status.computed_at`, `source_updated_at`, the history row and the
/// freshness marker with its `produced_at`.
#[tokio::test]
#[ignore = "requires a live database (DATABASE_URL)"]
async fn tfl_snapshot_applied_late_is_stamped_with_its_produced_at() {
    let db = Db::new().await;
    db.cleanup().await;
    db.age_freshness("tfl").await;
    let produced_at = at_millis(Utc::now() - TimeDelta::hours(1));
    let entry = tfl_entry(&db, "late", produced_at, &[report("TEST-3C-LATE", 10)]);

    db.applied(&entry).await;

    let (computed_at, source_updated_at, _) = line(&db, "TEST-3C-LATE").await.unwrap();
    assert_eq!(computed_at, produced_at);
    assert_eq!(source_updated_at, Some(produced_at));
    assert_eq!(history(&db, "TEST-3C-LATE").await, vec![produced_at]);
    assert_eq!(db.freshness("tfl").await, Some(produced_at));

    // A redelivery is a duplicate and writes nothing.
    assert!(matches!(db.apply(&entry).await, Ok(Handled::Duplicate)));
    assert_eq!(history(&db, "TEST-3C-LATE").await.len(), 1);
    db.cleanup().await;
}

/// Plan 3c.1: an older snapshot after a newer one changes neither table (and
/// does not prune the newer snapshot's lines, or move freshness back); it is
/// applied, not an error. A newer one after that writes again.
#[tokio::test]
#[ignore = "requires a live database (DATABASE_URL)"]
async fn tfl_older_snapshot_after_a_newer_one_changes_nothing() {
    let db = Db::new().await;
    db.cleanup().await;
    db.age_freshness("tfl").await;
    let t0 = at_millis(Utc::now() - TimeDelta::minutes(5));
    let newer = tfl_entry(
        &db,
        "newer",
        t0,
        &[report("TEST-3C-A", 10), report("TEST-3C-B", 10)],
    );
    db.applied(&newer).await;
    let a_before = line(&db, "TEST-3C-A").await.unwrap();

    // Older, with a different status for A and without B.
    let older = tfl_entry(
        &db,
        "older",
        t0 - TimeDelta::minutes(10),
        &[report("TEST-3C-A", 6)],
    );
    db.applied(&older).await;
    assert_eq!(line(&db, "TEST-3C-A").await.unwrap(), a_before);
    assert!(line(&db, "TEST-3C-B").await.is_some(), "B is not pruned");
    assert_eq!(history(&db, "TEST-3C-A").await, vec![t0]);
    assert_eq!(db.freshness("tfl").await, Some(t0));

    // Newer again: A changes (a history row) and B, absent, is pruned.
    let t1 = t0 + TimeDelta::minutes(2);
    let newest = tfl_entry(&db, "newest", t1, &[report("TEST-3C-A", 6)]);
    db.applied(&newest).await;
    let (computed_at, _, severity) = line(&db, "TEST-3C-A").await.unwrap();
    assert_eq!((computed_at, severity.as_str()), (t1, "6"));
    assert_eq!(history(&db, "TEST-3C-A").await, vec![t0, t1]);
    assert!(line(&db, "TEST-3C-B").await.is_none(), "B left the feed");
    assert_eq!(db.freshness("tfl").await, Some(t1));
    db.cleanup().await;
}

/// One part of a split snapshot does not prune the lines it lacks.
#[tokio::test]
#[ignore = "requires a live database (DATABASE_URL)"]
async fn tfl_a_part_of_a_split_snapshot_prunes_nothing() {
    let db = Db::new().await;
    db.cleanup().await;
    let t0 = at_millis(Utc::now() - TimeDelta::minutes(3));
    let whole = tfl_entry(
        &db,
        "whole",
        t0,
        &[report("TEST-3C-P1", 10), report("TEST-3C-P2", 10)],
    );
    db.applied(&whole).await;
    let mut part = tfl_entry(
        &db,
        "part",
        t0 + TimeDelta::minutes(1),
        &[report("TEST-3C-P1", 10)],
    );
    part.envelope = part.envelope.with_batch(ingest_stream::BatchPart {
        batch: "b".into(),
        part: 1,
        parts: 2,
    });
    db.applied(&part).await;
    assert!(line(&db, "TEST-3C-P2").await.is_some());
    db.cleanup().await;
}

/// A `TfL` line id owned by the aggregator: the whole entry is poison (as
/// the api's route refuses it) and the aggregator's row is untouched. As
/// the writer's role, the row policy refuses the aggregator row's seed
/// itself (plan 3c.3), which is checked instead.
#[tokio::test]
#[ignore = "requires a live database (DATABASE_URL)"]
async fn tfl_a_line_owned_by_the_aggregator_is_poison() {
    let db = Db::new().await;
    db.cleanup().await;
    let seeded = sqlx::query(
        "INSERT INTO line_status (line_id, name, mode_name, operators, statuses, source) \
         VALUES ('TEST-3C-AGG', 'aggregator owns this', 'national-rail', '{NT}', '[]', 'aggregator')",
    )
    .execute(&db.pool)
    .await;
    if let Err(err) = seeded {
        let code = err
            .as_database_error()
            .and_then(|db_err| db_err.code().map(std::borrow::Cow::into_owned));
        assert_eq!(
            code.as_deref(),
            Some("42501"),
            "only the writer role's row policy may refuse the seed: {err}"
        );
        eprintln!("running as the writer role: the row policy refused the aggregator seed");
        db.cleanup().await;
        return;
    }
    let entry = tfl_entry(&db, "steal", Utc::now(), &[report("TEST-3C-AGG", 10)]);
    assert!(matches!(
        db.apply(&entry).await,
        Err(HandlerError::Poison(_))
    ));
    let (source, name): (String, String) =
        sqlx::query_as("SELECT source, name FROM line_status WHERE line_id = 'TEST-3C-AGG'")
            .fetch_one(&db.pool)
            .await
            .unwrap();
    assert_eq!(
        (source.as_str(), name.as_str()),
        ("aggregator", "aggregator owns this")
    );
    db.cleanup().await;
}

/// `tocs/1`: written once (a redelivery is a duplicate), with the freshness
/// marker at `produced_at`.
#[tokio::test]
#[ignore = "requires a live database (DATABASE_URL)"]
async fn tocs_are_applied_once_with_freshness_at_produced_at() {
    let db = Db::new().await;
    db.cleanup().await;
    db.age_freshness("tocs").await;
    let produced_at = at_millis(Utc::now() - TimeDelta::minutes(30));
    let tocs = vec![TocReference {
        atoc_code: "9Z".into(),
        name: "Test 3c Trains".into(),
        legal_name: "Test 3c Trains Ltd".into(),
        atoc_member: Some(true),
        station_operator: None,
    }];
    let entry = db.entry("ds:ingest:reference", "tocs", "tocs", produced_at, &tocs);
    db.applied(&entry).await;
    assert!(matches!(db.apply(&entry).await, Ok(Handled::Duplicate)));
    let (name, fetched_at): (String, DateTime<Utc>) =
        sqlx::query_as("SELECT name, fetched_at FROM tocs WHERE atoc_code = '9Z'")
            .fetch_one(&db.pool)
            .await
            .unwrap();
    assert_eq!(name, "Test 3c Trains");
    assert_eq!(fetched_at, produced_at);
    assert_eq!(db.freshness("tocs").await, Some(produced_at));
    db.cleanup().await;
}

/// The 3c handlers count their rows as the snapshot handlers do (the
/// rollout's compare step and `DistantSignalIngestApplyWritesNothing`):
/// `ingest_stream_rows_total{mode="apply"}` for every row, and of those,
/// `row_writes_total` `written` for a changed TOC and `skipped` for an
/// unchanged one.
#[tokio::test]
#[ignore = "requires a live database (DATABASE_URL)"]
async fn tocs_rows_are_counted_written_then_skipped() {
    let recorder = metrics_exporter_prometheus::PrometheusBuilder::new().build_recorder();
    let metrics = recorder.handle();
    let installed = metrics::set_global_recorder(recorder).is_ok();

    let db = Db::new().await;
    db.cleanup().await;
    let tocs = vec![TocReference {
        atoc_code: "9Z".into(),
        name: "Test 3c Trains".into(),
        legal_name: "Test 3c Trains Ltd".into(),
        atoc_member: Some(true),
        station_operator: None,
    }];
    let produced_at = at_millis(Utc::now() - TimeDelta::minutes(30));
    let stream = "ds:ingest:reference";
    db.applied(&db.entry(stream, "tocs", "count-1", produced_at, &tocs))
        .await;
    db.applied(&db.entry(stream, "tocs", "count-2", produced_at, &tocs))
        .await;
    db.cleanup().await;
    if !installed {
        // Another test in this process installed the global recorder
        // first; the counts are not ours to read.
        return;
    }
    let rendered = metrics.render();
    let value = |series: &str| -> u64 {
        rendered
            .lines()
            .find(|line| line.starts_with(series))
            .and_then(|line| line.rsplit(' ').next()?.parse().ok())
            .unwrap_or_else(|| panic!("{series} missing from {rendered}"))
    };
    let labels = r#"stream="ds:ingest:reference",schema="tocs""#;
    assert_eq!(
        value(&format!(
            r#"distant_signal_ingest_stream_rows_total{{{labels},mode="apply"}}"#
        )),
        2
    );
    assert_eq!(
        value(&format!(
            r#"distant_signal_ingest_stream_row_writes_total{{{labels},outcome="written"}}"#
        )),
        1
    );
    assert_eq!(
        value(&format!(
            r#"distant_signal_ingest_stream_row_writes_total{{{labels},outcome="skipped"}}"#
        )),
        1
    );
}

/// The three island-of-Ireland schemas: written, stamped with the observed
/// time, and an older sample never overwrites a newer one.
#[tokio::test]
#[ignore = "requires a live database (DATABASE_URL)"]
#[expect(clippy::too_many_lines, reason = "one end-to-end scenario")]
async fn island_of_ireland_schemas_are_applied_under_the_guard() {
    let db = Db::new().await;
    db.cleanup().await;
    db.age_freshness("island_of_ireland_stations_nir").await;
    db.age_freshness("island_of_ireland_lines_nir").await;
    db.age_freshness("island_of_ireland_station_samples_live")
        .await;
    // Stations and lines on poller-nir-stations' stream, samples on
    // poller-irish-rail-live's (security review H1: one stream per poller).
    let stream = "ds:ingest:ioi-nir";
    let live = "ds:ingest:ioi-live";
    let t0 = at_millis(Utc::now() - TimeDelta::minutes(20));
    let station = |name: &str| IslandOfIrelandStation {
        id: "TEST-3C-STN".into(),
        name: name.into(),
        network: IslandOfIrelandNetwork::NorthernIreland,
        latitude: Some(54.6),
        longitude: Some(-5.9),
        raw_name: None,
    };
    let new_stations = db.entry(stream, "ioi-stations", "stn-new", t0, &[station("New")]);
    assert!(matches!(
        db.apply(&new_stations).await,
        Ok(Handled::Applied)
    ));
    let old_stations = db.entry(
        stream,
        "ioi-stations",
        "stn-old",
        t0 - TimeDelta::minutes(5),
        &[station("Old")],
    );
    assert!(matches!(
        db.apply(&old_stations).await,
        Ok(Handled::Applied)
    ));
    let (name, fetched_at): (String, DateTime<Utc>) = sqlx::query_as(
        "SELECT name, fetched_at FROM island_of_ireland_stations WHERE id = 'TEST-3C-STN'",
    )
    .fetch_one(&db.pool)
    .await
    .unwrap();
    assert_eq!((name.as_str(), fetched_at), ("New", t0));
    // Its own network's marker (poller-nir-stations' feed), not GTFS's.
    assert_eq!(
        db.freshness("island_of_ireland_stations_nir").await,
        Some(t0)
    );
    assert_ne!(
        db.freshness("island_of_ireland_stations_gtfs").await,
        Some(t0)
    );

    let lines = [IslandOfIrelandLineDefinition {
        id: "TEST-3C-LINE".into(),
        name: "Test line".into(),
        network: IslandOfIrelandNetwork::NorthernIreland,
        stations: vec!["TEST-3C-STN".into()],
        ..test_line()
    }];
    let lines_entry = db.entry(stream, "ioi-lines", "lines", t0, &lines);
    db.applied(&lines_entry).await;
    let line_fetched: DateTime<Utc> = sqlx::query_scalar(
        "SELECT fetched_at FROM island_of_ireland_lines WHERE id = 'TEST-3C-LINE'",
    )
    .fetch_one(&db.pool)
    .await
    .unwrap();
    assert_eq!(line_fetched, t0);
    assert_eq!(db.freshness("island_of_ireland_lines_nir").await, Some(t0));

    let sample = |polled_at: DateTime<Utc>| IslandOfIrelandStationSample {
        station_id: "TEST-3C-STN".into(),
        network: IslandOfIrelandNetwork::NorthernIreland,
        polled_at,
        departures: vec![],
    };
    let newer = db.entry(live, "ioi-station-samples", "s-new", t0, &[sample(t0)]);
    db.applied(&newer).await;
    // The live feed's marker, at the entry's produced_at (DS-363).
    assert_eq!(
        db.freshness("island_of_ireland_station_samples_live").await,
        Some(t0)
    );
    // An empty batch says nothing about the feed.
    let empty: [IslandOfIrelandStationSample; 0] = [];
    let nothing = db.entry(
        live,
        "ioi-station-samples",
        "s-empty",
        t0 + TimeDelta::minutes(1),
        &empty,
    );
    db.applied(&nothing).await;
    assert_eq!(
        db.freshness("island_of_ireland_station_samples_live").await,
        Some(t0)
    );
    let older = db.entry(
        live,
        "ioi-station-samples",
        "s-old",
        t0,
        &[sample(t0 - TimeDelta::minutes(1))],
    );
    db.applied(&older).await;
    // A sample stamped an hour ahead is clamped to the writer's now + 2 min.
    let ahead = db.entry(
        live,
        "ioi-station-samples",
        "s-ahead",
        t0,
        &[sample(Utc::now() + TimeDelta::hours(1))],
    );
    let polled_at = |db: &Db| {
        let pool = db.pool.clone();
        async move {
            sqlx::query_scalar::<_, DateTime<Utc>>(
                "SELECT polled_at FROM island_of_ireland_station_samples \
                 WHERE station_id = 'TEST-3C-STN'",
            )
            .fetch_one(&pool)
            .await
            .unwrap()
        }
    };
    assert_eq!(polled_at(&db).await, t0, "the older sample changed nothing");
    db.applied(&ahead).await;
    assert!(polled_at(&db).await <= Utc::now() + TimeDelta::minutes(2));
    db.cleanup().await;
}

/// `ioi-station-samples/1` also records the board history by train, as
/// the writer role, and prunes what is older than the retention window
/// (14 days by default) in the same transaction.
#[tokio::test]
#[ignore = "requires a live database (DATABASE_URL)"]
async fn island_of_ireland_samples_record_and_prune_the_train_history() {
    let db = Db::new().await;
    db.cleanup().await;
    let live = "ds:ingest:ioi-live";
    let t0 = at_millis(Utc::now() - TimeDelta::minutes(20));
    let today = ingest_writer::handlers::island_of_ireland::history_cutoff(Utc::now(), 0);
    let expired = today - chrono::Days::new(15);
    for sql in [
        "INSERT INTO island_of_ireland_trains (network, train_code, train_date, origin, \
         destination, status, first_seen_at, last_seen_at, changed_at) VALUES \
         ('republic-of-ireland', 'Z3C2', $1, 'A', 'B', 'En Route', now(), now(), now())",
        "INSERT INTO island_of_ireland_train_calls (network, train_code, train_date, \
         station_code, first_seen_at, changed_at) VALUES \
         ('republic-of-ireland', 'Z3C2', $1, 'TEST-3C-OLD', now(), now())",
    ] {
        sqlx::query(sql)
            .bind(expired)
            .execute(&db.admin)
            .await
            .unwrap();
    }

    let departure = common::island_of_ireland::IslandOfIrelandDeparture {
        train_code: "Z3C1".into(),
        origin: "Dublin Connolly".into(),
        destination: "Belfast".into(),
        scheduled_arrival: Some("00:00".into()),
        scheduled_departure: Some("15:50".into()),
        expected_arrival: Some("00:00".into()),
        expected_departure: Some("15:54".into()),
        late_minutes: 4,
        status: "En Route".into(),
        due_in_minutes: Some(3),
        train_date: Some(today),
        origin_time: Some("15:50".into()),
        destination_time: Some("17:58".into()),
        last_location: Some("Departed Dublin Connolly".into()),
    };
    let sample = IslandOfIrelandStationSample {
        station_id: "TEST-3C-HIST".into(),
        network: IslandOfIrelandNetwork::RepublicOfIreland,
        polled_at: t0,
        departures: vec![departure],
    };
    let entry = db.entry(live, "ioi-station-samples", "hist", t0, &[sample]);
    db.applied(&entry).await;

    let train: (String, Option<i32>, Option<String>, DateTime<Utc>) = sqlx::query_as(
        "SELECT status, late_minutes, last_location, last_seen_at \
         FROM island_of_ireland_trains WHERE train_code = 'Z3C1' AND train_date = $1",
    )
    .bind(today)
    .fetch_one(&db.admin)
    .await
    .unwrap();
    assert_eq!(
        train,
        (
            "En Route".into(),
            Some(4),
            Some("Departed Dublin Connolly".into()),
            t0
        )
    );
    let call: (Option<String>, Option<String>) = sqlx::query_as(
        "SELECT scheduled_arrival, expected_departure FROM island_of_ireland_train_calls \
         WHERE train_code = 'Z3C1' AND station_code = 'TEST-3C-HIST'",
    )
    .fetch_one(&db.admin)
    .await
    .unwrap();
    assert_eq!(call, (None, Some("15:54".into())));
    let expired_left: i64 = sqlx::query_scalar(
        "SELECT (SELECT COUNT(*) FROM island_of_ireland_trains WHERE train_code = 'Z3C2') \
              + (SELECT COUNT(*) FROM island_of_ireland_train_calls WHERE train_code = 'Z3C2')",
    )
    .fetch_one(&db.admin)
    .await
    .unwrap();
    assert_eq!(expired_left, 0, "rows past the 14-day window are pruned");
    db.cleanup().await;
}

/// `ioi-station-samples/1` derives a tracked Iarnród Éireann train's
/// `train_current_state` and queues one notifier signal, as the writer
/// role; an untracked train gets no state; and a tracked train's history
/// outlives the 14-day window (kept to 30 days) while an untracked one's
/// doesn't (distant-signal's
/// docs/superpowers/specs/2026-11-05-irish-rail-train-tracking-design.md
/// §4.2, §4.3).
#[tokio::test]
#[ignore = "requires a live database (DATABASE_URL)"]
#[expect(
    clippy::too_many_lines,
    reason = "one scenario: seed, apply, read back"
)]
async fn island_of_ireland_samples_derive_tracked_state_and_keep_tracked_history() {
    let db = Db::new().await;
    db.cleanup().await;
    let live = "ds:ingest:ioi-live";
    let t0 = at_millis(Utc::now() - TimeDelta::minutes(2));
    let today = ingest_writer::handlers::island_of_ireland::history_cutoff(Utc::now(), 0);
    let expired = today - chrono::Days::new(15);

    // Two trains 15 days old: Z3C5 tracked, Z3C6 not.
    sqlx::query("INSERT INTO users (id, name) VALUES ('test-3c-ioi-user', 'test')")
        .execute(&db.admin)
        .await
        .unwrap();
    for code in ["Z3C5", "Z3C6"] {
        for sql in [
            "INSERT INTO island_of_ireland_trains (network, train_code, train_date, origin, \
             destination, status, first_seen_at, last_seen_at, changed_at) VALUES \
             ('republic-of-ireland', $2, $1, 'A', 'B', 'En Route', now(), now(), now())",
            "INSERT INTO island_of_ireland_train_calls (network, train_code, train_date, \
             station_code, first_seen_at, changed_at) VALUES \
             ('republic-of-ireland', $2, $1, 'TEST-3C-OLD', now(), now())",
        ] {
            sqlx::query(sql)
                .bind(expired)
                .bind(code)
                .execute(&db.admin)
                .await
                .unwrap();
        }
    }
    let track = |uid: &'static str, date: chrono::NaiveDate| {
        let admin = db.admin.clone();
        async move {
            let trains_id: i64 = sqlx::query_scalar(
                "INSERT INTO trains (train_uid, service_date) VALUES ($1, $2) RETURNING id",
            )
            .bind(uid)
            .bind(date)
            .fetch_one(&admin)
            .await
            .unwrap();
            sqlx::query(
                "INSERT INTO train_subscriptions (user_id, service_date, trains_id, \
                 resolution_status, pin_origin_ref) \
                 VALUES ('test-3c-ioi-user', $1, $2, 'resolved', 'ie:CNLLY')",
            )
            .bind(date)
            .bind(trains_id)
            .execute(&admin)
            .await
            .unwrap();
            trains_id
        }
    };
    track("ie:Z3C5", expired).await;
    let tracked = track("ie:Z3C3", today).await;

    let departure = |code: &str| common::island_of_ireland::IslandOfIrelandDeparture {
        train_code: code.into(),
        origin: "Dublin Connolly".into(),
        destination: "Belfast".into(),
        scheduled_arrival: Some("16:40".into()),
        scheduled_departure: Some("16:41".into()),
        expected_arrival: Some("16:56".into()),
        expected_departure: Some("16:57".into()),
        late_minutes: 16,
        status: "En Route".into(),
        due_in_minutes: Some(3),
        train_date: Some(today),
        origin_time: Some("15:50".into()),
        destination_time: Some("17:58".into()),
        last_location: Some("Departed Drogheda".into()),
    };
    let sample = IslandOfIrelandStationSample {
        station_id: "TEST-3C-TRK".into(),
        network: IslandOfIrelandNetwork::RepublicOfIreland,
        polled_at: t0,
        departures: vec![departure("Z3C3"), departure("Z3C4")],
    };
    let entry = db.entry(live, "ioi-station-samples", "tracked", t0, &[sample]);
    db.applied(&entry).await;

    let state: (String, Option<i32>, Option<String>, Option<String>) = sqlx::query_as(
        "SELECT status, delay_minutes, last_reported_location, last_event_type \
         FROM train_current_state WHERE trains_id = $1",
    )
    .bind(tracked)
    .fetch_one(&db.admin)
    .await
    .unwrap();
    assert_eq!(
        state,
        (
            "en_route".into(),
            Some(16),
            Some("Drogheda".into()),
            Some("DEPARTURE".into())
        )
    );
    let signals: Vec<String> =
        sqlx::query_scalar("SELECT dedup_key FROM notifier_forward_queue WHERE trains_id = $1")
            .bind(tracked)
            .fetch_all(&db.admin)
            .await
            .unwrap();
    assert_eq!(signals, [format!("ie:Z3C3:{today}:en_route:16")]);
    let untracked_states: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM train_current_state cs JOIN trains t ON t.id = cs.trains_id \
         WHERE t.train_uid = 'ie:Z3C4'",
    )
    .fetch_one(&db.admin)
    .await
    .unwrap();
    assert_eq!(untracked_states, 0, "an untracked train gets no state");

    let left: Vec<String> = sqlx::query_scalar(
        "SELECT DISTINCT train_code FROM island_of_ireland_trains \
         WHERE train_code IN ('Z3C5', 'Z3C6') \
         UNION SELECT DISTINCT train_code FROM island_of_ireland_train_calls \
         WHERE train_code IN ('Z3C5', 'Z3C6') ORDER BY 1",
    )
    .fetch_all(&db.admin)
    .await
    .unwrap();
    assert_eq!(
        left,
        ["Z3C5"],
        "only the tracked train's old history is kept"
    );
    db.cleanup().await;
}

/// Journey hold (DS-638, DS-1371): an Irish train in the current or an
/// earlier version of a journey keeps its board history past both cutoffs, up
/// to `IOI_TRAINS_SNAPSHOT_GUARD_MAX_DAYS`; a tracked train in no journey and
/// an untracked one are pruned; deleting the journey releases the train. Runs
/// as the writer role, so it also proves the role's grant on the view
/// `journey_version_trains`.
#[tokio::test]
#[ignore = "requires a live database (DATABASE_URL)"]
#[expect(
    clippy::too_many_lines,
    reason = "one scenario: seed, apply, read back, release"
)]
async fn island_of_ireland_history_of_a_journey_bound_train_is_held() {
    let db = Db::new().await;
    db.cleanup().await;
    let live = "ds:ingest:ioi-live";
    let t0 = at_millis(Utc::now() - TimeDelta::minutes(2));
    let today = ingest_writer::handlers::island_of_ireland::history_cutoff(Utc::now(), 0);
    let old = today - chrono::Days::new(400);
    sqlx::query("INSERT INTO users (id, name) VALUES ('test-3c-ioi-user', 'test')")
        .execute(&db.admin)
        .await
        .unwrap();
    // Z3C6: in an earlier version only, so not tracked any more; Z3C7:
    // tracked and bound to a leg; Z3C8: tracked, no leg; Z3C9: not tracked.
    // All 400 days old, far past the 30-day tracked cutoff.
    for code in ["Z3C6", "Z3C7", "Z3C8", "Z3C9"] {
        for sql in [
            "INSERT INTO island_of_ireland_trains (network, train_code, train_date, origin, \
             destination, status, first_seen_at, last_seen_at, changed_at) VALUES \
             ('republic-of-ireland', $2, $1, 'A', 'B', 'En Route', now(), now(), now())",
            "INSERT INTO island_of_ireland_train_calls (network, train_code, train_date, \
             station_code, first_seen_at, changed_at) VALUES \
             ('republic-of-ireland', $2, $1, 'TEST-3C-OLD', now(), now())",
        ] {
            sqlx::query(sql)
                .bind(old)
                .bind(code)
                .execute(&db.admin)
                .await
                .unwrap();
        }
    }
    let mut subscriptions = Vec::new();
    for uid in ["ie:Z3C7", "ie:Z3C8"] {
        let trains_id: i64 = sqlx::query_scalar(
            "INSERT INTO trains (train_uid, service_date) VALUES ($1, $2) RETURNING id",
        )
        .bind(uid)
        .bind(old)
        .fetch_one(&db.admin)
        .await
        .unwrap();
        let id: i64 = sqlx::query_scalar(
            "INSERT INTO train_subscriptions (user_id, service_date, trains_id, \
             resolution_status, pin_origin_ref) \
             VALUES ('test-3c-ioi-user', $1, $2, 'resolved', 'ie:CNLLY') RETURNING id",
        )
        .bind(old)
        .bind(trains_id)
        .fetch_one(&db.admin)
        .await
        .unwrap();
        subscriptions.push(id);
    }
    let journey: i64 = sqlx::query_scalar(
        "INSERT INTO journeys (user_id) VALUES ('test-3c-ioi-user') RETURNING id",
    )
    .fetch_one(&db.admin)
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO journey_legs (journey_id, leg_order, service_date, train_subscription_id) \
         VALUES ($1, 1, $2, $3)",
    )
    .bind(journey)
    .bind(old)
    .bind(subscriptions[0])
    .execute(&db.admin)
    .await
    .unwrap();
    sqlx::query(
        "WITH t AS (INSERT INTO trains (train_uid, service_date) \
                    VALUES ('ie:Z3C6', $2) RETURNING id, train_uid, service_date), \
              r AS (INSERT INTO journey_revisions (journey_id, revision_no, reason, actor) \
                    VALUES ($1, 1, 'booked', 'owner') RETURNING id) \
         INSERT INTO journey_revision_legs \
             (revision_id, position, kind, train_uid, service_date, trains_id) \
         SELECT r.id, 1, 'train', t.train_uid, t.service_date, t.id FROM r, t",
    )
    .bind(journey)
    .bind(old)
    .execute(&db.admin)
    .await
    .unwrap();

    let left = || {
        let admin = db.admin.clone();
        async move {
            sqlx::query_scalar::<_, String>(
                "SELECT DISTINCT train_code FROM island_of_ireland_trains \
                 WHERE train_code LIKE 'Z3C%' \
                 UNION SELECT DISTINCT train_code FROM island_of_ireland_train_calls \
                 WHERE train_code LIKE 'Z3C%' ORDER BY 1",
            )
            .fetch_all(&admin)
            .await
            .unwrap()
        }
    };
    let empty = |key: &str| {
        db.entry(
            live,
            "ioi-station-samples",
            key,
            t0,
            &Vec::<IslandOfIrelandStationSample>::new(),
        )
    };

    // Default hold (600 days): only the journey's trains keep their history.
    db.applied(&empty("held-1")).await;
    assert_eq!(
        left().await,
        ["Z3C6", "Z3C7"],
        "the history of the journey's trains is held"
    );

    // A hold shorter than the train's age forces the prune.
    db.applied_with(
        &empty("held-forced"),
        Options {
            ioi_trains_snapshot_guard_max_days: 300,
            ..Options::default()
        },
    )
    .await;
    assert!(
        left().await.is_empty(),
        "past the hard bound the history goes, journey or not"
    );

    // Re-seed the bound train's history; deleting the journey releases it.
    for sql in [
        "INSERT INTO island_of_ireland_trains (network, train_code, train_date, origin, \
         destination, status, first_seen_at, last_seen_at, changed_at) VALUES \
         ('republic-of-ireland', 'Z3C7', $1, 'A', 'B', 'En Route', now(), now(), now())",
        "INSERT INTO island_of_ireland_train_calls (network, train_code, train_date, \
         station_code, first_seen_at, changed_at) VALUES \
         ('republic-of-ireland', 'Z3C7', $1, 'TEST-3C-OLD', now(), now())",
    ] {
        sqlx::query(sql).bind(old).execute(&db.admin).await.unwrap();
    }
    db.applied(&empty("held-2")).await;
    assert_eq!(left().await, ["Z3C7"]);
    sqlx::query("DELETE FROM journeys WHERE id = $1")
        .bind(journey)
        .execute(&db.admin)
        .await
        .unwrap();
    db.applied(&empty("released")).await;
    assert!(
        left().await.is_empty(),
        "the journey is gone, so is the hold"
    );
    db.cleanup().await;
}

/// Network pinning (security review, 2026-10-08): each catalogue stream
/// writes only its own network. An entry with a row of the other network
/// is poison and writes nothing; a row id the other network already holds
/// is left alone (skipped), not moved over.
#[tokio::test]
#[ignore = "requires a live database (DATABASE_URL)"]
async fn island_of_ireland_catalogues_are_pinned_to_their_streams_network() {
    let db = Db::new().await;
    db.cleanup().await;
    let t0 = at_millis(Utc::now() - TimeDelta::minutes(20));
    let station = |id: &str, name: &str, network| IslandOfIrelandStation {
        id: id.into(),
        name: name.into(),
        network,
        latitude: None,
        longitude: None,
        raw_name: None,
    };
    let row = |db: &Db, id: &'static str| {
        let pool = db.pool.clone();
        async move {
            sqlx::query_as::<_, (String, String)>(
                "SELECT name, network FROM island_of_ireland_stations WHERE id = $1",
            )
            .bind(id)
            .fetch_optional(&pool)
            .await
            .unwrap()
        }
    };
    let poison = |result: Result<Handled, HandlerError>| {
        assert!(
            matches!(&result, Err(HandlerError::Poison(reason)) if reason.starts_with("network_not_for_stream")),
            "{result:?}"
        );
    };

    // NIR's stream: its own row applies.
    let nir = db.entry(
        "ds:ingest:ioi-nir",
        "ioi-stations",
        "pin-nir",
        t0,
        &[station(
            "TEST-3C-PIN-NI",
            "Belfast",
            IslandOfIrelandNetwork::NorthernIreland,
        )],
    );
    db.applied(&nir).await;
    // GTFS's stream sending a northern-ireland row: poison, nothing written
    // (not even its own-network row in the same entry).
    let forged = db.entry(
        "ds:ingest:ioi-gtfs",
        "ioi-stations",
        "pin-forged",
        t0,
        &[
            station(
                "TEST-3C-PIN-ROI",
                "Dublin",
                IslandOfIrelandNetwork::RepublicOfIreland,
            ),
            station(
                "TEST-3C-PIN-NI",
                "Forged",
                IslandOfIrelandNetwork::NorthernIreland,
            ),
        ],
    );
    poison(db.apply(&forged).await);
    assert_eq!(row(&db, "TEST-3C-PIN-ROI").await, None);
    // Lines on NIR's stream tagged republic-of-ireland: poison.
    let lines = db.entry(
        "ds:ingest:ioi-nir",
        "ioi-lines",
        "pin-lines",
        t0,
        &[IslandOfIrelandLineDefinition {
            id: "TEST-3C-PIN-LINE".into(),
            name: "Forged line".into(),
            network: IslandOfIrelandNetwork::RepublicOfIreland,
            stations: vec![],
            ..test_line()
        }],
    );
    poison(db.apply(&lines).await);
    // GTFS's stream sending its own network with NIR's id: applied, but
    // the northern-ireland row is not taken over.
    let takeover = db.entry(
        "ds:ingest:ioi-gtfs",
        "ioi-stations",
        "pin-takeover",
        t0 + TimeDelta::minutes(1),
        &[station(
            "TEST-3C-PIN-NI",
            "Taken",
            IslandOfIrelandNetwork::RepublicOfIreland,
        )],
    );
    db.applied(&takeover).await;
    assert_eq!(
        row(&db, "TEST-3C-PIN-NI").await,
        Some(("Belfast".to_owned(), "northern-ireland".to_owned()))
    );
    sqlx::query("DELETE FROM island_of_ireland_stations WHERE id LIKE 'TEST-3C-PIN-%'")
        .execute(&db.admin)
        .await
        .unwrap();
    db.cleanup().await;
}

/// `ioi-live-stations/1` on poller-irish-rail-live's stream is applied and
/// joins the GTFS catalogue to the live codes, whichever side arrives
/// last; a merged corridor deletes the directional rows it replaces.
#[tokio::test]
#[ignore = "requires a live database (DATABASE_URL)"]
#[expect(clippy::too_many_lines, reason = "one end-to-end scenario")]
async fn live_stations_join_the_catalogue_and_merged_lines_replace_directions() {
    let db = Db::new().await;
    db.cleanup().await;
    let gtfs = "ds:ingest:ioi-gtfs";
    let live = "ds:ingest:ioi-live";
    let t0 = at_millis(Utc::now() - TimeDelta::minutes(20));
    let station = |id: &str, name: &str, lat: f64| IslandOfIrelandStation {
        id: id.into(),
        name: name.into(),
        network: IslandOfIrelandNetwork::RepublicOfIreland,
        latitude: Some(lat),
        longitude: Some(-6.0),
        raw_name: None,
    };
    let code = |db: &Db, id: &'static str| {
        let pool = db.pool.clone();
        async move {
            sqlx::query_scalar::<_, Option<String>>(
                "SELECT live_code FROM island_of_ireland_stations WHERE id = $1",
            )
            .bind(id)
            .fetch_one(&pool)
            .await
            .unwrap()
        }
    };

    // The catalogue first: no live list yet, so no codes.
    db.applied(&db.entry(
        gtfs,
        "ioi-stations",
        "lc-stations",
        t0,
        &[
            station("TEST-3C-ZST", "Zesttown Kent", 53.0),
            station("TEST-3C-ZRH", "Zorough", 53.2),
        ],
    ))
    .await;
    assert_eq!(code(&db, "TEST-3C-ZST").await, None);

    // Then the live list (also refused on any other stream).
    let list = [
        IslandOfIrelandLiveStation {
            code: "TEST-3C-ZESTN".into(),
            name: "Zesttown".into(),
            alias: None,
            latitude: Some(53.0004),
            longitude: Some(-6.0),
        },
        IslandOfIrelandLiveStation {
            code: "TEST-3C-ZORGH".into(),
            name: "Zorough".into(),
            alias: None,
            latitude: Some(53.2),
            longitude: Some(-6.0),
        },
    ];
    assert!(matches!(
        db.apply(&db.entry(gtfs, "ioi-live-stations", "lc-wrong", t0, &list))
            .await,
        Err(HandlerError::Poison(_))
    ));
    db.applied(&db.entry(live, "ioi-live-stations", "lc-live", t0, &list))
        .await;
    assert_eq!(
        code(&db, "TEST-3C-ZST").await.as_deref(),
        Some("TEST-3C-ZESTN")
    );
    assert_eq!(
        code(&db, "TEST-3C-ZRH").await.as_deref(),
        Some("TEST-3C-ZORGH")
    );

    // A new catalogue station is matched as its snapshot lands.
    db.applied(&db.entry(
        gtfs,
        "ioi-stations",
        "lc-stations-2",
        t0 + TimeDelta::minutes(1),
        &[station("TEST-3C-ZR2", "Zorough", 53.2001)],
    ))
    .await;
    assert_eq!(
        code(&db, "TEST-3C-ZR2").await.as_deref(),
        Some("TEST-3C-ZORGH")
    );

    // The directional rows, then the merged corridor that replaces them.
    let directional = ["TEST-3C-DIR-I", "TEST-3C-DIR-O"].map(|id| IslandOfIrelandLineDefinition {
        id: id.into(),
        name: id.into(),
        stations: vec!["TEST-3C-ZST".into()],
        ..test_line()
    });
    db.applied(&db.entry(gtfs, "ioi-lines", "lc-lines", t0, &directional))
        .await;
    let merged = [IslandOfIrelandLineDefinition {
        id: "TEST-3C-DIR".into(),
        name: "Zesttown - Zorough".into(),
        stations: vec!["TEST-3C-ZST".into(), "TEST-3C-ZRH".into()],
        color: Some("#00A651".into()),
        replaces: vec!["TEST-3C-DIR-O".into(), "TEST-3C-DIR-I".into()],
        ..test_line()
    }];
    db.applied(&db.entry(
        gtfs,
        "ioi-lines",
        "lc-lines-2",
        t0 + TimeDelta::minutes(1),
        &merged,
    ))
    .await;
    let lines: Vec<(String, Option<String>)> = sqlx::query_as(
        "SELECT id, color FROM island_of_ireland_lines WHERE id LIKE 'TEST-3C-DIR%' ORDER BY id",
    )
    .fetch_all(&db.pool)
    .await
    .unwrap();
    assert_eq!(lines, [("TEST-3C-DIR".into(), Some("#00A651".into()))]);
    db.cleanup().await;
}
