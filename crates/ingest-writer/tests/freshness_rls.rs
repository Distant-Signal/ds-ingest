//! Row-level security on `ingest_freshness` (security review L4,
//! 2026-10-08), as each role: the migration
//! `20261009170000_ingest_freshness_rls.sql` (RLS on, plus a permissive
//! policy for everyone) and each producer's RESTRICTIVE write policies
//! (ds-store's db-grants.yaml `row_policies`, rendered into
//! `postgres-grants.sql`).
//!
//! Needs the per-service roles, so it runs under
//! `scripts/test-postgres-roles.py --mode per-service` (CI's per-service
//! step runs every `ingest-writer` DB test that way), which sets
//! `DATABASE_URL_<ROLE>` for the writer, stations, incidents,
//! `trust_consumer`, api and aggregator roles. Without them it says so and passes: a plain superuser
//! connection is exempt from the policies, so there is nothing to check.
//!
//! Every write runs in a transaction that is rolled back, so the real
//! freshness rows are never moved.
//!
//! ```text
//! uv run scripts/test-postgres-roles.py --mode per-service -- \
//!   cargo test -p ingest-writer --test freshness_rls -- --ignored
//! ```

#![expect(
    clippy::unwrap_used,
    reason = "test code: a panic is the right failure in a test"
)]

use sqlx::PgPool;

async fn pool(var: &str) -> Option<PgPool> {
    let url = std::env::var(var).ok()?;
    Some(
        sqlx::postgres::PgPoolOptions::new()
            .max_connections(1)
            .connect(&url)
            .await
            .unwrap_or_else(|err| panic!("connect with {var}: {err}")),
    )
}

/// SQLSTATE of a failed call, or `None` if it succeeded.
fn sqlstate<T>(result: &anyhow::Result<T>) -> Option<String> {
    match result {
        Ok(_) => None,
        Err(err) => Some(
            err.downcast_ref::<sqlx::Error>()
                .and_then(sqlx::Error::as_database_error)
                .and_then(|db| db.code().map(std::borrow::Cow::into_owned))
                .unwrap_or_else(|| format!("not a database error: {err:#}")),
        ),
    }
}

/// `record_ingest(source)` as `pool`'s role, rolled back.
async fn record(pool: &PgPool, source: &str) -> anyhow::Result<()> {
    let mut tx = pool.begin().await?;
    let result = ds_store::freshness::record_ingest(&mut tx, source, None).await;
    tx.rollback().await?;
    result
}

/// A plain `UPDATE` of `source`'s row as `pool`'s role, rolled back: the
/// rows it touched.
async fn update(pool: &PgPool, source: &str) -> u64 {
    let mut tx = pool.begin().await.unwrap();
    let done = sqlx::query(
        "UPDATE ingest_freshness SET fetched_at = fetched_at + interval '1 day' WHERE source = $1",
    )
    .bind(source)
    .execute(&mut *tx)
    .await
    .unwrap();
    tx.rollback().await.unwrap();
    done.rows_affected()
}

async fn visible(pool: &PgPool, source: &str) -> bool {
    sqlx::query_scalar::<_, i32>("SELECT 1 FROM ingest_freshness WHERE source = $1")
        .bind(source)
        .fetch_optional(pool)
        .await
        .unwrap()
        .is_some()
}

/// A source no producer owns, present for the whole test.
const FIXTURE: &str = "TEST-L4-not-yours";

/// Each transit network's timetable and situations sources (transit spec
/// §8.5), which the writer records.
fn transit_sources() -> Vec<String> {
    let sources: Vec<String> = common::transit::NETWORKS
        .iter()
        .map(|id| common::transit::NetworkId::parse(id).unwrap())
        .flat_map(|network| {
            [
                common::transit::timetable_freshness_source(&network),
                common::transit::situations_freshness_source(&network),
            ]
        })
        .collect();
    assert!(sources.contains(&"transit-metrolink-situations".to_owned()));
    // Nottingham NET (NET design §8): both sources, though only the
    // timetable has a producer today.
    assert!(sources.contains(&"transit-net-timetable".to_owned()));
    assert!(sources.contains(&"transit-net-situations".to_owned()));
    // TfL (TfL design §9): the timetable has a producer, the situations
    // source is listed for symmetry.
    assert!(sources.contains(&"transit-tfl-timetable".to_owned()));
    assert!(sources.contains(&"transit-tfl-situations".to_owned()));
    sources
}

/// Every source the writer records (`ds_store::freshness::record_ingest`
/// from its handlers). A new one belongs here (the `sources::ALL` lists
/// join automatically) and in db-grants.yaml's writer allow-list.
fn writer_sources() -> Vec<String> {
    let sources: Vec<String> = [
        "tfl",
        "tocs",
        common::tfl_stops::FRESHNESS_SOURCE,
        common::tfl_routes::FRESHNESS_SOURCE,
        common::darwin::FRESHNESS_SOURCE,
    ]
    .into_iter()
    .chain(ds_store::samples::sources::ALL.iter().copied())
    .chain(
        ds_store::samples::island_of_ireland::sources::ALL
            .iter()
            .copied(),
    )
    .map(str::to_owned)
    .chain(transit_sources())
    .collect();
    // The tracked-stop-boards/1 handler records it after applying the rows
    // (DS-127); without it every tracked-stop entry dead-letters.
    assert!(sources.contains(&ds_store::samples::sources::TRACKED_STOP_BOARDS.to_owned()));
    sources
}

/// `role`'s `ingest_freshness` `writes` expression in db-grants.yaml's
/// `row_policies`: either inline (`    stations: {writes: "..."}`) or a
/// folded block (`    writer:` then `      writes: >-` and its lines).
/// `gen-db-grants.py` renders it into both the INSERT and the UPDATE
/// policy of postgres-grants.sql.
fn write_policy(grants: &str, role: &str) -> String {
    let lines: Vec<&str> = grants.lines().collect();
    let policies = lines
        .iter()
        .position(|line| *line == "row_policies:")
        .unwrap_or_else(|| panic!("db-grants.yaml has no row_policies"));
    let table = policies
        + lines[policies..]
            .iter()
            .position(|line| *line == "  ingest_freshness:")
            .unwrap_or_else(|| panic!("row_policies has no ingest_freshness"));
    let key = format!("    {role}:");
    let at = table
        + 1
        + lines[table + 1..]
            .iter()
            .take_while(|line| line.is_empty() || line.starts_with("    "))
            .position(|line| line.starts_with(&key))
            .unwrap_or_else(|| panic!("no {role} row policy on ingest_freshness"));
    let inline = lines[at][key.len()..].trim();
    if !inline.is_empty() {
        return inline.to_owned();
    }
    lines[at + 1..]
        .iter()
        .take_while(|line| line.starts_with("      "))
        .map(|line| line.trim())
        .collect::<Vec<_>>()
        .join(" ")
}

/// Without a database: every source each producer records is in its
/// RESTRICTIVE allow-list in ds-store's db-grants.yaml (which the grants
/// job applies, rendered; `gen-db-grants.py check` keeps the rendering in
/// step), so a new source cannot ship without its grant.
#[test]
fn each_producer_records_only_allow_listed_sources() {
    let grants = ds_store::test_support::DB_GRANTS_YAML;
    let producers = [
        ("writer", writer_sources()),
        ("stations", vec!["stations".to_owned()]),
        ("incidents", vec!["incidents".to_owned()]),
        (
            "trust_consumer",
            vec![common::trust_feed::FRESHNESS_SOURCE.to_owned()],
        ),
    ];
    for (role, sources) in producers {
        let policy = write_policy(grants, role);
        assert!(policy.contains("source"), "{role}: {policy}");
        for source in &sources {
            assert!(
                policy.contains(&format!("'{source}'")),
                "{role} records {source:?} but its ingest_freshness write \
                 policy (db-grants.yaml row_policies) does not allow it: {policy}"
            );
        }
    }
}

/// The writer may record `tracked-stop-boards`: the tracked-stop-boards/1
/// handler does after applying each entry's rows, and a refusal (42501,
/// Poison) dead-letters every tracked-stop part.
#[tokio::test]
#[ignore = "requires the per-service roles: run under scripts/test-postgres-roles.py --mode per-service"]
async fn the_writer_records_tracked_stop_boards() {
    let Some(writer) = pool("DATABASE_URL_WRITER").await else {
        eprintln!(
            "DATABASE_URL_WRITER not set: run under scripts/test-postgres-roles.py \
             --mode per-service; nothing checked"
        );
        return;
    };
    // Twice in one transaction: the insert, then the upsert onto its row.
    // Rolled back, so the real row never moves.
    let mut tx = writer.begin().await.unwrap();
    for _ in 0..2 {
        ds_store::freshness::record_ingest(
            &mut tx,
            ds_store::samples::sources::TRACKED_STOP_BOARDS,
            None,
        )
        .await
        .unwrap();
    }
    tx.rollback().await.unwrap();
}

/// The `trust_consumer` role's marker, beyond the shared cases above.
async fn trust_consumer_marker_cases(trust_consumer: &PgPool) {
    // The trust consumer's marker (`trust-movements`): inserted, then
    // upserted onto its own row (GREATEST: an older time is harmless), but
    // the row cannot be re-labelled as another feed's (WITH CHECK) and
    // nothing can be deleted (no DELETE privilege). Rolled back.
    let own = common::trust_feed::FRESHNESS_SOURCE;
    let mut tx = trust_consumer.begin().await.unwrap();
    // Postgres keeps microseconds.
    let now = chrono::SubsecRound::trunc_subsecs(chrono::Utc::now(), 6);
    for at in [now, now - chrono::Duration::hours(1)] {
        ds_store::freshness::record_ingest(&mut tx, own, Some(at))
            .await
            .unwrap();
    }
    let kept: chrono::DateTime<chrono::Utc> =
        sqlx::query_scalar("SELECT fetched_at FROM ingest_freshness WHERE source = $1")
            .bind(own)
            .fetch_one(&mut *tx)
            .await
            .unwrap();
    assert_eq!(kept, now, "an older time does not move the marker back");
    let relabel = sqlx::query("UPDATE ingest_freshness SET source = 'stations' WHERE source = $1")
        .bind(own)
        .execute(&mut *tx)
        .await
        .map_err(anyhow::Error::from);
    assert_eq!(
        sqlstate(&relabel).as_deref(),
        Some("42501"),
        "trust_consumer relabelling its row: {relabel:?}"
    );
    tx.rollback().await.unwrap();
    for source in [own, FIXTURE] {
        let mut tx = trust_consumer.begin().await.unwrap();
        let delete = sqlx::query("DELETE FROM ingest_freshness WHERE source = $1")
            .bind(source)
            .execute(&mut *tx)
            .await
            .map_err(anyhow::Error::from);
        assert_eq!(
            sqlstate(&delete).as_deref(),
            Some("42501"),
            "trust_consumer deleting {source}: {delete:?}"
        );
        tx.rollback().await.unwrap();
    }
}

#[tokio::test]
#[ignore = "requires the per-service roles: run under scripts/test-postgres-roles.py --mode per-service"]
async fn each_producer_writes_only_its_own_freshness_rows() {
    let (
        Some(writer),
        Some(stations),
        Some(incidents),
        Some(trust_consumer),
        Some(api),
        Some(aggregator),
    ) = (
        pool("DATABASE_URL_WRITER").await,
        pool("DATABASE_URL_STATIONS").await,
        pool("DATABASE_URL_INCIDENTS").await,
        pool("DATABASE_URL_TRUST_CONSUMER").await,
        pool("DATABASE_URL_API").await,
        pool("DATABASE_URL_AGGREGATOR").await,
    )
    else {
        eprintln!(
            "DATABASE_URL_WRITER/_STATIONS/_INCIDENTS/_TRUST_CONSUMER/_API/_AGGREGATOR not set: run under \
             scripts/test-postgres-roles.py --mode per-service; nothing checked"
        );
        return;
    };
    let policies: Vec<String> = sqlx::query_scalar(
        "SELECT policyname::text FROM pg_policies \
         WHERE tablename = 'ingest_freshness' AND permissive = 'RESTRICTIVE' ORDER BY 1",
    )
    .fetch_all(&api)
    .await
    .unwrap();
    for role in ["incidents", "stations", "trust_consumer", "writer"] {
        for command in ["delete", "insert", "update"] {
            let name = format!("ds_grants_{role}_{command}");
            assert!(policies.contains(&name), "{name} missing from {policies:?}");
        }
    }

    // The fixture row, written as the api (unrestricted, as before).
    let mut tx = api.begin().await.unwrap();
    ds_store::freshness::record_ingest(&mut tx, FIXTURE, None)
        .await
        .unwrap();
    tx.commit().await.unwrap();

    // Each narrow role: its own source(s) succeed ...
    let writer_sources = writer_sources();
    let writer_sources: Vec<&str> = writer_sources.iter().map(String::as_str).collect();
    let trust_sources = [common::trust_feed::FRESHNESS_SOURCE];
    let own: [(&str, &PgPool, &[&str]); 4] = [
        ("stations", &stations, &["stations"]),
        ("incidents", &incidents, &["incidents"]),
        ("trust_consumer", &trust_consumer, &trust_sources),
        ("writer", &writer, &writer_sources),
    ];
    for (role, pool, sources) in own {
        for source in sources {
            record(pool, source)
                .await
                .unwrap_or_else(|err| panic!("{role} writing {source}: {err:#}"));
        }
        // ... another feed's new row fails (WITH CHECK) ...
        let other = if role == "stations" {
            "incidents"
        } else {
            "stations"
        };
        let insert = record(pool, other).await;
        assert_eq!(
            sqlstate(&insert).as_deref(),
            Some("42501"),
            "{role} inserting {other}: {insert:?}"
        );
        // ... the upsert onto another feed's existing row fails loudly ...
        let upsert = record(pool, FIXTURE).await;
        assert_eq!(
            sqlstate(&upsert).as_deref(),
            Some("42501"),
            "{role} upserting {FIXTURE}: {upsert:?}"
        );
        // ... a plain UPDATE of it touches nothing ...
        assert_eq!(update(pool, FIXTURE).await, 0, "{role}");
        // ... and every row stays readable (the writer's gauge reads all).
        assert!(visible(pool, FIXTURE).await, "{role} reads every row");
    }

    trust_consumer_marker_cases(&trust_consumer).await;

    // The shared island-of-Ireland names from before the per-network split
    // were dropped a release later: the writer may no longer record them.
    for legacy in ["island_of_ireland_stations", "island_of_ireland_lines"] {
        let insert = record(&writer, legacy).await;
        assert_eq!(
            sqlstate(&insert).as_deref(),
            Some("42501"),
            "writer inserting {legacy}: {insert:?}"
        );
    }

    // Every other role is unaffected: the api and the aggregator still
    // update any source's row.
    record(&api, "stations").await.unwrap();
    assert_eq!(update(&api, FIXTURE).await, 1);
    assert_eq!(update(&aggregator, FIXTURE).await, 1);

    let mut tx = api.begin().await.unwrap();
    sqlx::query("DELETE FROM ingest_freshness WHERE source = $1")
        .bind(FIXTURE)
        .execute(&mut *tx)
        .await
        .unwrap();
    tx.commit().await.unwrap();
}
