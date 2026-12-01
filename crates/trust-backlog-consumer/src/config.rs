use std::path::Path;

use clap::Parser;
use ds_lines::{LineCatalogue, parse_lines};

use crate::stanox_crs::StanoxCrsTable;

fn parse_stanox_crs(path: &str) -> anyhow::Result<StanoxCrsTable> {
    StanoxCrsTable::from_file(Path::new(path))
}

/// CLI/env configuration for the `trust-backlog-consumer` service -- a
/// third, independent consumer group on the same `movement-events` Redis
/// Stream `trust-consumer`/`full-coverage-consumer` already read. See
/// docs/superpowers/specs/2026-09-05-trust-event-backlog-design.md and
/// docs/superpowers/plans/2026-09-05-trust-event-backlog-plan.md.
///
/// Deliberately Redis-Streams-only, unlike `trust-consumer`/
/// `full-coverage-consumer` (which both still support a legacy direct-
/// Kafka backend from before Deploy A). This crate is new, built after
/// `movement-relay`'s own Redis Streams design was already the
/// established path -- there is no legacy Kafka deployment of this
/// consumer to keep compatible with, so it only ever speaks to the
/// `movement-events` Redis Stream directly via `movement_feed::redis_stream::RedisStreamMovementFeed`.
#[derive(Debug, Parser)]
pub(crate) struct Config {
    #[arg(long, env, default_value = "redis://redis:6379")]
    pub redis_url: String,

    /// Redis AUTH password (chart `redis.auth`, from a Secret). Unset or
    /// empty: no AUTH, `redis_url` is used as-is. Applied to `redis_url` by
    /// `ds_runtime::redis_auth::redis_url_with_password`, never logged.
    #[arg(long, env, hide_env_values = true)]
    pub redis_password: Option<ds_runtime::secret::Secret>,

    /// Redis ACL user (chart `redis.acl`; ingest architecture phase 0c).
    /// Unset or empty: the `default` user, exactly as before. Combined with
    /// `redis_password` by `ds_runtime::redis_auth::redis_url_with_credentials`.
    #[arg(long, env)]
    pub redis_username: Option<String>,

    /// How long an entry may sit unacked in this consumer's own
    /// pending-entries list before its periodic sweep reclaims it. Same
    /// default/reasoning as `trust-consumer`'s identical field.
    #[arg(long, env, default_value_t = 30)]
    pub redis_autoclaim_min_idle_secs: u64,

    /// How often (seconds) this crate compares its own consumer group's
    /// `last-delivered-id` against the stream's oldest retained entry.
    /// Same cadence/reasoning as `trust-consumer`'s identical field.
    #[arg(long, env, default_value_t = 60)]
    pub redis_gap_check_secs: u64,

    /// Postgres, as the `trust_backlog` role: each batch is written and
    /// read there directly (ingest architecture plan 3b.1, spec R1;
    /// `ds_store::backlog::ingest_trust_event_backlog`,
    /// `ds_store::backlog::reasons::upsert_reasons`,
    /// `ds_store::reference::list_stanox_crs`; see `sink.rs`). Pool size and
    /// timeouts come from the shared `DATABASE_*` variables (`ds_runtime::pg`);
    /// the default pool is 3 (spec §6.6, role limit 4).
    #[arg(long, env, hide_env_values = true)]
    pub database_url: ds_runtime::secret::Secret,

    /// STANOX->CRS translation table, loaded once at startup. Same file
    /// format/provenance as `trust-consumer`'s identical field --
    /// deliberately a separate, crate-local copy of that logic (see
    /// `stanox_crs`'s own module doc), matching this codebase's own
    /// existing precedent of NOT sharing this kind of small,
    /// crate-specific reference-table logic across consumer crates
    /// (`full-coverage-consumer`'s own `stanox_tiploc.rs` is a third,
    /// independent, differently-shaped implementation of the same idea).
    #[arg(
        long = "stanox-crs-file",
        env = "STANOX_CRS_FILE",
        default_value = "/app/reference-data/stanox-crs.csv",
        value_parser = parse_stanox_crs,
        value_name = "FILE"
    )]
    pub stanox_crs: StanoxCrsTable,

    /// How often the live STANOX/CRS table is re-read from Postgres.
    #[arg(long, env, default_value_t = 3600)]
    pub stanox_crs_reload_secs: u64,

    /// Static line catalogue, needed to build the CRS reverse index this
    /// consumer scopes its writes by (Task 8) -- built independently of,
    /// and with zero dependency on,
    /// docs/superpowers/plans/2026-09-05-schedule-first-train-tracking-plan.md's
    /// own equivalent index (see this plan's "Dependency on the
    /// schedule-first plan" section for the full reasoning).
    #[arg(long = "lines-dir", env = "LINES_DIR", default_value = ds_lines::EMBEDDED, value_parser = parse_lines)]
    pub lines: LineCatalogue,

    #[arg(long, env, default_value = "0.0.0.0:8083")]
    pub health_bind_url: String,
    /// Liveness watchdog: `/healthz` answers 503 ("stalled") once no
    /// consume-loop iteration has completed for this many seconds, so a
    /// loop wedged inside an `await` gets restarted by the liveness probe
    /// (which still needs its own `failureThreshold * periodSeconds` on top
    /// of this). A healthy iteration takes a few seconds (the `XREADGROUP`
    /// blocks for at most 5s); this is sized well above the worst
    /// legitimate one, every database call in it being bounded by the
    /// pool's acquire and statement timeouts (`ds_runtime::pg`).
    #[arg(long, env, default_value_t = 300)]
    pub progress_stall_secs: u64,
    #[arg(long, env, default_value_t = 9096)]
    pub metrics_port: u16,
    #[command(flatten)]
    pub metrics: ds_runtime::service_args::MetricsArgs,

    // `HEARTBEAT_INTERVAL_SECS`: the INFO heartbeat line (docs/ingest-heartbeat.md).
    #[command(flatten)]
    pub heartbeat: heartbeat::HeartbeatArgs,

    /// Global kill switch for
    /// `common::trust_timestamp::parse_trust_epoch_millis_pair`'s
    /// Europe/London-mislabelling correction. Identical field, reasoning,
    /// and default (`true`) as `crates/trust-consumer/src/config.rs`'s own
    /// `trust_timestamp_correction_enabled` -- see that field's doc
    /// comment for the full rationale, mirrored from
    /// `crates/aggregator/src/config.rs`'s `full_coverage_enabled_default`
    /// pattern.
    #[arg(long, env, default_value_t = true)]
    pub trust_timestamp_correction_enabled: bool,

    /// `trust_event_backlog`'s retention in days: the aggregator's
    /// `TRUST_EVENT_BACKLOG_RETENTION_DAYS`, which the chart sets for both
    /// from `aggregator.trustEventBacklogRetentionDays`. An entry that
    /// arrived (its stream id's time) longer ago than this is not written:
    /// `trust_event_backlog.received_at` is the insert time, so a deep
    /// rewind of the consumer group would otherwise store it again for a
    /// whole retention window past its arrival, defeating the TRUST
    /// licensing safeguard that retention enforces (2026-10-09 redelivery
    /// review). Counted in
    /// `trust_backlog_consumer_events_outside_retention_total`. 0 turns the
    /// check off (the aggregator then prunes every row on its next cycle
    /// anyway).
    #[arg(long, env, default_value_t = 1, value_parser = clap::value_parser!(i64).range(0..))]
    pub trust_event_backlog_retention_days: i64,

    /// Writes each Activation's service class (from its headcode) and
    /// operator code to `train_service_labels` (DS-513; see `labels.rs`),
    /// for internal reporting only. Off by default: it needs ds-core's
    /// `20261113120000_train_service_labels` migration applied and the
    /// `trust_backlog` role's grants on the table. A failed write is logged
    /// and never holds a batch. No effect on any other write.
    #[arg(long, env, default_value_t = false)]
    pub train_service_labels_enabled: bool,

    /// Stores TRUST Movements (`0003`) at any station, instead of only
    /// stations in the line catalogue's CRS index. On by default (the chart's
    /// `trustBacklogConsumer.allStationsEnabled` is on too). A Movement whose
    /// STANOX has no CRS is stored with a NULL `crs` and the raw `loc_stanox`
    /// rather than dropped; a Movement with no STANOX, PASS, `ChangeOfOrigin`
    /// and `ChangeOfIdentity` are still dropped, and Activation and
    /// Cancellation are kept either way. Set it to `false` and restart for
    /// the catalogue-only scope (which also drops the unmapped); the extra
    /// rows age out with retention. See docs/trust-backlog-consumer.md.
    #[arg(long, env, default_value_t = true, num_args = 0..=1, default_missing_value = "true", action = clap::ArgAction::Set)]
    pub trust_backlog_all_stations: bool,
}

impl Config {
    /// Cross-field checks clap cannot express: an empty `DATABASE_URL`.
    pub(crate) fn validate(&self) -> anyhow::Result<()> {
        if self.database_url.is_empty() {
            anyhow::bail!("trust-backlog-consumer needs DATABASE_URL");
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use clap::Parser;

    use super::Config;

    fn parse(extra: &[&str]) -> Result<Config, clap::Error> {
        let stanox =
            common::manifest_dir!().join("../trust-consumer/reference-data/stanox-crs.csv");
        let mut base = vec![
            "trust-backlog-consumer".to_owned(),
            "--stanox-crs-file".to_owned(),
            stanox.display().to_string(),
        ];
        if !extra.contains(&"--database-url") {
            base.push("--database-url".to_owned());
            base.push("postgres://distant_signal_trust_backlog:pw@postgres/ds".to_owned());
        }
        Config::try_parse_from(
            base.into_iter()
                .chain(extra.iter().map(|s| (*s).to_owned())),
        )
    }

    /// The sink needs a `DATABASE_URL`, which `Debug` hides.
    #[test]
    fn the_sink_needs_a_database_url() {
        let config = parse(&[]).unwrap();
        config.validate().unwrap();
        assert!(
            !format!("{config:?}").contains(":pw@"),
            "the database URL must not appear in Debug output"
        );
        assert!(
            parse(&["--database-url", ""]).unwrap().validate().is_err(),
            "an empty DATABASE_URL"
        );
    }

    /// The chart sets these names (templates/trust-backlog-consumer-deployment.yaml).
    /// Release D (ingest phase 5, Q8) removed `INGEST_SINK`.
    #[test]
    fn the_new_settings_read_the_chart_s_env_names() {
        use clap::CommandFactory;
        let command = Config::command();
        let env = |id: &str| {
            command
                .get_arguments()
                .find(|arg| arg.get_id() == id)
                .and_then(|arg| arg.get_env())
                .map(|env| env.to_string_lossy().into_owned())
        };
        assert_eq!(env("database_url").as_deref(), Some("DATABASE_URL"));
        assert!(
            command
                .get_arguments()
                .all(|arg| arg.get_env().is_none_or(|env| env != "INGEST_SINK")),
            "INGEST_SINK was removed in release D"
        );
        assert_eq!(
            env("trust_event_backlog_retention_days").as_deref(),
            Some("TRUST_EVENT_BACKLOG_RETENTION_DAYS")
        );
    }

    /// The retention guard defaults to the aggregator's 1 day and refuses a
    /// negative value.
    #[test]
    fn the_backlog_retention_defaults_to_one_day_and_is_never_negative() {
        let config = parse(&[]).unwrap();
        assert_eq!(config.trust_event_backlog_retention_days, 1);
        let config = parse(&["--trust-event-backlog-retention-days", "0"]).unwrap();
        assert_eq!(config.trust_event_backlog_retention_days, 0);
        assert!(parse(&["--trust-event-backlog-retention-days", "-1"]).is_err());
    }

    /// The labels are off unless asked for.
    #[test]
    fn the_service_labels_are_off_by_default() {
        assert!(!parse(&[]).unwrap().train_service_labels_enabled);
        assert!(
            parse(&["--train-service-labels-enabled"])
                .unwrap()
                .train_service_labels_enabled
        );
    }

    /// Movements outside the catalogue are stored unless switched off.
    #[test]
    fn all_stations_is_on_by_default_and_reads_its_env_name() {
        use clap::CommandFactory;
        assert!(parse(&[]).unwrap().trust_backlog_all_stations);
        assert!(
            !parse(&["--trust-backlog-all-stations=false"])
                .unwrap()
                .trust_backlog_all_stations
        );
        let command = Config::command();
        let env = command
            .get_arguments()
            .find(|arg| arg.get_id() == "trust_backlog_all_stations")
            .and_then(|arg| arg.get_env())
            .map(|env| env.to_string_lossy().into_owned());
        assert_eq!(env.as_deref(), Some("TRUST_BACKLOG_ALL_STATIONS"));
    }
}
