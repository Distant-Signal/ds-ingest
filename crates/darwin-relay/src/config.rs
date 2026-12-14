//! darwin-relay's configuration, from the environment the chart sets
//! (`darwinRelay.*`; the Kafka values from the `distant-signal-darwin-pushport`
//! Secret).

use chrono::NaiveTime;
use clap::Parser;
use ds_runtime::secret::Secret;

use crate::watchdog::{self, Mode};

#[derive(Debug, Parser)]
#[expect(
    clippy::struct_field_names,
    reason = "clap derives each env var from the field name, so the prefix is part of the interface"
)]
pub(crate) struct Config {
    /// The Push Port JSON topic's bootstrap server(s) (secret key
    /// `kafka-bootstrap-server`).
    #[arg(long, env)]
    pub kafka_brokers: String,
    /// The Push Port JSON topic (secret key `kafka-topic`): the topic read
    /// when `DARWIN_TOPICS` is not set.
    #[arg(long, env)]
    pub kafka_topic: String,
    /// The topics to read, comma-separated (`DARWIN_TOPICS`): one
    /// subscription in the one consumer group. Unset or empty means just
    /// `KAFKA_TOPIC`, exactly as before. When set it replaces `KAFKA_TOPIC`
    /// (so a list without it reads the new topic only); list both to read
    /// both. See [`Config::topics`] and docs/darwin-pushport.md.
    #[arg(long, env, value_delimiter = ',')]
    pub darwin_topics: Vec<String>,
    /// The payload format each topic is expected to carry, comma-separated
    /// `topic=format` pairs (`DARWIN_TOPIC_FORMATS`): `auto` (the default
    /// for a topic with no entry: JSON or XML, decided from the first
    /// bytes), `json` (the JSON rendering; XML is skipped) or `jms-json-xml`
    /// (a JMS JSON envelope holding base64 Push Port XML; JSON is refused).
    /// Whatever the setting, a record that does not decode is counted and
    /// skipped, never fatal.
    #[arg(long, env, value_delimiter = ',')]
    pub darwin_topic_formats: Vec<String>,
    /// The RDM-issued consumer group (secret key `consumer-group`).
    #[arg(long, env)]
    pub kafka_consumer_group: String,
    /// SASL user name and password (secret keys `username`, `password`).
    /// When either is empty they are read from `kafka_sasl_jaas_config`.
    #[arg(long, env, default_value = "")]
    pub kafka_sasl_username: String,
    #[arg(long, env, hide_env_values = true)]
    pub kafka_sasl_password: Option<Secret>,
    /// The Java client's JAAS line (secret key `sasl-config`), e.g.
    /// `...PlainLoginModule required username="..." password="...";`.
    /// librdkafka has no JAAS: it is only a fallback source of the user
    /// name and password above.
    #[arg(long, env, hide_env_values = true)]
    pub kafka_sasl_jaas_config: Option<Secret>,
    /// librdkafka `sasl.mechanisms` (secret key `sasl-mechanism`).
    #[arg(long, env, default_value = "PLAIN")]
    pub kafka_sasl_mechanism: String,
    /// librdkafka `security.protocol` (secret key `security-protocol`).
    #[arg(long, env, default_value = "SASL_SSL")]
    pub kafka_security_protocol: String,
    /// Allows a `security.protocol` other than `SASL_SSL` (for a local
    /// broker). Without it the relay refuses to start on `PLAINTEXT`,
    /// `SASL_PLAINTEXT` or `SSL`: the Secret is the only place the protocol
    /// comes from, and a wrong value there would send the SASL password
    /// and the feed unencrypted. Never set it in production.
    #[arg(long, env, default_value_t = false)]
    pub kafka_allow_insecure_protocol: bool,
    /// `auto.offset.reset` for a partition the group has no committed
    /// offset for. `latest` by default, unlike movement-relay: the Push
    /// Port is current state, not a log of events DS must not miss, and a
    /// first start from `earliest` would replay the topic's whole retention
    /// (days of messages) into the writer. A gap is closed by Darwin's own
    /// updates within minutes for running trains; the snapshot product
    /// (not built) is the full resync.
    #[arg(
        long,
        env,
        default_value = "latest",
        value_parser = clap::builder::PossibleValuesParser::new(["earliest", "latest"])
    )]
    pub kafka_auto_offset_reset: String,

    #[arg(long, env, default_value = "redis://redis:6379")]
    pub redis_url: String,
    #[arg(long, env)]
    pub redis_username: Option<String>,
    #[arg(long, env, hide_env_values = true)]
    pub redis_password: Option<Secret>,
    /// `XADD ds:ingest:darwin MAXLEN ~`; 0 means the stream's budgeted cap
    /// (`ingest_stream::budget`).
    #[arg(long, env, default_value_t = 0)]
    pub darwin_stream_maxlen: u64,

    /// A batch is published this long after its first record ... The
    /// stream's memory budget assumes no more than one batch this often
    /// (`ingest_stream::budget::DARWIN_BATCH_SECS`): a shorter one writes
    /// more entries than its `MAXLEN` keeps for a two-hour writer outage.
    #[arg(long, env, default_value_t = ingest_stream::budget::DARWIN_BATCH_SECS)]
    pub batch_max_secs: u64,
    /// ... or once it holds this many records, whichever comes first.
    #[arg(long, env, default_value_t = 5000)]
    pub batch_max_records: usize,
    /// How long a published batch is held before its Kafka offsets are
    /// committed: Redis fsyncs its AOF about once a second
    /// (`appendfsync everysec`), so offsets committed as soon as the write
    /// returns can cover a batch a hard crash then loses. A relay crash
    /// re-reads up to this much, which the writer's Darwin timestamp guards
    /// absorb. 0 commits at once. See `durable_offsets`.
    #[arg(
        long,
        env,
        default_value_t = durable_offsets::DEFAULT_DELAY_SECS,
        value_parser = durable_offsets::parse_delay_secs
    )]
    pub kafka_commit_delay_secs: u64,

    /// Count `TS` elements and `LateReason` elements, and log a few
    /// anonymised samples, to learn whether the topic carries late
    /// reasons (`sampling`). Changes nothing published.
    #[arg(long, env, default_value_t = false)]
    pub darwin_late_reason_sampling: bool,

    /// The stall watchdog (`watchdog`, docs/darwin-pushport.md): `off`
    /// does nothing; `observe` logs and counts a stall (no record of any
    /// kind for `DARWIN_STALL_MINUTES`); `rebuild` also recreates the Kafka
    /// consumer.
    #[arg(long, env, value_enum, default_value_t = Mode::Off)]
    pub darwin_stall_watchdog_mode: Mode,
    /// Silence, in minutes, that is a stall (clamped to 1 to 1440).
    #[arg(long, env, default_value_t = 20)]
    pub darwin_stall_minutes: u64,
    /// The nightly window (`HH:MM`, UTC) where a gap is normal. Equal ends
    /// switch the window off; the end may be before the start (it wraps
    /// midnight).
    #[arg(long, env, default_value = "02:00", value_parser = watchdog::parse_clock)]
    pub darwin_stall_quiet_start_utc: NaiveTime,
    #[arg(long, env, default_value = "03:00", value_parser = watchdog::parse_clock)]
    pub darwin_stall_quiet_end_utc: NaiveTime,
    /// Silence, in minutes, that is a stall inside the quiet window (at
    /// least `DARWIN_STALL_MINUTES`).
    #[arg(long, env, default_value_t = 90)]
    pub darwin_stall_quiet_minutes: u64,
    /// The least time, in minutes, between two consumer rebuilds.
    #[arg(long, env, default_value_t = 60)]
    pub darwin_stall_rebuild_min_interval_minutes: u64,

    #[command(flatten)]
    pub health: ds_runtime::service_args::HealthArgs,
    #[command(flatten)]
    pub metrics: ds_runtime::service_args::MetricsArgs,

    // `HEARTBEAT_INTERVAL_SECS`: the INFO heartbeat line (docs/ingest-heartbeat.md).
    #[command(flatten)]
    pub heartbeat: heartbeat::HeartbeatArgs,
    #[arg(long, env, default_value_t = 9095)]
    pub metrics_port: u16,
}

/// A `DARWIN_TOPIC_FORMATS` entry that was ignored, and why.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ConfigError {
    /// `malformed_entry`, `unknown_topic`, `unknown_format` or `duplicate_topic`.
    pub kind: &'static str,
    pub entry: String,
}

/// The most topics one relay subscribes to.
const MAX_TOPICS: usize = 8;

/// Kafka's legal topic characters, and its length limit. A name starting
/// with `^` is a regex subscription to librdkafka, which this is not.
fn valid_topic(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= 249
        && name != "."
        && name != ".."
        && name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'))
}

impl Config {
    /// The expected format of each topic read: the `DARWIN_TOPIC_FORMATS`
    /// entries, `auto` for the rest, and the entries that were ignored.
    ///
    /// A bad entry (no `=`, a topic that is not read, an unknown format, a
    /// repeat) is **not** fatal: the relay is one replica rolled with
    /// `Recreate`, so refusing to start on a typo in an optional setting
    /// would be a full outage (and the documented rollback of unsetting
    /// `DARWIN_TOPICS` leaves any `DARWIN_TOPIC_FORMATS` naming a topic no
    /// longer read). The entry is ignored (that topic stays `auto`, which
    /// reads either format) and returned for the caller to log and count.
    /// An illegal topic name in `DARWIN_TOPICS` stays fatal
    /// ([`Config::topics`]): that is a real misconfiguration of what is read.
    pub(crate) fn formats(&self) -> (crate::relay::Formats, Vec<ConfigError>) {
        let topics = self.topics().unwrap_or_default();
        let mut formats = crate::relay::Formats::default();
        let mut errors = Vec::new();
        for entry in self.darwin_topic_formats.iter().map(|e| e.trim()) {
            if entry.is_empty() {
                continue;
            }
            let bad = |kind: &'static str| ConfigError {
                kind,
                entry: entry.to_owned(),
            };
            let Some((topic, format)) = entry.split_once('=') else {
                errors.push(bad("malformed_entry"));
                continue;
            };
            let (topic, format) = (topic.trim(), format.trim());
            if !topics.iter().any(|t| t == topic) {
                errors.push(bad("unknown_topic"));
                continue;
            }
            let Ok(format) = <crate::pushport::Format as clap::ValueEnum>::from_str(format, true)
            else {
                errors.push(bad("unknown_format"));
                continue;
            };
            if !formats.set(topic, format) {
                // The first entry for the topic stands.
                errors.push(bad("duplicate_topic"));
            }
        }
        (formats, errors)
    }

    /// The topics to subscribe to: `DARWIN_TOPICS` (trimmed, empty items
    /// dropped, repeats removed, order kept) when it names any, else
    /// `KAFKA_TOPIC` as given. Refuses an illegal name (a typo that would
    /// otherwise subscribe to nothing, or to a regex) and more than
    /// [`MAX_TOPICS`].
    pub(crate) fn topics(&self) -> anyhow::Result<Vec<String>> {
        let mut topics: Vec<String> = Vec::new();
        for name in self.darwin_topics.iter().map(|t| t.trim()) {
            if name.is_empty() || topics.iter().any(|t| t == name) {
                continue;
            }
            anyhow::ensure!(
                valid_topic(name),
                "DARWIN_TOPICS has an illegal topic name {name:?} (letters, digits, '.', '_' and \
                 '-' only)"
            );
            topics.push(name.to_owned());
        }
        if topics.is_empty() {
            return Ok(vec![self.kafka_topic.clone()]);
        }
        anyhow::ensure!(
            topics.len() <= MAX_TOPICS,
            "DARWIN_TOPICS names {} topics; at most {MAX_TOPICS}",
            topics.len()
        );
        Ok(topics)
    }

    /// The SASL user name and password: the explicit ones, else those in
    /// the JAAS line. `None` when neither gives both.
    pub(crate) fn sasl_credentials(&self) -> Option<(String, Secret)> {
        let password = self.kafka_sasl_password.as_ref().filter(|p| !p.is_empty());
        if !self.kafka_sasl_username.is_empty()
            && let Some(password) = password
        {
            return Some((self.kafka_sasl_username.clone(), password.clone()));
        }
        let jaas = self.kafka_sasl_jaas_config.as_ref()?.expose();
        Some((
            jaas_value(jaas, "username")?,
            Secret::new(jaas_value(jaas, "password")?),
        ))
    }
}

/// `key="value"` out of a JAAS line.
fn jaas_value(jaas: &str, key: &str) -> Option<String> {
    let needle = format!("{key}=\"");
    let start = jaas.find(&needle)? + needle.len();
    let end = jaas[start..].find('"')? + start;
    Some(jaas[start..end].to_owned())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parse(extra: &[&str]) -> Config {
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

    /// An unchanged deployment reads `KAFKA_TOPIC` and nothing else.
    #[test]
    fn the_topic_list_defaults_to_the_single_topic() {
        assert_eq!(parse(&[]).topics().unwrap(), ["example-topic"]);
        // The chart may render the variable empty.
        assert_eq!(
            parse(&["--darwin-topics", ""]).topics().unwrap(),
            ["example-topic"]
        );
        assert_eq!(
            parse(&["--darwin-topics", " , ,"]).topics().unwrap(),
            ["example-topic"]
        );
    }

    #[test]
    fn the_topic_list_replaces_the_single_topic() {
        // New only.
        assert_eq!(
            parse(&["--darwin-topics", "new-topic"]).topics().unwrap(),
            ["new-topic"]
        );
        // Both: trimmed, repeats removed, order kept.
        assert_eq!(
            parse(&["--darwin-topics", "example-topic, new-topic,example-topic,"])
                .topics()
                .unwrap(),
            ["example-topic", "new-topic"]
        );
    }

    #[test]
    fn the_topic_list_is_read_from_the_environment_variable_name() {
        let config = Config::try_parse_from(["darwin-relay"]).ok();
        // Without the required values it does not parse; the variable name
        // is what matters here.
        assert!(config.is_none());
        let arg = <Config as clap::CommandFactory>::command()
            .get_arguments()
            .find(|a| a.get_id() == "darwin_topics")
            .and_then(|a| a.get_env().map(|e| e.to_string_lossy().into_owned()));
        assert_eq!(arg.as_deref(), Some("DARWIN_TOPICS"));
    }

    #[test]
    fn topic_formats_default_to_auto_and_parse_per_topic() {
        use crate::pushport::Format;
        let (formats, errors) = parse(&[]).formats();
        assert_eq!(formats.get("example-topic"), Format::Auto);
        assert_eq!(errors.len(), 0);
        let config = parse(&[
            "--darwin-topics",
            "old-topic,new-topic",
            "--darwin-topic-formats",
            "old-topic=json, new-topic=jms-json-xml",
        ]);
        let (formats, errors) = config.formats();
        assert_eq!(errors.len(), 0);
        assert_eq!(formats.get("old-topic"), Format::Json);
        assert_eq!(formats.get("new-topic"), Format::JmsJsonXml);
        assert_eq!(formats.get("elsewhere"), Format::Auto);
    }

    /// Each kind of bad entry is reported, ignored (the topic stays `auto`)
    /// and never stops the relay starting.
    #[test]
    fn bad_topic_format_entries_are_ignored_and_reported_by_kind() {
        use crate::pushport::Format;
        for (entry, kind) in [
            ("example-topic", "malformed_entry"),
            ("example-topic=yaml", "unknown_format"),
            ("other-topic=json", "unknown_topic"),
        ] {
            let (formats, errors) = parse(&["--darwin-topic-formats", entry]).formats();
            assert_eq!(
                errors,
                vec![ConfigError {
                    kind,
                    entry: entry.to_owned()
                }]
            );
            assert_eq!(formats.get("example-topic"), Format::Auto, "{entry}");
        }
        // A repeat: the first entry stands.
        let (formats, errors) = parse(&[
            "--darwin-topic-formats",
            "example-topic=json,example-topic=jms-json-xml",
        ])
        .formats();
        assert_eq!(
            errors.iter().map(|e| e.kind).collect::<Vec<_>>(),
            ["duplicate_topic"]
        );
        assert_eq!(formats.get("example-topic"), Format::Json);
        // A good entry beside a bad one still applies.
        let (formats, errors) =
            parse(&["--darwin-topic-formats", "example-topic=json,nope=json"]).formats();
        assert_eq!(errors.len(), 1);
        assert_eq!(formats.get("example-topic"), Format::Json);
        // The rollback case: DARWIN_TOPICS unset, formats still naming the new topic.
        let (_, errors) = parse(&["--darwin-topic-formats", "new-topic=jms-json-xml"]).formats();
        assert_eq!(
            errors.iter().map(|e| e.kind).collect::<Vec<_>>(),
            ["unknown_topic"]
        );
    }

    #[test]
    fn bad_topic_lists_are_refused() {
        for bad in ["^regex.*", "has space", "a/b", "..", "new topic,ok"] {
            assert!(
                parse(&["--darwin-topics", bad]).topics().is_err(),
                "{bad:?} was accepted"
            );
        }
        let nine = (0..9)
            .map(|i| format!("t{i}"))
            .collect::<Vec<_>>()
            .join(",");
        assert!(parse(&["--darwin-topics", &nine]).topics().is_err());
    }

    #[test]
    fn defaults_suit_the_rdm_topic() {
        let config = parse(&[]);
        assert_eq!(config.kafka_sasl_mechanism, "PLAIN");
        assert_eq!(config.kafka_security_protocol, "SASL_SSL");
        assert_eq!(config.kafka_auto_offset_reset, "latest");
        assert_eq!(config.batch_max_secs, 30);
        assert!(!config.darwin_late_reason_sampling);
        assert!(config.sasl_credentials().is_none());
    }

    /// Offsets wait for the AOF fsync (several `everysec` intervals) unless
    /// an operator turns the hold off.
    #[test]
    fn commits_are_held_for_the_fsync_window_by_default() {
        assert_eq!(parse(&[]).kafka_commit_delay_secs, 10);
        assert_eq!(
            parse(&["--kafka-commit-delay-secs", "0"]).kafka_commit_delay_secs,
            0
        );
    }

    /// The watchdog is off unless asked for, with the DS-911 limits.
    #[test]
    fn the_stall_watchdog_is_off_by_default() {
        let params = watchdog::Params::from_config(&parse(&[]));
        assert_eq!(params.mode, Mode::Off);
        assert_eq!(params.stall.as_secs(), 20 * 60);
        assert_eq!(params.quiet_limit.as_secs(), 90 * 60);
        assert_eq!(params.rebuild_min_interval.as_secs(), 60 * 60);
        let (start, end) = params.quiet.expect("a default window");
        assert_eq!(
            (start.to_string(), end.to_string()),
            ("02:00:00".into(), "03:00:00".into())
        );
    }

    #[test]
    fn the_stall_settings_parse_and_clamp() {
        let config = parse(&[
            "--darwin-stall-watchdog-mode",
            "rebuild",
            "--darwin-stall-minutes",
            "0",
            "--darwin-stall-quiet-minutes",
            "5",
            "--darwin-stall-rebuild-min-interval-minutes",
            "999999",
            "--darwin-stall-quiet-start-utc",
            "23:30",
            "--darwin-stall-quiet-end-utc",
            "23:30",
        ]);
        let params = watchdog::Params::from_config(&config);
        assert_eq!(params.mode, Mode::Rebuild);
        // 0 minutes clamps to 1; an interval clamps to a day.
        assert_eq!(params.stall.as_secs(), 60);
        assert_eq!(params.quiet_limit.as_secs(), 300);
        assert_eq!(params.rebuild_min_interval.as_secs(), 24 * 3600);
        assert_eq!(params.quiet, None);
        // A quiet limit below the stall limit is raised to it.
        let raised = watchdog::Params::from_config(&parse(&[
            "--darwin-stall-minutes",
            "30",
            "--darwin-stall-quiet-minutes",
            "5",
        ]));
        assert_eq!(raised.quiet_limit.as_secs(), 30 * 60);
    }

    #[test]
    fn bad_stall_settings_are_refused() {
        for args in [
            ["--darwin-stall-watchdog-mode", "restart"],
            ["--darwin-stall-quiet-start-utc", "25:00"],
        ] {
            let mut full = vec![
                "darwin-relay",
                "--kafka-brokers",
                "k:1",
                "--kafka-topic",
                "t",
                "--kafka-consumer-group",
                "g",
            ];
            full.extend_from_slice(&args);
            assert!(Config::try_parse_from(full).is_err(), "{args:?}");
        }
    }

    #[test]
    fn credentials_come_from_the_explicit_values_first() {
        let config = parse(&[
            "--kafka-sasl-username",
            "user-a",
            "--kafka-sasl-password",
            "not-a-real-password",
            "--kafka-sasl-jaas-config",
            r#"x required username="user-b" password="other";"#,
        ]);
        let (user, password) = config.sasl_credentials().expect("credentials");
        assert_eq!(user, "user-a");
        assert_eq!(password.expose(), "not-a-real-password");
    }

    #[test]
    fn credentials_fall_back_to_the_jaas_line() {
        let config = parse(&[
            "--kafka-sasl-jaas-config",
            r#"org.apache.kafka.common.security.plain.PlainLoginModule required username="user-b" password="fake-secret";"#,
        ]);
        let (user, password) = config.sasl_credentials().expect("credentials");
        assert_eq!(user, "user-b");
        assert_eq!(password.expose(), "fake-secret");
    }
}
