//! darwin-relay's metrics, all `distant_signal_`-prefixed
//! (`ds_runtime::metrics::metric_name`). The chart's alerts read
//! [`LAST_MESSAGE`] (staleness) and [`CONSUMER_LAG`] (lag).
//!
//! **Per-topic series.** The series that describe the feed carry a `topic`
//! label (the Kafka topic name): the records, the last message time, the lag,
//! the offset resets and the stall watchdog's. Names are unchanged and the
//! labels are only added, so a query that aggregates (`max(...)`, `sum(...)`,
//! `sum by (outcome) (...)`) reads the same numbers as before; with one
//! topic there is one series, as there was. The label values are the
//! operator's topic names, a handful per deployment.

#![expect(
    clippy::cast_precision_loss,
    reason = "gauges take f64; these counts and Unix times stay far below 2^52"
)]

use std::collections::HashMap;
use std::sync::{Mutex, PoisonError};

use chrono::{DateTime, Utc};
use ds_runtime::metrics::metric_name;

/// `darwin_relay_ready`: 1 while Kafka partitions are assigned.
pub(crate) const READY: &str = "darwin_relay_ready";
/// `darwin_relay_records_total{outcome,topic}`: Kafka records read, by what
/// they held (`document`, `heartbeat`, `xml`, `malformed`). `xml` and
/// `malformed` are the records that did not parse as a JSON Push Port
/// document: skipped (and committed past), never fatal.
pub(crate) const RECORDS: &str = "darwin_relay_records_total";
/// `darwin_relay_rows_total{kind}`: rows produced, by kind.
pub(crate) const ROWS: &str = "darwin_relay_rows_total";
/// `darwin_relay_status_elements_total`: `TS` elements read while
/// `DARWIN_LATE_REASON_SAMPLING` is on (`sampling`).
pub(crate) const STATUS_ELEMENTS: &str = "darwin_relay_status_elements_total";
/// `darwin_relay_late_reasons_total{level}`: `LateReason` elements read
/// while sampling is on; `level` is `service` or `location`.
pub(crate) const LATE_REASONS: &str = "darwin_relay_late_reasons_total";
/// `darwin_relay_batches_published_total`.
pub(crate) const BATCHES: &str = "darwin_relay_batches_published_total";
/// `darwin_relay_last_message_timestamp_seconds{topic}`: the newest Darwin
/// `ts` relayed from the topic, never moving back (a replay of old messages
/// does not age it). A heartbeat carries none, so the gauge ages while only
/// heartbeats arrive. `max()` over the topics is how stale DS's Push Port
/// data is.
pub(crate) const LAST_MESSAGE: &str = "darwin_relay_last_message_timestamp_seconds";
/// `darwin_relay_consumer_lag{topic,partition}`: messages behind the partition's
/// high watermark, from librdkafka's statistics every 30 s.
pub(crate) const CONSUMER_LAG: &str = "darwin_relay_consumer_lag";
/// `darwin_relay_last_sequence{topic}`: the newest `PushPortSequence` read.
pub(crate) const LAST_SEQUENCE: &str = "darwin_relay_last_sequence";
/// `darwin_relay_sequence_gaps_total{topic}`: times the sequence jumped
/// forward by more than one (messages missed between two reads).
pub(crate) const SEQUENCE_GAPS: &str = "darwin_relay_sequence_gaps_total";
/// `darwin_relay_sequence_missed_total{topic}`: how many messages those
/// jumps skipped, in all.
pub(crate) const SEQUENCE_MISSED: &str = "darwin_relay_sequence_missed_total";
/// `darwin_relay_sequence_regressions_total{topic}`: times the sequence did
/// not advance (a replay after a restart or a burst, or a reset at the
/// source).
pub(crate) const SEQUENCE_REGRESSIONS: &str = "darwin_relay_sequence_regressions_total";
/// `darwin_relay_xml_elements_skipped_total{topic,element}`: Push Port XML
/// elements read past without keeping them, by name (`alarm`,
/// `trainAlert`, ..., `other`).
pub(crate) const XML_SKIPPED: &str = "darwin_relay_xml_elements_skipped_total";
/// `darwin_relay_config_errors_total{kind}`: optional settings that were
/// ignored at start (`malformed_entry`, `unknown_topic`, `unknown_format`,
/// `duplicate_topic` for a `DARWIN_TOPIC_FORMATS` entry).
pub(crate) const CONFIG_ERRORS: &str = "darwin_relay_config_errors_total";
/// `darwin_relay_pport_version_info{topic,version} 1`: the `Pport` version
/// (`18.0`) of the newest document read on the topic.
pub(crate) const PPORT_VERSION: &str = "darwin_relay_pport_version_info";
/// `darwin_relay_errors_total{operation}`.
pub(crate) const ERRORS: &str = "darwin_relay_errors_total";
/// `darwin_relay_offset_resets_total{reason,topic}`: partitions whose read
/// position came from `auto.offset.reset` instead of the group's committed
/// offset. Any increase means records may have been skipped (with
/// `latest`) or replayed (with `earliest`). Reasons:
/// [`RESET_NO_COMMITTED_OFFSET`] and [`RESET_AFTER_ERROR`].
pub(crate) const OFFSET_RESETS: &str = "darwin_relay_offset_resets_total";
/// An assigned partition had no committed offset for the group (a new or
/// expired group, or offsets lost).
pub(crate) const RESET_NO_COMMITTED_OFFSET: &str = "no_committed_offset";
/// librdkafka reset a partition's position after an error, typically a
/// committed offset that is out of range (older than the topic's
/// retention).
pub(crate) const RESET_AFTER_ERROR: &str = "reset_after_error";

/// `darwin_relay_stalls_total{action,topic}`: stall watchdog actions
/// (`observe`: a stall began on the topic; `rebuild`: the consumer was
/// rebuilt while the topic was stalled).
pub(crate) const STALLS: &str = "darwin_relay_stalls_total";
/// `darwin_relay_stalled{topic}`: 1 while no record of any kind has arrived
/// on the topic for longer than the watchdog's limit.
pub(crate) const STALLED: &str = "darwin_relay_stalled";
/// `darwin_relay_stall_recovered_total{action,topic}`: stalls after which records
/// resumed (`rebuild`: within five minutes of a rebuild; `observe`: with
/// no rebuild made).
pub(crate) const STALL_RECOVERED: &str = "darwin_relay_stall_recovered_total";
/// `darwin_relay_stall_unrecovered_total{action,topic}`: rebuilds after which no
/// record arrived within five minutes.
pub(crate) const STALL_UNRECOVERED: &str = "darwin_relay_stall_unrecovered_total";
/// `darwin_relay_silence_seconds{topic}`: the time since the last record of
/// any kind on the topic, while the watchdog runs.
pub(crate) const SILENCE: &str = "darwin_relay_silence_seconds";

pub(crate) fn stall(action: &'static str, topic: &str) {
    metrics::counter!(metric_name(STALLS), "action" => action, "topic" => topic.to_owned())
        .increment(1);
}

pub(crate) fn stall_recovered(action: &'static str, topic: &str) {
    metrics::counter!(metric_name(STALL_RECOVERED), "action" => action, "topic" => topic.to_owned())
        .increment(1);
}

pub(crate) fn stall_unrecovered(action: &'static str, topic: &str) {
    metrics::counter!(metric_name(STALL_UNRECOVERED), "action" => action, "topic" => topic.to_owned())
        .increment(1);
}

pub(crate) fn set_stalled(topic: &str, stalled: bool) {
    metrics::gauge!(metric_name(STALLED), "topic" => topic.to_owned()).set(if stalled {
        1.0
    } else {
        0.0
    });
}

pub(crate) fn set_silence(topic: &str, silence: std::time::Duration) {
    metrics::gauge!(metric_name(SILENCE), "topic" => topic.to_owned()).set(silence.as_secs_f64());
}

pub(crate) fn record(outcome: &'static str, topic: &str) {
    metrics::counter!(metric_name(RECORDS), "outcome" => outcome, "topic" => topic.to_owned())
        .increment(1);
}

pub(crate) fn rows(kind: &'static str, n: usize) {
    metrics::counter!(metric_name(ROWS), "kind" => kind).increment(n as u64);
}

/// What reading `sequence` after the previous one means.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum SequenceStep {
    /// The first seen, or the next one.
    InOrder,
    /// Jumped forward: this many messages were missed.
    Gap(u64),
    /// Did not advance.
    Regression,
}

/// Per-topic sequence state: the last sequence read.
#[derive(Default)]
pub(crate) struct SequenceTracker {
    last: HashMap<String, u64>,
}

impl SequenceTracker {
    /// Records `sequence` for `topic`. The state always follows the newest
    /// read, so after a replay or a reset the count resumes from there.
    pub(crate) fn observe(&mut self, topic: &str, sequence: u64) -> SequenceStep {
        match self.last.insert(topic.to_owned(), sequence) {
            None => SequenceStep::InOrder,
            Some(last) if sequence == last.saturating_add(1) => SequenceStep::InOrder,
            Some(last) if sequence > last => SequenceStep::Gap(sequence - last - 1),
            Some(_) => SequenceStep::Regression,
        }
    }
}

static SEQUENCES: Mutex<Option<SequenceTracker>> = Mutex::new(None);

/// Counts `sequence` for `topic` (see [`SequenceTracker`]) in the metrics.
pub(crate) fn sequence(topic: &str, sequence: u64) {
    let step = SEQUENCES
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .get_or_insert_with(SequenceTracker::default)
        .observe(topic, sequence);
    metrics::gauge!(metric_name(LAST_SEQUENCE), "topic" => topic.to_owned()).set(sequence as f64);
    match step {
        SequenceStep::InOrder => {}
        SequenceStep::Gap(missed) => {
            metrics::counter!(metric_name(SEQUENCE_GAPS), "topic" => topic.to_owned()).increment(1);
            metrics::counter!(metric_name(SEQUENCE_MISSED), "topic" => topic.to_owned())
                .increment(missed);
        }
        SequenceStep::Regression => {
            metrics::counter!(metric_name(SEQUENCE_REGRESSIONS), "topic" => topic.to_owned())
                .increment(1);
        }
    }
}

pub(crate) fn config_error(kind: &'static str) {
    metrics::counter!(metric_name(CONFIG_ERRORS), "kind" => kind).increment(1);
}

/// The `Pport` version per topic last reported, so a change can zero the
/// old series (a gauge series cannot be removed).
static VERSIONS: Mutex<Option<HashMap<String, String>>> = Mutex::new(None);

/// The label for a root `version`: `<1-2 digits>.<1-2 digits>` (`18.0`), else
/// `other`. It comes from the sender, so it is never used as it is.
fn version_label(version: &str) -> String {
    let ok = |s: &str| (1..=2).contains(&s.len()) && s.bytes().all(|b| b.is_ascii_digit());
    match version.trim().split_once('.') {
        Some((major, minor)) if ok(major) && ok(minor) => version.trim().to_owned(),
        _ => "other".to_owned(),
    }
}

/// Notes the root `version` of an XML document read on `topic`:
/// `pport_version_info{topic,version} 1` for the current one, and the
/// previous version's series (if it differs) set to 0.
pub(crate) fn pport_version(topic: &str, version: &str) {
    let label = version_label(version);
    let previous = VERSIONS
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .get_or_insert_with(HashMap::new)
        .insert(topic.to_owned(), label.clone());
    if let Some(previous) = previous.filter(|p| *p != label) {
        metrics::gauge!(metric_name(PPORT_VERSION), "topic" => topic.to_owned(), "version" => previous)
            .set(0.0);
    }
    metrics::gauge!(metric_name(PPORT_VERSION), "topic" => topic.to_owned(), "version" => label)
        .set(1.0);
}

pub(crate) fn xml_skipped(topic: &str, element: &'static str, n: u64) {
    metrics::counter!(
        metric_name(XML_SKIPPED),
        "topic" => topic.to_owned(),
        "element" => element
    )
    .increment(n);
}

pub(crate) fn status_element() {
    metrics::counter!(metric_name(STATUS_ELEMENTS)).increment(1);
}

pub(crate) fn late_reason(level: &'static str) {
    metrics::counter!(metric_name(LATE_REASONS), "level" => level).increment(1);
}

pub(crate) fn batch_published() {
    metrics::counter!(metric_name(BATCHES)).increment(1);
}

pub(crate) fn error(operation: &'static str) {
    metrics::counter!(metric_name(ERRORS), "operation" => operation).increment(1);
}

/// `topic` is `None` for a librdkafka log line, which names no topic.
pub(crate) fn offset_resets(reason: &'static str, topic: Option<&str>, partitions: usize) {
    metrics::counter!(
        metric_name(OFFSET_RESETS),
        "reason" => reason,
        "topic" => topic.unwrap_or("unknown").to_owned()
    )
    .increment(partitions as u64);
}

/// The newest message time seen per topic: a replayed batch is older than
/// what was already relayed and must not move the gauge back.
static NEWEST: Mutex<Option<HashMap<String, i64>>> = Mutex::new(None);

/// How far past the clock a message time may be and still count: the
/// writer's own limit (ds-core `ds_store::darwin::FUTURE_SKEW`).
const FUTURE_SKEW: chrono::TimeDelta = chrono::TimeDelta::minutes(2);

/// `darwin_relay_future_timestamps_total{topic}`: messages whose time was
/// more than [`FUTURE_SKEW`] ahead of the clock. Each is counted once, and
/// its time is left out of the last-message gauge ([`is_future`]); the
/// message itself is relayed as usual.
pub(crate) const FUTURE_TIMESTAMPS: &str = "darwin_relay_future_timestamps_total";

/// Whether a message stamped `ts` is more than [`FUTURE_SKEW`] ahead of
/// `now`. Such a time must not reach [`last_message`]: the gauge ratchets,
/// so one skewed message would run it ahead and hide a real stall (the
/// writer clamps the same way for the freshness marker). The caller checks
/// per message, before taking the newest of a batch, so one skewed message
/// cannot discard the batch's valid newest time.
pub(crate) fn is_future(ts: DateTime<Utc>, now: DateTime<Utc>) -> bool {
    ts > now + FUTURE_SKEW
}

/// Counts one message with a future time on `topic`.
pub(crate) fn future_timestamp(topic: &str) {
    metrics::counter!(metric_name(FUTURE_TIMESTAMPS), "topic" => topic.to_owned()).increment(1);
}

/// Sets [`LAST_MESSAGE`] for `topic` to `ts`, unless the gauge is already
/// at a later time: a replay does not age it.
pub(crate) fn last_message(topic: &str, ts: DateTime<Utc>) {
    let ms = ts.timestamp_millis();
    let shown = {
        let mut guard = NEWEST.lock().unwrap_or_else(PoisonError::into_inner);
        let slot = guard
            .get_or_insert_with(HashMap::new)
            .entry(topic.to_owned())
            .or_insert(ms);
        *slot = (*slot).max(ms);
        *slot
    };
    metrics::gauge!(metric_name(LAST_MESSAGE), "topic" => topic.to_owned())
        .set(shown as f64 / 1000.0);
}

pub(crate) fn set_consumer_lag(topic: &str, partition: i32, lag: i64) {
    metrics::gauge!(
        metric_name(CONSUMER_LAG),
        "topic" => topic.to_owned(),
        "partition" => partition.to_string()
    )
    .set(lag as f64);
}

/// Every counter at 0 for each topic read, so `increase()` sees the first
/// one.
pub(crate) fn register(topics: &[String]) {
    metrics::counter!(metric_name(BATCHES)).increment(0);
    for kind in [
        "malformed_entry",
        "unknown_topic",
        "unknown_format",
        "duplicate_topic",
    ] {
        metrics::counter!(metric_name(CONFIG_ERRORS), "kind" => kind).increment(0);
    }
    metrics::counter!(metric_name(STATUS_ELEMENTS)).increment(0);
    for level in ["service", "location"] {
        metrics::counter!(metric_name(LATE_REASONS), "level" => level).increment(0);
    }
    for topic in topics {
        for outcome in ["document", "heartbeat", "xml", "malformed"] {
            metrics::counter!(metric_name(RECORDS), "outcome" => outcome, "topic" => topic.clone())
                .increment(0);
        }
        for reason in [RESET_NO_COMMITTED_OFFSET, RESET_AFTER_ERROR] {
            offset_resets(reason, Some(topic), 0);
        }
        for action in ["observe", "rebuild"] {
            metrics::counter!(metric_name(STALLS), "action" => action, "topic" => topic.clone())
                .increment(0);
            metrics::counter!(metric_name(STALL_RECOVERED), "action" => action, "topic" => topic.clone())
                .increment(0);
        }
        metrics::counter!(metric_name(STALL_UNRECOVERED), "action" => "rebuild", "topic" => topic.clone())
            .increment(0);
        set_stalled(topic, false);
        for name in [SEQUENCE_GAPS, SEQUENCE_MISSED, SEQUENCE_REGRESSIONS] {
            metrics::counter!(metric_name(name), "topic" => topic.clone()).increment(0);
        }
        metrics::counter!(metric_name(FUTURE_TIMESTAMPS), "topic" => topic.clone()).increment(0);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The chart's `PrometheusRule` names these; a rename breaks an alert.
    #[test]
    fn names_match_the_chart_alert_rules() {
        assert_eq!(
            metric_name(LAST_MESSAGE),
            "distant_signal_darwin_relay_last_message_timestamp_seconds"
        );
        assert_eq!(
            metric_name(CONSUMER_LAG),
            "distant_signal_darwin_relay_consumer_lag"
        );
        assert_eq!(metric_name(READY), "distant_signal_darwin_relay_ready");
        assert_eq!(
            metric_name(OFFSET_RESETS),
            "distant_signal_darwin_relay_offset_resets_total"
        );
    }

    fn render(f: impl FnOnce()) -> String {
        let recorder = metrics_exporter_prometheus::PrometheusBuilder::new().build_recorder();
        let handle = recorder.handle();
        metrics::with_local_recorder(&recorder, f);
        handle.render()
    }

    fn topics() -> Vec<String> {
        vec!["old-topic".to_owned(), "new-topic".to_owned()]
    }

    /// The watchdog's series exist at 0 (and the gauge at 0) from the
    /// start, for each topic, and keep the names the alerts read.
    #[test]
    fn stall_series_are_registered_at_zero_per_topic() {
        let rendered = render(|| register(&topics()));
        for topic in ["old-topic", "new-topic"] {
            for series in [
                format!(
                    "distant_signal_darwin_relay_stalls_total{{action=\"observe\",topic=\"{topic}\"}} 0"
                ),
                format!(
                    "distant_signal_darwin_relay_stalls_total{{action=\"rebuild\",topic=\"{topic}\"}} 0"
                ),
                format!(
                    "distant_signal_darwin_relay_stall_recovered_total{{action=\"rebuild\",topic=\"{topic}\"}} 0"
                ),
                format!(
                    "distant_signal_darwin_relay_stall_unrecovered_total{{action=\"rebuild\",topic=\"{topic}\"}} 0"
                ),
                format!("distant_signal_darwin_relay_stalled{{topic=\"{topic}\"}} 0"),
            ] {
                assert!(
                    rendered.contains(&series),
                    "{series} missing from {rendered}"
                );
            }
        }
    }

    /// The future-timestamp counter exists at 0 for each topic from the
    /// start, so a first skewed message shows in `increase()`.
    #[test]
    fn future_timestamps_are_registered_at_zero_per_topic() {
        let rendered = render(|| register(&topics()));
        for topic in ["old-topic", "new-topic"] {
            let series = format!(
                "distant_signal_darwin_relay_future_timestamps_total{{topic=\"{topic}\"}} 0"
            );
            assert!(
                rendered.contains(&series),
                "{series} missing from {rendered}"
            );
        }
    }

    /// Both reasons exist at 0 for each topic, so an alert's `increase()`
    /// sees the first reset; and so does every record outcome.
    #[test]
    fn counters_are_registered_at_zero_per_topic() {
        let rendered = render(|| register(&topics()));
        for topic in ["old-topic", "new-topic"] {
            for reason in [RESET_NO_COMMITTED_OFFSET, RESET_AFTER_ERROR] {
                let series = format!(
                    "distant_signal_darwin_relay_offset_resets_total{{reason=\"{reason}\",topic=\"{topic}\"}} 0"
                );
                assert!(
                    rendered.contains(&series),
                    "{series} missing from {rendered}"
                );
            }
            for outcome in ["document", "heartbeat", "xml", "malformed"] {
                let series = format!(
                    "distant_signal_darwin_relay_records_total{{outcome=\"{outcome}\",topic=\"{topic}\"}} 0"
                );
                assert!(
                    rendered.contains(&series),
                    "{series} missing from {rendered}"
                );
            }
        }
    }

    #[test]
    fn the_pport_version_label_is_restricted_and_a_change_zeroes_the_old_series() {
        assert_eq!(version_label("18.0"), "18.0");
        assert_eq!(version_label(" 5.12 "), "5.12");
        for bad in [
            "",
            "18",
            "1.2.3",
            "123.0",
            "18.x",
            "v18.0",
            "18.0; drop",
            "18.\u{0663}",
        ] {
            assert_eq!(version_label(bad), "other", "{bad:?}");
        }
        let rendered = render(|| {
            pport_version("ver", "18.0");
            pport_version("ver", "18.0");
            pport_version("ver", "19.0");
            pport_version("ver", "garbage");
        });
        let name = "distant_signal_darwin_relay_pport_version_info";
        for series in [
            format!("{name}{{topic=\"ver\",version=\"18.0\"}} 0"),
            format!("{name}{{topic=\"ver\",version=\"19.0\"}} 0"),
            format!("{name}{{topic=\"ver\",version=\"other\"}} 1"),
        ] {
            assert!(
                rendered.contains(&series),
                "{series} missing from {rendered}"
            );
        }
    }

    #[test]
    fn sequence_steps_are_told_apart() {
        let mut t = SequenceTracker::default();
        assert_eq!(t.observe("a", 100), SequenceStep::InOrder, "the first");
        assert_eq!(t.observe("a", 101), SequenceStep::InOrder);
        assert_eq!(t.observe("a", 105), SequenceStep::Gap(3));
        assert_eq!(t.observe("a", 106), SequenceStep::InOrder);
        // A replay goes back, then counts on from there without gaps.
        assert_eq!(t.observe("a", 90), SequenceStep::Regression);
        assert_eq!(t.observe("a", 91), SequenceStep::InOrder);
        assert_eq!(t.observe("a", 91), SequenceStep::Regression);
        // Another topic has its own sequence.
        assert_eq!(t.observe("b", 5), SequenceStep::InOrder);
    }

    #[test]
    fn sequence_metrics_are_per_topic() {
        let rendered = render(|| {
            sequence("sq-a", 10);
            sequence("sq-a", 14);
            sequence("sq-b", 3);
        });
        for series in [
            "distant_signal_darwin_relay_last_sequence{topic=\"sq-a\"} 14",
            "distant_signal_darwin_relay_sequence_gaps_total{topic=\"sq-a\"} 1",
            "distant_signal_darwin_relay_sequence_missed_total{topic=\"sq-a\"} 3",
            "distant_signal_darwin_relay_last_sequence{topic=\"sq-b\"} 3",
        ] {
            assert!(
                rendered.contains(series),
                "{series} missing from {rendered}"
            );
        }
    }

    #[test]
    fn a_time_past_the_skew_is_future() {
        let now = DateTime::from_timestamp(1_800_000_000, 0).unwrap();
        let at = |s: i64| now + chrono::TimeDelta::seconds(s);
        assert!(!is_future(at(-3600), now));
        assert!(!is_future(at(120), now), "exactly the skew still counts");
        assert!(is_future(at(121), now));
        assert!(is_future(at(86_400), now));
    }

    /// A replayed (older) batch does not move a topic's last-message gauge
    /// back, and one topic's time never touches another's.
    #[test]
    fn the_last_message_time_only_moves_forward_per_topic() {
        let base = DateTime::from_timestamp(Utc::now().timestamp() - 3600, 0).unwrap();
        let at = |s: i64| base + chrono::TimeDelta::seconds(s);
        let rendered = render(|| {
            last_message("lm-a", at(100));
            last_message("lm-a", at(40)); // a replay must not move it back
            last_message("lm-b", at(10));
            last_message("lm-a", at(200));
        });
        let name = "distant_signal_darwin_relay_last_message_timestamp_seconds";
        assert!(
            rendered.contains(&format!("{name}{{topic=\"lm-a\"}} {}", at(200).timestamp())),
            "{rendered}"
        );
        assert!(
            rendered.contains(&format!("{name}{{topic=\"lm-b\"}} {}", at(10).timestamp())),
            "{rendered}"
        );
    }
}
