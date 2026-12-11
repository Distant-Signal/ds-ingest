//! darwin-relay's metrics, all `distant_signal_`-prefixed
//! (`ds_runtime::metrics::metric_name`). The chart's alerts read
//! [`LAST_MESSAGE`] (staleness) and [`CONSUMER_LAG`] (lag).

#![expect(
    clippy::cast_precision_loss,
    reason = "gauges take f64; these counts and Unix times stay far below 2^52"
)]

use chrono::{DateTime, Utc};
use ds_runtime::metrics::metric_name;

/// `darwin_relay_ready`: 1 while Kafka partitions are assigned.
pub(crate) const READY: &str = "darwin_relay_ready";
/// `darwin_relay_records_total{outcome}`: Kafka records read, by what they
/// held (`document`, `heartbeat`, `xml`, `malformed`).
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
/// `darwin_relay_last_message_timestamp_seconds`: the newest Darwin `ts`
/// relayed. A heartbeat carries none, so the gauge ages while only
/// heartbeats arrive. Its age is how stale DS's Push Port data is.
pub(crate) const LAST_MESSAGE: &str = "darwin_relay_last_message_timestamp_seconds";
/// `darwin_relay_consumer_lag{partition}`: messages behind the partition's
/// high watermark, from librdkafka's statistics every 30 s.
pub(crate) const CONSUMER_LAG: &str = "darwin_relay_consumer_lag";
/// `darwin_relay_errors_total{operation}`.
pub(crate) const ERRORS: &str = "darwin_relay_errors_total";
/// `darwin_relay_offset_resets_total{reason}`: partitions whose read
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

/// `darwin_relay_stalls_total{action}`: stall watchdog actions
/// (`observe`: a stall began; `rebuild`: the consumer was rebuilt).
pub(crate) const STALLS: &str = "darwin_relay_stalls_total";
/// `darwin_relay_stalled`: 1 while no record of any kind has arrived for
/// longer than the watchdog's limit.
pub(crate) const STALLED: &str = "darwin_relay_stalled";
/// `darwin_relay_stall_recovered_total{action}`: stalls after which records
/// resumed (`rebuild`: within five minutes of a rebuild; `observe`: with
/// no rebuild made).
pub(crate) const STALL_RECOVERED: &str = "darwin_relay_stall_recovered_total";
/// `darwin_relay_stall_unrecovered_total{action}`: rebuilds after which no
/// record arrived within five minutes.
pub(crate) const STALL_UNRECOVERED: &str = "darwin_relay_stall_unrecovered_total";
/// `darwin_relay_silence_seconds`: the time since the last record of any
/// kind, while the watchdog runs.
pub(crate) const SILENCE: &str = "darwin_relay_silence_seconds";

pub(crate) fn stall(action: &'static str) {
    metrics::counter!(metric_name(STALLS), "action" => action).increment(1);
}

pub(crate) fn stall_recovered(action: &'static str) {
    metrics::counter!(metric_name(STALL_RECOVERED), "action" => action).increment(1);
}

pub(crate) fn stall_unrecovered(action: &'static str) {
    metrics::counter!(metric_name(STALL_UNRECOVERED), "action" => action).increment(1);
}

pub(crate) fn set_stalled(stalled: bool) {
    metrics::gauge!(metric_name(STALLED)).set(if stalled { 1.0 } else { 0.0 });
}

pub(crate) fn set_silence(silence: std::time::Duration) {
    metrics::gauge!(metric_name(SILENCE)).set(silence.as_secs_f64());
}

pub(crate) fn record(outcome: &'static str) {
    metrics::counter!(metric_name(RECORDS), "outcome" => outcome).increment(1);
}

pub(crate) fn rows(kind: &'static str, n: usize) {
    metrics::counter!(metric_name(ROWS), "kind" => kind).increment(n as u64);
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

pub(crate) fn offset_resets(reason: &'static str, partitions: usize) {
    metrics::counter!(metric_name(OFFSET_RESETS), "reason" => reason).increment(partitions as u64);
}

pub(crate) fn last_message(ts: DateTime<Utc>) {
    metrics::gauge!(metric_name(LAST_MESSAGE)).set(ts.timestamp_millis() as f64 / 1000.0);
}

pub(crate) fn set_consumer_lag(partition: i32, lag: i64) {
    metrics::gauge!(metric_name(CONSUMER_LAG), "partition" => partition.to_string())
        .set(lag as f64);
}

/// Every counter at 0, so `increase()` sees the first one.
pub(crate) fn register() {
    for outcome in ["document", "heartbeat", "xml", "malformed"] {
        metrics::counter!(metric_name(RECORDS), "outcome" => outcome).increment(0);
    }
    metrics::counter!(metric_name(BATCHES)).increment(0);
    metrics::counter!(metric_name(STATUS_ELEMENTS)).increment(0);
    for level in ["service", "location"] {
        metrics::counter!(metric_name(LATE_REASONS), "level" => level).increment(0);
    }
    for reason in [RESET_NO_COMMITTED_OFFSET, RESET_AFTER_ERROR] {
        offset_resets(reason, 0);
    }
    for action in ["observe", "rebuild"] {
        metrics::counter!(metric_name(STALLS), "action" => action).increment(0);
        metrics::counter!(metric_name(STALL_RECOVERED), "action" => action).increment(0);
    }
    metrics::counter!(metric_name(STALL_UNRECOVERED), "action" => "rebuild").increment(0);
    set_stalled(false);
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

    /// The watchdog's series exist at 0 (and the gauge at 0) from the
    /// start, and keep the names the alerts will read.
    #[test]
    fn stall_series_are_registered_at_zero() {
        let recorder = metrics_exporter_prometheus::PrometheusBuilder::new().build_recorder();
        let handle = recorder.handle();
        metrics::with_local_recorder(&recorder, register);
        let rendered = handle.render();
        for series in [
            "distant_signal_darwin_relay_stalls_total{action=\"observe\"} 0",
            "distant_signal_darwin_relay_stalls_total{action=\"rebuild\"} 0",
            "distant_signal_darwin_relay_stall_recovered_total{action=\"rebuild\"} 0",
            "distant_signal_darwin_relay_stall_unrecovered_total{action=\"rebuild\"} 0",
            "distant_signal_darwin_relay_stalled 0",
        ] {
            assert!(
                rendered.contains(series),
                "{series} missing from {rendered}"
            );
        }
    }

    /// Both reasons exist at 0, so an alert's `increase()` sees the first
    /// reset.
    #[test]
    fn offset_resets_are_registered_at_zero() {
        let recorder = metrics_exporter_prometheus::PrometheusBuilder::new().build_recorder();
        let handle = recorder.handle();
        metrics::with_local_recorder(&recorder, register);
        let rendered = handle.render();
        for reason in [RESET_NO_COMMITTED_OFFSET, RESET_AFTER_ERROR] {
            let series =
                format!("distant_signal_darwin_relay_offset_resets_total{{reason=\"{reason}\"}} 0");
            assert!(
                rendered.contains(&series),
                "{series} missing from {rendered}"
            );
        }
    }
}
