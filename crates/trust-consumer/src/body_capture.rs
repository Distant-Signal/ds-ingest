//! Storing the verbatim TRUST message body for pinned trains
//! (`TRUST_CAPTURE_PINNED_BODIES`, off by default; docs/trust-consumer.md).
//!
//! `trust_schema::schema::parse_batch_detailed` types each envelope and
//! drops the original JSON, so this module re-reads the entry's payload for
//! the one case that needs it: an event of a train a journey leg is bound to
//! (the `pinned` column of the `ingest_active_tracked_trains` view, loaded
//! with the reference set). An unpinned train's event keeps `raw_body = {}`
//! and its payload is never re-parsed, so the hot path pays two hash lookups
//! (`trains_id_by_tracked_train_id`, then the pinned set) and one atomic
//! counter add per event, and nothing more.
//!
//! What is stored is the envelope's `body` only (never its `header`), as
//! JSONB (key order and whitespace are not kept; every TRUST field is a
//! string, so nothing else is lost). A body over `max_bytes` stays `{}`.
//! The idempotent insert key (`trains_id`, `dedup_key`) is computed before
//! and without the body, so a redelivery is unchanged.

use std::collections::{HashMap, HashSet};

use common::TrainMovementEventMessage;
use serde::Deserialize;
use serde_json::value::RawValue;

/// The default `TRUST_RAW_BODY_MAX_BYTES`: a movement body is about
/// 0.7 KiB, so 16 KiB leaves wide room and still bounds a bad payload.
pub(crate) const DEFAULT_MAX_BYTES: usize = 16 * 1024;

/// `trust_consumer_raw_body_total{outcome}`: one per event of a batch while
/// capture is on.
const METRIC: &str = "trust_consumer_raw_body_total";

/// What happened to one event's body.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Outcome {
    /// The verbatim body was set on a pinned train's event.
    Stored,
    /// The event's train is not pinned: `{}`, the payload is not re-read.
    SkippedUnpinned,
    /// The body is over the size cap: `{}`.
    Oversized,
    /// The payload could not be matched to the message (an envelope of the
    /// entry failed to parse, or the types disagree): `{}`.
    Unmapped,
}

impl Outcome {
    pub(crate) const ALL: [Self; 4] = [
        Self::Stored,
        Self::SkippedUnpinned,
        Self::Oversized,
        Self::Unmapped,
    ];

    pub(crate) fn label(self) -> &'static str {
        match self {
            Self::Stored => "stored",
            Self::SkippedUnpinned => "skipped_unpinned",
            Self::Oversized => "oversized",
            Self::Unmapped => "unmapped",
        }
    }

    fn index(self) -> usize {
        match self {
            Self::Stored => 0,
            Self::SkippedUnpinned => 1,
            Self::Oversized => 2,
            Self::Unmapped => 3,
        }
    }

    /// The outcome's counter, resolved once (a registry lookup and a name
    /// allocation) so counting an event is one atomic add.
    fn counter(self) -> metrics::Counter {
        metrics::counter!(
            ds_runtime::metrics::metric_name(METRIC),
            "outcome" => self.label()
        )
    }
}

/// `event` with its `raw_body` emptied: the form that is logged, kept in a
/// dead letter or retained anywhere else, so the TRUST body lives in
/// `train_movement_events` only (and, transiently, in `train_event_outbox`).
pub(crate) fn without_body(event: &TrainMovementEventMessage) -> TrainMovementEventMessage {
    TrainMovementEventMessage {
        raw_body: serde_json::json!({}),
        ..event.clone()
    }
}

/// Registers every series at 0 (only when capture is on).
pub(crate) fn register_metrics() {
    for outcome in Outcome::ALL {
        outcome.counter().increment(0);
    }
    metrics::counter!(ds_runtime::metrics::metric_name(
        "trust_consumer_raw_body_repaired_total"
    ))
    .increment(0);
    // Not in `API_CALL_OPERATIONS` (and so not in the chart's DB-calls
    // alert): the capture is an add-on, its failures never stop a batch.
    ds_runtime::metrics::register_operation_counters(
        "trust_consumer_errors_total",
        &["reload_pinned_trains", "raw_body_repair"],
    );
    metrics::gauge!(ds_runtime::metrics::metric_name(
        "trust_consumer_pinned_trains"
    ))
    .set(0.0);
}

/// The capture switch and the pinned set of the process.
#[derive(Debug, Clone)]
pub(crate) struct BodyCapture {
    max_bytes: usize,
    /// `trains.id` of every train a journey leg is bound to.
    pinned_trains: HashSet<i64>,
    /// One counter per [`Outcome`], by `Outcome::index`.
    counters: [metrics::Counter; 4],
}

impl BodyCapture {
    pub(crate) fn new(max_bytes: usize) -> Self {
        Self {
            max_bytes,
            pinned_trains: HashSet::new(),
            counters: Outcome::ALL.map(Outcome::counter),
        }
    }

    fn count(&self, outcome: Outcome) {
        self.counters[outcome.index()].increment(1);
    }

    /// Replaces the pinned set (each successful reference reload).
    pub(crate) fn set_pinned_trains(&mut self, pinned: HashSet<i64>) {
        metrics::gauge!(ds_runtime::metrics::metric_name(
            "trust_consumer_pinned_trains"
        ))
        .set(f64::from(u32::try_from(pinned.len()).unwrap_or(u32::MAX)));
        self.pinned_trains = pinned;
    }
}

#[derive(Deserialize)]
struct RawHeader {
    msg_type: String,
}

#[derive(Deserialize)]
struct RawEnvelope<'a> {
    header: RawHeader,
    #[serde(borrow)]
    body: &'a RawValue,
}

/// One entry's payload, re-read at most once and only when one of its
/// events is pinned.
pub(crate) struct EntryPayload<'a> {
    raw: &'a str,
    envelopes: Parsed<'a>,
}

/// The re-read of the payload: not yet, failed, or its envelopes.
enum Parsed<'a> {
    NotYet,
    Failed,
    Envelopes(Vec<RawEnvelope<'a>>),
}

impl<'a> EntryPayload<'a> {
    pub(crate) fn new(raw: &'a str) -> Self {
        Self {
            raw,
            envelopes: Parsed::NotYet,
        }
    }

    fn envelopes(&mut self) -> Option<&[RawEnvelope<'a>]> {
        if matches!(self.envelopes, Parsed::NotYet) {
            self.envelopes = match parse_envelopes(self.raw) {
                Some(envelopes) => Parsed::Envelopes(envelopes),
                None => Parsed::Failed,
            };
        }
        match &self.envelopes {
            Parsed::Envelopes(envelopes) => Some(envelopes),
            Parsed::NotYet | Parsed::Failed => None,
        }
    }

    /// The body of message `index` of `count` (the typed messages the
    /// parser kept, in order), checked against its `msg_type`.
    fn body(
        &mut self,
        index: usize,
        count: usize,
        msg_type: &str,
        max_bytes: usize,
    ) -> Result<serde_json::Value, Outcome> {
        let envelopes = self.envelopes().ok_or(Outcome::Unmapped)?;
        // The parser drops an envelope that fails its typed shape, so the
        // two lists only line up when it dropped none.
        if envelopes.len() != count {
            return Err(Outcome::Unmapped);
        }
        let envelope = &envelopes[index];
        if envelope.header.msg_type != msg_type {
            return Err(Outcome::Unmapped);
        }
        if envelope.body.get().len() > max_bytes {
            return Err(Outcome::Oversized);
        }
        match serde_json::from_str::<serde_json::Value>(envelope.body.get()) {
            Ok(body @ serde_json::Value::Object(_)) => Ok(body),
            _ => Err(Outcome::Unmapped),
        }
    }
}

/// A bare `{header, body}` object or an array of them, as
/// `trust_schema::schema::parse_batch_detailed` accepts.
fn parse_envelopes(raw: &str) -> Option<Vec<RawEnvelope<'_>>> {
    if raw.trim_start().starts_with('[') {
        serde_json::from_str(raw).ok()
    } else {
        serde_json::from_str(raw).ok().map(|one| vec![one])
    }
}

/// Sets `raw_body` on the pinned events of message `index` of `count`, and
/// counts every event's outcome. `events` are the events `process_message`
/// made for that one message (several when subscribers share the train).
pub(crate) fn attach(
    capture: &BodyCapture,
    payload: &mut EntryPayload<'_>,
    index: usize,
    count: usize,
    msg_type: &str,
    trains_id_by_tracked_train_id: &HashMap<i64, i64>,
    events: &mut [TrainMovementEventMessage],
) {
    let mut body: Option<Result<serde_json::Value, Outcome>> = None;
    for event in events {
        let pinned = trains_id_by_tracked_train_id
            .get(&event.tracked_train_id)
            .is_some_and(|trains_id| capture.pinned_trains.contains(trains_id));
        if !pinned {
            capture.count(Outcome::SkippedUnpinned);
            continue;
        }
        let body =
            body.get_or_insert_with(|| payload.body(index, count, msg_type, capture.max_bytes));
        match body {
            Ok(body) => {
                event.raw_body = body.clone();
                capture.count(Outcome::Stored);
            }
            Err(outcome) => capture.count(*outcome),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const N: u32 = 200_000;
    const MOVEMENT: &str = r#"{"header":{"msg_type":"0003","source_dev_id":"x","user_id":"secret-user"},"body":{"train_id":"382A46MA19","event_type":"ARRIVAL","loc_stanox":"87219","variation_status":"LATE","timetable_variation":"3","actual_timestamp":"1700000000000"}}"#;

    pub(crate) fn bare_event(tracked_train_id: i64) -> TrainMovementEventMessage {
        TrainMovementEventMessage {
            tracked_train_id,
            resolved_train_uid: None,
            resolved_train_id: None,
            identity_date: None,
            dedup_key: format!("d{tracked_train_id}"),
            msg_type: "0003".to_string(),
            event_type: Some("DEPARTURE".to_string()),
            loc_stanox: None,
            loc_crs: None,
            planned_timestamp: None,
            gbtt_timestamp: None,
            actual_timestamp: None,
            variation_status: None,
            platform: None,
            raw_body: serde_json::json!({}),
            status: "en_route".to_string(),
            last_reported_location: None,
            last_event_type: None,
            delay_minutes: None,
            next_calling_point: None,
            eta_next: None,
            eta_source: None,
        }
    }

    fn payload(raw: &str) -> EntryPayload<'_> {
        EntryPayload::new(raw)
    }

    #[test]
    fn a_body_is_the_envelopes_body_without_its_header() {
        let mut p = payload(MOVEMENT);
        let body = p.body(0, 1, "0003", DEFAULT_MAX_BYTES).unwrap();
        assert_eq!(body["timetable_variation"], "3");
        assert!(body.get("user_id").is_none() && body.get("msg_type").is_none());
        assert!(!body.to_string().contains("secret-user"));
    }

    #[test]
    fn an_array_payload_maps_by_position() {
        let raw = format!(
            "[{MOVEMENT},{}]",
            MOVEMENT.replace("382A46MA19", "999999MA19")
        );
        let mut p = payload(&raw);
        assert_eq!(
            p.body(1, 2, "0003", DEFAULT_MAX_BYTES).unwrap()["train_id"],
            "999999MA19"
        );
    }

    #[test]
    fn a_dropped_envelope_or_a_type_mismatch_is_unmapped() {
        let raw = format!("[{MOVEMENT},{MOVEMENT}]");
        // The parser kept one of two.
        assert_eq!(
            payload(&raw).body(0, 1, "0003", DEFAULT_MAX_BYTES),
            Err(Outcome::Unmapped)
        );
        assert_eq!(
            payload(MOVEMENT).body(0, 1, "0002", DEFAULT_MAX_BYTES),
            Err(Outcome::Unmapped)
        );
        assert_eq!(
            payload("not json").body(0, 1, "0003", DEFAULT_MAX_BYTES),
            Err(Outcome::Unmapped)
        );
    }

    /// The fixture is a real typed Movement, so the position mapping below
    /// is exercised against what the parser keeps.
    #[test]
    fn the_fixture_parses_as_a_movement_and_an_earlier_failed_sibling_unmaps_everything() {
        let parsed = trust_schema::schema::parse_batch_detailed(MOVEMENT).unwrap();
        assert_eq!(parsed.failures.len(), 0);
        assert!(matches!(
            parsed.messages.as_slice(),
            [trust_schema::schema::TrustMessage::Movement(_)]
        ));

        // The first envelope fails its typed shape, the second is the
        // pinned train's Movement: the parser keeps ONE message, so index 0
        // of 1 would otherwise read the FIRST envelope's body.
        let raw = format!(
            r#"[{{"header":{{"msg_type":"0003"}},"body":{{"train_id":"WRONGBODY"}}}},{MOVEMENT}]"#
        );
        let parsed = trust_schema::schema::parse_batch_detailed(&raw).unwrap();
        assert_eq!(parsed.messages.len(), 1);
        assert_eq!(parsed.failures.len(), 1);
        let mut payload = payload(&raw);
        for index in 0..2 {
            assert_eq!(
                payload.body(index, parsed.messages.len(), "0003", DEFAULT_MAX_BYTES),
                Err(Outcome::Unmapped),
                "index {index}"
            );
        }
    }

    #[test]
    fn without_body_empties_only_the_body() {
        let mut event = bare_event(1);
        event.raw_body = serde_json::json!({"train_id": "x"});
        let stripped = without_body(&event);
        assert_eq!(stripped.raw_body, serde_json::json!({}));
        assert_eq!(stripped.dedup_key, event.dedup_key);
        assert_eq!(event.raw_body["train_id"], "x");
    }

    #[test]
    fn a_body_over_the_cap_is_oversized() {
        let body_len = serde_json::from_str::<serde_json::Value>(MOVEMENT).unwrap()["body"]
            .to_string()
            .len();
        assert_eq!(
            payload(MOVEMENT).body(0, 1, "0003", body_len - 1),
            Err(Outcome::Oversized)
        );
        assert!(payload(MOVEMENT).body(0, 1, "0003", body_len).is_ok());
    }

    #[test]
    fn only_pinned_trains_get_a_body_and_an_unpinned_payload_is_not_read() {
        let mut capture = BodyCapture::new(DEFAULT_MAX_BYTES);
        capture.set_pinned_trains(HashSet::from([10]));
        let map = HashMap::from([(1, 10), (2, 20)]);
        let mut events = vec![bare_event(1), bare_event(2)];
        let mut p = payload(MOVEMENT);
        attach(&capture, &mut p, 0, 1, "0003", &map, &mut events);
        assert_eq!(events[0].raw_body["train_id"], "382A46MA19");
        assert_eq!(events[1].raw_body, serde_json::json!({}));

        // No pinned event: the payload is never parsed.
        let mut unpinned = vec![bare_event(2)];
        let mut p = payload("not json at all");
        attach(&capture, &mut p, 0, 1, "0003", &map, &mut unpinned);
        assert!(matches!(p.envelopes, Parsed::NotYet));
        assert_eq!(unpinned[0].raw_body, serde_json::json!({}));
    }

    /// Per-event cost of the capture, against the parse every entry already
    /// pays: `DS_RUN_BODY_CAPTURE_BENCH=1 cargo test --release -p trust-consumer
    /// -- --ignored --nocapture body_capture_cost`. Returns early without
    /// the variable (the DB jobs run every ignored test, in debug).
    #[test]
    #[ignore = "a benchmark: set DS_RUN_BODY_CAPTURE_BENCH=1"]
    #[allow(clippy::cast_precision_loss, reason = "a benchmark's ns per entry")]
    fn body_capture_cost() {
        if std::env::var_os("DS_RUN_BODY_CAPTURE_BENCH").is_none() {
            return;
        }
        let time = |label: &str, mut f: Box<dyn FnMut()>| {
            let start = std::time::Instant::now();
            for _ in 0..N {
                f();
            }
            let per = start.elapsed().as_nanos() as f64 / f64::from(N);
            println!("{label}: {per:.0} ns per entry");
        };
        let raw: &'static str = MOVEMENT;
        time(
            "existing parse_batch_detailed (every entry)",
            Box::new(move || {
                std::hint::black_box(trust_schema::schema::parse_batch_detailed(raw).unwrap());
            }),
        );
        time(
            "pinned lookup only (an unpinned event)",
            Box::new({
                let pinned: HashSet<i64> = (0..100).collect();
                let mut i = 0_i64;
                move || {
                    i += 1;
                    std::hint::black_box(pinned.contains(&(i % 40_000)));
                }
            }),
        );
        time(
            "re-read + body Value + clone (a pinned event)",
            Box::new(move || {
                let mut p = EntryPayload::new(raw);
                let body = p.body(0, 1, "0003", DEFAULT_MAX_BYTES).unwrap();
                std::hint::black_box(body.clone());
            }),
        );
    }
}
