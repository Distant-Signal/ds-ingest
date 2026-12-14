//! Decoding one Kafka record of the Darwin Push Port JSON topic into a
//! [`Batch`].
//!
//! **The record.** Darwin reaches the Rail Data Marketplace through a
//! message bridge, so a record's value is a JSON envelope of the original
//! message (`destination`, `messageID`, `properties`, `timestamp`, ...)
//! whose `bytes` field carries the Push Port document itself: on the JSON
//! topic, the `Pport` element rendered as JSON text. The value, or the
//! document inside `bytes`, may be gzipped (and then base64-encoded inside
//! `bytes`); [`decode_record`] undoes either. The same envelope may be
//! wrapped as `{"type":"json","data":{...}}`, and `bytes` may hold the
//! document as base64 (optionally gzipped) **XML** instead of JSON text
//! (the topic without the `-JSON` suffix); XML is read by
//! [`crate::pushport_xml`] into the same rows. A topic configured for JSON
//! only ([`Format::Json`]) skips XML; one configured for XML refuses a JSON
//! document.
//!
//! **The envelope** carries the message's `PushPortSequence` (under
//! `properties`; [`Meta::sequence`], for gap counting) and its publish time
//! `timestamp`. A row's time is the document's own `ts` (`Pport@ts`), the
//! same as on the JSON path and what the stored rows are guarded by; the
//! publish time is used only when the root has no valid `ts`.
//!
//! **The document.** The JSON rendering follows the Push Port v18 XSD
//! closely: an element's attributes and children are both keys, a
//! repeated element is an array while a single one is an object, an
//! element's text is under the key `""` (or the element is a bare string
//! when it has no attributes), and values are strings (`"true"`, `"12"`).
//! [`many`], [`flag`] and [`text`] absorb those shapes. The root carries
//! `ts` (the message time, with an offset) and `version`, plus `uR` (an
//! update) or `sR` (a snapshot), or a heartbeat (`FailureResp`, `HBOK`).
//!
//! Kept from each update ([`parse_document`]): `schedule`, `TS`,
//! `association` and `deactivated`. Everything else (station messages,
//! formations, loading, alarms, train orders) is ignored.

use std::io::Read;

use base64::Engine;
use chrono::{DateTime, NaiveDate, NaiveTime, Utc};
use common::darwin::{
    Association, Batch, CallKey, Deactivated, Event, Platform, ScheduleCall, ScheduleFields,
    Service, StatusCall,
};
use serde_json::Value;

/// The largest document this relay will gunzip to. A Push Port update is a
/// few KB and a large snapshot fragment a few MB, so 8 MiB leaves a wide
/// margin. The cap bounds the memory one record can take: a record is
/// gunzipped (at most this), its `bytes` field is gunzipped again (at most
/// this), and the document is parsed into a [`Value`] several times its text
/// size, so a bound far above real messages let one crafted record exhaust
/// the pod (and, uncommitted, be redelivered into the same crash). A record
/// over the cap is skipped as malformed and its offset committed
/// ([`crate::relay`]), like any record that can never decode.
pub(crate) const MAX_DECODED_BYTES: u64 = 8 * 1024 * 1024;

/// The schedule location elements, by their XSD names: origin, operational
/// origin, intermediate, operational intermediate, passing point,
/// destination, operational destination.
const SCHEDULE_LOCATIONS: [&str; 7] = ["OR", "OPOR", "IP", "OPIP", "PP", "DT", "OPDT"];

/// What one record held.
#[derive(Debug, PartialEq)]
pub(crate) enum Decoded {
    /// A Push Port update or snapshot, possibly with nothing DS keeps.
    Document(Batch),
    /// A heartbeat or a message with no update (`FailureResp`).
    Heartbeat,
    /// An XML document on a topic configured for JSON only
    /// ([`Format::Json`]): skipped.
    Xml,
}

/// The payload format a topic is expected to carry
/// (`DARWIN_TOPIC_FORMATS`). `auto` reads either, deciding from the first
/// bytes: it is the default for a topic with no setting.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, clap::ValueEnum)]
pub(crate) enum Format {
    /// JSON or XML, by what the payload is.
    #[default]
    Auto,
    /// The JSON rendering of the `Pport` document. XML is skipped
    /// ([`Decoded::Xml`]).
    Json,
    /// The JMS envelope (`{"type":"json","data":{...}}`, or the bare
    /// envelope) holding a base64 (optionally gzipped) Push Port XML
    /// document. A JSON document is refused.
    JmsJsonXml,
}

/// What a record says about itself outside its document.
#[derive(Debug, Default, PartialEq, Eq)]
pub(crate) struct Meta {
    /// The root's `version` (`18.0`), when the document has one.
    pub version: Option<String>,
    /// The Push Port sequence (`properties.PushPortSequence`), which counts
    /// up by one per message at the source: a jump is messages missed.
    pub sequence: Option<u64>,
    /// XML elements skipped, by name.
    pub skipped: Vec<(&'static str, u64)>,
}

/// One record, read.
#[derive(Debug, PartialEq)]
pub(crate) struct Message {
    pub decoded: Result<Decoded, DecodeError>,
    pub meta: Meta,
}

/// Why a record could not be read. Permanent for those bytes.
#[derive(Debug, thiserror::Error, PartialEq, Eq)]
pub(crate) enum DecodeError {
    #[error("the record is not JSON: {0}")]
    NotJson(String),
    #[error("the envelope's bytes field is neither JSON, XML nor base64")]
    UnknownPayload,
    #[error("gzip: {0}")]
    Gzip(String),
    #[error("the document has no valid ts: {0:?}")]
    BadTimestamp(Option<String>),
    #[error("not a Push Port document (no update and no ts, or not a Pport root)")]
    NotPushPort,
    #[error("xml: {0}")]
    Xml(String),
    #[error("the topic is configured for {expected} but the record is {found}")]
    WrongFormat {
        expected: &'static str,
        found: &'static str,
    },
    #[error("the payload is over the {MAX_DECODED_BYTES} byte limit")]
    TooLarge,
}

/// Reads one Kafka record value of any supported format. See the module
/// docs.
#[cfg(test)]
pub(crate) fn decode_record(value: &[u8]) -> Result<Decoded, DecodeError> {
    decode_message(value, Format::Auto).decoded
}

/// Reads one Kafka record value, expecting `format`, and what it says about
/// itself.
pub(crate) fn decode_message(value: &[u8], format: Format) -> Message {
    let mut meta = Meta::default();
    let decoded = decode_inner(value, format, &mut meta);
    Message { decoded, meta }
}

fn decode_inner(value: &[u8], format: Format, meta: &mut Meta) -> Result<Decoded, DecodeError> {
    // Each stage's buffer is dropped before the next is built, so a record
    // never holds its gunzipped bytes, the envelope and the inner document
    // at once.
    let mut root: Value = {
        let value = maybe_gunzip(value)?;
        let trimmed = trim_ascii(strip_bom(&value));
        if trimmed.first() == Some(&b'<') {
            // A bare XML document as the whole value.
            return xml_document(trimmed, format, None, meta);
        }
        serde_json::from_slice(trimmed).map_err(|err| DecodeError::NotJson(err.to_string()))?
    };
    // The JMS envelope may be wrapped as `{"type":"json","data":{...}}`.
    if root.get("bytes").is_none()
        && let Some(data) = root.get_mut("data").filter(|d| d.is_object())
    {
        root = data.take();
    }
    meta.sequence = sequence_of(&root);
    let envelope_ts = root
        .get("timestamp")
        .and_then(Value::as_i64)
        .and_then(DateTime::from_timestamp_millis);
    // The payload is `bytes`; a text message (`messageType: "text"`) has
    // `bytes` null and the payload in `text`, as the same kinds of value
    // (JSON text, XML, or base64): what it is is decided from its content.
    let field = match root.get("bytes") {
        None => root.get("text").filter(|t| t.is_string()).map(|_| "text"),
        Some(Value::Null) => Some("text"),
        Some(_) => Some("bytes"),
    };
    let Some(field) = field else {
        // A bare document (as a test or a replay tool sends it).
        return json_document(format, &root, envelope_ts);
    };
    let Some(Value::String(payload)) = root.get_mut(field).map(Value::take) else {
        return Err(DecodeError::UnknownPayload);
    };
    drop(root);
    decode_payload(
        payload.trim().trim_start_matches('\u{feff}').trim(),
        format,
        envelope_ts,
        meta,
    )
}

/// `properties.PushPortSequence.string` of an envelope.
fn sequence_of(envelope: &Value) -> Option<u64> {
    let sequence = envelope.get("properties")?.get("PushPortSequence")?;
    match sequence.get("string").or(Some(sequence))? {
        Value::String(s) => s.trim().parse().ok(),
        Value::Number(n) => n.as_u64(),
        _ => None,
    }
}

fn json_document(
    format: Format,
    doc: &Value,
    envelope_ts: Option<DateTime<Utc>>,
) -> Result<Decoded, DecodeError> {
    if format == Format::JmsJsonXml {
        return Err(DecodeError::WrongFormat {
            expected: "XML",
            found: "a JSON document",
        });
    }
    parse_document(doc, envelope_ts)
}

fn xml_document(
    xml: &[u8],
    format: Format,
    envelope_ts: Option<DateTime<Utc>>,
    meta: &mut Meta,
) -> Result<Decoded, DecodeError> {
    if format == Format::Json {
        return Ok(Decoded::Xml);
    }
    if xml.len() as u64 > MAX_DECODED_BYTES {
        return Err(DecodeError::TooLarge);
    }
    let parsed = crate::pushport_xml::parse_xml(xml, envelope_ts)?;
    meta.skipped = parsed.skipped.into_iter().collect();
    meta.version = parsed.version;
    if !parsed.saw_update {
        return Ok(Decoded::Heartbeat);
    }
    let mut merged = Batch::default();
    merged.merge(parsed.batch);
    Ok(Decoded::Document(merged))
}

fn decode_payload(
    payload: &str,
    format: Format,
    envelope_ts: Option<DateTime<Utc>>,
    meta: &mut Meta,
) -> Result<Decoded, DecodeError> {
    if payload.starts_with('{') {
        return parse_text(payload, format, envelope_ts);
    }
    if payload.starts_with('<') {
        return xml_document(payload.as_bytes(), format, envelope_ts, meta);
    }
    // base64 is 4/3 the size of what it holds.
    if payload.len() as u64 > MAX_DECODED_BYTES / 3 * 4 + 8 {
        return Err(DecodeError::TooLarge);
    }
    let compact: std::borrow::Cow<'_, str> = if payload.contains(|c: char| c.is_ascii_whitespace())
    {
        payload.split_ascii_whitespace().collect::<String>().into()
    } else {
        payload.into()
    };
    let raw = base64::engine::general_purpose::STANDARD
        .decode(compact.as_bytes())
        .map_err(|_| DecodeError::UnknownPayload)?;
    let text = {
        let raw = maybe_gunzip(&raw)?;
        std::str::from_utf8(trim_ascii(strip_bom(&raw)))
            .map_err(|_| DecodeError::UnknownPayload)?
            .to_owned()
    };
    // The encoded and the gunzipped bytes are not needed past here.
    drop(raw);
    if text.starts_with('<') {
        return xml_document(text.as_bytes(), format, envelope_ts, meta);
    }
    if text.starts_with('{') {
        return parse_text(&text, format, envelope_ts);
    }
    Err(DecodeError::UnknownPayload)
}

fn parse_text(
    text: &str,
    format: Format,
    envelope_ts: Option<DateTime<Utc>>,
) -> Result<Decoded, DecodeError> {
    let doc: Value =
        serde_json::from_str(text).map_err(|err| DecodeError::NotJson(err.to_string()))?;
    json_document(format, &doc, envelope_ts)
}

/// `bytes` without a leading UTF-8 byte order mark.
fn strip_bom(bytes: &[u8]) -> &[u8] {
    bytes.strip_prefix(&[0xEF, 0xBB, 0xBF]).unwrap_or(bytes)
}

fn trim_ascii(bytes: &[u8]) -> &[u8] {
    let start = bytes
        .iter()
        .position(|b| !b.is_ascii_whitespace())
        .unwrap_or(bytes.len());
    let end = bytes
        .iter()
        .rposition(|b| !b.is_ascii_whitespace())
        .map_or(start, |at| at + 1);
    &bytes[start..end]
}

/// Gunzips `bytes` when they start with the gzip magic number, up to
/// [`MAX_DECODED_BYTES`].
fn maybe_gunzip(bytes: &[u8]) -> Result<std::borrow::Cow<'_, [u8]>, DecodeError> {
    if !bytes.starts_with(&[0x1f, 0x8b]) {
        return Ok(std::borrow::Cow::Borrowed(bytes));
    }
    let mut out = Vec::new();
    flate2::read::GzDecoder::new(bytes)
        .take(MAX_DECODED_BYTES + 1)
        .read_to_end(&mut out)
        .map_err(|err| DecodeError::Gzip(err.to_string()))?;
    if out.len() as u64 > MAX_DECODED_BYTES {
        return Err(DecodeError::Gzip(format!(
            "decodes to more than {MAX_DECODED_BYTES} bytes"
        )));
    }
    Ok(std::borrow::Cow::Owned(out))
}

/// One element or an array of them, as a slice-like iterator; nothing for
/// an absent key or `null`.
pub(crate) fn many(value: Option<&Value>) -> impl Iterator<Item = &Value> {
    let items: &[Value] = match value {
        Some(Value::Array(items)) => items,
        Some(Value::Null) | None => &[],
        Some(one) => std::slice::from_ref(one),
    };
    items.iter()
}

/// An XML Schema boolean's text: `true` (any case) or `1`, as the JSON and
/// the XML decoders both read every flag, `suppr` included.
pub(crate) fn is_true(text: &str) -> bool {
    let text = text.trim();
    text.eq_ignore_ascii_case("true") || text == "1"
}

/// A boolean attribute: `true`, `1`, or the strings `"true"` and `"1"`.
pub(crate) fn flag(value: Option<&Value>) -> bool {
    match value {
        Some(Value::Bool(b)) => *b,
        // An XML Schema boolean: `true` or `1`, as the XML path reads it.
        Some(Value::String(s)) => is_true(s),
        Some(Value::Number(n)) => n.as_u64() == Some(1),
        _ => false,
    }
}

/// [`flag`] when present, `None` when absent.
fn optional_flag(value: Option<&Value>) -> Option<bool> {
    value.map(|v| flag(Some(v)))
}

/// A string attribute (a number is rendered as text); `None` when absent
/// or empty.
pub(crate) fn attr(value: Option<&Value>) -> Option<String> {
    let s = match value? {
        Value::String(s) => s.trim().to_owned(),
        Value::Number(n) => n.to_string(),
        Value::Bool(b) => b.to_string(),
        _ => return None,
    };
    (!s.is_empty()).then_some(s)
}

/// An element's text: a bare string, or the `""` key of an object.
pub(crate) fn text(value: Option<&Value>) -> Option<String> {
    match value? {
        Value::Object(map) => attr(map.get("")),
        other => attr(Some(other)),
    }
}

/// The message time: the root's `ts` (Darwin's own, which every row guard
/// compares), else the envelope's publish time.
fn parse_ts(doc: &Value, envelope_ts: Option<DateTime<Utc>>) -> Result<DateTime<Utc>, DecodeError> {
    let raw = attr(doc.get("ts"));
    raw.as_deref()
        .and_then(|ts| DateTime::parse_from_rfc3339(ts).ok())
        .map(|ts| ts.with_timezone(&Utc))
        .or(envelope_ts)
        .ok_or(DecodeError::BadTimestamp(raw))
}

fn parse_date(value: Option<&Value>) -> Option<NaiveDate> {
    NaiveDate::parse_from_str(&attr(value)?, "%Y-%m-%d").ok()
}

/// A Darwin time, `HH:MM` or `HH:MM:SS`.
pub(crate) fn parse_time(value: Option<&Value>) -> Option<NaiveTime> {
    let raw = attr(value)?;
    NaiveTime::parse_from_str(&raw, "%H:%M:%S")
        .or_else(|_| NaiveTime::parse_from_str(&raw, "%H:%M"))
        .ok()
}

/// A RID starts with its scheduled start date, `YYYYMMDD`.
fn ssd_of_rid(rid: &str) -> Option<NaiveDate> {
    NaiveDate::parse_from_str(rid.get(..8)?, "%Y%m%d").ok()
}

/// Reads a `Pport` document. See the module docs.
pub(crate) fn parse_document(
    doc: &Value,
    envelope_ts: Option<DateTime<Utc>>,
) -> Result<Decoded, DecodeError> {
    let updates: Vec<&Value> = ["uR", "sR"]
        .iter()
        .filter_map(|key| doc.get(*key))
        .collect();
    if updates.is_empty() {
        // A heartbeat is a `Pport` root with its `ts` and no update. A JSON
        // value that is not even that (another topic's format, an error
        // body) is not a Push Port document: counted as malformed, not
        // passed off as a heartbeat.
        return match doc.get("ts") {
            Some(_) => Ok(Decoded::Heartbeat),
            None => Err(DecodeError::NotPushPort),
        };
    }
    let ts = parse_ts(doc, envelope_ts)?;
    let mut batch = Batch::default();
    for update in updates {
        for schedule in many(update.get("schedule")) {
            parse_schedule(schedule, ts, &mut batch);
        }
        for status in many(update.get("TS")) {
            parse_status(status, ts, &mut batch);
        }
        for association in many(update.get("association")) {
            if let Some(row) = parse_association(association, ts) {
                batch.associations.push(row);
            }
        }
        for deactivated in many(update.get("deactivated")) {
            if let Some(rid) = attr(deactivated.get("rid")) {
                batch.deactivated.push(Deactivated { rid, ts });
            }
        }
    }
    // One document can name a key twice (a snapshot fragment, or a
    // schedule with a TS in the same update): merge it like a batch.
    let mut merged = Batch::default();
    merged.merge(batch);
    Ok(Decoded::Document(merged))
}

/// The service identity every row of a service carries; `None` (and the
/// element skipped) without a RID, UID or valid SSD.
fn identity(element: &Value) -> Option<(String, String, NaiveDate)> {
    Some((
        attr(element.get("rid"))?,
        attr(element.get("uid"))?,
        parse_date(element.get("ssd"))?,
    ))
}

fn call_key(rid: &str, location: &Value) -> Option<CallKey> {
    Some(CallKey {
        rid: rid.to_owned(),
        tiploc: attr(location.get("tpl"))?.to_ascii_uppercase(),
        wta: attr(location.get("wta")).unwrap_or_default(),
        wtd: attr(location.get("wtd")).unwrap_or_default(),
        wtp: attr(location.get("wtp")).unwrap_or_default(),
    })
}

fn parse_schedule(schedule: &Value, ts: DateTime<Utc>, batch: &mut Batch) {
    let Some((rid, uid, ssd)) = identity(schedule) else {
        return;
    };
    batch.services.push(Service {
        rid: rid.clone(),
        uid,
        ssd,
        schedule: Some(ScheduleFields {
            toc: attr(schedule.get("toc")),
            train_id: attr(schedule.get("trainId")),
            rsid: attr(schedule.get("rsid")),
            // The XSD's default is true.
            is_passenger: Some(optional_flag(schedule.get("isPassengerSvc")).unwrap_or(true)),
            deleted: flag(schedule.get("deleted")),
            cancel_reason: text(schedule.get("cancelReason")),
        }),
        ts,
    });
    for kind in SCHEDULE_LOCATIONS {
        for location in many(schedule.get(kind)) {
            let Some(key) = call_key(&rid, location) else {
                continue;
            };
            batch.schedule_calls.push(ScheduleCall {
                key,
                ssd,
                pta: attr(location.get("pta")),
                ptd: attr(location.get("ptd")),
                // This feed's schedule locations carry no `plat` (measured
                // 2026-11-28: 14,191 elements, none), so this stays None in
                // practice; decoded in case a later feed version adds it.
                planned_platform: attr(location.get("plat")),
                cancelled: flag(location.get("can")),
                ts,
            });
        }
    }
}

fn parse_event(value: Option<&Value>) -> Option<Event> {
    let value = value?;
    Some(Event {
        et: attr(value.get("et")),
        at: attr(value.get("at")),
        delayed: flag(value.get("delayed")),
    })
}

/// A TS location's `plat`: a bare string, or the number under `""` with
/// the flags as attributes. `None` without a number.
fn parse_platform(value: Option<&Value>) -> Option<Platform> {
    let value = value?;
    let number = text(Some(value))?;
    Some(Platform {
        number,
        confirmed: flag(value.get("conf")),
        suppressed: flag(value.get("platsup")),
        cis_suppressed: flag(value.get("cisPlatsup")),
        source: attr(value.get("platsrc"))
            .and_then(|s| s.chars().next())
            .filter(|c| matches!(c, 'P' | 'A' | 'M')),
    })
}

fn parse_status(status: &Value, ts: DateTime<Utc>, batch: &mut Batch) {
    crate::sampling::note_status(status);
    let Some((rid, uid, ssd)) = identity(status) else {
        return;
    };
    batch.services.push(Service {
        rid: rid.clone(),
        uid,
        ssd,
        schedule: None,
        ts,
    });
    for location in many(status.get("Location")) {
        let Some(key) = call_key(&rid, location) else {
            continue;
        };
        batch.status_calls.push(StatusCall {
            key,
            ssd,
            pta: attr(location.get("pta")),
            ptd: attr(location.get("ptd")),
            platform: parse_platform(location.get("plat")),
            arrival: parse_event(location.get("arr")),
            departure: parse_event(location.get("dep")),
            pass: parse_event(location.get("pass")),
            // `suppr` is an element with text `true`/`false`.
            suppressed: text(location.get("suppr")).is_some_and(|s| is_true(&s)),
            ts,
        });
    }
}

fn parse_association(association: &Value, ts: DateTime<Utc>) -> Option<Association> {
    let category = attr(association.get("category"))?.to_ascii_uppercase();
    if !matches!(category.as_str(), "NP" | "JJ" | "VV" | "LK") {
        return None;
    }
    let main = association.get("main")?;
    let assoc = association.get("assoc")?;
    let main_rid = attr(main.get("rid"))?;
    Some(Association {
        main_ssd: ssd_of_rid(&main_rid),
        main_rid,
        assoc_rid: attr(assoc.get("rid"))?,
        tiploc: attr(association.get("tiploc"))?.to_ascii_uppercase(),
        category,
        cancelled: flag(association.get("isCancelled")),
        deleted: flag(association.get("isDeleted")),
        main_wta: parse_time(main.get("wta")),
        main_wtd: parse_time(main.get("wtd")),
        main_wtp: parse_time(main.get("wtp")),
        assoc_wta: parse_time(assoc.get("wta")),
        assoc_wtd: parse_time(assoc.get("wtd")),
        assoc_wtp: parse_time(assoc.get("wtp")),
        ts,
    })
}

#[cfg(test)]
mod tests {
    use std::io::Write;

    use super::*;

    /// Fixtures written from the Push Port v18 schema (no captured traffic):
    /// synthetic RIDs and UIDs, in the JSON topic's rendering.
    fn fixture(name: &str) -> String {
        std::fs::read_to_string(
            std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
                .join("tests/fixtures")
                .join(name),
        )
        .expect("fixture")
    }

    fn document(record: &str) -> Batch {
        match decode_record(record.as_bytes()).expect("decodes") {
            Decoded::Document(batch) => batch,
            other => panic!("expected a document, got {other:?}"),
        }
    }

    fn ts(raw: &str) -> DateTime<Utc> {
        DateTime::parse_from_rfc3339(raw)
            .expect("valid")
            .with_timezone(&Utc)
    }

    #[test]
    fn a_train_status_gives_platforms_with_their_flags_and_forecasts() {
        let batch = document(&fixture("ts.json"));
        assert_eq!(batch.services.len(), 1);
        let service = &batch.services[0];
        assert_eq!(service.rid, "209901018799001");
        assert_eq!(service.uid, "Z99001");
        assert_eq!(
            service.ssd,
            NaiveDate::from_ymd_opt(2099, 1, 1).expect("date")
        );
        assert!(service.schedule.is_none());
        assert_eq!(service.ts, ts("2099-01-01T09:01:00.1+00:00"));

        assert_eq!(batch.status_calls.len(), 3);
        let origin = batch
            .status_calls
            .iter()
            .find(|c| c.key.tiploc == "LEEDS")
            .expect("origin");
        assert_eq!(origin.key.wtd, "09:00");
        assert_eq!(origin.key.wta, "");
        let platform = origin.platform.as_ref().expect("platform");
        assert_eq!(platform.number, "12");
        assert!(platform.confirmed);
        assert!(!platform.suppressed);
        assert_eq!(platform.source, Some('A'));
        assert_eq!(
            origin.departure.as_ref().and_then(|e| e.et.as_deref()),
            Some("09:03")
        );

        let hidden = batch
            .status_calls
            .iter()
            .find(|c| c.key.tiploc == "YORK")
            .expect("YORK");
        let platform = hidden.platform.as_ref().expect("platform");
        assert_eq!(platform.number, "5");
        assert!(platform.suppressed && platform.cis_suppressed);
        assert!(!platform.confirmed);
        assert!(hidden.arrival.as_ref().is_some_and(|e| e.delayed));

        // A bare-string platform, and a pass with an actual.
        let pass = batch
            .status_calls
            .iter()
            .find(|c| c.key.tiploc == "COLTONJ")
            .expect("pass");
        assert_eq!(pass.key.wtp, "09:20:30");
        assert_eq!(
            pass.platform.as_ref().map(|p| p.number.as_str()),
            Some("UM")
        );
        assert_eq!(
            pass.pass.as_ref().and_then(|e| e.at.as_deref()),
            Some("09:21")
        );
        assert!(pass.suppressed);
    }

    /// The fixture gives its locations a `plat` to prove the decode; real
    /// schedule messages carry none (see `parse_schedule`).
    #[test]
    fn a_schedule_gives_the_service_and_its_planned_platforms_and_cancellations() {
        let batch = document(&fixture("schedule.json"));
        let service = &batch.services[0];
        let fields = service.schedule.as_ref().expect("schedule fields");
        assert_eq!(fields.toc.as_deref(), Some("NT"));
        assert_eq!(fields.train_id.as_deref(), Some("2Z01"));
        assert_eq!(fields.rsid.as_deref(), Some("NT999900"));
        assert_eq!(fields.is_passenger, Some(true));
        assert_eq!(fields.cancel_reason.as_deref(), Some("104"));
        assert!(!fields.deleted);

        assert_eq!(batch.schedule_calls.len(), 4);
        let york = batch
            .schedule_calls
            .iter()
            .find(|c| c.key.tiploc == "YORK")
            .expect("YORK");
        assert_eq!(york.planned_platform.as_deref(), Some("3"));
        assert!(york.cancelled);
        assert_eq!(york.pta.as_deref(), Some("09:30"));
        assert_eq!(york.key.wta, "09:29:30");
        let origin = batch
            .schedule_calls
            .iter()
            .find(|c| c.key.tiploc == "LEEDS")
            .expect("origin");
        assert!(!origin.cancelled);
    }

    #[test]
    fn associations_and_deactivations_are_kept() {
        let batch = document(&fixture("association.json"));
        assert_eq!(
            batch.associations.len(),
            2,
            "the unknown category is dropped"
        );
        let np = batch
            .associations
            .iter()
            .find(|a| a.category == "NP")
            .expect("NP");
        assert_eq!(np.main_rid, "209901018799001");
        assert_eq!(np.assoc_rid, "209901018799002");
        assert_eq!(np.tiploc, "YORK");
        assert_eq!(np.main_wta, NaiveTime::from_hms_opt(9, 30, 0));
        assert_eq!(np.assoc_wtd, NaiveTime::from_hms_opt(9, 42, 30));
        assert_eq!(np.main_ssd, NaiveDate::from_ymd_opt(2099, 1, 1));
        assert!(!np.cancelled);
        let vv = batch
            .associations
            .iter()
            .find(|a| a.category == "VV")
            .expect("VV");
        assert!(vv.cancelled);
        assert_eq!(batch.deactivated.len(), 1);
        assert_eq!(batch.deactivated[0].rid, "209901018799003");
    }

    #[test]
    fn a_heartbeat_is_recognised() {
        assert_eq!(
            decode_record(fixture("heartbeat.json").as_bytes()),
            Ok(Decoded::Heartbeat)
        );
    }

    /// Anything that is not a Push Port document, from a topic whose format
    /// is not the one this relay reads, is an error to count and skip, never
    /// a panic and never a heartbeat.
    #[test]
    fn json_that_is_not_a_push_port_document_is_not_a_heartbeat() {
        for value in [
            r#"{"hello":"world"}"#,
            "[1,2,3]",
            "42",
            r#""text""#,
            "null",
            r#"{"bytes":{"nested":true}}"#,
            r#"{"bytes":"{\"other\":1}"}"#,
        ] {
            assert!(
                decode_record(value.as_bytes()).is_err(),
                "{value} decoded as {:?}",
                decode_record(value.as_bytes())
            );
        }
    }

    /// Bytes that are no format at all (Avro or Protobuf framing, a text
    /// error) fail to decode instead of panicking.
    #[test]
    fn binary_and_empty_records_are_errors() {
        for value in [
            &b""[..],
            b"\x00\x00\x00\x00\x01\x08abc",
            b"\xff\xfe\x00",
            b"Error: nope",
        ] {
            assert!(decode_record(value).is_err(), "{value:?}");
        }
    }

    #[test]
    fn a_gzipped_record_and_a_base64_gzipped_document_decode_the_same() {
        let record = fixture("ts.json");
        let plain = document(&record);

        let mut gz = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
        gz.write_all(record.as_bytes()).expect("gzip");
        let gzipped = gz.finish().expect("gzip");
        assert_eq!(
            decode_record(&gzipped),
            Ok(Decoded::Document(plain.clone()))
        );

        let root: Value = serde_json::from_str(&record).expect("json");
        let inner = root["bytes"].as_str().expect("bytes");
        let mut gz = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
        gz.write_all(inner.as_bytes()).expect("gzip");
        let encoded = base64::engine::general_purpose::STANDARD.encode(gz.finish().expect("gzip"));
        let wrapped = serde_json::json!({ "bytes": encoded }).to_string();
        assert_eq!(
            decode_record(wrapped.as_bytes()),
            Ok(Decoded::Document(plain))
        );
    }

    /// A gzip bomb: a few KB that inflate past the cap. It is refused at the
    /// cap (never inflated to its full size) as a permanent decode error.
    fn gzip_of_zeros(len: usize) -> Vec<u8> {
        let mut gz = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::best());
        let zeros = vec![0_u8; 1024 * 1024];
        for _ in 0..len / zeros.len() {
            gz.write_all(&zeros).expect("gzip");
        }
        gz.finish().expect("gzip")
    }

    #[test]
    fn a_record_that_inflates_past_the_cap_is_rejected() {
        let over = gzip_of_zeros(usize::try_from(MAX_DECODED_BYTES).expect("fits") + 1024 * 1024);
        assert!(over.len() < 64 * 1024, "the bomb is small: {}", over.len());
        assert!(matches!(decode_record(&over), Err(DecodeError::Gzip(_))));
    }

    #[test]
    fn an_inner_gzipped_document_past_the_cap_is_rejected() {
        let over = gzip_of_zeros(usize::try_from(MAX_DECODED_BYTES).expect("fits") + 1024 * 1024);
        let encoded = base64::engine::general_purpose::STANDARD.encode(over);
        let wrapped = serde_json::json!({ "bytes": encoded }).to_string();
        assert!(matches!(
            decode_record(wrapped.as_bytes()),
            Err(DecodeError::Gzip(_))
        ));
    }

    #[test]
    fn xml_on_a_json_only_topic_is_recognised_and_skipped() {
        let json = |value: &[u8]| decode_message(value, Format::Json).decoded;
        assert_eq!(json(b"<Pport/>"), Ok(Decoded::Xml));
        let wrapped = serde_json::json!({ "bytes": "<Pport ts=\"x\"/>" }).to_string();
        assert_eq!(json(wrapped.as_bytes()), Ok(Decoded::Xml));
        let b64 = base64::engine::general_purpose::STANDARD.encode("<Pport/>");
        let wrapped = serde_json::json!({ "bytes": b64 }).to_string();
        assert_eq!(json(wrapped.as_bytes()), Ok(Decoded::Xml));
    }

    #[test]
    fn malformed_records_are_errors() {
        assert!(matches!(
            decode_record(b"not json"),
            Err(DecodeError::NotJson(_))
        ));
        let wrapped = serde_json::json!({ "bytes": "!!not base64!!" }).to_string();
        assert_eq!(
            decode_record(wrapped.as_bytes()),
            Err(DecodeError::UnknownPayload)
        );
        let no_ts = serde_json::json!({ "uR": { "TS": [] } }).to_string();
        assert_eq!(
            decode_record(no_ts.as_bytes()),
            Err(DecodeError::BadTimestamp(None))
        );
    }

    #[test]
    fn an_element_without_identity_is_skipped_not_fatal() {
        let doc = serde_json::json!({
            "ts": "2099-01-01T09:00:00Z",
            "uR": {
                "TS": [{ "rid": "209901018799001" }, {
                    "rid": "209901018799002", "uid": "Z99002", "ssd": "2099-01-01",
                    "Location": { "wtd": "09:00", "plat": "1" }
                }]
            }
        });
        let Decoded::Document(batch) = parse_document(&doc, None).expect("decodes") else {
            panic!("a document");
        };
        assert_eq!(batch.services.len(), 1);
        assert!(
            batch.status_calls.is_empty(),
            "a location with no tpl is skipped"
        );
    }

    #[test]
    fn the_shape_helpers_accept_both_renderings() {
        let one = serde_json::json!({ "a": 1 });
        assert_eq!(many(Some(&one)).count(), 1);
        assert_eq!(many(Some(&serde_json::json!([1, 2]))).count(), 2);
        assert_eq!(many(None).count(), 0);
        assert!(flag(Some(&serde_json::json!("true"))));
        assert!(flag(Some(&serde_json::json!(true))));
        assert!(!flag(Some(&serde_json::json!("false"))));
        assert_eq!(
            text(Some(&serde_json::json!({ "": "4", "conf": "true" }))).as_deref(),
            Some("4")
        );
        assert_eq!(text(Some(&serde_json::json!("4"))).as_deref(), Some("4"));
        assert_eq!(text(Some(&serde_json::json!({ "conf": "true" }))), None);
        assert_eq!(
            parse_time(Some(&serde_json::json!("23:59:30"))),
            NaiveTime::from_hms_opt(23, 59, 30)
        );
        assert_eq!(
            ssd_of_rid("209912318700001"),
            NaiveDate::from_ymd_opt(2099, 12, 31)
        );
        assert_eq!(ssd_of_rid("x"), None);
    }

    fn xml_fixture(name: &str) -> Vec<u8> {
        std::fs::read(
            std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
                .join("tests/fixtures/xml")
                .join(name),
        )
        .expect("fixture")
    }

    /// The same logical update, as the other topic's JSON rendering (the
    /// Push Port JSON of `real-ts.xml`: attributes and children as keys,
    /// values as strings, an element's text under `""`).
    fn real_ts_as_json() -> String {
        let pport = serde_json::json!({
            "ts": "2026-12-14T09:16:19.5908715+00:00",
            "version": "18.0",
            "uR": { "updateOrigin": "Darwin", "TS": [
                { "rid": "202612148918459", "uid": "Y18459", "ssd": "2026-12-14",
                  "LateReason": { "": "501" },
                  "Location": [
                    { "tpl": "QUENBRO", "wta": "09:06", "wtd": "09:07", "pta": "09:06", "ptd": "09:07",
                      "arr": { "at": "09:14", "atClass": "Automatic", "src": "TD" },
                      "dep": { "et": "09:16", "src": "Darwin" },
                      "plat": { "": "2", "platsrc": "A", "conf": "true" }, "length": "3" },
                    { "tpl": "SHRNSOS", "wta": "09:12", "pta": "09:12",
                      "arr": { "et": "09:21", "src": "Darwin" }, "plat": "1", "length": "3" } ] },
                { "rid": "202612148918471", "uid": "Y18471", "ssd": "2026-12-14",
                  "LateReason": { "": "501" },
                  "Location": [
                    { "tpl": "SHRNSOS", "wtd": "09:17", "ptd": "09:17",
                      "dep": { "et": "09:24", "src": "Darwin" }, "plat": "1", "length": "3" },
                    { "tpl": "QUENBRO", "wta": "09:21:30", "wtd": "09:22:30", "pta": "09:22", "ptd": "09:22",
                      "arr": { "et": "09:28", "src": "Darwin" }, "dep": { "et": "09:29", "src": "Darwin" },
                      "plat": { "": "1", "platsrc": "A" }, "length": "3" } ] } ] }
        });
        serde_json::json!({ "bytes": pport.to_string() }).to_string()
    }

    fn batch_of(decoded: Result<Decoded, DecodeError>) -> Batch {
        match decoded.expect("decodes") {
            Decoded::Document(batch) => batch,
            other => panic!("expected a document, got {other:?}"),
        }
    }

    /// The real topic-3 message: the wrapped JMS envelope, base64 XML.
    #[test]
    fn the_real_topic_message_decodes_with_its_sequence() {
        let value = xml_fixture("real-ts-envelope.json");
        for format in [Format::Auto, Format::JmsJsonXml] {
            let message = decode_message(&value, format);
            assert_eq!(message.meta.sequence, Some(4_979_769), "{format:?}");
            let batch = batch_of(message.decoded);
            assert_eq!(batch.services.len(), 2);
            assert_eq!(batch.status_calls.len(), 4);
        }
        // A JSON-only topic skips it, counted as XML; the sequence is still seen.
        let message = decode_message(&value, Format::Json);
        assert_eq!(message.decoded, Ok(Decoded::Xml));
        assert_eq!(message.meta.sequence, Some(4_979_769));
    }

    /// The same update through both decoders gives identical rows.
    #[test]
    fn the_xml_and_the_json_decoders_give_the_same_rows() {
        let from_xml =
            batch_of(decode_message(&xml_fixture("real-ts-envelope.json"), Format::Auto).decoded);
        let from_json =
            batch_of(decode_message(real_ts_as_json().as_bytes(), Format::Json).decoded);
        assert_eq!(from_xml, from_json);
        // The old envelope with a base64 XML `bytes`, and a bare XML value.
        let bare = decode_message(&xml_fixture("real-ts.xml"), Format::Auto);
        assert_eq!(batch_of(bare.decoded), from_json);
        let old_style = serde_json::json!({
            "bytes": base64::engine::general_purpose::STANDARD.encode(xml_fixture("real-ts.xml"))
        })
        .to_string();
        assert_eq!(
            batch_of(decode_message(old_style.as_bytes(), Format::JmsJsonXml).decoded),
            from_json
        );
    }

    /// Schedules, associations and deactivations are equal across the two
    /// renderings too.
    #[test]
    fn schedule_association_and_deactivation_match_across_renderings() {
        let xml = r#"<Pport xmlns="http://www.thalesgroup.com/rtti/PushPort/v18" ts="2099-01-01T09:01:00.1+00:00" version="18.0"><uR updateOrigin="TD">
            <schedule rid="209901018799001" uid="Z99001" ssd="2099-01-01" trainId="2Z01" toc="NT" rsid="NT999900">
              <OR tpl="LEEDS" wtd="09:00" ptd="09:00"/><IP tpl="YORK" wta="09:29:30" wtd="09:31" pta="09:30" ptd="09:31" can="true"/><DT tpl="KNGX" wta="12:00" pta="12:00"/>
              <cancelReason>104</cancelReason></schedule>
            <association tiploc="YORK" category="NP"><main rid="209901018799001" wta="09:30"/><assoc rid="209901018799002" wtd="09:42"/></association>
            <deactivated rid="209901018799003"/></uR></Pport>"#;
        let json = serde_json::json!({
            "ts": "2099-01-01T09:01:00.1+00:00", "version": "18.0",
            "uR": { "updateOrigin": "TD",
              "schedule": { "rid": "209901018799001", "uid": "Z99001", "ssd": "2099-01-01", "trainId": "2Z01",
                "toc": "NT", "rsid": "NT999900", "cancelReason": "104",
                "OR": { "tpl": "LEEDS", "wtd": "09:00", "ptd": "09:00" },
                "IP": { "tpl": "YORK", "wta": "09:29:30", "wtd": "09:31", "pta": "09:30", "ptd": "09:31", "can": "true" },
                "DT": { "tpl": "KNGX", "wta": "12:00", "pta": "12:00" } },
              "association": { "tiploc": "YORK", "category": "NP",
                "main": { "rid": "209901018799001", "wta": "09:30" }, "assoc": { "rid": "209901018799002", "wtd": "09:42" } },
              "deactivated": { "rid": "209901018799003" } }
        });
        let json = serde_json::json!({ "bytes": json.to_string() }).to_string();
        let a = batch_of(decode_message(xml.as_bytes(), Format::Auto).decoded);
        let b = batch_of(decode_message(json.as_bytes(), Format::Auto).decoded);
        assert_eq!(a.services, b.services);
        assert_eq!(a.schedule_calls, b.schedule_calls);
        assert_eq!(a.associations, b.associations);
        assert_eq!(a.deactivated, b.deactivated);
        assert_eq!(a, b);
    }

    #[test]
    fn a_gzipped_base64_xml_payload_decodes() {
        let mut gz = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
        gz.write_all(&xml_fixture("real-ts.xml")).expect("gzip");
        let encoded = base64::engine::general_purpose::STANDARD.encode(gz.finish().expect("gzip"));
        let wrapped =
            serde_json::json!({ "type": "json", "data": { "bytes": encoded } }).to_string();
        assert_eq!(
            batch_of(decode_message(wrapped.as_bytes(), Format::Auto).decoded)
                .services
                .len(),
            2
        );
    }

    #[test]
    fn a_format_mismatch_is_an_error_for_a_json_document_on_an_xml_topic() {
        let json = real_ts_as_json();
        assert!(matches!(
            decode_message(json.as_bytes(), Format::JmsJsonXml).decoded,
            Err(DecodeError::WrongFormat { .. })
        ));
        assert!(
            decode_message(json.as_bytes(), Format::Auto)
                .decoded
                .is_ok()
        );
    }

    #[test]
    fn bad_envelopes_and_payloads_are_errors_with_what_could_be_read() {
        let enveloped =
            |data: Value| serde_json::json!({ "type": "json", "data": data }).to_string();
        let sequence = serde_json::json!({ "PushPortSequence": { "string": "77" } });
        // Bad base64.
        let bad64 =
            enveloped(serde_json::json!({ "bytes": "!!!not base64!!!", "properties": sequence }));
        let message = decode_message(bad64.as_bytes(), Format::Auto);
        assert_eq!(message.decoded, Err(DecodeError::UnknownPayload));
        assert_eq!(
            message.meta.sequence,
            Some(77),
            "the sequence survives a bad payload"
        );
        // Base64 of something that is neither JSON nor XML.
        let junk = enveloped(serde_json::json!({
            "bytes": base64::engine::general_purpose::STANDARD.encode("hello")
        }));
        assert_eq!(
            decode_message(junk.as_bytes(), Format::Auto).decoded,
            Err(DecodeError::UnknownPayload)
        );
        // Base64 of invalid XML, and of a truncated sample.
        for xml in [&b"<Pport xmlns=\"http://www.thalesgroup.com/rtti/PushPort/v18\" ts=\"2026-12-14T09:16:19Z\"><uR>"[..], &xml_fixture("real-ts.xml")[..400]] {
            let wrapped = enveloped(serde_json::json!({
                "bytes": base64::engine::general_purpose::STANDARD.encode(xml)
            }));
            assert!(matches!(
                decode_message(wrapped.as_bytes(), Format::Auto).decoded,
                Err(DecodeError::Xml(_))
            ));
        }
        // A wrong namespace, a non-string bytes field, a data envelope with
        // no payload and no document.
        let foreign = enveloped(serde_json::json!({
            "bytes": base64::engine::general_purpose::STANDARD.encode(
                "<Pport xmlns=\"urn:other\" ts=\"2026-12-14T09:16:19Z\"/>")
        }));
        assert_eq!(
            decode_message(foreign.as_bytes(), Format::Auto).decoded,
            Err(DecodeError::NotPushPort)
        );
        assert_eq!(
            decode_message(
                enveloped(serde_json::json!({ "bytes": 5 })).as_bytes(),
                Format::Auto
            )
            .decoded,
            Err(DecodeError::UnknownPayload)
        );
        assert!(
            decode_message(enveloped(serde_json::json!({})).as_bytes(), Format::Auto)
                .decoded
                .is_err()
        );
    }

    #[test]
    fn an_oversize_base64_payload_is_refused_before_it_is_decoded() {
        let big = "A".repeat(usize::try_from(MAX_DECODED_BYTES).expect("fits") * 2);
        let wrapped = serde_json::json!({ "bytes": big }).to_string();
        assert_eq!(
            decode_message(wrapped.as_bytes(), Format::Auto).decoded,
            Err(DecodeError::TooLarge)
        );
    }

    #[test]
    fn the_sequence_reads_a_string_or_a_number_and_ignores_garbage() {
        let seq = |v: Value| {
            let json = serde_json::json!({ "properties": { "PushPortSequence": v }, "bytes": "{\"ts\":\"2026-12-14T09:16:19Z\"}" }).to_string();
            decode_message(json.as_bytes(), Format::Auto).meta.sequence
        };
        assert_eq!(
            seq(serde_json::json!({ "string": "4979769" })),
            Some(4_979_769)
        );
        assert_eq!(seq(serde_json::json!({ "string": " 12 " })), Some(12));
        assert_eq!(seq(serde_json::json!(31)), Some(31));
        assert_eq!(seq(serde_json::json!({ "string": "abc" })), None);
        assert_eq!(seq(serde_json::json!({ "string": null })), None);
    }

    /// A UTF-8 byte order mark before the document or the envelope does not
    /// hide it (a BOM before `<?xml` or a `{`).
    #[test]
    fn a_leading_byte_order_mark_is_ignored() {
        let bom = |bytes: &[u8]| [&[0xEF_u8, 0xBB, 0xBF][..], bytes].concat();
        let from_envelope =
            batch_of(decode_message(&xml_fixture("real-ts-envelope.json"), Format::Auto).decoded);
        assert_eq!(
            batch_of(
                decode_message(&bom(&xml_fixture("real-ts-envelope.json")), Format::Auto).decoded
            ),
            from_envelope
        );
        assert_eq!(
            batch_of(decode_message(&bom(&xml_fixture("real-ts.xml")), Format::Auto).decoded),
            from_envelope
        );
        // A BOM in front of the XML inside `bytes` (base64) or as text.
        let encoded =
            base64::engine::general_purpose::STANDARD.encode(bom(&xml_fixture("real-ts.xml")));
        let wrapped = serde_json::json!({ "bytes": encoded }).to_string();
        assert_eq!(
            batch_of(decode_message(wrapped.as_bytes(), Format::Auto).decoded),
            from_envelope
        );
        let text = String::from_utf8(bom(&xml_fixture("real-ts.xml"))).unwrap();
        let wrapped = serde_json::json!({ "bytes": text }).to_string();
        assert_eq!(
            batch_of(decode_message(wrapped.as_bytes(), Format::Auto).decoded),
            from_envelope
        );
    }

    /// A text message (`messageType: "text"`) has `bytes` null and its
    /// payload in `text`: XML, JSON text or base64, told apart by content,
    /// as for `bytes`.
    #[test]
    fn a_text_message_payload_is_read_from_text() {
        let xml = String::from_utf8(xml_fixture("real-ts.xml")).unwrap();
        let expected = batch_of(decode_message(&xml_fixture("real-ts.xml"), Format::Auto).decoded);
        let b64 = base64::engine::general_purpose::STANDARD.encode(&xml);
        for payload in [xml.as_str(), b64.as_str()] {
            for wrapped in [
                serde_json::json!({ "messageType": "text", "bytes": null, "text": payload }),
                serde_json::json!({ "type": "json", "data": { "messageType": "text", "bytes": null, "text": payload } }),
                serde_json::json!({ "text": payload }),
            ] {
                let wrapped = wrapped.to_string();
                assert_eq!(
                    batch_of(decode_message(wrapped.as_bytes(), Format::Auto).decoded),
                    expected,
                    "{wrapped:.120}"
                );
            }
        }
        // The JSON rendering as text; and both null is an error, not a document.
        let json =
            serde_json::json!({ "bytes": null, "text": "{\"ts\":\"2026-12-14T09:16:19Z\"}" })
                .to_string();
        assert_eq!(
            decode_message(json.as_bytes(), Format::Auto).decoded,
            Ok(Decoded::Heartbeat)
        );
        let none = serde_json::json!({ "bytes": null, "text": null }).to_string();
        assert!(
            decode_message(none.as_bytes(), Format::Auto)
                .decoded
                .is_err()
        );
    }

    /// Both decoders read an XML Schema boolean the same way (`true` or
    /// `1`), so equal-timestamp copies from the two topics cannot disagree.
    #[test]
    fn json_and_xml_read_the_same_booleans() {
        for (text, expected) in [
            ("true", true),
            ("1", true),
            ("TRUE", true),
            ("false", false),
            ("0", false),
            ("", false),
        ] {
            assert_eq!(
                flag(Some(&Value::String(text.to_owned()))),
                expected,
                "{text:?}"
            );
        }
        assert!(flag(Some(&serde_json::json!(1))));
        assert!(!flag(Some(&serde_json::json!(0))));
        // The same cancelled location in both renderings.
        let xml = r#"<Pport xmlns="http://www.thalesgroup.com/rtti/PushPort/v18" ts="2099-01-01T09:01:00Z"><uR>
            <schedule rid="209901018799001" uid="Z99001" ssd="2099-01-01" deleted="1"><IP tpl="YORK" wtd="09:31" can="1"/></schedule></uR></Pport>"#;
        let json = serde_json::json!({ "bytes": serde_json::json!({
            "ts": "2099-01-01T09:01:00Z",
            "uR": { "schedule": { "rid": "209901018799001", "uid": "Z99001", "ssd": "2099-01-01", "deleted": "1",
                    "IP": { "tpl": "YORK", "wtd": "09:31", "can": "1" } } } }).to_string() }).to_string();
        assert_eq!(
            batch_of(decode_message(xml.as_bytes(), Format::Auto).decoded),
            batch_of(decode_message(json.as_bytes(), Format::Auto).decoded)
        );
    }

    #[test]
    fn the_pport_version_is_read_from_xml() {
        let message = decode_message(&xml_fixture("real-ts-envelope.json"), Format::Auto);
        assert_eq!(message.meta.version.as_deref(), Some("18.0"));
    }

    /// `suppr` is read like every other boolean, in both renderings.
    #[test]
    fn suppr_accepts_one_in_both_decoders() {
        let xml = |v: &str| {
            format!(
                r#"<Pport xmlns="http://www.thalesgroup.com/rtti/PushPort/v18" xmlns:f="http://www.thalesgroup.com/rtti/PushPort/Forecasts/v4" ts="2099-01-01T09:01:00Z"><uR>
                <TS rid="209901018799001" uid="Z99001" ssd="2099-01-01"><f:Location tpl="YORK" wtd="09:31"><f:suppr>{v}</f:suppr></f:Location></TS></uR></Pport>"#
            )
        };
        let json = |v: &str| {
            let doc = serde_json::json!({ "ts": "2099-01-01T09:01:00Z", "uR": { "TS": {
                "rid": "209901018799001", "uid": "Z99001", "ssd": "2099-01-01",
                "Location": { "tpl": "YORK", "wtd": "09:31", "suppr": v } } } });
            serde_json::json!({ "bytes": doc.to_string() }).to_string()
        };
        for (v, expected) in [("true", true), ("1", true), ("false", false), ("0", false)] {
            let from_xml = batch_of(decode_message(xml(v).as_bytes(), Format::Auto).decoded);
            let from_json = batch_of(decode_message(json(v).as_bytes(), Format::Auto).decoded);
            assert_eq!(from_xml.status_calls[0].suppressed, expected, "xml {v}");
            assert_eq!(from_json.status_calls[0].suppressed, expected, "json {v}");
            assert_eq!(from_xml, from_json);
        }
    }
}
