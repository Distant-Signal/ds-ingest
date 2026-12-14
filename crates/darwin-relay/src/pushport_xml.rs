//! The Push Port v18 XML document, read into the same [`Batch`] the JSON
//! rendering gives ([`crate::pushport`]).
//!
//! **Streaming.** The document is read event by event ([`quick_xml`]'s
//! namespace-aware reader) with a stack of what is open; nothing but the
//! rows being built is kept, so memory is the rows and a small stack, not a
//! tree. The caller caps the size ([`crate::pushport::MAX_DECODED_BYTES`]),
//! the depth is capped here ([`MAX_DEPTH`]), and a `DOCTYPE` is refused
//! (quick-xml expands no external or custom entities, but nothing here wants
//! one).
//!
//! **Namespaces, not prefixes.** An element is matched on its resolved
//! namespace and local name. The document's prefixes (`fc:` for Forecasts
//! in the sample, `s2` to `s5`, ...) are whatever the sender declares and can
//! change; only the namespace URI means anything. A URI is classified into a
//! family by its path after `.../rtti/PushPort/` ([`Ns`]), ignoring the
//! version (`v18`, `Forecasts/v4`), so a version bump does not silence the
//! feed. An element in no Push Port namespace is not read (counted as
//! skipped), and a root that is not a `Pport` in the core namespace is not a
//! Push Port document at all.
//!
//! **What is kept** is exactly what the JSON path keeps (see its module
//! docs): `schedule` (its locations and cancel reason), `TS` (its `Location`s
//! with arrival, departure, pass, platform and suppression), `association`
//! and `deactivated`. Attributes the shared model has no field for (`wet`,
//! `atClass`, `src`, `length`, `LateReason`) are read past. Every other child
//! of the update (`alarm`, `trainAlert`, `trainOrder`, `tsTimeOnly`,
//! `formationLoading`, ...) is skipped and counted by name in
//! [`XmlParsed::skipped`].

use std::collections::BTreeMap;

use chrono::{DateTime, NaiveDate, Utc};
use common::darwin::{
    Association, Batch, CallKey, Deactivated, Event, Platform, ScheduleCall, ScheduleFields,
    Service, StatusCall,
};
use quick_xml::NsReader;
use quick_xml::XmlVersion;
use quick_xml::events::{BytesStart, Event as Xml};
use quick_xml::name::ResolveResult;

use crate::pushport::DecodeError;

/// The deepest element nesting read. A Push Port document is under 8 deep.
const MAX_DEPTH: usize = 32;
/// The most text kept from one element (a platform or a reason code).
const MAX_TEXT: usize = 64;

/// The schedule location elements (the same set as the JSON path).
const SCHEDULE_LOCATIONS: [&str; 7] = ["OR", "OPOR", "IP", "OPIP", "PP", "DT", "OPDT"];

/// Update children that are known and not kept, counted by name. Anything
/// else is counted as `other` (a label from the sender's input must not
/// become a metric label).
const KNOWN_SKIPPED: [&str; 13] = [
    "LateReason",
    "uncertainty",
    "affectedBy",
    "alarm",
    "trainAlert",
    "trainOrder",
    "tsTimeOnly",
    "formationLoading",
    "scheduleFormations",
    "OW",
    "trackingID",
    "FailureResp",
    "serviceLoading",
];

/// What a namespace URI is, by the part after `/rtti/PushPort/`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Ns {
    /// `.../PushPort/v<N>`: the `Pport` root, `uR`, `TS`, `schedule`, ...
    Core,
    /// `.../PushPort/Schedules/v<N>`.
    Schedules,
    /// `.../PushPort/Forecasts/v<N>`: `Location`, `arr`, `plat`, ...
    Forecasts,
    /// Another Push Port namespace (formations, station messages, ...).
    Other,
    /// Not a Push Port namespace, or none.
    Foreign,
}

fn classify(resolved: &ResolveResult<'_>) -> Ns {
    let ResolveResult::Bound(ns) = resolved else {
        return Ns::Foreign;
    };
    let Ok(uri) = std::str::from_utf8(ns.as_ref()) else {
        return Ns::Foreign;
    };
    let rest = [
        "http://www.thalesgroup.com/rtti/PushPort/",
        "http://www.hitachirail.com/rtti/PushPort/",
    ]
    .iter()
    .find_map(|base| uri.strip_prefix(base));
    let Some(rest) = rest else {
        return Ns::Foreign;
    };
    let is_version = |s: &str| {
        s.strip_prefix('v')
            .is_some_and(|d| !d.is_empty() && d.bytes().all(|b| b.is_ascii_digit()))
    };
    if is_version(rest) {
        Ns::Core
    } else if rest.strip_prefix("Schedules/").is_some_and(is_version) {
        Ns::Schedules
    } else if rest.strip_prefix("Forecasts/").is_some_and(is_version) {
        Ns::Forecasts
    } else {
        Ns::Other
    }
}

/// An element's unprefixed attributes, decoded.
struct Attrs(Vec<(String, String)>);

impl Attrs {
    fn of(start: &BytesStart<'_>) -> Result<Self, DecodeError> {
        let mut out = Vec::new();
        for attribute in start.attributes() {
            let attribute = attribute.map_err(|e| DecodeError::Xml(e.to_string()))?;
            // `xmlns`, `xmlns:x` and any prefixed attribute are not data.
            if attribute.key.prefix().is_some() || attribute.key.as_ref() == b"xmlns" {
                continue;
            }
            let key = String::from_utf8_lossy(attribute.key.as_ref()).into_owned();
            let value = attribute
                .normalized_value(XmlVersion::Implicit1_0)
                .map_err(|e| DecodeError::Xml(e.to_string()))?
                .into_owned();
            out.push((key, value));
        }
        Ok(Self(out))
    }

    /// A trimmed, non-empty attribute.
    fn get(&self, key: &str) -> Option<String> {
        let value = self.0.iter().find(|(k, _)| k == key)?.1.trim();
        (!value.is_empty()).then(|| value.to_owned())
    }

    /// An XML Schema boolean: `true` or `1`.
    fn flag(&self, key: &str) -> bool {
        self.get(key)
            .is_some_and(|v| v.eq_ignore_ascii_case("true") || v == "1")
    }

    fn optional_flag(&self, key: &str) -> Option<bool> {
        self.get(key).map(|_| self.flag(key))
    }
}

/// A service's identity; `None` (the element skipped) without a RID, UID or
/// valid SSD, as in the JSON path.
fn identity(attrs: &Attrs) -> Option<(String, String, NaiveDate)> {
    Some((
        attrs.get("rid")?,
        attrs.get("uid")?,
        NaiveDate::parse_from_str(&attrs.get("ssd")?, "%Y-%m-%d").ok()?,
    ))
}

fn parse_time(value: Option<String>) -> Option<chrono::NaiveTime> {
    let raw = value?;
    chrono::NaiveTime::parse_from_str(&raw, "%H:%M:%S")
        .or_else(|_| chrono::NaiveTime::parse_from_str(&raw, "%H:%M"))
        .ok()
}

fn ssd_of_rid(rid: &str) -> Option<NaiveDate> {
    NaiveDate::parse_from_str(rid.get(..8)?, "%Y%m%d").ok()
}

fn call_key(rid: &str, attrs: &Attrs) -> Option<CallKey> {
    Some(CallKey {
        rid: rid.to_owned(),
        tiploc: attrs.get("tpl")?.to_ascii_uppercase(),
        wta: attrs.get("wta").unwrap_or_default(),
        wtd: attrs.get("wtd").unwrap_or_default(),
        wtp: attrs.get("wtp").unwrap_or_default(),
    })
}

fn event(attrs: &Attrs) -> Event {
    Event {
        et: attrs.get("et"),
        at: attrs.get("at"),
        delayed: attrs.flag("delayed"),
    }
}

/// A `plat` element: its text is the number, its attributes the flags.
fn platform(attrs: &Attrs, text: &str) -> Option<Platform> {
    let number = text.trim();
    (!number.is_empty()).then(|| Platform {
        number: number.to_owned(),
        confirmed: attrs.flag("conf"),
        suppressed: attrs.flag("platsup"),
        cis_suppressed: attrs.flag("cisPlatsup"),
        source: attrs
            .get("platsrc")
            .and_then(|s| s.chars().next())
            .filter(|c| matches!(c, 'P' | 'A' | 'M')),
    })
}

/// The service a `schedule` or `TS` element names: its rows take these.
#[derive(Clone)]
struct Ident {
    rid: String,
    ssd: NaiveDate,
}

struct ScheduleFrame {
    ident: Ident,
    uid: String,
    fields: ScheduleFields,
}

/// An `association` being read; the `main` and `assoc` children fill it.
struct AssocFrame {
    category: String,
    tiploc: Option<String>,
    cancelled: bool,
    deleted: bool,
    main: Option<Attrs>,
    assoc: Option<Attrs>,
}

/// What is open.
enum Frame {
    Pport,
    Update,
    Schedule(Box<ScheduleFrame>),
    CancelReason,
    Ts(Ident),
    Loc(Box<StatusCall>),
    Plat(Attrs),
    Suppr,
    Assoc(Box<AssocFrame>),
    /// An element that is known and has nothing more to keep; its
    /// children are read past.
    Quiet,
}

/// What a document held.
#[derive(Debug)]
pub(crate) struct XmlParsed {
    pub batch: Batch,
    /// Whether the document had a `uR` or `sR` (else it is a heartbeat).
    pub saw_update: bool,
    /// The root's `version` attribute (`18.0`), when it has one.
    pub version: Option<String>,
    /// Elements skipped, by name (`alarm`, ..., `other`), with counts.
    pub skipped: BTreeMap<&'static str, u64>,
}

struct Parser {
    ts: DateTime<Utc>,
    stack: Vec<Frame>,
    text: String,
    batch: Batch,
    saw_update: bool,
    version: Option<String>,
    skipped: BTreeMap<&'static str, u64>,
}

fn skipped_name(local: &str) -> &'static str {
    KNOWN_SKIPPED
        .iter()
        .find(|n| **n == local)
        .copied()
        .unwrap_or("other")
}

/// Counts a skipped element under its (bounded) name.
fn count_skipped(skipped: &mut BTreeMap<&'static str, u64>, local: &str) {
    *skipped.entry(skipped_name(local)).or_default() += 1;
}

impl Parser {
    /// Opens an element: returns the frame to push. What a child may be is
    /// decided by its parent's kind.
    fn open(&mut self, ns: Ns, local: &str, attrs: &Attrs) -> Frame {
        match self.stack.last() {
            Some(Frame::Pport) => self.open_in_pport(ns, local),
            Some(Frame::Update) => self.open_in_update(ns, local, attrs),
            Some(Frame::Schedule(_)) => self.open_in_schedule(ns, local, attrs),
            Some(Frame::Ts(_)) => self.open_in_ts(ns, local, attrs),
            Some(Frame::Loc(_)) => self.open_in_location(ns, local, attrs),
            Some(Frame::Assoc(_)) => self.open_in_association(ns, local, attrs),
            _ => Frame::Quiet,
        }
    }

    fn open_in_pport(&mut self, ns: Ns, local: &str) -> Frame {
        if ns == Ns::Core && matches!(local, "uR" | "sR") {
            self.saw_update = true;
            Frame::Update
        } else {
            count_skipped(&mut self.skipped, local);
            Frame::Quiet
        }
    }

    fn open_in_update(&mut self, ns: Ns, local: &str, attrs: &Attrs) -> Frame {
        let ts = self.ts;
        match (ns, local) {
            (Ns::Core | Ns::Schedules, "schedule") => match identity(attrs) {
                Some((rid, uid, ssd)) => Frame::Schedule(Box::new(ScheduleFrame {
                    ident: Ident { rid, ssd },
                    uid,
                    fields: ScheduleFields {
                        toc: attrs.get("toc"),
                        train_id: attrs.get("trainId"),
                        rsid: attrs.get("rsid"),
                        // The XSD's default is true.
                        is_passenger: Some(attrs.optional_flag("isPassengerSvc").unwrap_or(true)),
                        deleted: attrs.flag("deleted"),
                        cancel_reason: None,
                    },
                })),
                None => Frame::Quiet,
            },
            (Ns::Core, "TS") => match identity(attrs) {
                Some((rid, uid, ssd)) => {
                    self.batch.services.push(Service {
                        rid: rid.clone(),
                        uid,
                        ssd,
                        schedule: None,
                        ts,
                    });
                    Frame::Ts(Ident { rid, ssd })
                }
                None => Frame::Quiet,
            },
            (Ns::Core, "association") => Frame::Assoc(Box::new(AssocFrame {
                category: attrs
                    .get("category")
                    .unwrap_or_default()
                    .to_ascii_uppercase(),
                tiploc: attrs.get("tiploc").map(|t| t.to_ascii_uppercase()),
                cancelled: attrs.flag("isCancelled"),
                deleted: attrs.flag("isDeleted"),
                main: None,
                assoc: None,
            })),
            (Ns::Core, "deactivated") => {
                if let Some(rid) = attrs.get("rid") {
                    self.batch.deactivated.push(Deactivated { rid, ts });
                }
                Frame::Quiet
            }
            _ => {
                count_skipped(&mut self.skipped, local);
                Frame::Quiet
            }
        }
    }

    fn open_in_schedule(&mut self, ns: Ns, local: &str, attrs: &Attrs) -> Frame {
        let ts = self.ts;
        let known = matches!(ns, Ns::Core | Ns::Schedules);
        let Some(Frame::Schedule(schedule)) = self.stack.last() else {
            return Frame::Quiet;
        };
        if known && SCHEDULE_LOCATIONS.contains(&local) {
            if let Some(key) = call_key(&schedule.ident.rid, attrs) {
                self.batch.schedule_calls.push(ScheduleCall {
                    key,
                    ssd: schedule.ident.ssd,
                    pta: attrs.get("pta"),
                    ptd: attrs.get("ptd"),
                    planned_platform: attrs.get("plat"),
                    cancelled: attrs.flag("can"),
                    ts,
                });
            }
            Frame::Quiet
        } else if known && local == "cancelReason" {
            self.text.clear();
            Frame::CancelReason
        } else {
            count_skipped(&mut self.skipped, local);
            Frame::Quiet
        }
    }

    fn open_in_ts(&mut self, ns: Ns, local: &str, attrs: &Attrs) -> Frame {
        let ts = self.ts;
        let known = matches!(ns, Ns::Core | Ns::Forecasts);
        let Some(Frame::Ts(ident)) = self.stack.last() else {
            return Frame::Quiet;
        };
        if known && local == "Location" {
            match call_key(&ident.rid, attrs) {
                Some(key) => Frame::Loc(Box::new(StatusCall {
                    key,
                    ssd: ident.ssd,
                    pta: attrs.get("pta"),
                    ptd: attrs.get("ptd"),
                    platform: None,
                    arrival: None,
                    departure: None,
                    pass: None,
                    suppressed: false,
                    ts,
                })),
                None => Frame::Quiet,
            }
        } else if known && local == "LateReason" {
            Frame::Quiet
        } else {
            count_skipped(&mut self.skipped, local);
            Frame::Quiet
        }
    }

    fn open_in_location(&mut self, ns: Ns, local: &str, attrs: &Attrs) -> Frame {
        let known = matches!(ns, Ns::Core | Ns::Forecasts);
        let Some(Frame::Loc(call)) = self.stack.last_mut() else {
            return Frame::Quiet;
        };
        if !known {
            count_skipped(&mut self.skipped, local);
            return Frame::Quiet;
        }
        match local {
            "arr" => call.arrival = Some(event(attrs)),
            "dep" => call.departure = Some(event(attrs)),
            "pass" => call.pass = Some(event(attrs)),
            "plat" => {
                self.text.clear();
                return Frame::Plat(Attrs(attrs.0.clone()));
            }
            "suppr" => {
                self.text.clear();
                return Frame::Suppr;
            }
            // Read past: the shared model has no field for them.
            "length" | "falseDest" => {}
            // Counted by name (a Location-level reason or uncertainty).
            "LateReason" | "uncertainty" | "affectedBy" => {
                count_skipped(&mut self.skipped, local);
            }
            _ => count_skipped(&mut self.skipped, local),
        }
        Frame::Quiet
    }

    fn open_in_association(&mut self, ns: Ns, local: &str, attrs: &Attrs) -> Frame {
        let known = matches!(ns, Ns::Core | Ns::Schedules);
        if let Some(Frame::Assoc(assoc)) = self.stack.last_mut()
            && known
        {
            match local {
                "main" => assoc.main = Some(Attrs(attrs.0.clone())),
                "assoc" => assoc.assoc = Some(Attrs(attrs.0.clone())),
                _ => count_skipped(&mut self.skipped, local),
            }
        } else {
            count_skipped(&mut self.skipped, local);
        }
        Frame::Quiet
    }

    /// Closes an element, finishing the row it built.
    fn close(&mut self, frame: Frame) {
        let ts = self.ts;
        match frame {
            Frame::Schedule(schedule) => {
                let ScheduleFrame { ident, uid, fields } = *schedule;
                self.batch.services.push(Service {
                    rid: ident.rid,
                    uid,
                    ssd: ident.ssd,
                    schedule: Some(fields),
                    ts,
                });
            }
            Frame::CancelReason => {
                let reason = self.text.trim().to_owned();
                if let Some(Frame::Schedule(schedule)) = self.stack.last_mut() {
                    schedule.fields.cancel_reason = (!reason.is_empty()).then_some(reason);
                }
            }
            Frame::Loc(call) => self.batch.status_calls.push(*call),
            Frame::Plat(attrs) => {
                let found = platform(&attrs, &self.text);
                if let Some(Frame::Loc(call)) = self.stack.last_mut() {
                    call.platform = found;
                }
            }
            Frame::Suppr => {
                let on = crate::pushport::is_true(&self.text);
                if let Some(Frame::Loc(call)) = self.stack.last_mut() {
                    call.suppressed = on;
                }
            }
            Frame::Assoc(assoc) => {
                if let Some(row) = association(*assoc, ts) {
                    self.batch.associations.push(row);
                }
            }
            Frame::Pport | Frame::Update | Frame::Ts(_) | Frame::Quiet => {}
        }
    }

    fn push_text(&mut self, text: &str) {
        let room = MAX_TEXT.saturating_sub(self.text.len());
        self.text.extend(text.chars().take(room));
    }

    fn captures_text(&self) -> bool {
        matches!(
            self.stack.last(),
            Some(Frame::CancelReason | Frame::Plat(_) | Frame::Suppr)
        )
    }
}

fn association(assoc: AssocFrame, ts: DateTime<Utc>) -> Option<Association> {
    if !matches!(assoc.category.as_str(), "NP" | "JJ" | "VV" | "LK") {
        return None;
    }
    let (main, other) = (assoc.main?, assoc.assoc?);
    let main_rid = main.get("rid")?;
    Some(Association {
        main_ssd: ssd_of_rid(&main_rid),
        main_rid,
        assoc_rid: other.get("rid")?,
        tiploc: assoc.tiploc?,
        category: assoc.category,
        cancelled: assoc.cancelled,
        deleted: assoc.deleted,
        main_wta: parse_time(main.get("wta")),
        main_wtd: parse_time(main.get("wtd")),
        main_wtp: parse_time(main.get("wtp")),
        assoc_wta: parse_time(other.get("wta")),
        assoc_wtd: parse_time(other.get("wtd")),
        assoc_wtp: parse_time(other.get("wtp")),
        ts,
    })
}

/// Reads a Push Port XML document. `fallback_ts` (the JMS envelope's
/// publish time) is used only when the root has no valid `ts`.
pub(crate) fn parse_xml(
    xml: &[u8],
    fallback_ts: Option<DateTime<Utc>>,
) -> Result<XmlParsed, DecodeError> {
    let mut reader = NsReader::from_reader(xml);
    let mut buf = Vec::new();
    let mut parser: Option<Parser> = None;
    loop {
        buf.clear();
        let (resolved, event) = reader
            .read_resolved_event_into(&mut buf)
            .map_err(|e| DecodeError::Xml(e.to_string()))?;
        let ns = classify(&resolved);
        match event {
            Xml::Start(start) => open_element(&mut parser, &start, ns, fallback_ts, false)?,
            Xml::Empty(start) => open_element(&mut parser, &start, ns, fallback_ts, true)?,
            Xml::End(_) => {
                if let Some(p) = parser.as_mut() {
                    // `check_end_names` (the default) has matched the name.
                    if let Some(frame) = p.stack.pop() {
                        p.close(frame);
                    }
                }
            }
            Xml::Text(text) => {
                if let Some(p) = parser.as_mut().filter(|p| p.captures_text()) {
                    let text = text
                        .xml_content(XmlVersion::Implicit1_0)
                        .map_err(|e| DecodeError::Xml(e.to_string()))?;
                    p.push_text(&text);
                }
            }
            Xml::CData(data) => {
                if let Some(p) = parser.as_mut().filter(|p| p.captures_text()) {
                    let text = data.decode().map_err(|e| DecodeError::Xml(e.to_string()))?;
                    p.push_text(&text);
                }
            }
            Xml::GeneralRef(reference) => {
                if let Some(p) = parser.as_mut().filter(|p| p.captures_text()) {
                    // A character reference (`&#65;`) or one of the five
                    // predefined entities; any other (custom) entity is an
                    // error, never expanded.
                    if let Some(c) = reference
                        .resolve_char_ref()
                        .map_err(|e| DecodeError::Xml(e.to_string()))?
                    {
                        p.push_text(c.encode_utf8(&mut [0; 4]));
                    } else {
                        let name = reference
                            .decode()
                            .map_err(|e| DecodeError::Xml(e.to_string()))?;
                        let resolved = quick_xml::escape::resolve_predefined_entity(&name)
                            .ok_or_else(|| DecodeError::Xml(format!("unknown entity &{name};")))?;
                        p.push_text(resolved);
                    }
                }
            }
            Xml::DocType(_) => return Err(DecodeError::Xml("a DOCTYPE is not allowed".into())),
            Xml::Eof => {
                return match parser {
                    None => Err(DecodeError::NotPushPort),
                    Some(_) => Err(DecodeError::Xml("the document is truncated".into())),
                };
            }
            Xml::Comment(_) | Xml::Decl(_) | Xml::PI(_) => {}
        }
        // The root has closed: the document is read.
        if parser.as_ref().is_some_and(|p| p.stack.is_empty()) {
            break;
        }
        if let Some(p) = &parser
            && p.stack.len() > MAX_DEPTH
        {
            return Err(DecodeError::Xml(format!(
                "elements nested more than {MAX_DEPTH} deep"
            )));
        }
    }
    let p = parser.ok_or(DecodeError::NotPushPort)?;
    Ok(XmlParsed {
        batch: p.batch,
        saw_update: p.saw_update,
        version: p.version,
        skipped: p.skipped,
    })
}

/// Handles a start or empty tag: the root creates the parser; any other
/// element opens a frame (and an empty one closes it at once).
fn open_element(
    parser: &mut Option<Parser>,
    start: &BytesStart<'_>,
    ns: Ns,
    fallback_ts: Option<DateTime<Utc>>,
    empty: bool,
) -> Result<(), DecodeError> {
    let attrs = Attrs::of(start)?;
    let local = String::from_utf8_lossy(start.local_name().as_ref()).into_owned();
    let Some(p) = parser.as_mut() else {
        if ns != Ns::Core || local != "Pport" {
            return Err(DecodeError::NotPushPort);
        }
        let raw = attrs.get("ts");
        let ts = raw
            .as_deref()
            .and_then(|ts| DateTime::parse_from_rfc3339(ts).ok())
            .map(|ts| ts.with_timezone(&Utc))
            .or(fallback_ts)
            .ok_or(DecodeError::BadTimestamp(raw))?;
        *parser = Some(Parser {
            ts,
            stack: if empty {
                Vec::new()
            } else {
                vec![Frame::Pport]
            },
            text: String::new(),
            batch: Batch::default(),
            saw_update: false,
            version: attrs.get("version"),
            skipped: BTreeMap::new(),
        });
        return Ok(());
    };
    let frame = p.open(ns, &local, &attrs);
    if empty {
        p.close(frame);
    } else {
        p.stack.push(frame);
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn fixture(name: &str) -> Vec<u8> {
        std::fs::read(
            std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
                .join("tests/fixtures/xml")
                .join(name),
        )
        .expect("fixture")
    }

    /// Namespace declarations as the sample carries them, with the prefix
    /// the Forecasts namespace is bound to as a parameter.
    fn pport(fc: &str, body: &str) -> String {
        format!(
            "<Pport xmlns:{fc}=\"http://www.thalesgroup.com/rtti/PushPort/Forecasts/v4\" \
             xmlns:q9=\"http://www.thalesgroup.com/rtti/PushPort/Schedules/v3\" \
             xmlns=\"http://www.thalesgroup.com/rtti/PushPort/v18\" \
             ts=\"2026-12-14T09:16:19.5908715+00:00\" version=\"18.0\">{body}</Pport>",
        )
    }

    fn parse(xml: &str) -> XmlParsed {
        parse_xml(xml.as_bytes(), None).expect("parses")
    }

    fn ts() -> DateTime<Utc> {
        DateTime::parse_from_rfc3339("2026-12-14T09:16:19.5908715+00:00")
            .unwrap()
            .to_utc()
    }

    #[test]
    fn the_real_sample_gives_two_services_and_four_locations() {
        let parsed = parse_xml(&fixture("real-ts.xml"), None).expect("parses");
        assert!(parsed.saw_update);
        assert!(parsed.skipped.is_empty(), "{:?}", parsed.skipped);
        let batch = parsed.batch;
        assert_eq!(batch.services.len(), 2);
        assert_eq!(batch.services[0].rid, "202612148918459");
        assert_eq!(batch.services[0].uid, "Y18459");
        assert_eq!(batch.services[0].ts, ts());
        assert!(batch.services[0].schedule.is_none());
        assert_eq!(batch.status_calls.len(), 4);
        let call = &batch.status_calls[0];
        assert_eq!(call.key.tiploc, "QUENBRO");
        assert_eq!(
            (
                call.key.wta.as_str(),
                call.key.wtd.as_str(),
                call.key.wtp.as_str()
            ),
            ("09:06", "09:07", "")
        );
        assert_eq!(
            (call.pta.as_deref(), call.ptd.as_deref()),
            (Some("09:06"), Some("09:07"))
        );
        let arrival = call.arrival.as_ref().unwrap();
        assert_eq!(
            (arrival.at.as_deref(), arrival.et.as_deref()),
            (Some("09:14"), None)
        );
        let departure = call.departure.as_ref().unwrap();
        assert_eq!(departure.et.as_deref(), Some("09:16"));
        let platform = call.platform.as_ref().unwrap();
        assert_eq!(platform.number, "2");
        assert!(platform.confirmed && !platform.suppressed && !platform.cis_suppressed);
        assert_eq!(platform.source, Some('A'));
        // A platform with no flags, a location with an arrival forecast only.
        let second = &batch.status_calls[1];
        assert_eq!(second.key.tiploc, "SHRNSOS");
        assert_eq!(
            second.arrival.as_ref().unwrap().et.as_deref(),
            Some("09:21")
        );
        assert!(second.departure.is_none());
        let platform = second.platform.as_ref().unwrap();
        assert_eq!(platform.number, "1");
        assert!(!platform.confirmed);
        assert_eq!(platform.source, None);
        // Working times with seconds are kept as written, as on the JSON path.
        let third = &batch.status_calls[3];
        assert_eq!(third.key.wta, "09:21:30");
        assert_eq!(third.key.wtd, "09:22:30");
    }

    /// The prefixes are the sender's choice: renaming them (or making the
    /// Forecasts namespace the default) changes nothing.
    #[test]
    fn prefixes_do_not_matter_only_namespaces_do() {
        let body = |p: &str| {
            format!(
                "<uR updateOrigin=\"Darwin\"><TS rid=\"202612148918459\" uid=\"Y18459\" ssd=\"2026-12-14\">\
                 <{p}LateReason>501</{p}LateReason>\
                 <{p}Location tpl=\"QUENBRO\" wtd=\"09:07\"><{p}dep et=\"09:16\" src=\"Darwin\"/>\
                 <{p}plat platsrc=\"A\" conf=\"true\">2</{p}plat></{p}Location></TS></uR>"
            )
        };
        let a = parse(&pport("fc", &body("fc:")));
        let b = parse(&pport("zzz", &body("zzz:")));
        assert_eq!(a.batch, b.batch);
        assert_eq!(a.batch.status_calls.len(), 1);
        // Forecasts as the default namespace in the element's own scope.
        let c = parse(
            "<Pport xmlns=\"http://www.thalesgroup.com/rtti/PushPort/v18\" ts=\"2026-12-14T09:16:19.5908715+00:00\">\
             <uR><TS rid=\"202612148918459\" uid=\"Y18459\" ssd=\"2026-12-14\">\
             <Location xmlns=\"http://www.thalesgroup.com/rtti/PushPort/Forecasts/v4\" tpl=\"QUENBRO\" wtd=\"09:07\">\
             <dep et=\"09:16\" src=\"Darwin\"/><plat platsrc=\"A\" conf=\"true\">2</plat></Location></TS></uR></Pport>",
        );
        assert_eq!(a.batch, c.batch);
    }

    /// A different version number in the namespace is still Push Port.
    #[test]
    fn a_namespace_version_bump_is_still_read() {
        let xml = "<Pport xmlns=\"http://www.thalesgroup.com/rtti/PushPort/v19\" \
             xmlns:f=\"http://www.thalesgroup.com/rtti/PushPort/Forecasts/v5\" \
             ts=\"2026-12-14T09:16:19Z\"><uR><TS rid=\"202612148918459\" uid=\"Y18459\" ssd=\"2026-12-14\">\
             <f:Location tpl=\"QUENBRO\" wtd=\"09:07\"><f:plat>3</f:plat></f:Location></TS></uR></Pport>";
        assert_eq!(parse(xml).batch.status_calls.len(), 1);
    }

    #[test]
    fn the_wrong_namespace_is_not_a_push_port_document() {
        for xml in [
            "<Pport xmlns=\"http://example.com/other\" ts=\"2026-12-14T09:16:19Z\"><uR/></Pport>",
            "<Pport ts=\"2026-12-14T09:16:19Z\"><uR/></Pport>",
            "<Other xmlns=\"http://www.thalesgroup.com/rtti/PushPort/v18\" ts=\"2026-12-14T09:16:19Z\"/>",
        ] {
            assert_eq!(
                parse_xml(xml.as_bytes(), None).unwrap_err(),
                DecodeError::NotPushPort,
                "{xml}"
            );
        }
    }

    /// An element from a foreign namespace is not read even when its name is
    /// one we keep.
    #[test]
    fn a_foreign_element_with_a_kept_name_is_not_read() {
        let xml = pport(
            "fc",
            "<uR><TS rid=\"202612148918459\" uid=\"Y18459\" ssd=\"2026-12-14\">\
             <x:Location xmlns:x=\"http://example.com/other\" tpl=\"QUENBRO\" wtd=\"09:07\"/>\
             <fc:Location tpl=\"SHRNSOS\" wtd=\"09:12\"/></TS></uR>",
        );
        let parsed = parse(&xml);
        assert_eq!(parsed.batch.status_calls.len(), 1);
        assert_eq!(parsed.batch.status_calls[0].key.tiploc, "SHRNSOS");
        assert_eq!(parsed.skipped.get("other"), Some(&1));
    }

    #[test]
    fn a_schedule_gives_the_service_its_locations_and_cancel_reason() {
        let xml = pport(
            "fc",
            "<uR><schedule rid=\"202612148918459\" uid=\"Y18459\" trainId=\"2Z01\" ssd=\"2026-12-14\" \
             toc=\"NT\" rsid=\"NT999900\" isPassengerSvc=\"true\">\
             <OR tpl=\"leeds\" act=\"TB\" wtd=\"09:00\" ptd=\"09:00\"/>\
             <IP tpl=\"YORK\" wta=\"09:29:30\" wtd=\"09:31\" pta=\"09:30\" ptd=\"09:31\" can=\"true\"/>\
             <q9:PP tpl=\"COLTONJ\" wtp=\"09:40:30\"/>\
             <DT tpl=\"KNGX\" wta=\"12:00\" pta=\"12:00\"/>\
             <cancelReason tiploc=\"YORK\">104</cancelReason></schedule></uR>",
        );
        let batch = parse(&xml).batch;
        let service = &batch.services[0];
        let fields = service.schedule.as_ref().unwrap();
        assert_eq!(fields.toc.as_deref(), Some("NT"));
        assert_eq!(fields.train_id.as_deref(), Some("2Z01"));
        assert_eq!(fields.rsid.as_deref(), Some("NT999900"));
        assert_eq!(fields.is_passenger, Some(true));
        assert_eq!(fields.cancel_reason.as_deref(), Some("104"));
        assert!(!fields.deleted);
        assert_eq!(batch.schedule_calls.len(), 4);
        assert_eq!(
            batch.schedule_calls[0].key.tiploc, "LEEDS",
            "TIPLOCs are upper case"
        );
        let york = &batch.schedule_calls[1];
        assert!(york.cancelled);
        assert_eq!(york.key.wta, "09:29:30");
        assert_eq!(york.ptd.as_deref(), Some("09:31"));
        assert_eq!(batch.schedule_calls[2].key.wtp, "09:40:30");
        // The default of isPassengerSvc is true.
        let plain = parse(&pport(
            "fc",
            "<uR><schedule rid=\"202612148918459\" uid=\"Y18459\" ssd=\"2026-12-14\" deleted=\"1\"/></uR>",
        ));
        let fields = plain.batch.services[0].schedule.as_ref().unwrap();
        assert_eq!(fields.is_passenger, Some(true));
        assert!(fields.deleted);
    }

    #[test]
    fn deactivated_and_associations_are_kept() {
        let xml = pport(
            "fc",
            "<uR><deactivated rid=\"202612148918459\"/>\
             <association tiploc=\"york\" category=\"NP\" isCancelled=\"true\">\
             <main rid=\"202612148918459\" wta=\"09:30\" wtd=\"09:32:30\"/><assoc rid=\"202612148918460\" wtd=\"09:42\"/></association>\
             <association tiploc=\"YORK\" category=\"XX\"><main rid=\"202612148918459\"/><assoc rid=\"202612148918461\"/></association>\
             <association tiploc=\"YORK\" category=\"JJ\"><main rid=\"202612148918459\"/></association></uR>",
        );
        let batch = parse(&xml).batch;
        assert_eq!(batch.deactivated.len(), 1);
        assert_eq!(batch.deactivated[0].rid, "202612148918459");
        assert_eq!(
            batch.associations.len(),
            1,
            "an unknown category and a half association drop"
        );
        let np = &batch.associations[0];
        assert_eq!((np.category.as_str(), np.tiploc.as_str()), ("NP", "YORK"));
        assert!(np.cancelled && !np.deleted);
        assert_eq!(np.main_ssd, NaiveDate::from_ymd_opt(2026, 12, 14));
        assert_eq!(np.main_wta, chrono::NaiveTime::from_hms_opt(9, 30, 0));
        assert_eq!(np.main_wtd, chrono::NaiveTime::from_hms_opt(9, 32, 30));
        assert_eq!(np.assoc_wtd, chrono::NaiveTime::from_hms_opt(9, 42, 0));
    }

    #[test]
    fn platform_flags_suppression_and_passes_are_read() {
        let xml = pport(
            "fc",
            "<uR><TS rid=\"202612148918459\" uid=\"Y18459\" ssd=\"2026-12-14\">\
             <fc:Location tpl=\"YORK\" wtp=\"09:20:30\">\
             <fc:pass at=\"09:21\" delayed=\"true\"/><fc:arr delayed=\"1\" et=\"09:25\" wet=\"09:24\"/>\
             <fc:plat platsup=\"true\" cisPlatsup=\"true\" platsrc=\"M\">5</fc:plat>\
             <fc:suppr>true</fc:suppr><fc:length>8</fc:length><fc:falseDest tpl=\"X\"/></fc:Location>\
             <fc:Location tpl=\"LEEDS\" wtd=\"09:00\"><fc:plat conf=\"1\" platsrc=\"Z\"/></fc:Location></TS></uR>",
        );
        let batch = parse(&xml).batch;
        let york = &batch.status_calls[0];
        assert_eq!(york.key.wtp, "09:20:30");
        assert_eq!(york.pass.as_ref().unwrap().at.as_deref(), Some("09:21"));
        assert!(york.pass.as_ref().unwrap().delayed);
        assert!(york.arrival.as_ref().unwrap().delayed);
        let platform = york.platform.as_ref().unwrap();
        assert!(platform.suppressed && platform.cis_suppressed && !platform.confirmed);
        assert_eq!(platform.source, Some('M'));
        assert!(york.suppressed);
        // A platform with no number is none.
        assert!(batch.status_calls[1].platform.is_none());
    }

    #[test]
    fn unknown_elements_are_skipped_and_counted_by_name() {
        let xml = pport(
            "fc",
            "<uR><alarm/><alarm><deep><deeper/></deep></alarm><trainAlert/><trainOrder/><tsTimeOnly/>\
             <formationLoading/><scheduleFormations/><surprise/><another/>\
             <TS rid=\"202612148918459\" uid=\"Y18459\" ssd=\"2026-12-14\"><fc:Location tpl=\"YORK\" wtd=\"09:00\">\
             <fc:novel/></fc:Location></TS></uR>",
        );
        let parsed = parse(&xml);
        assert_eq!(
            parsed.batch.status_calls.len(),
            1,
            "the known part still reads"
        );
        let skipped: Vec<_> = parsed.skipped.iter().map(|(k, v)| (*k, *v)).collect();
        assert_eq!(
            skipped,
            vec![
                ("alarm", 2),
                ("formationLoading", 1),
                ("other", 3),
                ("scheduleFormations", 1),
                ("trainAlert", 1),
                ("trainOrder", 1),
                ("tsTimeOnly", 1),
            ]
        );
    }

    #[test]
    fn a_root_without_an_update_is_a_heartbeat_and_a_snapshot_is_an_update() {
        assert!(!parse(&pport("fc", "")).saw_update);
        assert!(!parse(&pport("fc", "<FailureResp code=\"HBOK\"/>")).saw_update);
        assert!(parse(&pport("fc", "<sR updateOrigin=\"CIS\"/>")).saw_update);
    }

    #[test]
    fn the_envelope_time_stands_in_for_a_missing_ts_only() {
        let xml = "<Pport xmlns=\"http://www.thalesgroup.com/rtti/PushPort/v18\"><uR><deactivated rid=\"x\"/></uR></Pport>";
        assert!(matches!(
            parse_xml(xml.as_bytes(), None),
            Err(DecodeError::BadTimestamp(None))
        ));
        let fallback = DateTime::from_timestamp(1_797_239_779, 0);
        let parsed = parse_xml(xml.as_bytes(), fallback).unwrap();
        assert_eq!(parsed.batch.deactivated[0].ts, fallback.unwrap());
    }

    #[test]
    fn broken_documents_are_errors_not_panics() {
        let real = fixture("real-ts.xml");
        // Cut anywhere: never a panic, always an error (not a clean parse).
        for cut in [
            20,
            300,
            1200,
            real.len() / 2,
            real.len() - 20,
            real.len() - 1,
        ] {
            assert!(parse_xml(&real[..cut], None).is_err(), "cut at {cut}");
        }
        for xml in [
            "",
            "   ",
            "just text",
            "<Pport",
            "<a><b></a></b>",
            "<?xml version=\"1.0\"?>",
            "<!DOCTYPE Pport [<!ENTITY x \"y\">]><Pport/>",
        ] {
            assert!(parse_xml(xml.as_bytes(), None).is_err(), "{xml:?}");
        }
        let mismatched = pport("fc", "<uR><TS></uR></TS>");
        assert!(matches!(
            parse_xml(mismatched.as_bytes(), None),
            Err(DecodeError::Xml(_))
        ));
        // Not UTF-8 in a captured field is an error, not a lossy read.
        let mut bad = pport(
            "fc",
            "<uR><TS rid=\"202612148918459\" uid=\"Y18459\" ssd=\"2026-12-14\"><fc:Location tpl=\"A\"><fc:plat>",
        )
        .into_bytes();
        bad.extend_from_slice(&[0xff, 0xfe]);
        bad.extend_from_slice(b"</fc:plat></fc:Location></TS></uR></Pport>");
        assert!(parse_xml(&bad, None).is_err());
    }

    #[test]
    fn deep_nesting_is_refused() {
        let deep = format!(
            "{}{}",
            "<a>".repeat(MAX_DEPTH + 10),
            "</a>".repeat(MAX_DEPTH + 10)
        );
        let xml = pport("fc", &format!("<uR>{deep}</uR>"));
        assert!(matches!(
            parse_xml(xml.as_bytes(), None),
            Err(DecodeError::Xml(_))
        ));
    }

    /// Character references and the five predefined entities are resolved
    /// in text; a custom entity is an error and a DOCTYPE is refused.
    #[test]
    fn references_in_text_are_resolved_and_custom_entities_refused() {
        let plat = |text: &str| {
            let xml = pport(
                "fc",
                &format!(
                    "<uR><TS rid=\"202612148918459\" uid=\"Y18459\" ssd=\"2026-12-14\">\
                     <fc:Location tpl=\"A\"><fc:plat>{text}</fc:plat></fc:Location></TS></uR>"
                ),
            );
            parse_xml(xml.as_bytes(), None)
                .map(|p| p.batch.status_calls[0].platform.clone().map(|pl| pl.number))
        };
        assert_eq!(plat("1&amp;2"), Ok(Some("1&2".to_owned())));
        assert_eq!(plat("1&#65;"), Ok(Some("1A".to_owned())));
        assert_eq!(plat("1&#x42;"), Ok(Some("1B".to_owned())));
        assert_eq!(plat("&lt;&gt;&quot;&apos;"), Ok(Some("<>\"'".to_owned())));
        assert!(matches!(plat("1&custom;"), Err(DecodeError::Xml(_))));
        assert!(plat("1&#xZZ;").is_err());
    }

    /// An invalid character reference is a decode error (malformed), never a
    /// panic: NUL, a surrogate, past U+10FFFF, an overflowing number, no
    /// digits.
    #[test]
    fn invalid_character_references_are_errors() {
        for reference in [
            "&#0;",
            "&#x0;",
            "&#xD800;",
            "&#xDFFF;",
            "&#x110000;",
            "&#99999999999999999999;",
            "&#xFFFFFFFFFFFFFFFFFF;",
            "&#;",
            "&#x;",
            "&;",
        ] {
            let xml = pport(
                "fc",
                &format!(
                    "<uR><TS rid=\"202612148918459\" uid=\"Y18459\" ssd=\"2026-12-14\">\
                     <fc:Location tpl=\"A\"><fc:plat>1{reference}</fc:plat></fc:Location></TS></uR>"
                ),
            );
            assert!(
                matches!(parse_xml(xml.as_bytes(), None), Err(DecodeError::Xml(_))),
                "{reference} was accepted"
            );
        }
    }

    /// Location-level reasons and uncertainty are counted by name, not as
    /// `other`.
    #[test]
    fn location_level_reasons_are_counted_by_name() {
        let xml = pport(
            "fc",
            "<uR><TS rid=\"202612148918459\" uid=\"Y18459\" ssd=\"2026-12-14\">\
             <fc:Location tpl=\"A\"><fc:LateReason>501</fc:LateReason>\
             <fc:uncertainty status=\"Delayed\"/><fc:affectedBy>x</fc:affectedBy></fc:Location></TS></uR>",
        );
        let parsed = parse(&xml);
        let skipped: Vec<_> = parsed.skipped.iter().map(|(k, v)| (*k, *v)).collect();
        assert_eq!(
            skipped,
            vec![("LateReason", 1), ("affectedBy", 1), ("uncertainty", 1)]
        );
    }

    #[test]
    fn the_root_version_is_reported() {
        assert_eq!(parse(&pport("fc", "")).version.as_deref(), Some("18.0"));
    }
}
