//! A diagnostic probe for the `plat` element of Push Port schedule
//! locations (DS-638). Remove it once the question is answered.
//!
//! `darwin_calls.planned_platform` is never populated in production
//! although `schedule` messages decode. [`crate::pushport::attr`] only
//! accepts a string, number or bool, so a `plat` rendered as an object
//! (`{"": "3", "platsup": "true"}`, as a `TS` location's is) is dropped,
//! while an absent `plat` is dropped too. Nothing stored tells the two
//! apart, so this probe counts the JSON shape of each schedule location's
//! `plat` and logs one structure-only sample per shape.
//!
//! It changes nothing the relay publishes: decoding does not read its
//! result. On by default, off with `DARWIN_PLAT_SHAPE_PROBE=false`.
//!
//! * `darwin_relay_schedule_plat_shape_total{element, shape}`: one per
//!   schedule location element examined; `element` is the location kind
//!   (`OR`, `OPOR`, `IP`, `OPIP`, `PP`, `DT`, `OPDT`).
//! * One `schedule plat shape sample` log line per process lifetime for
//!   each (`element`, `shape`) other than `absent` and `string`. Its
//!   `sample` is the `plat` value with every string replaced by `"X"`,
//!   every number by `0` and keys and nesting kept, cut at
//!   [`MAX_SAMPLE_CHARS`]. Nothing outside the `plat` value is logged.

use std::collections::HashSet;
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, Ordering};

use serde_json::Value;

use crate::metrics;

/// The longest `sample` logged, in characters.
const MAX_SAMPLE_CHARS: usize = 300;

/// Every shape [`shape`] can return. A `serde_json::Value` has no variant
/// beyond these, so there is no `other` shape to emit.
pub(crate) const SHAPES: [&str; 7] = [
    "absent", "string", "number", "bool", "object", "array", "null",
];

pub(crate) static ENABLED: AtomicBool = AtomicBool::new(false);
static SEEN: Seen = Seen::new();

/// Turns the probe on for this process.
pub(crate) fn enable() {
    ENABLED.store(true, Ordering::Relaxed);
}

/// The (element, shape) pairs a sample was already logged for.
struct Seen(Mutex<Option<HashSet<(&'static str, &'static str)>>>);

impl Seen {
    const fn new() -> Self {
        Self(Mutex::new(None))
    }

    /// True the first time `pair` is offered.
    fn first(&self, element: &'static str, shape: &'static str) -> bool {
        let Ok(mut seen) = self.0.lock() else {
            return false;
        };
        seen.get_or_insert_with(HashSet::new)
            .insert((element, shape))
    }
}

/// The JSON shape of a location's `plat` value (`None`: the key is absent).
pub(crate) fn shape(plat: Option<&Value>) -> &'static str {
    match plat {
        None => "absent",
        Some(Value::String(_)) => "string",
        Some(Value::Number(_)) => "number",
        Some(Value::Bool(_)) => "bool",
        Some(Value::Object(_)) => "object",
        Some(Value::Array(_)) => "array",
        Some(Value::Null) => "null",
    }
}

/// `value` with every string replaced by `"X"` and every number by `0`;
/// booleans, nulls, keys and nesting are kept.
fn redact(value: &Value) -> Value {
    match value {
        Value::String(_) => Value::String("X".to_owned()),
        Value::Number(_) => Value::from(0),
        Value::Array(items) => Value::Array(items.iter().map(redact).collect()),
        Value::Object(map) => Value::Object(
            map.iter()
                .map(|(key, item)| (key.clone(), redact(item)))
                .collect(),
        ),
        Value::Bool(_) | Value::Null => value.clone(),
    }
}

/// The structure-only sample of a `plat` value: [`redact`]ed JSON text cut
/// at [`MAX_SAMPLE_CHARS`] characters.
pub(crate) fn sample(plat: &Value) -> String {
    redact(plat)
        .to_string()
        .chars()
        .take(MAX_SAMPLE_CHARS)
        .collect()
}

fn observe(seen: &Seen, element: &'static str, location: &Value) -> Option<String> {
    let plat = location.get("plat");
    let shape = shape(plat);
    metrics::plat_shape(element, shape);
    let plat = plat?;
    (shape != "string" && seen.first(element, shape)).then(|| sample(plat))
}

/// Called for each schedule location element the relay reads. A no-op
/// unless enabled.
pub(crate) fn note(element: &'static str, location: &Value) {
    if !ENABLED.load(Ordering::Relaxed) {
        return;
    }
    if let Some(sample) = observe(&SEEN, element, location) {
        tracing::info!(
            element,
            shape = shape(location.get("plat")),
            sample = %sample,
            "schedule plat shape sample"
        );
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    #[test]
    fn every_json_type_has_its_shape() {
        assert_eq!(shape(None), "absent");
        assert_eq!(shape(Some(&json!("3"))), "string");
        assert_eq!(shape(Some(&json!(3))), "number");
        assert_eq!(shape(Some(&json!(true))), "bool");
        assert_eq!(shape(Some(&json!({"": "3"}))), "object");
        assert_eq!(shape(Some(&json!(["3"]))), "array");
        assert_eq!(shape(Some(&Value::Null)), "null");
        assert!(SHAPES.contains(&shape(Some(&Value::Null))));
    }

    #[test]
    fn strings_become_x_numbers_zero_and_structure_is_kept() {
        let plat = json!({"": "3", "platsup": "true", "n": 12.5, "ok": true, "none": null,
            "list": [{"a": "b"}, 7]});
        assert_eq!(
            redact(&plat),
            json!({"": "X", "platsup": "X", "n": 0, "ok": true, "none": null,
                "list": [{"a": "X"}, 0]})
        );
        let text = sample(&json!({"": "PLATFORM-9", "platsup": "true"}));
        assert!(
            !text.contains("PLATFORM") && !text.contains("true"),
            "{text}"
        );
        assert!(text.contains(r#""":"X""#), "{text}");
    }

    #[test]
    fn a_long_sample_is_cut_at_300_characters() {
        let plat = json!({"k".repeat(1000): "v"});
        assert_eq!(sample(&plat).chars().count(), MAX_SAMPLE_CHARS);
    }

    #[test]
    fn a_sample_holds_only_the_plat_value() {
        let location = json!({
            "tpl": "LEEDS", "rid": "209901018799001", "uid": "Z99001",
            "plat": {"": "3", "platsup": "true"}
        });
        let seen = Seen::new();
        let logged = observe(&seen, "OR", &location).expect("an object is sampled");
        assert_eq!(logged, r#"{"":"X","platsup":"X"}"#);
        for secret in ["LEEDS", "2099", "Z99001"] {
            assert!(!logged.contains(secret));
        }
    }

    #[test]
    fn absent_and_string_are_never_sampled() {
        let seen = Seen::new();
        assert_eq!(observe(&seen, "OR", &json!({"tpl": "A"})), None);
        assert_eq!(observe(&seen, "OR", &json!({"plat": "3"})), None);
    }

    #[test]
    fn each_element_and_shape_is_sampled_once() {
        let seen = Seen::new();
        let object = json!({"plat": {"": "3"}});
        assert!(observe(&seen, "OR", &object).is_some());
        assert!(observe(&seen, "OR", &object).is_none());
        assert!(observe(&seen, "IP", &object).is_some());
        assert!(observe(&seen, "OR", &json!({"plat": 3})).is_some());
        assert!(observe(&seen, "OR", &json!({"plat": null})).is_some());
        assert!(observe(&seen, "OR", &json!({"plat": null})).is_none());
    }
}
