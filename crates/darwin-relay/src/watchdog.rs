//! The stall watchdog (DS-911, docs/darwin-pushport.md "Stall watchdog").
//!
//! From 2026-12-05 to 2026-12-11 the Push Port topic went completely silent
//! (no document and no heartbeat) five times, each starting in the normal
//! nightly gap and not resuming, while the relay showed lag 0 and no
//! errors. `/livez` counts a silent topic as idle, so it passed. Whether
//! that is upstream (nothing produced) or a wedged librdkafka consumer is
//! open; this watchdog finds out. It is **off by default**.
//!
//! * `observe`: when no record of any kind (heartbeats included) has
//!   arrived for longer than the limit, log one WARN per episode with what
//!   librdkafka last reported, and set the metrics.
//! * `rebuild`: also destroy and recreate the consumer (same group, so it
//!   resumes from the committed offset; see `kafka`), at most once per
//!   interval, and report whether records resumed within
//!   [`RECOVERY_WINDOW`].
//!
//! It never fails `/livez` (a restart storm is worse); the silence age is
//! only logged. The decision ([`Params::decide`]) and the episode
//! bookkeeping ([`Tracker`]) take the time as an argument, so tests use a
//! fake clock.
//!
//! **Per topic.** With several topics (`DARWIN_TOPICS`) each has its own
//! silence clock, episodes, log lines and metrics (`topic` label), so one
//! quiet topic is seen as that and not hidden by a busy one. The consumer
//! is one client for all of them, so a rebuild is only asked for when
//! **every** topic is stalled at once: a wedged client silences them all,
//! while one topic that RDM stopped producing would otherwise have the
//! healthy topic's consumer rebuilt every interval for nothing. With one
//! topic this is the rule as it always was.

use std::collections::HashMap;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use chrono::{DateTime, NaiveTime, TimeDelta, Timelike, Utc};
use rdkafka::Statistics;
use tokio::sync::Notify;

use crate::config::Config;
use crate::metrics;

/// What the watchdog does (`DARWIN_STALL_WATCHDOG_MODE`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, clap::ValueEnum)]
pub(crate) enum Mode {
    /// Nothing: the watchdog does not run.
    Off,
    /// Log and count a stall.
    Observe,
    /// Observe, and rebuild the Kafka consumer.
    Rebuild,
}

/// After a rebuild, records must resume within this long to count as
/// recovered.
pub(crate) const RECOVERY_WINDOW: Duration = Duration::from_secs(5 * 60);
/// How often the watchdog looks.
const TICK: Duration = Duration::from_secs(15);
/// How often an ongoing stall is logged again.
const REPORT_EVERY: Duration = Duration::from_secs(10 * 60);

/// Clamps for the minute settings: one minute to one day.
const MIN_MINUTES: u64 = 1;
const MAX_MINUTES: u64 = 24 * 60;

/// Parses `HH:MM` (or `HH`) for the quiet window's ends.
pub(crate) fn parse_clock(value: &str) -> Result<NaiveTime, String> {
    let value = value.trim();
    let (hours, minutes) = value.split_once(':').unwrap_or((value, "0"));
    let hours: u32 = hours
        .parse()
        .map_err(|_| format!("{value:?} is not HH:MM"))?;
    let minutes: u32 = minutes
        .parse()
        .map_err(|_| format!("{value:?} is not HH:MM"))?;
    NaiveTime::from_hms_opt(hours, minutes, 0).ok_or_else(|| format!("{value:?} is not a time"))
}

fn minutes(value: u64) -> Duration {
    Duration::from_secs(value.clamp(MIN_MINUTES, MAX_MINUTES) * 60)
}

/// The settings, clamped.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Params {
    pub mode: Mode,
    /// Silence that is a stall.
    pub stall: Duration,
    /// The quiet window (start, end) in UTC; it may wrap midnight. `None`
    /// when start equals end.
    pub quiet: Option<(NaiveTime, NaiveTime)>,
    /// Silence that is a stall inside the quiet window; never below
    /// `stall`.
    pub quiet_limit: Duration,
    /// The least time between two rebuilds.
    pub rebuild_min_interval: Duration,
}

impl Params {
    pub(crate) fn from_config(config: &Config) -> Self {
        let stall = minutes(config.darwin_stall_minutes);
        let (start, end) = (
            config.darwin_stall_quiet_start_utc,
            config.darwin_stall_quiet_end_utc,
        );
        Self {
            mode: config.darwin_stall_watchdog_mode,
            stall,
            quiet: (start != end).then_some((start, end)),
            quiet_limit: minutes(config.darwin_stall_quiet_minutes).max(stall),
            rebuild_min_interval: minutes(config.darwin_stall_rebuild_min_interval_minutes),
        }
    }

    fn in_quiet_window(&self, now: DateTime<Utc>) -> bool {
        let Some((start, end)) = self.quiet else {
            return false;
        };
        let at = now.time().with_nanosecond(0).unwrap_or_else(|| now.time());
        if start < end {
            at >= start && at < end
        } else {
            at >= start || at < end
        }
    }

    /// The silence that counts as a stall at `now`.
    fn limit(&self, now: DateTime<Utc>) -> Duration {
        if self.in_quiet_window(now) {
            self.quiet_limit
        } else {
            self.stall
        }
    }

    /// Whether `silence` (the time since the last record of any kind) is a
    /// stall at `now`, and whether to rebuild: in `rebuild` mode only, and
    /// not within the minimum interval of the last rebuild
    /// (`since_rebuild`).
    pub(crate) fn decide(
        &self,
        silence: Duration,
        now: DateTime<Utc>,
        since_rebuild: Option<Duration>,
    ) -> Verdict {
        let stalled = self.mode != Mode::Off && silence > self.limit(now);
        let rebuild = stalled
            && self.mode == Mode::Rebuild
            && since_rebuild.is_none_or(|age| age >= self.rebuild_min_interval);
        Verdict { stalled, rebuild }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Verdict {
    pub stalled: bool,
    pub rebuild: bool,
}

/// What the loop does about one tick.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Event {
    /// A stall began: log the WARN, count `action=observe`.
    Stalled {
        silence: Duration,
        limit: Duration,
        in_quiet_window: bool,
    },
    /// Rebuild the consumer: count `action=rebuild`.
    Rebuild { silence: Duration },
    /// The stall goes on (every [`REPORT_EVERY`]).
    StillStalled { silence: Duration },
    /// Records did not resume within [`RECOVERY_WINDOW`] of a rebuild:
    /// count `unrecovered{action=rebuild}`.
    Unrecovered,
    /// A record arrived. `recovered` is the `action` to count: `rebuild`
    /// when it came within [`RECOVERY_WINDOW`] of a rebuild, `observe`
    /// when no rebuild was made (upstream resumed alone), none when it
    /// came later than that after a rebuild.
    Ended {
        recovered: Option<&'static str>,
        stalled_for: Duration,
        after_rebuild: Option<Duration>,
    },
}

#[derive(Debug)]
struct Episode {
    /// The last record's time when the episode began; a later one ends it.
    anchor: DateTime<Utc>,
    started: DateTime<Utc>,
    rebuilt_at: Option<DateTime<Utc>>,
    unrecovered_reported: bool,
    last_report: DateTime<Utc>,
}

/// Episode bookkeeping: one stall is one episode, from the tick that finds
/// it to the arrival of the next record.
#[derive(Debug)]
pub(crate) struct Tracker {
    params: Params,
    episode: Option<Episode>,
    last_rebuild: Option<DateTime<Utc>>,
}

fn to_std(delta: TimeDelta) -> Duration {
    delta.to_std().unwrap_or(Duration::ZERO)
}

impl Tracker {
    pub(crate) fn new(params: Params) -> Self {
        Self {
            params,
            episode: None,
            last_rebuild: None,
        }
    }

    /// One look at the topic. `rebuild_allowed` is false when the caller
    /// wants no rebuild for this tick (another topic is still delivering).
    pub(crate) fn tick(
        &mut self,
        now: DateTime<Utc>,
        last_record: DateTime<Utc>,
        rebuild_allowed: bool,
    ) -> Vec<Event> {
        let silence = to_std(now - last_record);
        let mut events = Vec::new();
        if let Some(episode) = &self.episode
            && last_record > episode.anchor
        {
            let after_rebuild = episode.rebuilt_at.map(|at| to_std(last_record - at));
            let recovered = match after_rebuild {
                None => Some("observe"),
                Some(after) if after <= RECOVERY_WINDOW => Some("rebuild"),
                Some(_) => None,
            };
            events.push(Event::Ended {
                recovered,
                stalled_for: to_std(last_record - episode.started),
                after_rebuild,
            });
            self.episode = None;
            return events;
        }
        let verdict =
            self.params
                .decide(silence, now, self.last_rebuild.map(|at| to_std(now - at)));
        match &mut self.episode {
            None if verdict.stalled => {
                self.episode = Some(Episode {
                    anchor: last_record,
                    started: now,
                    rebuilt_at: None,
                    unrecovered_reported: false,
                    last_report: now,
                });
                events.push(Event::Stalled {
                    silence,
                    limit: self.params.limit(now),
                    in_quiet_window: self.params.in_quiet_window(now),
                });
            }
            None => return events,
            Some(episode) => {
                if let Some(at) = episode.rebuilt_at
                    && !episode.unrecovered_reported
                    && to_std(now - at) > RECOVERY_WINDOW
                {
                    episode.unrecovered_reported = true;
                    events.push(Event::Unrecovered);
                }
                if to_std(now - episode.last_report) >= REPORT_EVERY {
                    episode.last_report = now;
                    events.push(Event::StillStalled { silence });
                }
            }
        }
        if verdict.rebuild
            && rebuild_allowed
            && let Some(episode) = &mut self.episode
        {
            episode.rebuilt_at = Some(now);
            episode.unrecovered_reported = false;
            self.last_rebuild = Some(now);
            events.push(Event::Rebuild { silence });
        }
        events
    }
}

/// Unix milliseconds of the newest record of any kind, per topic.
static LAST_RECORD_MS: Mutex<Option<HashMap<String, i64>>> = Mutex::new(None);

/// A record of any kind (heartbeats included) arrived on `topic`.
pub(crate) fn note_record(topic: &str) {
    LAST_RECORD_MS
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .get_or_insert_with(HashMap::new)
        .insert(topic.to_owned(), Utc::now().timestamp_millis());
}

/// The newest record's time on `topic`; now when it has had none (the
/// watchdog notes every topic when it starts).
fn last_record(topic: &str) -> DateTime<Utc> {
    let ms = LAST_RECORD_MS
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .as_ref()
        .and_then(|map| map.get(topic).copied());
    ms.and_then(DateTime::from_timestamp_millis)
        .unwrap_or_else(Utc::now)
}

/// The consumer's state as librdkafka last reported it (every 30 s), for
/// the stall log: is a partition assigned, are bytes arriving, how far
/// the committed offset is from the log's end.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct StatsSummary {
    pub at: DateTime<Utc>,
    pub rxmsgs: i64,
    pub group_state: String,
    pub join_state: String,
    pub assignment_size: Option<i32>,
    pub rebalance_cnt: Option<i64>,
    pub partitions: Vec<PartitionSummary>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct PartitionSummary {
    pub partition: i32,
    pub fetch_state: String,
    pub rxmsgs: u64,
    pub consumer_lag: i64,
    pub committed_offset: i64,
    pub app_offset: i64,
    pub hi_offset: i64,
    pub ls_offset: i64,
}

pub(crate) fn summarize(statistics: &Statistics, at: DateTime<Utc>) -> StatsSummary {
    let mut partitions: Vec<PartitionSummary> = statistics
        .topics
        .values()
        .flat_map(|topic| topic.partitions.values())
        // -1 is librdkafka's internal UA partition.
        .filter(|p| p.partition >= 0)
        .map(|p| PartitionSummary {
            partition: p.partition,
            fetch_state: p.fetch_state.clone(),
            rxmsgs: p.rxmsgs,
            consumer_lag: p.consumer_lag,
            committed_offset: p.committed_offset,
            app_offset: p.app_offset,
            hi_offset: p.hi_offset,
            ls_offset: p.ls_offset,
        })
        .collect();
    partitions.sort_by_key(|p| p.partition);
    StatsSummary {
        at,
        rxmsgs: statistics.rxmsgs,
        group_state: statistics
            .cgrp
            .as_ref()
            .map(|g| g.state.clone())
            .unwrap_or_default(),
        join_state: statistics
            .cgrp
            .as_ref()
            .map(|g| g.join_state.clone())
            .unwrap_or_default(),
        assignment_size: statistics.cgrp.as_ref().map(|g| g.assignment_size),
        rebalance_cnt: statistics.cgrp.as_ref().map(|g| g.rebalance_cnt),
        partitions,
    }
}

static LAST_STATS: Mutex<Option<StatsSummary>> = Mutex::new(None);

/// Keeps librdkafka's latest report for the stall log.
pub(crate) fn record_stats(statistics: &Statistics) {
    let summary = summarize(statistics, Utc::now());
    *LAST_STATS.lock().unwrap_or_else(PoisonError::into_inner) = Some(summary);
}

fn stats_text() -> String {
    match &*LAST_STATS.lock().unwrap_or_else(PoisonError::into_inner) {
        Some(stats) => format!(
            "{stats:?} (reported {}s ago)",
            (Utc::now() - stats.at).num_seconds()
        ),
        None => "none reported yet".to_owned(),
    }
}

/// Starts the watchdog when its mode is not `off`, watching each of
/// `topics`; `rebuild` is signalled to ask [`crate::kafka::KafkaSource`] for
/// a new consumer.
pub(crate) fn spawn(
    params: Params,
    topics: Vec<String>,
    rebuild: Arc<Notify>,
) -> Option<tokio::task::JoinHandle<()>> {
    if params.mode == Mode::Off {
        return None;
    }
    for topic in &topics {
        note_record(topic);
    }
    tracing::info!(
        mode = ?params.mode,
        topics = ?topics,
        stall_minutes = params.stall.as_secs() / 60,
        quiet = ?params.quiet,
        quiet_limit_minutes = params.quiet_limit.as_secs() / 60,
        rebuild_min_interval_minutes = params.rebuild_min_interval.as_secs() / 60,
        "darwin-relay: stall watchdog on"
    );
    Some(tokio::spawn(async move {
        let mut trackers: Vec<(String, Tracker)> = topics
            .into_iter()
            .map(|topic| (topic, Tracker::new(params)))
            .collect();
        let mut interval = tokio::time::interval(TICK);
        interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            interval.tick().await;
            let now = Utc::now();
            let lasts: Vec<DateTime<Utc>> = trackers
                .iter()
                .map(|(topic, _)| last_record(topic))
                .collect();
            let rebuild_allowed = lasts
                .iter()
                .all(|last| params.decide(to_std(now - *last), now, None).stalled);
            for ((topic, tracker), last) in trackers.iter_mut().zip(lasts) {
                metrics::set_silence(topic, to_std(now - last));
                for event in tracker.tick(now, last, rebuild_allowed) {
                    apply(&event, &params, topic, last, &rebuild);
                }
            }
        }
    }))
}

fn apply(event: &Event, params: &Params, topic: &str, last: DateTime<Utc>, rebuild: &Notify) {
    match event {
        Event::Stalled {
            silence,
            limit,
            in_quiet_window,
        } => {
            metrics::stall("observe", topic);
            metrics::set_stalled(topic, true);
            tracing::warn!(
                topic,
                mode = ?params.mode,
                silent_minutes = silence.as_secs() / 60,
                limit_minutes = limit.as_secs() / 60,
                in_quiet_window,
                last_record_at = %last.to_rfc3339(),
                librdkafka = %stats_text(),
                "darwin-relay: STALLED: no Kafka record of any kind (heartbeats included) \
                 for longer than the limit; /livez still passes. Upstream silence and a \
                 wedged consumer look the same from here"
            );
        }
        Event::Rebuild { silence } => {
            metrics::stall("rebuild", topic);
            tracing::warn!(
                topic,
                silent_minutes = silence.as_secs() / 60,
                librdkafka = %stats_text(),
                "darwin-relay: stalled; rebuilding the Kafka consumer (same group, resumes \
                 from the committed offset)"
            );
            rebuild.notify_one();
        }
        Event::StillStalled { silence } => {
            tracing::warn!(
                topic,
                silent_minutes = silence.as_secs() / 60,
                last_record_at = %last.to_rfc3339(),
                librdkafka = %stats_text(),
                "darwin-relay: still stalled"
            );
        }
        Event::Unrecovered => {
            metrics::stall_unrecovered("rebuild", topic);
            tracing::warn!(
                topic,
                window_minutes = RECOVERY_WINDOW.as_secs() / 60,
                librdkafka = %stats_text(),
                "darwin-relay: no record within the recovery window of the consumer rebuild"
            );
        }
        Event::Ended {
            recovered,
            stalled_for,
            after_rebuild,
        } => {
            metrics::set_stalled(topic, false);
            if let Some(action) = recovered {
                metrics::stall_recovered(action, topic);
            }
            tracing::info!(
                topic,
                stalled_minutes = stalled_for.as_secs() / 60,
                recovered_after = ?recovered,
                seconds_after_rebuild = ?after_rebuild.map(|d| d.as_secs()),
                "darwin-relay: records resumed after a stall"
            );
        }
    }
}

#[cfg(test)]
mod tests {
    use chrono::TimeZone;

    use super::*;

    fn at(h: u32, m: u32) -> DateTime<Utc> {
        Utc.with_ymd_and_hms(2026, 12, 8, h, m, 0).unwrap()
    }

    fn mins(n: u64) -> Duration {
        Duration::from_secs(n * 60)
    }

    fn params(mode: Mode) -> Params {
        Params {
            mode,
            stall: mins(20),
            quiet: Some((parse_clock("02:00").unwrap(), parse_clock("03:00").unwrap())),
            quiet_limit: mins(90),
            rebuild_min_interval: mins(60),
        }
    }

    #[test]
    fn mode_off_does_nothing() {
        let v = params(Mode::Off).decide(mins(600), at(12, 0), None);
        assert_eq!(
            v,
            Verdict {
                stalled: false,
                rebuild: false
            }
        );
    }

    #[test]
    fn silence_is_a_stall_only_past_the_limit() {
        let p = params(Mode::Observe);
        assert!(!p.decide(mins(20), at(12, 0), None).stalled);
        assert!(p.decide(mins(21), at(12, 0), None).stalled);
    }

    #[test]
    fn the_quiet_window_has_a_longer_limit() {
        let p = params(Mode::Observe);
        // The nightly gap: 40 minutes of silence at 02:40 is normal.
        assert!(!p.decide(mins(40), at(2, 40), None).stalled);
        assert!(!p.decide(mins(90), at(2, 59), None).stalled);
        assert!(p.decide(mins(91), at(2, 59), None).stalled);
        // The window is [start, end): at 03:00 the normal limit applies.
        assert!(p.decide(mins(40), at(3, 0), None).stalled);
        assert!(p.decide(mins(40), at(1, 59), None).stalled);
    }

    #[test]
    fn a_window_may_wrap_midnight() {
        let mut p = params(Mode::Observe);
        p.quiet = Some((parse_clock("23:30").unwrap(), parse_clock("00:30").unwrap()));
        assert!(p.in_quiet_window(at(23, 45)));
        assert!(p.in_quiet_window(at(0, 10)));
        assert!(!p.in_quiet_window(at(12, 0)));
        p.quiet = None;
        assert!(!p.in_quiet_window(at(23, 45)));
    }

    #[test]
    fn observe_never_rebuilds() {
        let v = params(Mode::Observe).decide(mins(600), at(12, 0), None);
        assert!(v.stalled && !v.rebuild);
    }

    #[test]
    fn rebuild_waits_out_the_minimum_interval() {
        let p = params(Mode::Rebuild);
        assert!(p.decide(mins(30), at(12, 0), None).rebuild);
        assert!(!p.decide(mins(30), at(12, 0), Some(mins(59))).rebuild);
        assert!(p.decide(mins(30), at(12, 0), Some(mins(60))).rebuild);
        // A short interval does not make a healthy feed rebuild.
        assert!(!p.decide(mins(5), at(12, 0), Some(mins(600))).rebuild);
    }

    /// A stall from 10:00 on: one WARN, one rebuild, then another rebuild
    /// only an hour later.
    #[test]
    fn rebuild_once_per_interval() {
        let mut t = Tracker::new(params(Mode::Rebuild));
        let last = at(10, 0);
        assert_eq!(t.tick(at(10, 15), last, true), vec![]);
        let events = t.tick(at(10, 21), last, true);
        assert!(matches!(events[0], Event::Stalled { .. }));
        assert!(matches!(events[1], Event::Rebuild { .. }));
        assert_eq!(events.len(), 2);
        // Within the recovery window: nothing.
        assert_eq!(t.tick(at(10, 25), last, true), vec![]);
        // Past it: reported once.
        assert_eq!(t.tick(at(10, 27), last, true), vec![Event::Unrecovered]);
        assert_eq!(t.tick(at(10, 28), last, true), vec![]);
        // 10:31 is the 10-minute report; the next rebuild is at 11:21.
        assert!(matches!(
            t.tick(at(10, 31), last, true)[..],
            [Event::StillStalled { .. }]
        ));
        let events = t.tick(at(11, 21), last, true);
        assert!(events.iter().any(|e| matches!(e, Event::Rebuild { .. })));
        assert_eq!(
            events
                .iter()
                .filter(|e| matches!(e, Event::Rebuild { .. }))
                .count(),
            1
        );
    }

    #[test]
    fn observe_logs_one_episode_and_notes_that_upstream_resumed() {
        let mut t = Tracker::new(params(Mode::Observe));
        let last = at(10, 0);
        let events = t.tick(at(10, 21), last, true);
        assert_eq!(events.len(), 1);
        assert_eq!(t.tick(at(10, 22), last, true), vec![]);
        let events = t.tick(at(10, 40), at(10, 35), true);
        assert_eq!(
            events,
            vec![Event::Ended {
                recovered: Some("observe"),
                stalled_for: mins(14),
                after_rebuild: None,
            }]
        );
        // A fresh stall is a new episode.
        assert!(matches!(
            t.tick(at(11, 0), at(10, 35), true)[..],
            [Event::Stalled { .. }]
        ));
    }

    #[test]
    fn recovery_after_a_rebuild_is_counted_only_within_the_window() {
        let mut t = Tracker::new(params(Mode::Rebuild));
        let last = at(10, 0);
        t.tick(at(10, 21), last, true);
        let events = t.tick(at(10, 24), at(10, 23), true);
        assert_eq!(
            events,
            vec![Event::Ended {
                recovered: Some("rebuild"),
                stalled_for: mins(2),
                after_rebuild: Some(mins(2)),
            }]
        );

        let mut t = Tracker::new(params(Mode::Rebuild));
        t.tick(at(10, 21), last, true);
        let events = t.tick(at(10, 40), at(10, 36), true);
        assert!(matches!(
            events[..],
            [Event::Ended {
                recovered: None,
                ..
            }]
        ));
    }

    /// The nightly gap from 02:11 is not a stall until the window ends.
    #[test]
    fn no_rebuild_inside_the_quiet_window() {
        let mut t = Tracker::new(params(Mode::Rebuild));
        assert_eq!(t.tick(at(2, 50), at(2, 11), true), vec![]);
        // At 03:00 the normal limit applies and 49 minutes is a stall.
        let events = t.tick(at(3, 0), at(2, 11), true);
        assert!(matches!(events[0], Event::Stalled { .. }));
        assert!(matches!(events[1], Event::Rebuild { .. }));
    }

    #[test]
    fn clock_times_parse() {
        assert_eq!(
            parse_clock("02:00"),
            Ok(NaiveTime::from_hms_opt(2, 0, 0).unwrap())
        );
        assert_eq!(
            parse_clock("3"),
            Ok(NaiveTime::from_hms_opt(3, 0, 0).unwrap())
        );
        assert!(parse_clock("24:00").is_err());
        assert!(parse_clock("noon").is_err());
        assert!(parse_clock("02:61").is_err());
    }

    #[test]
    fn statistics_are_summarised_for_the_log() {
        use rdkafka::statistics::{ConsumerGroup, Partition, Topic};
        let mut stats = Statistics {
            rxmsgs: 42,
            cgrp: Some(ConsumerGroup {
                state: "up".into(),
                join_state: "steady".into(),
                assignment_size: 2,
                rebalance_cnt: 3,
                ..ConsumerGroup::default()
            }),
            ..Statistics::default()
        };
        let mut topic = Topic::default();
        for (n, committed) in [(1, 90), (0, 100), (-1, -1001)] {
            topic.partitions.insert(
                n,
                Partition {
                    partition: n,
                    fetch_state: "active".into(),
                    committed_offset: committed,
                    hi_offset: 120,
                    consumer_lag: 20,
                    rxmsgs: 7,
                    ..Partition::default()
                },
            );
        }
        stats.topics.insert("t".into(), topic);
        let summary = summarize(&stats, at(10, 0));
        assert_eq!(summary.rxmsgs, 42);
        assert_eq!(summary.group_state, "up");
        assert_eq!(summary.assignment_size, Some(2));
        assert_eq!(summary.rebalance_cnt, Some(3));
        // The UA partition is left out; the rest are in order.
        let parts: Vec<(i32, i64)> = summary
            .partitions
            .iter()
            .map(|p| (p.partition, p.committed_offset))
            .collect();
        assert_eq!(parts, vec![(0, 100), (1, 90)]);
        assert_eq!(summary.partitions[0].hi_offset, 120);
        assert_eq!(summary.partitions[0].consumer_lag, 20);
    }

    /// With two topics each has its own clock, and a rebuild is asked for
    /// only when none is delivering: the live topic's records keep a dead
    /// one from having the consumer rebuilt every interval.
    #[test]
    fn a_quiet_topic_alone_is_observed_but_never_rebuilt() {
        let mut quiet = Tracker::new(params(Mode::Rebuild));
        let mut live = Tracker::new(params(Mode::Rebuild));
        let (quiet_last, live_last) = (at(10, 0), at(10, 20));
        // 10:21: the quiet topic has been silent 21 minutes, the other 1.
        let events = quiet.tick(at(10, 21), quiet_last, false);
        assert!(matches!(events[..], [Event::Stalled { .. }]), "{events:?}");
        assert_eq!(live.tick(at(10, 21), live_last, false), vec![]);
        // Hours on, still observed (reports) and never rebuilt.
        let later = quiet.tick(at(12, 21), quiet_last, false);
        assert!(
            later.iter().all(|e| !matches!(e, Event::Rebuild { .. })),
            "{later:?}"
        );
        // Once every topic is stalled the rebuild is allowed.
        let both = quiet.tick(at(12, 22), quiet_last, true);
        assert!(
            both.iter().any(|e| matches!(e, Event::Rebuild { .. })),
            "{both:?}"
        );
    }

    /// Each topic's clock is its own.
    #[test]
    fn records_are_noted_per_topic() {
        note_record("wd-a");
        std::thread::sleep(Duration::from_millis(20));
        note_record("wd-b");
        assert!(last_record("wd-b") > last_record("wd-a"));
    }
}
