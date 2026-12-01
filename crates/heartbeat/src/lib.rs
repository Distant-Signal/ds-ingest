//! The ingest services' heartbeat: one INFO line every
//! `HEARTBEAT_INTERVAL_SECS` (default 60; 0 turns it off) saying the process
//! is alive and whether it has done any work, so a stall can be told from a
//! quiet feed in the logs (docs/ingest-heartbeat.md).
//!
//! The state is a few process-wide atomics. A service calls [`record`] where
//! it already bumps its own consumed/relayed/applied counter, and
//! [`set_lag`] where it already sets its lag gauge; nothing else is kept.
//! [`spawn`] starts a tokio interval task that reads them. The line carries
//! counts and times only: no payload, no ids, nothing per item. The JSON
//! logger already adds `service`.

use std::sync::atomic::{AtomicI64, AtomicU64, Ordering};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use tokio::task::JoinHandle;

/// Default for `HEARTBEAT_INTERVAL_SECS`.
pub const DEFAULT_INTERVAL_SECS: u64 = 60;

/// Lag when none has been reported (a real lag is never negative).
const NO_LAG: i64 = -1;

/// `#[command(flatten)]` this into a service's `Config`.
#[derive(Debug, Clone, Copy, clap::Args)]
pub struct HeartbeatArgs {
    /// Seconds between heartbeat log lines; 0 turns the heartbeat off.
    #[arg(long, env = "HEARTBEAT_INTERVAL_SECS", default_value_t = DEFAULT_INTERVAL_SECS)]
    pub heartbeat_interval_secs: u64,
}

impl HeartbeatArgs {
    /// The interval, or `None` when the heartbeat is off.
    #[must_use]
    pub fn interval(&self) -> Option<Duration> {
        interval_from_secs(self.heartbeat_interval_secs)
    }
}

/// `None` for 0 (off), otherwise that many seconds.
#[must_use]
pub fn interval_from_secs(secs: u64) -> Option<Duration> {
    (secs > 0).then(|| Duration::from_secs(secs))
}

/// What the service reports; see [`record`] and [`set_lag`].
struct Activity {
    total: AtomicU64,
    /// Unix milliseconds of the last [`record`]; 0 before the first.
    last_item_ms: AtomicU64,
    lag: AtomicI64,
}

impl Activity {
    const fn new() -> Self {
        Self {
            total: AtomicU64::new(0),
            last_item_ms: AtomicU64::new(0),
            lag: AtomicI64::new(NO_LAG),
        }
    }
}

static ACTIVITY: Activity = Activity::new();

fn unix_ms() -> u64 {
    u64::try_from(
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_or(0, |d| d.as_millis()),
    )
    .unwrap_or(u64::MAX)
}

/// Counts `items` consumed, relayed or applied now. Call it beside the
/// service's own counter. `0` is not an item and changes nothing.
pub fn record(items: u64) {
    if items == 0 {
        return;
    }
    ACTIVITY.total.fetch_add(items, Ordering::Relaxed);
    ACTIVITY.last_item_ms.store(unix_ms(), Ordering::Relaxed);
}

/// Sets the lag the heartbeat reports (messages behind, summed over the
/// partitions), beside the service's own lag gauge. Negative means unknown.
pub fn set_lag(lag: i64) {
    ACTIVITY.lag.store(lag.max(NO_LAG), Ordering::Relaxed);
}

/// One heartbeat's numbers.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Beat {
    /// Seconds since [`spawn`].
    pub uptime_secs: u64,
    /// Items counted since the previous heartbeat.
    pub items_since_last: u64,
    /// Items counted since start.
    pub items_total: u64,
    /// Seconds since the last item; since start when there has been none.
    pub idle_seconds: u64,
    /// The reported lag, when the service tracks one and has reported it.
    pub lag: Option<u64>,
}

impl Beat {
    /// Builds a beat from what was read. `last_item_age` is `None` before
    /// the first item.
    #[must_use]
    pub fn build(
        uptime: Duration,
        previous_total: u64,
        total: u64,
        last_item_age: Option<Duration>,
        lag: i64,
    ) -> Self {
        Self {
            uptime_secs: uptime.as_secs(),
            items_since_last: total.saturating_sub(previous_total),
            items_total: total,
            idle_seconds: last_item_age.unwrap_or(uptime).as_secs(),
            lag: u64::try_from(lag).ok(),
        }
    }

    /// Writes the one INFO line.
    pub fn log(&self) {
        tracing::info!(
            uptime_secs = self.uptime_secs,
            items_since_last = self.items_since_last,
            items_total = self.items_total,
            idle_seconds = self.idle_seconds,
            lag = self.lag,
            "heartbeat"
        );
    }
}

/// Reads the shared state into a [`Beat`].
fn read(started: Instant, previous_total: u64) -> Beat {
    let total = ACTIVITY.total.load(Ordering::Relaxed);
    let last_ms = ACTIVITY.last_item_ms.load(Ordering::Relaxed);
    let age = (last_ms != 0).then(|| Duration::from_millis(unix_ms().saturating_sub(last_ms)));
    Beat::build(
        started.elapsed(),
        previous_total,
        total,
        age,
        ACTIVITY.lag.load(Ordering::Relaxed),
    )
}

/// Stops the heartbeat task when dropped (the service is shutting down).
#[derive(Debug)]
pub struct Heartbeat(Option<JoinHandle<()>>);

impl Drop for Heartbeat {
    fn drop(&mut self) {
        if let Some(task) = self.0.take() {
            task.abort();
        }
    }
}

/// Starts the heartbeat task on the current tokio runtime; hold the result
/// for the life of the service. `None` for `interval` starts nothing.
pub fn spawn(interval: Option<Duration>) -> Heartbeat {
    let Some(interval) = interval else {
        return Heartbeat(None);
    };
    let started = Instant::now();
    Heartbeat(Some(tokio::spawn(async move {
        let mut ticker = tokio::time::interval(interval);
        ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        // The first tick is immediate; skip it so the first line is one
        // interval in.
        ticker.tick().await;
        let mut previous_total = 0;
        loop {
            ticker.tick().await;
            let beat = read(started, previous_total);
            previous_total = beat.items_total;
            beat.log();
        }
    })))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn zero_seconds_turns_the_heartbeat_off() {
        assert_eq!(interval_from_secs(0), None);
        assert_eq!(interval_from_secs(60), Some(Duration::from_secs(60)));
        assert!(
            HeartbeatArgs {
                heartbeat_interval_secs: 0
            }
            .interval()
            .is_none()
        );
    }

    #[test]
    fn the_default_is_a_minute() {
        assert_eq!(DEFAULT_INTERVAL_SECS, 60);
    }

    #[test]
    fn a_busy_beat_reports_the_interval_and_the_total() {
        let beat = Beat::build(
            Duration::from_secs(185),
            100,
            140,
            Some(Duration::from_millis(2_900)),
            12,
        );
        assert_eq!(
            beat,
            Beat {
                uptime_secs: 185,
                items_since_last: 40,
                items_total: 140,
                idle_seconds: 2,
                lag: Some(12),
            }
        );
    }

    #[test]
    fn no_activity_reports_idle_since_start() {
        let beat = Beat::build(Duration::from_secs(60), 0, 0, None, -1);
        assert_eq!(beat.items_since_last, 0);
        assert_eq!(beat.items_total, 0);
        assert_eq!(beat.idle_seconds, 60);
        assert_eq!(beat.lag, None);
    }

    #[test]
    fn a_stall_after_work_shows_in_idle_seconds() {
        let beat = Beat::build(
            Duration::from_secs(900),
            500,
            500,
            Some(Duration::from_secs(840)),
            0,
        );
        assert_eq!(beat.items_since_last, 0);
        assert_eq!(beat.idle_seconds, 840);
        assert_eq!(beat.lag, Some(0));
    }

    #[test]
    fn a_total_that_went_backwards_does_not_underflow() {
        assert_eq!(
            Beat::build(Duration::ZERO, 9, 3, None, -1).items_since_last,
            0
        );
    }

    #[test]
    fn record_and_lag_feed_the_next_read() {
        // The only test touching the process-wide state.
        let before = ACTIVITY.total.load(Ordering::Relaxed);
        record(0);
        assert_eq!(ACTIVITY.total.load(Ordering::Relaxed), before);
        record(3);
        set_lag(7);
        let beat = read(Instant::now(), before);
        assert_eq!(beat.items_since_last, 3);
        assert!(beat.idle_seconds <= 1);
        assert_eq!(beat.lag, Some(7));
        set_lag(-5);
        assert_eq!(read(Instant::now(), 0).lag, None);
    }

    #[tokio::test(start_paused = true)]
    async fn a_disabled_heartbeat_starts_no_task_and_an_enabled_one_stops_on_drop() {
        let off = spawn(None);
        assert!(off.0.is_none());
        let on = spawn(Some(Duration::from_secs(60)));
        tokio::time::sleep(Duration::from_secs(61)).await;
        let handle = on.0.as_ref().map(JoinHandle::abort_handle);
        assert!(handle.as_ref().is_some_and(|h| !h.is_finished()));
        drop(on);
        tokio::task::yield_now().await;
        assert!(handle.is_some_and(|h| h.is_finished()));
    }
}
