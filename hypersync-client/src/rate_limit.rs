use std::sync::Mutex;
use std::time::Duration;

use tokio::sync::Notify;
use tokio::time::Instant;

/// Window-boundary jitter allowance when comparing `reset_at` deadlines from concurrent
/// responses (`x-ratelimit-reset` has 1-second granularity plus network RTT variance).
const WINDOW_JITTER: Duration = Duration::from_secs(2);

/// Rate limit information extracted from response headers.
///
/// Envoy's rate limiter returns these headers in the IETF draft format:
/// - `x-ratelimit-limit`: e.g. `"50, 50;w=60"` (total quota for the window)
/// - `x-ratelimit-remaining`: e.g. `"40"` (remaining budget in window)
/// - `x-ratelimit-reset`: e.g. `"41"` (seconds until window resets)
/// - `x-ratelimit-cost`: e.g. `"10"` (budget consumed per request)
#[derive(Debug, Clone, Default)]
pub struct RateLimitInfo {
    /// Total request quota for the current window.
    ///
    /// Parsed from `x-ratelimit-limit`. For IETF draft format like `"50, 50;w=60"`,
    /// the first integer before the comma is used.
    pub limit: Option<u64>,
    /// Remaining budget in the current window.
    ///
    /// Parsed from `x-ratelimit-remaining`. Note this is budget units, not request count.
    /// Divide by [`cost`](Self::cost) to get the number of requests remaining.
    pub remaining: Option<u64>,
    /// Seconds until the rate limit window resets.
    ///
    /// Parsed from `x-ratelimit-reset`.
    pub reset_secs: Option<u64>,
    /// Budget consumed per request.
    ///
    /// Parsed from `x-ratelimit-cost`. For example, if `limit` is 50 and `cost` is 10,
    /// you can make 5 requests per window.
    pub cost: Option<u64>,
}

impl std::fmt::Display for RateLimitInfo {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let mut parts = Vec::new();
        if let (Some(remaining), Some(limit)) = (self.remaining, self.limit) {
            let cost = self.effective_cost();
            parts.push(format!(
                "remaining={}/{} reqs",
                remaining / cost,
                limit / cost,
            ));
        } else {
            if let Some(remaining) = self.remaining {
                parts.push(format!("remaining={remaining}"));
            }
            if let Some(limit) = self.limit {
                parts.push(format!("limit={limit}"));
            }
        }
        if let Some(reset) = self.reset_secs {
            parts.push(format!("resets_in={reset}s"));
        }
        write!(f, "{}", parts.join(", "))
    }
}

impl RateLimitInfo {
    /// Extracts rate limit information from HTTP response headers.
    ///
    /// All parsing is best-effort: missing or unparseable headers become `None`.
    pub(crate) fn from_response(res: &reqwest::Response) -> Self {
        Self {
            limit: Self::parse_limit_header(res),
            remaining: Self::parse_u64_header(res, "x-ratelimit-remaining"),
            reset_secs: Self::parse_u64_header(res, "x-ratelimit-reset"),
            cost: Self::parse_u64_header(res, "x-ratelimit-cost"),
        }
    }

    /// Effective per-request cost in budget units (defaults to 1, floored at 1).
    pub(crate) fn effective_cost(&self) -> u64 {
        self.cost.unwrap_or(1).max(1)
    }

    /// Returns `true` if the remaining budget is insufficient for another request.
    pub fn is_rate_limited(&self) -> bool {
        self.remaining
            .is_some_and(|remaining| remaining < self.effective_cost())
    }

    /// Returns the suggested number of seconds to wait before making another request.
    pub fn suggested_wait_secs(&self) -> Option<u64> {
        self.reset_secs
    }

    /// Parses `x-ratelimit-limit` which uses IETF draft format: `"60, 60;w=60"`.
    /// Extracts the first integer before the comma.
    fn parse_limit_header(res: &reqwest::Response) -> Option<u64> {
        let value = res.headers().get("x-ratelimit-limit")?.to_str().ok()?;
        // Take first value before comma: "60, 60;w=60" -> "60"
        let first = value.split(',').next()?.trim();
        first.parse().ok()
    }

    /// Parses a simple u64 header value.
    fn parse_u64_header(res: &reqwest::Response, name: &str) -> Option<u64> {
        res.headers().get(name)?.to_str().ok()?.trim().parse().ok()
    }
}

fn ceil_secs(duration: Duration) -> u64 {
    duration.as_secs() + u64::from(duration.subsec_nanos() > 0)
}

#[derive(Debug)]
struct RateLimitSnapshot {
    info: RateLimitInfo,
    reset_at: Option<Instant>,
}

#[derive(Debug)]
struct TrackerState {
    snapshot: Option<RateLimitSnapshot>,
    in_flight: u64,
}

enum WaitAction {
    Sleep(RateLimitInfo, Duration),
    InFlight(Option<Instant>),
}

/// Shared rate-limit tracker across concurrent requests on a [`crate::Client`].
///
/// Tracks the most recent window's rate-limit headers while guarding against out-of-order
/// concurrent responses, computes accurate remaining reset durations, and bounds concurrent
/// in-flight requests to the remaining window budget so bursts don't overshoot into 429s.
#[derive(Debug)]
pub(crate) struct RateLimitTracker {
    state: Mutex<TrackerState>,
    notify: Notify,
}

/// RAII permit representing one in-flight request accounted against the remaining budget.
pub(crate) struct RateLimitPermit<'a> {
    tracker: &'a RateLimitTracker,
}

impl Drop for RateLimitPermit<'_> {
    fn drop(&mut self) {
        let mut state = self
            .tracker
            .state
            .lock()
            .expect("rate_limit_state mutex poisoned");
        state.in_flight = state.in_flight.saturating_sub(1);
        drop(state);
        self.tracker.notify.notify_waiters();
    }
}

impl RateLimitTracker {
    pub(crate) fn new() -> Self {
        Self {
            state: Mutex::new(TrackerState {
                snapshot: None,
                in_flight: 0,
            }),
            notify: Notify::new(),
        }
    }

    pub(crate) fn latest_info(&self) -> Option<RateLimitInfo> {
        self.state
            .lock()
            .expect("rate_limit_state mutex poisoned")
            .snapshot
            .as_ref()
            .map(|snapshot| snapshot.info.clone())
    }

    /// Records rate-limit headers for a request sent at `sent_at` and observed at `now`.
    ///
    /// `reset_at` is anchored to `sent_at` because the gateway computes `x-ratelimit-reset`
    /// when the request arrives rather than when a slow query finishes. Ignores stale
    /// out-of-order responses from an older window or with a higher `remaining` count within
    /// the same window so concurrent workers cannot clear a depleted state or poison a
    /// freshly reset window.
    pub(crate) fn observe(&self, rate_limit: &RateLimitInfo, sent_at: Instant, now: Instant) {
        if rate_limit.limit.is_none()
            && rate_limit.remaining.is_none()
            && rate_limit.reset_secs.is_none()
        {
            return;
        }
        let new_reset_at = rate_limit
            .reset_secs
            .and_then(|secs| sent_at.checked_add(Duration::from_secs(secs)));
        let mut state = self.state.lock().expect("rate_limit_state mutex poisoned");
        let accept = match &state.snapshot {
            None => true,
            Some(prev) => match (prev.reset_at, new_reset_at) {
                (Some(prev_reset), Some(new_reset)) => {
                    if now >= prev_reset {
                        // Previous window has elapsed; ignore responses whose own window
                        // has already ended.
                        new_reset > now || prev.info.remaining.is_none()
                    } else if prev_reset
                        .checked_add(WINDOW_JITTER)
                        .is_some_and(|threshold| new_reset > threshold)
                    {
                        // Before `prev_reset`, only treat a deadline jump as a new window
                        // when `remaining` actually replenished.
                        match (prev.info.remaining, rate_limit.remaining) {
                            (Some(prev_rem), Some(new_rem)) => new_rem > prev_rem,
                            _ => true,
                        }
                    } else if new_reset
                        .checked_add(WINDOW_JITTER)
                        .is_some_and(|threshold| threshold < prev_reset)
                    {
                        false
                    } else {
                        match (prev.info.remaining, rate_limit.remaining) {
                            (Some(prev_rem), Some(new_rem)) => new_rem <= prev_rem,
                            (Some(_), None) => false,
                            (None, _) => true,
                        }
                    }
                }
                (Some(prev_reset), None) if rate_limit.reset_secs.is_some() && now < prev_reset => {
                    false
                }
                _ => true,
            },
        };
        if accept {
            state.snapshot = Some(RateLimitSnapshot {
                info: rate_limit.clone(),
                reset_at: new_reset_at,
            });
            drop(state);
            self.notify.notify_waiters();
        }
    }

    /// Returns the adjusted [`RateLimitInfo`] and exact remaining [`Duration`] to wait if
    /// the current window's quota is exhausted and has not yet reset at `now`.
    pub(crate) fn proactive_wait_at(&self, now: Instant) -> Option<(RateLimitInfo, Duration)> {
        let state = self.state.lock().expect("rate_limit_state mutex poisoned");
        let snapshot = state.snapshot.as_ref()?;
        if !snapshot.info.is_rate_limited() {
            return None;
        }
        let reset_at = snapshot.reset_at?;
        let remaining_wait = reset_at.checked_duration_since(now)?;
        if remaining_wait.is_zero() {
            return None;
        }
        let mut adjusted = snapshot.info.clone();
        adjusted.reset_secs = Some(ceil_secs(remaining_wait));
        Some((adjusted, remaining_wait))
    }

    /// Waits until the current rate-limit window resets, if quota is exhausted.
    pub(crate) async fn wait_if_exhausted(&self) {
        if let Some((info, wait)) = self.proactive_wait_at(Instant::now()) {
            let secs = ceil_secs(wait);
            log::warn!(
                "rate limit exhausted ({info}), proactively waiting {secs}s for window reset. To increase your rate limits, upgrade your plan at https://envio.dev/app/api-tokens. For more info: https://docs.envio.dev/docs/HyperSync/api-tokens"
            );
            tokio::time::sleep(wait).await;
        }
    }

    /// Waits if the budget is exhausted or already covered by in-flight requests, then
    /// reserves one in-flight request permit.
    pub(crate) async fn acquire_permit(&self) -> RateLimitPermit<'_> {
        loop {
            // Register the waiter before inspecting state under the lock so a concurrent
            // permit drop or observe() cannot slip between check and await.
            let notified = self.notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();

            let action = {
                let mut state = self.state.lock().expect("rate_limit_state mutex poisoned");
                let now = Instant::now();
                let wait = match state.snapshot.as_ref() {
                    Some(snapshot) if snapshot.reset_at.is_none_or(|reset_at| now < reset_at) => {
                        let cost = snapshot.info.effective_cost();
                        match snapshot.info.remaining {
                            Some(remaining) if remaining < cost => snapshot
                                .reset_at
                                .and_then(|reset_at| reset_at.checked_duration_since(now))
                                .filter(|wait| !wait.is_zero())
                                .map(|wait| {
                                    let mut adjusted = snapshot.info.clone();
                                    adjusted.reset_secs = Some(ceil_secs(wait));
                                    WaitAction::Sleep(adjusted, wait)
                                }),
                            Some(remaining) => {
                                let remaining_reqs = remaining / cost;
                                (state.in_flight >= remaining_reqs)
                                    .then_some(WaitAction::InFlight(snapshot.reset_at))
                            }
                            None => None,
                        }
                    }
                    _ => None,
                };
                match wait {
                    Some(action) => Err(action),
                    None => {
                        state.in_flight += 1;
                        Ok(())
                    }
                }
            };

            match action {
                Ok(()) => return RateLimitPermit { tracker: self },
                Err(WaitAction::Sleep(info, wait)) => {
                    let secs = ceil_secs(wait);
                    log::warn!(
                        "rate limit exhausted ({info}), proactively waiting {secs}s for window reset. To increase your rate limits, upgrade your plan at https://envio.dev/app/api-tokens. For more info: https://docs.envio.dev/docs/HyperSync/api-tokens"
                    );
                    tokio::time::sleep(wait).await;
                }
                Err(WaitAction::InFlight(Some(reset_at))) => {
                    tokio::select! {
                        () = notified => {}
                        () = tokio::time::sleep_until(reset_at) => {}
                    }
                }
                Err(WaitAction::InFlight(None)) => {
                    notified.await;
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_is_rate_limited() {
        let info = RateLimitInfo {
            remaining: Some(0),
            ..Default::default()
        };
        assert!(info.is_rate_limited());

        let info = RateLimitInfo {
            remaining: Some(5),
            ..Default::default()
        };
        assert!(!info.is_rate_limited());

        // Remaining below per-request cost is exhausted even when > 0.
        let info = RateLimitInfo {
            remaining: Some(5),
            cost: Some(10),
            ..Default::default()
        };
        assert!(info.is_rate_limited());

        let info = RateLimitInfo {
            remaining: Some(10),
            cost: Some(10),
            ..Default::default()
        };
        assert!(!info.is_rate_limited());

        // Zero cost is clamped to 1 and does not panic.
        let info = RateLimitInfo {
            limit: Some(10),
            remaining: Some(0),
            cost: Some(0),
            ..Default::default()
        };
        assert!(info.is_rate_limited());
        assert_eq!(info.to_string(), "remaining=0/10 reqs");

        let info = RateLimitInfo::default();
        assert!(!info.is_rate_limited());
    }

    #[test]
    fn test_from_response_header_case_insensitive() {
        // Build an http::Response with mixed-case headers, then convert to reqwest::Response.
        // This confirms that HeaderMap normalizes names so our lowercase lookups match.
        let http_resp = http::Response::builder()
            .header("X-RateLimit-Remaining", "42")
            .header("X-RATELIMIT-RESET", "30")
            .header("X-Ratelimit-Limit", "100, 100;w=60")
            .header("X-Ratelimit-Cost", "10")
            .body("")
            .unwrap();
        let resp: reqwest::Response = http_resp.into();

        let info = RateLimitInfo::from_response(&resp);
        assert_eq!(info.limit, Some(100));
        assert_eq!(info.remaining, Some(42));
        assert_eq!(info.reset_secs, Some(30));
        assert_eq!(info.cost, Some(10));
    }

    #[test]
    fn test_suggested_wait_secs() {
        // Uses reset_secs
        let info = RateLimitInfo {
            reset_secs: Some(30),
            ..Default::default()
        };
        assert_eq!(info.suggested_wait_secs(), Some(30));

        // None when no info
        let info = RateLimitInfo::default();
        assert_eq!(info.suggested_wait_secs(), None);
    }

    #[test]
    fn test_display_full() {
        let info = RateLimitInfo {
            limit: Some(50),
            remaining: Some(0),
            reset_secs: Some(59),
            cost: Some(10),
        };
        assert_eq!(info.to_string(), "remaining=0/5 reqs, resets_in=59s");
    }

    #[test]
    fn test_display_partial() {
        let info = RateLimitInfo {
            remaining: Some(3),
            reset_secs: Some(30),
            ..Default::default()
        };
        assert_eq!(info.to_string(), "remaining=3, resets_in=30s");
    }

    #[test]
    fn test_display_empty() {
        let info = RateLimitInfo::default();
        assert_eq!(info.to_string(), "");
    }

    #[test]
    fn test_proactive_wait_subtracts_elapsed_time() {
        let tracker = RateLimitTracker::new();
        let t0 = Instant::now();
        tracker.observe(
            &RateLimitInfo {
                limit: Some(100),
                remaining: Some(0),
                reset_secs: Some(20),
                cost: Some(1),
            },
            t0,
            t0,
        );

        let (info, wait) = tracker
            .proactive_wait_at(t0 + Duration::from_secs(15))
            .expect("still rate limited");
        assert_eq!(wait, Duration::from_secs(5));
        assert_eq!(info.reset_secs, Some(5));

        let (info, wait) = tracker
            .proactive_wait_at(t0 + Duration::from_millis(19_400))
            .expect("sub-second remainder");
        assert_eq!(wait, Duration::from_millis(600));
        assert_eq!(info.reset_secs, Some(1));

        assert!(tracker
            .proactive_wait_at(t0 + Duration::from_secs(20))
            .is_none());
    }

    #[test]
    fn test_observe_ignores_out_of_order_and_stale_windows() {
        let tracker = RateLimitTracker::new();
        let t0 = Instant::now();

        // Request B arrives first with exhausted quota (reset at t0 + 20s).
        tracker.observe(
            &RateLimitInfo {
                limit: Some(100),
                remaining: Some(0),
                reset_secs: Some(20),
                cost: Some(1),
            },
            t0,
            t0,
        );

        // Request A from earlier in the same window arrives 100ms later with higher remaining:
        // must be ignored so it does not clear the exhausted state.
        tracker.observe(
            &RateLimitInfo {
                limit: Some(100),
                remaining: Some(5),
                reset_secs: Some(20),
                cost: Some(1),
            },
            t0,
            t0 + Duration::from_millis(100),
        );
        assert_eq!(tracker.latest_info().unwrap().remaining, Some(0));

        // Another exhausted observation later in the same window refreshes reset_secs.
        tracker.observe(
            &RateLimitInfo {
                limit: Some(100),
                remaining: Some(0),
                reset_secs: Some(15),
                cost: Some(1),
            },
            t0 + Duration::from_secs(5),
            t0 + Duration::from_secs(5),
        );
        assert_eq!(tracker.latest_info().unwrap().reset_secs, Some(15));

        // Window rolls over (reset jumps to ~t0 + 79s and remaining replenishes): accepted.
        tracker.observe(
            &RateLimitInfo {
                limit: Some(100),
                remaining: Some(99),
                reset_secs: Some(60),
                cost: Some(1),
            },
            t0 + Duration::from_secs(19),
            t0 + Duration::from_secs(19),
        );
        assert_eq!(tracker.latest_info().unwrap().remaining, Some(99));

        // Late 429 from the previous window arrives after rollover: must not poison the new window.
        tracker.observe(
            &RateLimitInfo {
                limit: Some(100),
                remaining: Some(0),
                reset_secs: Some(1),
                cost: Some(1),
            },
            t0 + Duration::from_secs(19),
            t0 + Duration::from_secs(19) + Duration::from_millis(50),
        );
        assert_eq!(tracker.latest_info().unwrap().remaining, Some(99));
    }

    #[test]
    fn test_observe_slow_earlier_response_does_not_clear_exhausted_state() {
        let tracker = RateLimitTracker::new();
        let t0 = Instant::now();

        // Window ends at t0 + 60s. Fast request sent at t0 + 4s exhausts the window.
        tracker.observe(
            &RateLimitInfo {
                limit: Some(100),
                remaining: Some(0),
                reset_secs: Some(56),
                cost: Some(1),
            },
            t0 + Duration::from_secs(4),
            t0 + Duration::from_secs(4),
        );

        // Slow request sent at t0 (gateway decided remaining=5, reset=60 at t0) finishes 5s later:
        // anchored at sent_at (t0), its deadline is t0 + 60s (same window), so it is ignored.
        tracker.observe(
            &RateLimitInfo {
                limit: Some(100),
                remaining: Some(5),
                reset_secs: Some(60),
                cost: Some(1),
            },
            t0,
            t0 + Duration::from_secs(5),
        );
        assert_eq!(tracker.latest_info().unwrap().remaining, Some(0));

        // Even if a skewed response's deadline jumps past WINDOW_JITTER before prev_reset,
        // it is ignored when `remaining` does not replenish.
        tracker.observe(
            &RateLimitInfo {
                limit: Some(100),
                remaining: Some(0),
                reset_secs: Some(60),
                cost: Some(1),
            },
            t0 + Duration::from_secs(5),
            t0 + Duration::from_secs(5),
        );
        assert_eq!(tracker.latest_info().unwrap().reset_secs, Some(56));
    }

    #[test]
    fn test_observe_overflowing_reset_secs_does_not_panic() {
        let tracker = RateLimitTracker::new();
        let t0 = Instant::now();

        // Huge reset_secs overflowing Instant::checked_add must not panic.
        tracker.observe(
            &RateLimitInfo {
                limit: Some(100),
                remaining: Some(0),
                reset_secs: Some(u64::MAX),
                cost: Some(1),
            },
            t0,
            t0,
        );
        assert!(tracker.proactive_wait_at(t0).is_none());

        // Normal observation afterwards replaces it and stays protected from subsequent huge values.
        tracker.observe(
            &RateLimitInfo {
                limit: Some(100),
                remaining: Some(0),
                reset_secs: Some(20),
                cost: Some(1),
            },
            t0,
            t0,
        );
        tracker.observe(
            &RateLimitInfo {
                limit: Some(100),
                remaining: Some(50),
                reset_secs: Some(u64::MAX),
                cost: Some(1),
            },
            t0 + Duration::from_secs(1),
            t0 + Duration::from_secs(1),
        );
        assert_eq!(tracker.latest_info().unwrap().reset_secs, Some(20));
    }

    #[tokio::test(start_paused = true)]
    async fn test_wait_if_exhausted_sleeps_only_remaining_duration() {
        let tracker = RateLimitTracker::new();
        let start = Instant::now();
        tracker.observe(
            &RateLimitInfo {
                limit: Some(100),
                remaining: Some(0),
                reset_secs: Some(20),
                cost: Some(1),
            },
            start,
            start,
        );

        // Simulate 15 seconds elapsing before another worker checks the rate limit.
        tokio::time::advance(Duration::from_secs(15)).await;
        let before_wait = Instant::now();
        tracker.wait_if_exhausted().await;
        assert_eq!(before_wait.elapsed(), Duration::from_secs(5));
    }

    #[tokio::test(start_paused = true)]
    async fn test_acquire_permit_bounds_in_flight_to_remaining_budget() {
        use std::sync::Arc;

        let tracker = Arc::new(RateLimitTracker::new());
        let t0 = Instant::now();
        tracker.observe(
            &RateLimitInfo {
                limit: Some(100),
                remaining: Some(20),
                reset_secs: Some(30),
                cost: Some(10),
            },
            t0,
            t0,
        );

        // Remaining budget is 20 with cost 10 => 2 permits available immediately.
        let p1 = tracker.acquire_permit().await;
        let p2 = tracker.acquire_permit().await;

        // A 3rd request must wait while 2 are in flight.
        let t_wait = Arc::clone(&tracker);
        let waiter = tokio::spawn(async move {
            let _p = t_wait.acquire_permit().await;
            Instant::now()
        });
        tokio::task::yield_now().await;
        assert!(!waiter.is_finished());

        // First finishes with 1 request left (1 still in flight => waiter still holds off).
        tracker.observe(
            &RateLimitInfo {
                limit: Some(100),
                remaining: Some(10),
                reset_secs: Some(29),
                cost: Some(10),
            },
            t0,
            Instant::now(),
        );
        drop(p1);
        tokio::task::yield_now().await;
        assert!(!waiter.is_finished());

        // Second finishes without depleting the remaining 10 => waiter proceeds immediately
        // without advancing paused time to the 30s reset.
        drop(p2);
        let acquired_at = waiter.await.expect("waiter acquires permit");
        assert_eq!(acquired_at, t0);
    }

    #[tokio::test(start_paused = true)]
    async fn test_acquire_permit_sleeps_until_reset_when_in_flight_depletes_budget() {
        use std::sync::Arc;

        let tracker = Arc::new(RateLimitTracker::new());
        let t0 = Instant::now();
        tracker.observe(
            &RateLimitInfo {
                limit: Some(100),
                remaining: Some(1),
                reset_secs: Some(10),
                cost: Some(1),
            },
            t0,
            t0,
        );

        let p1 = tracker.acquire_permit().await;
        let t_wait = Arc::clone(&tracker);
        let waiter = tokio::spawn(async move {
            let _p = t_wait.acquire_permit().await;
            Instant::now()
        });
        tokio::task::yield_now().await;
        assert!(!waiter.is_finished());

        // Advance 3s, then p1 finishes having exhausted the window (7s left).
        tokio::time::advance(Duration::from_secs(3)).await;
        let now = Instant::now();
        tracker.observe(
            &RateLimitInfo {
                limit: Some(100),
                remaining: Some(0),
                reset_secs: Some(7),
                cost: Some(1),
            },
            now,
            now,
        );
        drop(p1);

        let acquired_at = waiter.await.expect("waiter completes after reset");
        assert_eq!(acquired_at.duration_since(t0), Duration::from_secs(10));
    }

    #[tokio::test(start_paused = true)]
    async fn test_acquire_permit_wakes_at_window_reset_while_in_flight_still_held() {
        use std::sync::Arc;

        let tracker = Arc::new(RateLimitTracker::new());
        let t0 = Instant::now();
        tracker.observe(
            &RateLimitInfo {
                limit: Some(100),
                remaining: Some(1),
                reset_secs: Some(10),
                cost: Some(1),
            },
            t0,
            t0,
        );

        let _p1 = tracker.acquire_permit().await;
        let t_wait = Arc::clone(&tracker);
        let waiter = tokio::spawn(async move {
            let _p = t_wait.acquire_permit().await;
            Instant::now()
        });
        tokio::task::yield_now().await;
        assert!(!waiter.is_finished());

        // Even if `_p1` never finishes, the waiter wakes as soon as `reset_at` elapses.
        let acquired_at = waiter.await.expect("waiter wakes at reset");
        assert_eq!(acquired_at.duration_since(t0), Duration::from_secs(10));
    }
}
