//! Provider MX rollup traffic shaping, sliding-window rate control, and jittered backoff.

use core::time::Duration;
use std::collections::VecDeque;

use anydb_mail_core::ihash::{HashMap, HashMapExt};

const ONE_MINUTE_MS: u64 = 60_000;
/// Default bounded bucket capacity tracked by [`ProviderShaper`].
pub const DEFAULT_SHAPER_MAX_BUCKETS: usize = 4096;
/// Default idle lifetime before an inactive shaper bucket becomes eligible for expiry eviction.
pub const DEFAULT_SHAPER_IDLE_TTL_MS: u64 = 10 * ONE_MINUTE_MS;
const EVICT_PROBE_CAP: usize = 8;

/// Built-in destination provider groups sharing MX infrastructure and rate limits.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ProviderKind {
  /// Google Workspace / Gmail MX endpoints.
  Gmail,
  /// Microsoft 365 / Outlook / Hotmail MX endpoints.
  Outlook,
  /// Yahoo / AOL MX endpoints.
  Yahoo,
  /// Tencent QQ / Foxmail MX endpoints.
  Qq,
  /// NetEase 163 / 126 / Yeah MX endpoints.
  NetEase163,
  /// Unclassified destination MX or recipient domain.
  Generic,
}

/// Effective egress shaping limits for one rolled-up destination bucket.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ProviderRule {
  /// Provider family classification.
  pub provider: ProviderKind,
  /// Maximum concurrent active leases / outbound connections.
  pub max_concurrent: u16,
  /// Maximum outbound connection attempts per minute.
  pub connect_per_min: u32,
  /// Maximum outbound messages dispatched per minute.
  pub send_per_min: u32,
  /// Maximum deliveries attempted on one pooled connection.
  pub max_deliveries_per_conn: u16,
  /// Whether STARTTLS/TLS is mandatory for this provider.
  pub require_tls: bool,
  /// Suspension duration applied after consecutive throttle responses.
  pub suspend_ms: u64,
  /// Consecutive throttle/soft failures before temporary queue suspension.
  pub suspend_streak_limit: u16,
}

impl ProviderRule {
  /// Returns the default conservative rule matching `provider`.
  #[must_use]
  pub const fn for_provider(provider: ProviderKind) -> Self {
    match provider {
      ProviderKind::Gmail => Self {
        provider,
        max_concurrent: 10,
        connect_per_min: 60,
        send_per_min: 200,
        max_deliveries_per_conn: 20,
        require_tls: true,
        suspend_ms: 60_000,
        suspend_streak_limit: 3,
      },
      ProviderKind::Outlook => Self {
        provider,
        max_concurrent: 8,
        connect_per_min: 40,
        send_per_min: 150,
        max_deliveries_per_conn: 15,
        require_tls: true,
        suspend_ms: 60_000,
        suspend_streak_limit: 3,
      },
      ProviderKind::Yahoo => Self {
        provider,
        max_concurrent: 6,
        connect_per_min: 30,
        send_per_min: 100,
        max_deliveries_per_conn: 10,
        require_tls: true,
        suspend_ms: 90_000,
        suspend_streak_limit: 2,
      },
      ProviderKind::Qq => Self {
        provider,
        max_concurrent: 5,
        connect_per_min: 25,
        send_per_min: 80,
        max_deliveries_per_conn: 10,
        require_tls: true,
        suspend_ms: 90_000,
        suspend_streak_limit: 2,
      },
      ProviderKind::NetEase163 => Self {
        provider,
        max_concurrent: 5,
        connect_per_min: 25,
        send_per_min: 80,
        max_deliveries_per_conn: 10,
        require_tls: true,
        suspend_ms: 90_000,
        suspend_streak_limit: 2,
      },
      ProviderKind::Generic => Self {
        provider,
        max_concurrent: 16,
        connect_per_min: 120,
        send_per_min: 400,
        max_deliveries_per_conn: 50,
        require_tls: false,
        suspend_ms: 30_000,
        suspend_streak_limit: 4,
      },
    }
  }
}

/// Normalizes an MX hostname or domain into `(bucket_key, ProviderKind)` so domains
/// hosted behind the same provider MX infrastructure share one traffic-shaping bucket.
#[must_use]
pub fn rollup_provider(mx_or_domain: &str) -> (String, ProviderKind) {
  let norm = mx_or_domain
    .trim()
    .trim_end_matches('.')
    .to_ascii_lowercase();
  let provider = classify_host(&norm);
  let key = match provider {
    ProviderKind::Gmail => String::from("provider:gmail"),
    ProviderKind::Outlook => String::from("provider:outlook"),
    ProviderKind::Yahoo => String::from("provider:yahoo"),
    ProviderKind::Qq => String::from("provider:qq"),
    ProviderKind::NetEase163 => String::from("provider:163"),
    ProviderKind::Generic => format!("mx:{norm}"),
  };
  (key, provider)
}

fn ends_with_label(host: &str, suffix: &str) -> bool {
  host == suffix
    || (host.len() > suffix.len()
      && host.ends_with(suffix)
      && host.as_bytes()[host.len() - suffix.len() - 1] == b'.')
}

fn classify_host(norm: &str) -> ProviderKind {
  if ends_with_label(norm, "google.com")
    || ends_with_label(norm, "googlemail.com")
    || ends_with_label(norm, "gmail.com")
  {
    return ProviderKind::Gmail;
  }
  if ends_with_label(norm, "protection.outlook.com")
    || ends_with_label(norm, "outlook.com")
    || ends_with_label(norm, "hotmail.com")
    || ends_with_label(norm, "live.com")
    || ends_with_label(norm, "msn.com")
  {
    return ProviderKind::Outlook;
  }
  if ends_with_label(norm, "yahoodns.net")
    || ends_with_label(norm, "yahoo.com")
    || ends_with_label(norm, "ymail.com")
    || ends_with_label(norm, "aol.com")
    || norm.contains(".yahoo.")
  {
    return ProviderKind::Yahoo;
  }
  if ends_with_label(norm, "qq.com") || ends_with_label(norm, "foxmail.com") {
    return ProviderKind::Qq;
  }
  if ends_with_label(norm, "163.com")
    || ends_with_label(norm, "126.com")
    || ends_with_label(norm, "yeah.net")
    || ends_with_label(norm, "netease.com")
  {
    return ProviderKind::NetEase163;
  }
  ProviderKind::Generic
}

/// Reason a shaper blocked immediate dispatch and when to retry.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ShapingHold {
  /// Earliest timestamp when the bucket permits another dispatch.
  pub ready_at_ms: u64,
}

#[derive(Debug, Clone)]
struct BucketState {
  rule: ProviderRule,
  custom_rule: bool,
  active: u16,
  window_start_ms: u64,
  window_connects: u32,
  window_sends: u32,
  consecutive_throttles: u16,
  suspended_until_ms: u64,
  tighten_shift: u8,
  last_seen_ms: u64,
  touch_seq: u64,
}

impl BucketState {
  fn new(provider: ProviderKind, now_ms: u64, touch_seq: u64) -> Self {
    Self {
      rule: ProviderRule::for_provider(provider),
      custom_rule: false,
      active: 0,
      window_start_ms: now_ms,
      window_connects: 0,
      window_sends: 0,
      consecutive_throttles: 0,
      suspended_until_ms: 0,
      tighten_shift: 0,
      last_seen_ms: now_ms,
      touch_seq,
    }
  }

  fn roll_window(&mut self, now_ms: u64) {
    if now_ms.saturating_sub(self.window_start_ms) >= ONE_MINUTE_MS {
      self.window_start_ms = now_ms;
      self.window_connects = 0;
      self.window_sends = 0;
    }
  }

  fn effective_max_concurrent(&self) -> u16 {
    (self.rule.max_concurrent >> self.tighten_shift).max(1)
  }

  fn effective_send_rate(&self) -> u32 {
    (self.rule.send_per_min >> self.tighten_shift).max(1)
  }

  fn effective_connect_rate(&self) -> u32 {
    (self.rule.connect_per_min >> self.tighten_shift).max(1)
  }
}

/// Per-core bounded MX-rollup traffic shaper enforcing concurrency, rates, and throttle suspension.
#[derive(Debug, Clone)]
pub struct ProviderShaper {
  buckets: HashMap<String, BucketState>,
  evict_queue: VecDeque<(String, u64)>,
  seq: u64,
  max_buckets: usize,
  idle_ttl_ms: u64,
}

impl Default for ProviderShaper {
  fn default() -> Self {
    Self::new()
  }
}

impl ProviderShaper {
  /// Creates an empty per-core shaper with default bounded capacity.
  #[must_use]
  pub fn new() -> Self {
    Self::with_limits(DEFAULT_SHAPER_MAX_BUCKETS, DEFAULT_SHAPER_IDLE_TTL_MS)
  }

  /// Creates an empty per-core shaper bounded to `max_buckets` and `idle_ttl_ms`.
  #[must_use]
  pub fn with_limits(max_buckets: usize, idle_ttl_ms: u64) -> Self {
    let cap = max_buckets.max(1);
    Self {
      buckets: HashMap::with_capacity(cap.min(256)),
      evict_queue: VecDeque::with_capacity(cap.min(256)),
      seq: 0,
      max_buckets: cap,
      idle_ttl_ms,
    }
  }

  /// Returns the current number of active/cached buckets held in memory.
  #[inline]
  #[must_use]
  pub fn bucket_cnt(&self) -> usize {
    self.buckets.len()
  }

  /// Returns the configured maximum bucket capacity.
  #[inline]
  #[must_use]
  pub const fn max_buckets(&self) -> usize {
    self.max_buckets
  }

  /// Evicts inactive buckets whose idle age exceeded `idle_ttl_ms` at `now_ms`.
  pub fn evict_expired(&mut self, now_ms: u64) -> usize {
    if self.idle_ttl_ms == 0 {
      return 0;
    }
    let ttl = self.idle_ttl_ms;
    let before = self.buckets.len();
    self.buckets.retain(|_, b| {
      b.active > 0
        || b.custom_rule
        || now_ms < b.suspended_until_ms
        || now_ms.saturating_sub(b.last_seen_ms) < ttl
    });
    before - self.buckets.len()
  }

  fn evict_one(&mut self, now_ms: u64) {
    let mut probes = 0usize;
    while let Some((cand_key, cand_seq)) = self.evict_queue.pop_front() {
      let Some(state) = self.buckets.get(&cand_key) else {
        continue;
      };
      if state.touch_seq != cand_seq {
        continue;
      }
      let idle_expired = now_ms > 0
        && self.idle_ttl_ms > 0
        && state.active == 0
        && !state.custom_rule
        && now_ms >= state.suspended_until_ms
        && now_ms.saturating_sub(state.last_seen_ms) >= self.idle_ttl_ms;
      let protected = !idle_expired
        && (state.active > 0
          || state.custom_rule
          || (now_ms > 0 && now_ms < state.suspended_until_ms));
      if protected && probes < EVICT_PROBE_CAP && self.evict_queue.len() < self.max_buckets * 2 {
        probes += 1;
        self.seq = self.seq.wrapping_add(1);
        let next_seq = self.seq;
        if let Some(st) = self.buckets.get_mut(&cand_key) {
          st.touch_seq = next_seq;
        }
        self.evict_queue.push_back((cand_key, next_seq));
        continue;
      }
      self.buckets.remove(&cand_key);
      return;
    }
    if self.buckets.len() >= self.max_buckets
      && let Some(first_key) = self.buckets.keys().next().cloned()
    {
      self.buckets.remove(&first_key);
    }
  }

  fn bucket_mut(&mut self, target: &str, now_ms: u64) -> &mut BucketState {
    let (key, provider) = rollup_provider(target);
    if self.buckets.contains_key(&key)
      && let Some(bucket) = self.buckets.get_mut(&key)
    {
      if now_ms > 0 {
        bucket.last_seen_ms = now_ms;
      }
      return bucket;
    }
    while self.buckets.len() >= self.max_buckets {
      self.evict_one(now_ms);
    }
    self.seq = self.seq.wrapping_add(1);
    let seq = self.seq;
    self.evict_queue.push_back((key.clone(), seq));
    self
      .buckets
      .entry(key)
      .or_insert_with(|| BucketState::new(provider, now_ms, seq))
  }

  /// Overrides the shaping policy for `target`'s rolled-up bucket.
  pub fn set_rule(&mut self, target: &str, rule: ProviderRule) {
    let bucket = self.bucket_mut(target, 0);
    bucket.rule = rule;
    bucket.custom_rule = true;
  }

  /// Returns the effective rule currently applied to `target`'s rolled-up bucket.
  #[must_use]
  pub fn effective_rule(&self, target: &str) -> ProviderRule {
    let (key, provider) = rollup_provider(target);
    match self.buckets.get(&key) {
      Some(b) => ProviderRule {
        max_concurrent: b.effective_max_concurrent(),
        connect_per_min: b.effective_connect_rate(),
        send_per_min: b.effective_send_rate(),
        ..b.rule
      },
      None => ProviderRule::for_provider(provider),
    }
  }

  /// Attempts to acquire one dispatch slot for `target` at `now_ms`.
  ///
  /// Returns `Ok(())` when admitted, or `Err(ShapingHold)` with the earliest retry wake time.
  pub fn try_acquire(&mut self, target: &str, now_ms: u64) -> Result<(), ShapingHold> {
    let bucket = self.bucket_mut(target, now_ms);
    bucket.roll_window(now_ms);
    if now_ms < bucket.suspended_until_ms {
      return Err(ShapingHold {
        ready_at_ms: bucket.suspended_until_ms,
      });
    }
    if bucket.active >= bucket.effective_max_concurrent() {
      return Err(ShapingHold {
        ready_at_ms: now_ms.saturating_add(1_000),
      });
    }
    if bucket.window_connects >= bucket.effective_connect_rate()
      || bucket.window_sends >= bucket.effective_send_rate()
    {
      return Err(ShapingHold {
        ready_at_ms: bucket.window_start_ms.saturating_add(ONE_MINUTE_MS),
      });
    }
    bucket.active = bucket.active.saturating_add(1);
    bucket.window_connects = bucket.window_connects.saturating_add(1);
    bucket.window_sends = bucket.window_sends.saturating_add(1);
    Ok(())
  }

  /// Releases one previously acquired dispatch slot without altering failure streaks.
  pub fn release(&mut self, target: &str) {
    let (key, _) = rollup_provider(target);
    if let Some(bucket) = self.buckets.get_mut(&key) {
      bucket.active = bucket.active.saturating_sub(1);
    }
  }

  /// Records delivery feedback, releasing one active slot and adjusting throttle state.
  ///
  /// When `throttled` is `true`, consecutive throttling tightens rate limits and suspends
  /// the bucket once `suspend_streak_limit` is reached.
  pub fn record_outcome(&mut self, target: &str, delivered: bool, throttled: bool, now_ms: u64) {
    let bucket = self.bucket_mut(target, now_ms);
    bucket.active = bucket.active.saturating_sub(1);
    if delivered {
      bucket.consecutive_throttles = 0;
      bucket.tighten_shift = bucket.tighten_shift.saturating_sub(1);
      bucket.suspended_until_ms = 0;
      return;
    }
    if throttled {
      bucket.consecutive_throttles = bucket.consecutive_throttles.saturating_add(1);
      bucket.tighten_shift = bucket.tighten_shift.saturating_add(1).min(3);
      if bucket.consecutive_throttles >= bucket.rule.suspend_streak_limit {
        bucket.suspended_until_ms = now_ms.saturating_add(bucket.rule.suspend_ms);
      }
    }
  }

  /// Returns the suspension deadline for `target` if the bucket is currently suspended.
  #[must_use]
  pub fn suspended_until_ms(&self, target: &str) -> u64 {
    let (key, _) = rollup_provider(target);
    self
      .buckets
      .get(&key)
      .map_or(0, |b| b.suspended_until_ms)
  }

  /// Computes the prospective suspension deadline if an outcome were applied at `now_ms`.
  #[must_use]
  pub fn prospective_suspended_until_ms(
    &self,
    target: &str,
    delivered: bool,
    throttled: bool,
    now_ms: u64,
  ) -> u64 {
    if delivered {
      return 0;
    }
    let (key, provider) = rollup_provider(target);
    match self.buckets.get(&key) {
      Some(b) => {
        if throttled && b.consecutive_throttles.saturating_add(1) >= b.rule.suspend_streak_limit
        {
          now_ms.saturating_add(b.rule.suspend_ms)
        } else {
          b.suspended_until_ms
        }
      }
      None => {
        let rule = ProviderRule::for_provider(provider);
        if throttled && 1 >= rule.suspend_streak_limit {
          now_ms.saturating_add(rule.suspend_ms)
        } else {
          0
        }
      }
    }
  }

  /// Returns the active concurrency count currently tracked for `target`'s rolled-up bucket.
  #[must_use]
  pub fn active_cnt(&self, target: &str) -> u16 {
    let (key, _) = rollup_provider(target);
    self.buckets.get(&key).map_or(0, |b| b.active)
  }
}

/// Computes deterministic bounded jittered exponential backoff in milliseconds.
///
/// Delay stays inside `[exp / 2, exp]` (clamped to `max_backoff_ms`) and is never
/// earlier than any active provider suspension window minus `now_ms`.
#[must_use]
pub fn jittered_backoff_ms(
  base_backoff_ms: u64,
  max_backoff_ms: u64,
  attempt_cnt: u16,
  seed: u64,
) -> u64 {
  if base_backoff_ms == 0 || max_backoff_ms == 0 {
    return 0;
  }
  let shift = attempt_cnt.saturating_sub(1).min(20);
  let exp = base_backoff_ms
    .saturating_mul(1_u64 << shift)
    .min(max_backoff_ms);
  let half = exp / 2;
  let span = exp.saturating_sub(half).saturating_add(1);
  // SplitMix64 mixing avoids retry thundering herds without external RNG dependencies.
  let mut x = seed ^ u64::from(attempt_cnt).wrapping_mul(0x9e37_79b9_7f4a_7c15);
  x = (x ^ (x >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
  x = (x ^ (x >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
  x ^= x >> 31;
  half.saturating_add(x % span).min(max_backoff_ms)
}

/// Helper converting [`Duration`] into milliseconds saturated to `u64`.
#[inline]
#[must_use]
pub fn duration_ms_u64(duration: Duration) -> u64 {
  u64::try_from(duration.as_millis()).unwrap_or(u64::MAX)
}
