//! Keyed sliding-window rate limiting.
//!
//! Each key tracks at most `limit` timestamps using inline storage for small
//! bursts and promoting to a heap queue only when a single key exceeds the
//! inline threshold. Total tracked keys are bounded by `max_keys` with O(1) LRU
//! eviction so high-cardinality key floods cannot grow memory without bound.

use core::{borrow::Borrow, hash::Hash, time::Duration};
use std::collections::VecDeque;

use crate::lru_slot::LruSlotMap;

/// Default upper bound on concurrently tracked keys when callers use `new`.
pub const DEFAULT_MAX_KEYS: usize = 65_536;

/// Maximum timestamps kept inline inside each key slot before heap promotion.
const INLINE_STAMP_CAP: usize = 16;

/// Maximum initial heap queue capacity when a slot promotes beyond inline size.
const INIT_QUEUE_CAP: usize = 64;

/// Sliding-window limiter keyed by any hashable identity.
#[derive(Debug)]
pub struct WindowRateLimiter<K> {
  limit: u32,
  window_ns: u64,
  entries: LruSlotMap<K, StampWindow>,
  swept_ns: Option<u64>,
}

#[derive(Debug)]
enum StampWindow {
  Inline {
    buf: [u64; INLINE_STAMP_CAP],
    head: u8,
    len: u8,
  },
  Heap(VecDeque<u64>),
}

impl StampWindow {
  #[inline]
  fn new(now_ns: u64) -> Self {
    let mut buf = [0_u64; INLINE_STAMP_CAP];
    buf[0] = now_ns;
    Self::Inline {
      buf,
      head: 0,
      len: 1,
    }
  }

  #[inline]
  fn len(&self) -> usize {
    match self {
      Self::Inline { len, .. } => *len as usize,
      Self::Heap(queue) => queue.len(),
    }
  }

  #[inline]
  fn is_empty(&self) -> bool {
    self.len() == 0
  }

  #[inline]
  fn expire(&mut self, now_ns: u64, window_ns: u64) {
    match self {
      Self::Inline { buf, head, len } => {
        while *len > 0 {
          let idx = *head as usize;
          if now_ns.saturating_sub(buf[idx]) >= window_ns {
            *head = ((idx + 1) % INLINE_STAMP_CAP) as u8;
            *len -= 1;
          } else {
            break;
          }
        }
      }
      Self::Heap(queue) => {
        while queue
          .front()
          .is_some_and(|stamp| now_ns.saturating_sub(*stamp) >= window_ns)
        {
          queue.pop_front();
        }
      }
    }
  }

  #[inline]
  fn push(&mut self, limit: usize, window_ns: u64, now_ns: u64) -> bool {
    self.push_n(limit, window_ns, now_ns, 1) > 0
  }

  #[inline]
  fn push_n(&mut self, limit: usize, window_ns: u64, now_ns: u64, count: usize) -> usize {
    if count == 0 {
      return 0;
    }
    self.expire(now_ns, window_ns);
    let room = limit.saturating_sub(self.len());
    let add = count.min(room);
    if add == 0 {
      return 0;
    }
    match self {
      Self::Inline { buf, head, len } => {
        let mut remaining = add;
        let used = *len as usize;
        let take = remaining.min(INLINE_STAMP_CAP - used);
        let start = *head as usize;
        for off in 0..take {
          let tail = (start + used + off) % INLINE_STAMP_CAP;
          buf[tail] = now_ns;
        }
        *len += take as u8;
        remaining -= take;
        if remaining > 0 {
          let mut queue =
            VecDeque::with_capacity(limit.clamp(INLINE_STAMP_CAP + 1, INIT_QUEUE_CAP));
          for off in 0..INLINE_STAMP_CAP {
            queue.push_back(buf[(start + off) % INLINE_STAMP_CAP]);
          }
          for _ in 0..remaining {
            queue.push_back(now_ns);
          }
          *self = Self::Heap(queue);
        }
        add
      }
      Self::Heap(queue) => {
        for _ in 0..add {
          queue.push_back(now_ns);
        }
        add
      }
    }
  }

  #[inline]
  fn remove_stamps(&mut self, target: u64, count: usize) -> usize {
    if count == 0 {
      return 0;
    }
    match self {
      Self::Inline { buf, head, len } => {
        let mut retained = [0_u64; INLINE_STAMP_CAP];
        let mut retained_len = 0_usize;
        let mut removed = 0_usize;
        for off in 0..usize::from(*len) {
          let stamp = buf[(usize::from(*head) + off) % INLINE_STAMP_CAP];
          if removed < count && stamp == target {
            removed += 1;
          } else {
            retained[retained_len] = stamp;
            retained_len += 1;
          }
        }
        *buf = retained;
        *head = 0;
        *len = retained_len as u8;
        removed
      }
      Self::Heap(queue) => {
        let mut removed = 0_usize;
        queue.retain(|stamp| {
          if removed < count && *stamp == target {
            removed += 1;
            false
          } else {
            true
          }
        });
        removed
      }
    }
  }
}

impl<K: Eq + Hash> WindowRateLimiter<K> {
  /// Builds a limiter accepting at most `limit` events per `window` across at
  /// most [`DEFAULT_MAX_KEYS`] tracked keys.
  ///
  /// A zero window is clamped to one nanosecond so the limiter still makes
  /// progress instead of rejecting every event.
  #[must_use]
  pub fn new(limit: u32, window: Duration) -> Self {
    Self::with_max_keys(limit, window, DEFAULT_MAX_KEYS)
  }

  /// Builds a limiter with an explicit `max_keys` ceiling.
  ///
  /// When `max_keys` keys are already tracked, inserting a new key evicts the
  /// least recently used key in O(1) time. Setting `max_keys` to `0` rejects
  /// every event. The per-limiter hasher seed is drawn at construction so
  /// adversarial keys cannot force one bucket chain to degenerate.
  #[must_use]
  pub fn with_max_keys(limit: u32, window: Duration, max_keys: usize) -> Self {
    let window_ns = u64::try_from(window.as_nanos()).unwrap_or(u64::MAX).max(1);
    Self {
      limit,
      window_ns,
      entries: LruSlotMap::new(max_keys),
      swept_ns: None,
    }
  }

  /// Maximum events accepted inside one window.
  #[inline]
  #[must_use]
  pub const fn limit(&self) -> u32 {
    self.limit
  }

  /// Window width in nanoseconds.
  #[inline]
  #[must_use]
  pub const fn window_ns(&self) -> u64 {
    self.window_ns
  }

  /// Maximum number of simultaneously tracked keys before LRU eviction.
  #[inline]
  #[must_use]
  pub const fn max_keys(&self) -> usize {
    self.entries.max_keys()
  }

  /// Number of tracked keys.
  #[inline]
  #[must_use]
  pub const fn len(&self) -> usize {
    self.entries.len()
  }

  /// Whether no key is tracked.
  #[inline]
  #[must_use]
  pub const fn is_empty(&self) -> bool {
    self.entries.is_empty()
  }

  /// Slots currently held by the key arena, live plus recycled.
  #[inline]
  #[must_use]
  pub const fn slot_len(&self) -> usize {
    self.entries.slot_len()
  }

  /// Capacity the key arena still holds after the last prune.
  #[inline]
  #[must_use]
  pub fn slot_capacity(&self) -> usize {
    self.entries.slot_capacity()
  }

  /// Capacity the hash bucket table still holds after the last prune.
  #[inline]
  #[must_use]
  pub fn bucket_capacity(&self) -> usize {
    self.entries.bucket_capacity()
  }

  /// Records one event at `now_ns` and reports whether it is allowed.
  #[inline]
  pub fn allow(&mut self, key: K, now_ns: u64) -> bool {
    if self.limit == 0 || self.entries.max_keys() == 0 {
      return false;
    }
    let (hash, found) = self.entries.find(&key);
    if let Some(idx) = found {
      return self.touch_and_push(idx, now_ns);
    }
    self.entries.insert(key, hash, StampWindow::new(now_ns));
    true
  }

  /// Records one event at `now_ns`, shedding a new key instead of evicting an
  /// active entry when the table is full.
  ///
  /// A saturated table reclaims expired windows at most once per window before
  /// deciding to shed, so a flood of distinct keys cannot force a full scan on
  /// every request. Existing keys keep their sliding-window counts.
  #[inline]
  pub fn allow_shed(&mut self, key: K, now_ns: u64) -> bool {
    if self.limit == 0 || self.entries.max_keys() == 0 {
      return false;
    }
    let (hash, found) = self.entries.find(&key);
    if let Some(idx) = found {
      return self.touch_and_push(idx, now_ns);
    }
    if self.entries.len() >= self.entries.max_keys() {
      let cooled = self
        .swept_ns
        .is_some_and(|swept| now_ns.saturating_sub(swept) < self.window_ns);
      if !cooled {
        self.prune(now_ns);
        self.swept_ns = Some(now_ns);
      }
      if self.entries.len() >= self.entries.max_keys() {
        return false;
      }
    }
    self.entries.insert(key, hash, StampWindow::new(now_ns));
    true
  }

  /// Borrowed-key lookup variant of [`Self::allow`] that clones `key` only on
  /// first sight.
  #[inline]
  pub fn allow_ref<Q>(&mut self, key: &Q, now_ns: u64) -> bool
  where
    K: Borrow<Q>,
    Q: ?Sized + Eq + Hash + ToOwned<Owned = K>,
  {
    if self.limit == 0 || self.entries.max_keys() == 0 {
      return false;
    }
    let (hash, found) = self.entries.find(key);
    if let Some(idx) = found {
      return self.touch_and_push(idx, now_ns);
    }
    self
      .entries
      .insert(key.to_owned(), hash, StampWindow::new(now_ns));
    true
  }

  /// Records up to `count` events at `now_ns` and returns how many were accepted.
  ///
  /// The per-key limit applies to the batch as a whole, so a batch that would
  /// overflow records only the events that still fit in the current window.
  pub fn allow_n(&mut self, key: K, now_ns: u64, count: u32) -> u32 {
    if self.limit == 0 || count == 0 || self.entries.max_keys() == 0 {
      return 0;
    }
    let limit = self.limit as usize;
    let window_ns = self.window_ns;
    let (hash, found) = self.entries.find(&key);
    if let Some(idx) = found {
      let Some(stamps) = self.entries.get_mut(idx) else {
        return 0;
      };
      let added = stamps.push_n(limit, window_ns, now_ns, count as usize);
      self.entries.move_to_tail(idx);
      return u32::try_from(added).unwrap_or(u32::MAX);
    }
    let mut window = StampWindow::new(now_ns);
    let extra = window.push_n(limit, window_ns, now_ns, count as usize - 1);
    self.entries.insert(key, hash, window);
    u32::try_from(1 + extra).unwrap_or(u32::MAX)
  }

  /// Removes up to `count` events recorded for `key` at `ts_ns`, leaving every
  /// surviving timestamp untouched.
  ///
  /// Returns the number of events actually removed.
  pub fn revoke(&mut self, key: &K, ts_ns: u64, count: u32) -> u32 {
    if count == 0 {
      return 0;
    }
    let (_, Some(idx)) = self.entries.find(key) else {
      return 0;
    };
    let window_ns = self.window_ns;
    let removed = match self.entries.get_mut(idx) {
      Some(stamps) => {
        stamps.expire(ts_ns, window_ns);
        let removed = stamps.remove_stamps(ts_ns, count as usize);
        (removed, stamps.is_empty())
      }
      None => return 0,
    };
    if removed.1 {
      self.entries.discard_at(idx);
    }
    u32::try_from(removed.0).unwrap_or(u32::MAX)
  }

  /// Events recorded for `key` inside the current window.
  pub fn count(&mut self, key: &K, now_ns: u64) -> u32 {
    let (_, Some(idx)) = self.entries.find(key) else {
      return 0;
    };
    let window_ns = self.window_ns;
    let Some(stamps) = self.entries.get_mut(idx) else {
      return 0;
    };
    stamps.expire(now_ns, window_ns);
    u32::try_from(stamps.len()).unwrap_or(u32::MAX)
  }

  /// Drops expired timestamps for every key, reclaims keys whose windows
  /// are completely empty, and releases the arena capacity they held.
  pub fn prune(&mut self, now_ns: u64) {
    let window_ns = self.window_ns;
    let mut curr = self.entries.head();
    while let Some(idx) = curr {
      let next = self.entries.next_lru(idx);
      let empty = match self.entries.get_mut(idx) {
        Some(stamps) => {
          stamps.expire(now_ns, window_ns);
          stamps.is_empty()
        }
        None => break,
      };
      if empty {
        self.entries.discard_at(idx);
      }
      curr = next;
    }
    self.entries.compact();
  }

  /// Forgets every event recorded for `key`.
  #[inline]
  pub fn remove(&mut self, key: &K) -> bool {
    let (_, Some(idx)) = self.entries.find(key) else {
      return false;
    };
    self.entries.discard_at(idx);
    true
  }

  /// Drops every key and its history.
  #[inline]
  pub fn clear(&mut self) {
    self.entries.clear();
    self.swept_ns = None;
  }

  #[inline]
  fn touch_and_push(&mut self, idx: u32, now_ns: u64) -> bool {
    let limit = self.limit as usize;
    let window_ns = self.window_ns;
    let Some(stamps) = self.entries.get_mut(idx) else {
      return false;
    };
    let ok = stamps.push(limit, window_ns, now_ns);
    self.entries.move_to_tail(idx);
    ok
  }
}
