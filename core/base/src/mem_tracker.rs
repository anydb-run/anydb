//! Single-core lock-free hierarchical memory quota tracker (`Node` -> `Core` -> `Query` -> `Operator`).
//!
//! Uses `Rc<RefCell<...>>` on the owning worker core with zero atomics or mutexes.
//! Weak child links on `Core` prevent reference cycles while letting overload
//! handling flag the heaviest live query on the same core for cancellation.

use core::{cell::RefCell, error::Error as StdError, fmt, result::Result};
use std::rc::{Rc, Weak};

use crate::sqlstate::SQLSTATE_OUT_OF_MEMORY;

/// Usage percentage at which operators begin throttling prefetching.
pub const MEM_THROTTLE_PCT: u128 = 70;
/// Usage percentage at which operators begin proactive spilling.
pub const MEM_SPILL_PCT: u128 = 85;

/// Quota hierarchy level.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum MemLevel {
  /// Process- or node-wide memory cap.
  Node,
  /// Single-core worker memory cap.
  Core,
  /// Single statement / query memory cap.
  Query,
  /// Single operator memory cap.
  Operator,
}

/// Three-stage memory pressure signal returned by [`MemTracker`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum MemPressure {
  /// Below 70% of limit.
  Normal,
  /// At least 70% and below 85% of limit: throttle prefetch / batching.
  Throttle,
  /// At least 85% and at most 100% of limit: trigger proactive spill.
  Spill,
  /// Over hard limit: reject with SQLSTATE `53200`.
  Reject,
}

impl MemPressure {
  /// Computes the pressure tier for `used` against `limit`.
  #[inline]
  #[must_use]
  pub const fn from_usage(used: usize, limit: usize) -> Self {
    if limit == usize::MAX {
      return Self::Normal;
    }
    if used > limit {
      return Self::Reject;
    }
    if limit == 0 {
      return Self::Normal;
    }
    let used_pct = (used as u128).saturating_mul(100);
    let limit_u = limit as u128;
    if used_pct >= limit_u.saturating_mul(MEM_SPILL_PCT) {
      Self::Spill
    } else if used_pct >= limit_u.saturating_mul(MEM_THROTTLE_PCT) {
      Self::Throttle
    } else {
      Self::Normal
    }
  }

  /// Whether usage is below the throttle threshold.
  #[inline]
  #[must_use]
  pub const fn is_normal(self) -> bool {
    matches!(self, Self::Normal)
  }

  /// Whether prefetching or admission should slow down.
  #[inline]
  #[must_use]
  pub const fn should_throttle(self) -> bool {
    matches!(self, Self::Throttle | Self::Spill | Self::Reject)
  }

  /// Whether operators should proactively spill resident state.
  #[inline]
  #[must_use]
  pub const fn should_spill(self) -> bool {
    matches!(self, Self::Spill | Self::Reject)
  }

  /// Whether the hard limit has been exceeded.
  #[inline]
  #[must_use]
  pub const fn is_reject(self) -> bool {
    matches!(self, Self::Reject)
  }
}

/// Error returned when a [`MemTracker::try_consume`] call exceeds a hard limit.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MemReject {
  /// Hierarchy level whose hard limit rejected the request.
  pub level: MemLevel,
  /// Configured hard byte limit of that level.
  pub limit: usize,
  /// Bytes already charged at that level before the rejected request.
  pub used: usize,
  /// Bytes requested by the caller.
  pub requested: usize,
  /// Largest live query on the same core flagged for cancellation, if any.
  pub canceled_query_id: Option<u64>,
}

impl MemReject {
  /// PostgreSQL SQLSTATE code (`53200`, `out_of_memory`).
  #[inline]
  #[must_use]
  pub const fn sqlstate(&self) -> &'static str {
    SQLSTATE_OUT_OF_MEMORY
  }
}

impl fmt::Display for MemReject {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    write!(
      f,
      "out of memory at {:?} tracker (used={}, requested={}, limit={})",
      self.level, self.used, self.requested, self.limit
    )
  }
}

impl StdError for MemReject {}

type TrackerCell = Rc<RefCell<TrackerInner>>;

struct TrackerInner {
  level: MemLevel,
  limit: usize,
  used: usize,
  peak: usize,
  parent: Option<MemTracker>,
  query_id: u64,
  canceled: bool,
  /// Head of the intrusive doubly-linked list of live child `Query` trackers (`Core` only).
  first_child: Option<Weak<RefCell<TrackerInner>>>,
  /// Intrusive doubly-linked sibling pointers (`Query` only).
  prev_sibling: Option<Weak<RefCell<TrackerInner>>>,
  next_sibling: Option<Weak<RefCell<TrackerInner>>>,
}

impl Drop for TrackerInner {
  fn drop(&mut self) {
    if !matches!(self.level, MemLevel::Query) {
      return;
    }
    if let Some(next_rc) = self.next_sibling.as_ref().and_then(Weak::upgrade)
      && let Ok(mut next_inner) = next_rc.try_borrow_mut()
    {
      next_inner.prev_sibling = self.prev_sibling.clone();
    }
    if let Some(prev_rc) = self.prev_sibling.as_ref().and_then(Weak::upgrade) {
      if let Ok(mut prev_inner) = prev_rc.try_borrow_mut() {
        prev_inner.next_sibling = self.next_sibling.clone();
      }
    } else if let Some(parent) = self.parent.as_ref()
      && let Ok(mut parent_inner) = parent.inner.try_borrow_mut()
    {
      parent_inner.first_child = self.next_sibling.clone();
    }
  }
}

/// Lock-free handle to one node of the four-level memory quota tree.
#[derive(Clone)]
pub struct MemTracker {
  inner: Rc<RefCell<TrackerInner>>,
}

impl fmt::Debug for MemTracker {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    let inner = self.inner.borrow();
    f.debug_struct("MemTracker")
      .field("level", &inner.level)
      .field("used", &inner.used)
      .field("peak", &inner.peak)
      .field("limit", &inner.limit)
      .field("query_id", &inner.query_id)
      .field("canceled", &inner.canceled)
      .finish()
  }
}

impl MemTracker {
  /// Creates a root tracker at `level` with hard byte cap `limit`.
  #[must_use]
  pub fn new(level: MemLevel, limit: usize) -> Self {
    Self {
      inner: Rc::new(RefCell::new(TrackerInner {
        level,
        limit,
        used: 0,
        peak: 0,
        parent: None,
        query_id: 0,
        canceled: false,
        first_child: None,
        prev_sibling: None,
        next_sibling: None,
      })),
    }
  }

  /// Creates a root `Node` tracker.
  #[must_use]
  pub fn new_node(limit: usize) -> Self {
    Self::new(MemLevel::Node, limit)
  }

  /// Creates a child tracker inheriting `self` as its parent.
  #[must_use]
  pub fn child(&self, level: MemLevel, limit: usize) -> Self {
    self.child_with_id(level, 0, limit)
  }

  /// Creates a `Core` child tracker.
  #[must_use]
  pub fn child_core(&self, limit: usize) -> Self {
    self.child_with_id(MemLevel::Core, 0, limit)
  }

  /// Creates a `Query` child tracker registered weakly on this parent for victim selection.
  #[must_use]
  pub fn child_query(&self, query_id: u64, limit: usize) -> Self {
    self.child_with_id(MemLevel::Query, query_id, limit)
  }

  /// Creates an `Operator` child tracker.
  #[must_use]
  pub fn child_operator(&self, limit: usize) -> Self {
    self.child_with_id(MemLevel::Operator, 0, limit)
  }

  fn child_with_id(&self, level: MemLevel, query_id: u64, limit: usize) -> Self {
    let child = Self {
      inner: Rc::new(RefCell::new(TrackerInner {
        level,
        limit,
        used: 0,
        peak: 0,
        parent: Some(self.clone()),
        query_id,
        canceled: false,
        first_child: None,
        prev_sibling: None,
        next_sibling: None,
      })),
    };
    if matches!(level, MemLevel::Query) {
      let child_weak = Rc::downgrade(&child.inner);
      let old_head = self
        .inner
        .borrow_mut()
        .first_child
        .replace(child_weak.clone());
      if let Some(ref head_weak) = old_head
        && let Some(head_rc) = head_weak.upgrade()
      {
        head_rc.borrow_mut().prev_sibling = Some(child_weak);
      }
      child.inner.borrow_mut().next_sibling = old_head;
    }
    child
  }

  /// Hierarchy level of this tracker.
  #[inline]
  #[must_use]
  pub fn level(&self) -> MemLevel {
    self.inner.borrow().level
  }

  /// Hard byte cap of this tracker.
  #[inline]
  #[must_use]
  pub fn limit(&self) -> usize {
    self.inner.borrow().limit
  }

  /// Updates the hard byte cap of this tracker.
  #[inline]
  pub fn set_limit(&self, limit: usize) {
    self.inner.borrow_mut().limit = limit;
  }

  /// Bytes currently charged to this tracker.
  #[inline]
  #[must_use]
  pub fn used(&self) -> usize {
    self.inner.borrow().used
  }

  /// High-water mark of bytes charged to this tracker.
  #[inline]
  #[must_use]
  pub fn peak(&self) -> usize {
    self.inner.borrow().peak
  }

  /// Query identifier attached to this tracker (`0` when unassigned).
  #[inline]
  #[must_use]
  pub fn query_id(&self) -> u64 {
    self.inner.borrow().query_id
  }

  /// Marks this tracker as canceled due to memory pressure.
  #[inline]
  pub fn mark_canceled(&self) {
    self.inner.borrow_mut().canceled = true;
  }

  /// Whether this tracker or any ancestor has been marked canceled.
  #[must_use]
  pub fn is_canceled(&self) -> bool {
    let mut cur = Some(self.clone());
    while let Some(tracker) = cur {
      let inner = tracker.inner.borrow();
      if inner.canceled {
        return true;
      }
      cur = inner.parent.clone();
    }
    false
  }

  /// Highest [`MemPressure`] across this tracker and every ancestor.
  #[must_use]
  pub fn pressure(&self) -> MemPressure {
    let mut worst = MemPressure::Normal;
    let mut cur = Some(self.clone());
    while let Some(tracker) = cur {
      let inner = tracker.inner.borrow();
      let level_pressure = MemPressure::from_usage(inner.used, inner.limit);
      if level_pressure > worst {
        worst = level_pressure;
      }
      cur = inner.parent.clone();
    }
    worst
  }

  /// Flags the heaviest non-canceled live child query on this tracker for cancellation.
  pub fn mark_largest_query_canceled(&self) -> Option<u64> {
    let mut victim: Option<(usize, TrackerCell)> = None;
    let mut cur = self.inner.borrow().first_child.clone();
    while let Some(weak) = cur {
      let Some(rc) = weak.upgrade() else {
        break;
      };
      let (used, canceled, next) = {
        let inner = rc.borrow();
        (inner.used, inner.canceled, inner.next_sibling.clone())
      };
      cur = next;
      if canceled {
        continue;
      }
      let replace = victim
        .as_ref()
        .is_none_or(|(best_used, _)| used > *best_used);
      if replace {
        victim = Some((used, rc));
      }
    }
    let (_, rc) = victim?;
    let mut inner = rc.borrow_mut();
    inner.canceled = true;
    Some(inner.query_id)
  }

  /// Charges `bytes` all-or-nothing along the ancestor chain on the owning core.
  ///
  /// Rolls back every level if any ancestor would exceed its hard limit, and
  /// flags the heaviest live query on the nearest `Core` tracker when a `Core`
  /// or `Node` limit rejects the request.
  pub fn try_consume(&self, bytes: usize) -> Result<MemPressure, MemReject> {
    if bytes == 0 {
      return Ok(self.pressure());
    }
    let mut charged_cnt = 0_usize;
    let mut worst = MemPressure::Normal;
    let mut cur = Some(self.clone());
    let mut rejected: Option<(MemLevel, usize, usize)> = None;
    while let Some(tracker) = cur {
      let next_parent = {
        let mut inner = tracker.inner.borrow_mut();
        match inner.used.checked_add(bytes) {
          Some(next) if next <= inner.limit => {
            inner.used = next;
            if next > inner.peak {
              inner.peak = next;
            }
            let level_pressure = MemPressure::from_usage(next, inner.limit);
            if level_pressure > worst {
              worst = level_pressure;
            }
            inner.parent.clone()
          }
          _ => {
            rejected = Some((inner.level, inner.limit, inner.used));
            None
          }
        }
      };
      if rejected.is_some() {
        break;
      }
      charged_cnt += 1;
      cur = next_parent;
    }
    if let Some((level, limit, used)) = rejected {
      let mut rollback = Some(self.clone());
      for _ in 0..charged_cnt {
        let Some(tracker) = rollback else {
          break;
        };
        let parent = {
          let mut inner = tracker.inner.borrow_mut();
          inner.used = inner.used.saturating_sub(bytes);
          inner.parent.clone()
        };
        rollback = parent;
      }
      let canceled_query_id = if matches!(level, MemLevel::Core | MemLevel::Node) {
        self
          .nearest_core()
          .and_then(|core| core.mark_largest_query_canceled())
      } else {
        None
      };
      return Err(MemReject {
        level,
        limit,
        used,
        requested: bytes,
        canceled_query_id,
      });
    }
    Ok(worst)
  }

  /// Releases `bytes` from this tracker and every ancestor.
  pub fn release(&self, bytes: usize) {
    if bytes == 0 {
      return;
    }
    let mut cur = Some(self.clone());
    while let Some(tracker) = cur {
      let parent = {
        let mut inner = tracker.inner.borrow_mut();
        inner.used = inner.used.saturating_sub(bytes);
        inner.parent.clone()
      };
      cur = parent;
    }
  }

  /// Reserves `bytes` and returns an RAII guard that releases them on drop.
  pub fn try_reserve(&self, bytes: usize) -> Result<MemReservation, MemReject> {
    let pressure = self.try_consume(bytes)?;
    Ok(MemReservation {
      tracker: self.clone(),
      bytes,
      pressure,
    })
  }

  fn nearest_core(&self) -> Option<Self> {
    let mut cur = Some(self.clone());
    while let Some(tracker) = cur {
      let (is_core, parent) = {
        let inner = tracker.inner.borrow();
        (matches!(inner.level, MemLevel::Core), inner.parent.clone())
      };
      if is_core {
        return Some(tracker);
      }
      cur = parent;
    }
    None
  }
}

/// RAII memory reservation that releases charged bytes when dropped.
pub struct MemReservation {
  tracker: MemTracker,
  bytes: usize,
  pressure: MemPressure,
}

impl fmt::Debug for MemReservation {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.debug_struct("MemReservation")
      .field("bytes", &self.bytes)
      .field("pressure", &self.pressure)
      .finish()
  }
}

impl MemReservation {
  /// Bytes currently held by this reservation.
  #[inline]
  #[must_use]
  pub const fn bytes(&self) -> usize {
    self.bytes
  }

  /// Last pressure signal returned when charging this reservation.
  #[inline]
  #[must_use]
  pub const fn pressure(&self) -> MemPressure {
    self.pressure
  }

  /// Attempts to charge `extra` additional bytes under this guard.
  pub fn grow(&mut self, extra: usize) -> Result<MemPressure, MemReject> {
    let pressure = self.tracker.try_consume(extra)?;
    self.bytes = self.bytes.saturating_add(extra);
    self.pressure = pressure;
    Ok(pressure)
  }

  /// Returns `delta` bytes back to the tracker (clamped to currently held bytes).
  pub fn shrink(&mut self, delta: usize) {
    let released = delta.min(self.bytes);
    if released != 0 {
      self.tracker.release(released);
      self.bytes -= released;
      self.pressure = self.tracker.pressure();
    }
  }

  /// Resizes the reservation to exactly `target` bytes.
  pub fn resize(&mut self, target: usize) -> Result<MemPressure, MemReject> {
    if target > self.bytes {
      self.grow(target - self.bytes)
    } else {
      self.shrink(self.bytes - target);
      Ok(self.tracker.pressure())
    }
  }

  /// Releases all held bytes immediately and consumes the guard.
  pub fn release(self) {
    drop(self);
  }
}

impl Drop for MemReservation {
  fn drop(&mut self) {
    if self.bytes != 0 {
      self.tracker.release(self.bytes);
      self.bytes = 0;
    }
  }
}

thread_local! {
  /// Per-core root tracker installed by the worker or lazily initialized.
  static CORE_MEM_TRACKER: RefCell<Option<MemTracker>> = const { RefCell::new(None) };
  /// Monotonic query id generator scoped to this core.
  static NEXT_QUERY_ID: RefCell<u64> = const { RefCell::new(1) };
}

/// Installs the active core-level [`MemTracker`] on the current worker thread.
pub fn set_core_mem_tracker(tracker: MemTracker) {
  CORE_MEM_TRACKER.with(|slot| {
    *slot.borrow_mut() = Some(tracker);
  });
}

/// Returns the active core-level [`MemTracker`], if installed.
#[must_use]
pub fn core_mem_tracker() -> Option<MemTracker> {
  CORE_MEM_TRACKER.with(|slot| slot.borrow().clone())
}

/// Returns the active core-level tracker or initializes one with `default_limit`.
#[must_use]
pub fn core_mem_tracker_or_init(default_limit: usize) -> MemTracker {
  CORE_MEM_TRACKER.with(|slot| {
    let mut guard = slot.borrow_mut();
    if let Some(tracker) = guard.as_ref() {
      return tracker.clone();
    }
    let node = MemTracker::new_node(usize::MAX);
    let core = node.child_core(default_limit);
    *guard = Some(core.clone());
    core
  })
}

/// Allocates a unique query identifier on the current core.
#[must_use]
pub fn next_mem_query_id() -> u64 {
  NEXT_QUERY_ID.with(|slot| {
    let mut guard = slot.borrow_mut();
    let id = *guard;
    *guard = id.saturating_add(1).max(1);
    id
  })
}
