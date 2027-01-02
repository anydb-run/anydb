//! Single-core `!Send` group-commit waiter slots and WAL operation validation.

use core::{
  cell::RefCell,
  mem::{self, size_of, size_of_val},
  task::Waker,
};
use std::{
  collections::{BTreeMap, btree_map::Entry},
  rc::Rc,
  time::{Duration, Instant},
};

use anydb_kv_format::{FormatErr, WAL_HEADER_LEN, WalOp, WalRecord, encode_wal_frame_ref};
use anydb_spi_obj::MAX_SMALL_OBJ_BYTE;
use hio_exec::{now_instant, select, sleep, try_now_ns};
use hio_sync::Notify;

use crate::error::{LsmErr, LsmResult};

/// Validates WAL operations against replay limits and single-frame `ObjStore::put` ceiling.
///
/// Returns an estimated encoded byte weight (minimum `1`).
pub(crate) fn validate_wal_ops(op_li: &[WalOp]) -> LsmResult<usize> {
  WalRecord::validate_ops(op_li)?;
  let mut total_payload = 0_usize;
  for op in op_li {
    total_payload = total_payload
      .saturating_add(op.key.len())
      .saturating_add(op.val.len())
      .saturating_add(16);
  }
  let approx_bytes = total_payload.max(1);
  validate_wal_frame_cap(op_li, approx_bytes, MAX_SMALL_OBJ_BYTE)?;
  Ok(approx_bytes)
}

/// Validates that a single `WalRecord` frame fits within `max_wal_obj_bytes` once encoded.
///
/// Uses a fast uncompressed bound first so small writes avoid extra frame encoding.
pub(crate) fn validate_wal_frame_cap(
  op_li: &[WalOp],
  approx_bytes: usize,
  max_wal_obj_bytes: usize,
) -> LsmResult<()> {
  if approx_bytes.saturating_add(WAL_HEADER_LEN + 16) <= max_wal_obj_bytes {
    return Ok(());
  }
  let encoded = encode_wal_frame_ref(0, op_li)?;
  if encoded.len() > max_wal_obj_bytes {
    return Err(LsmErr::Format(FormatErr::PayloadTooLarge {
      len: encoded.len(),
      limit: max_wal_obj_bytes,
    }));
  }
  Ok(())
}

type CommitTs = (u64, u32);

// Bounded grace period that still allows the caller to resend the exact same batch.
const RETRY_GRACE: Duration = Duration::from_secs(5);

struct RetryRow {
  ts: Option<CommitTs>,
  op_li: Vec<WalOp>,
  uncertain: bool,
}

// Only retain a complete, self-contained sync segment from this engine generation.
// Equal sequence numbers alone do not prove which request reached object storage.
struct RetrySegment {
  first: u64,
  row_li: Vec<RetryRow>,
}

impl RetrySegment {
  fn capture(base: u64, batch: &[SyncWaiter], durable: Option<u64>, last: u64) -> Option<Self> {
    // Account for vector headers and operations, including compressed and empty records.
    let mut left = MAX_SMALL_OBJ_BYTE;
    for (idx, row) in batch.iter().enumerate() {
      if base.saturating_add(idx as u64) > last {
        continue;
      }
      left = left
        .checked_sub(size_of::<RetryRow>())?
        .checked_sub(size_of_val(row.op_li.as_slice()))?
        .checked_sub(row.approx_bytes)?;
    }
    let row_li = batch
      .iter()
      .enumerate()
      .filter_map(|(idx, row)| {
        let seq = base.saturating_add(idx as u64);
        if seq > last {
          return None;
        }
        let ts = row.registration.as_ref().map(|g| g.ts);
        let uncertain = ts.is_some() && durable.is_none_or(|end| seq > end);
        Some(RetryRow {
          ts,
          op_li: row.op_li.clone(),
          uncertain,
        })
      })
      .collect::<Vec<_>>();
    if row_li.is_empty() {
      return None;
    }
    Some(Self {
      first: base,
      row_li,
    })
  }

  fn matches(&self, base: u64, batch: &[SyncWaiter]) -> bool {
    self.first == base
      && self.row_li.len() == batch.len()
      && self.row_li.iter().zip(batch).all(|(saved, row)| {
        saved.ts == row.registration.as_ref().map(|g| g.ts) && saved.op_li == row.op_li
      })
  }

  // Match durable retry rows by exact sequence, timestamp, and operation payload.
  fn resolve_durable(&mut self, base: u64, durable_end: u64, batch: &[SyncWaiter]) -> bool {
    for (idx, row) in batch.iter().enumerate() {
      let seq = base.saturating_add(idx as u64);
      if seq > durable_end {
        continue;
      }
      let Some(slot) = seq
        .checked_sub(self.first)
        .and_then(|off| usize::try_from(off).ok())
      else {
        continue;
      };
      let Some(saved) = self.row_li.get_mut(slot) else {
        continue;
      };
      if saved.uncertain
        && saved.ts == row.registration.as_ref().map(|g| g.ts)
        && saved.op_li == row.op_li
      {
        saved.uncertain = false;
      }
    }
    self.row_li.iter().all(|row| !row.uncertain)
  }

  // A covered slot that is still uncertain cannot be repaired by a later replay.
  fn has_uncertain_through(&self, end: u64) -> bool {
    self
      .row_li
      .iter()
      .enumerate()
      .any(|(slot, row)| row.uncertain && self.first.saturating_add(slot as u64) <= end)
  }
}

/// Raw user keys whose snapshot must exclude overlapping in-flight commits.
#[derive(Clone, Copy)]
pub enum ReadSpan<'a> {
  /// Only this key, excluding its longer prefixes.
  Point(&'a [u8]),
  /// Inclusive start and exclusive end. An empty end is unbounded.
  Range(&'a [u8], &'a [u8]),
}

impl ReadSpan<'_> {
  fn intersects(self, keys: &[Vec<u8>]) -> bool {
    match self {
      Self::Point(key) => keys.binary_search_by(|k| k.as_slice().cmp(key)).is_ok(),
      Self::Range(start, end) => keys
        .get(keys.partition_point(|k| k.as_slice() < start))
        .is_some_and(|k| end.is_empty() || k.as_slice() < end),
    }
  }

  fn intersects_single(self, single: &[u8]) -> bool {
    match self {
      Self::Point(key) => single == key,
      Self::Range(start, end) => single >= start && (end.is_empty() || single < end),
    }
  }
}

enum TrackedKeys {
  Single(Box<[u8]>),
  Many(Rc<Vec<Vec<u8>>>),
}

impl TrackedKeys {
  fn intersects(&self, span: ReadSpan<'_>) -> bool {
    match self {
      Self::Single(key) => span.intersects_single(key),
      Self::Many(keys) => span.intersects(keys),
    }
  }
}

#[derive(Default)]
pub(crate) struct CommitTsMap {
  // A transaction timestamp is not a unique registration identifier.
  active: BTreeMap<(CommitTs, u64), Option<TrackedKeys>>,
  next_id: u64,
  uncertain: Option<CommitTs>,
  // Set when an unregistered sync write (without CommitTsGuard) may have reached storage
  // without durable confirmation; cleared only on fenced reopen / clear_uncertain.
  unregistered_uncertain: bool,
  // Multiple distinct pending segments or an oversized batch require a fenced reopen.
  retry: Option<RetrySegment>,
  // Monotonic capture time of `retry`, used to bound the same-batch retry window.
  retry_since: Option<Instant>,
}

impl CommitTsMap {
  pub(crate) fn minimum(&self) -> Option<CommitTs> {
    self
      .active
      .keys()
      .next()
      .map(|&(ts, _)| ts)
      .into_iter()
      .chain(self.uncertain)
      .min()
  }

  pub(crate) fn blocks(&self, ts: CommitTs, span: ReadSpan<'_>) -> bool {
    self.uncertain.is_some_and(|floor| floor <= ts)
      || self
        .active
        .range(..=(ts, u64::MAX))
        .any(|(_, keys)| keys.as_ref().is_none_or(|keys| keys.intersects(span)))
  }

  pub(crate) fn blocks_keys(&self, ts: CommitTs, key_li: &[Vec<u8>]) -> bool {
    if self.uncertain.is_some_and(|floor| floor <= ts) {
      return true;
    }
    if self.active.is_empty() || key_li.is_empty() {
      return false;
    }
    self.active.range(..=(ts, u64::MAX)).any(|(_, keys)| {
      keys
        .as_ref()
        .is_none_or(|keys| key_li.iter().any(|k| keys.intersects(ReadSpan::Point(k))))
    })
  }

  pub(crate) fn has_uncertain(&self) -> bool {
    self.uncertain.is_some() || self.unregistered_uncertain
  }

  pub(crate) fn has_unregistered_uncertain(&self) -> bool {
    self.unregistered_uncertain
  }

  // An unresolved commit without a retryable segment, or after its grace period,
  // can only be cleared by a fenced reopen.
  pub(crate) fn needs_fenced_reopen(&self) -> bool {
    self.needs_fenced_reopen_at(now_instant())
  }

  pub(crate) fn needs_fenced_reopen_at(&self, now: Instant) -> bool {
    self.unregistered_uncertain
      || (self.uncertain.is_some() && (self.retry.is_none() || self.retry_expired(now)))
  }

  pub(crate) fn retry_expired(&self, now: Instant) -> bool {
    self.retry.is_some()
      && self
        .retry_since
        .is_none_or(|since| now.saturating_duration_since(since) >= RETRY_GRACE)
  }

  // Clear the saved retry segment together with its capture timestamp.
  fn clear_retry(&mut self) {
    self.retry = None;
    self.retry_since = None;
  }

  // Return true only when the complete saved request has a durable acknowledgement.
  // The caller must still apply every record before retiring the uncertain floor.
  pub(crate) fn check_batch(
    &mut self,
    base: u64,
    launched: Option<(u64, u64)>,
    durable: Option<u64>,
    batch: &[SyncWaiter],
  ) -> bool {
    let Some((first, last)) = launched else {
      return false;
    };
    let last_batch_seq = base.saturating_add((batch.len() as u64).saturating_sub(1));
    let full = first <= base && last >= last_batch_seq;
    let same = full
      && self
        .retry
        .as_ref()
        .is_some_and(|saved| saved.matches(base, batch));
    if let Some(end) = durable {
      let (resolved, stale) = match self.retry.as_mut() {
        Some(saved) => {
          let resolved = saved.resolve_durable(base, end, batch);
          let stale = saved.has_uncertain_through(end);
          (resolved, stale)
        }
        None => (false, false),
      };
      if stale {
        self.clear_retry();
      }
      if end >= last {
        return resolved;
      }
    }
    // The prefix callback excludes out-of-order completions. Any launched suffix
    // may already have reached storage, including a waiter requeued on cancellation.
    let mut has_unregistered_unconfirmed = false;
    let bound = batch
      .iter()
      .enumerate()
      .filter_map(|(idx, row)| {
        let seq = base.saturating_add(idx as u64);
        let unconfirmed = seq <= last && durable.is_none_or(|end| seq > end);
        if !unconfirmed {
          return None;
        }
        match row.registration.as_ref() {
          Some(reg) => Some(reg.ts),
          None => {
            has_unregistered_unconfirmed = true;
            None
          }
        }
      })
      .min();
    if has_unregistered_unconfirmed {
      self.unregistered_uncertain = true;
    }
    if let Some(ts) = bound {
      if self.uncertain.is_none() && self.retry.is_none() {
        let segment = RetrySegment::capture(base, batch, durable, last);
        self.retry_since = segment.as_ref().map(|_| now_instant());
        self.retry = segment;
      } else if !same {
        self.clear_retry();
      }
      self.uncertain = Some(self.uncertain.map_or(ts, |old| old.min(ts)));
    } else if !self.unregistered_uncertain
      && durable.is_some()
      && self
        .retry
        .as_ref()
        .is_some_and(|saved| saved.row_li.iter().all(|row| !row.uncertain))
    {
      self.retire_retry();
    }
    false
  }

  // Retire saved retry state and the registered uncertain floor while keeping
  // `unregistered_uncertain` set until a fenced reopen constructs a fresh map.
  pub(crate) fn retire_retry(&mut self) {
    self.clear_retry();
    self.uncertain = None;
  }
}

async fn wait_snapshot_pred(
  map: &Rc<RefCell<CommitTsMap>>,
  notify: &Notify,
  budget: Duration,
  blocks: impl Fn(&CommitTsMap) -> bool,
) -> bool {
  let Ok(start_ns) = try_now_ns() else {
    return false;
  };
  let budget_ns = u64::try_from(budget.as_nanos()).unwrap_or(u64::MAX);
  let until_ns = start_ns.saturating_add(budget_ns);
  loop {
    if !blocks(&map.borrow()) {
      return true;
    }
    if map.borrow().has_uncertain() {
      return false;
    }
    let Ok(now_ns) = try_now_ns() else {
      return false;
    };
    let rem_ns = until_ns.saturating_sub(now_ns);
    if rem_ns == 0 {
      return false;
    }
    let _ = select(notify.notified(), sleep(Duration::from_nanos(rem_ns))).await;
  }
}

/// Bounded wait for transient in-flight commits covering `span` to settle.
pub(crate) async fn wait_snapshot_unblocked(
  map: &Rc<RefCell<CommitTsMap>>,
  notify: &Notify,
  ts: CommitTs,
  span: ReadSpan<'_>,
  budget: Duration,
) -> bool {
  wait_snapshot_pred(map, notify, budget, |m| m.blocks(ts, span)).await
}

/// Bounded wait for transient in-flight commits covering `key_li` to settle.
pub(crate) async fn wait_snapshot_keys_unblocked(
  map: &Rc<RefCell<CommitTsMap>>,
  notify: &Notify,
  ts: CommitTs,
  key_li: &[Vec<u8>],
  budget: Duration,
) -> bool {
  wait_snapshot_pred(map, notify, budget, |m| m.blocks_keys(ts, key_li)).await
}

/// RAII registration of a commit timestamp that must not yet be passed by readers.
pub struct CommitTsGuard {
  pub(crate) map: Rc<RefCell<CommitTsMap>>,
  notify: Rc<Notify>,
  ts: CommitTs,
  id: u64,
}

impl CommitTsGuard {
  pub(crate) fn register(map: &Rc<RefCell<CommitTsMap>>, notify: Rc<Notify>, ts: CommitTs) -> Self {
    let mut m = map.borrow_mut();
    let id = loop {
      let id = m.next_id;
      m.next_id = id.wrapping_add(1);
      if let Entry::Vacant(slot) = m.active.entry((ts, id)) {
        slot.insert(None);
        break id;
      }
    };
    Self {
      map: Rc::clone(map),
      notify,
      ts,
      id,
    }
  }

  /// Bind a single-key write set without allocating an outer `Vec<Vec<u8>>`.
  pub fn track_single_key(&mut self, key: &[u8]) {
    if let Some(slot) = self.map.borrow_mut().active.get_mut(&(self.ts, self.id))
      && slot.is_none()
    {
      *slot = Some(TrackedKeys::Single(Box::from(key)));
    }
  }

  /// Bind the complete single-phase write set before waiting on any key.
  /// Unknown, empty or unordered sets retain the shard-wide fence.
  pub fn track_keys(&mut self, keys: Vec<Vec<u8>>) -> Rc<Vec<Vec<u8>>> {
    let keys = Rc::new(keys);
    if !keys.is_empty()
      && keys.is_sorted()
      && let Some(slot) = self.map.borrow_mut().active.get_mut(&(self.ts, self.id))
      && slot.is_none()
    {
      *slot = Some(TrackedKeys::Many(Rc::clone(&keys)));
    }
    keys
  }

  pub(crate) fn failed_apply(&self) {
    let mut m = self.map.borrow_mut();
    m.clear_retry();
    m.uncertain = Some(m.uncertain.map_or(self.ts, |old| old.min(self.ts)));
  }
}

impl Drop for CommitTsGuard {
  fn drop(&mut self) {
    {
      self.map.borrow_mut().active.remove(&(self.ts, self.id));
    }
    self.notify.notify_waiter_li();
  }
}

/// Lifecycle state of one queued or in-flight synchronous WAL commit waiter.
pub(crate) enum SyncSlotState {
  Queued { waker: Option<Waker> },
  InFlight { waker: Option<Waker> },
  Done(LsmResult<u64>),
  Cancelled,
}

/// One queued `SyncWal` request awaiting durable group commit.
pub(crate) struct SyncWaiter {
  pub(crate) registration: Option<CommitTsGuard>,
  pub(crate) _permits: Vec<crate::GatePermit>,
  pub(crate) id: u64,
  pub(crate) op_li: Vec<WalOp>,
  pub(crate) approx_bytes: usize,
  pub(crate) slot: Rc<RefCell<SyncSlotState>>,
}

/// Transitions a waiter slot to `Done(res)` and wakes its stored waker outside borrows.
pub(crate) fn take_done_waker(
  slot: &Rc<RefCell<SyncSlotState>>,
  res: LsmResult<u64>,
) -> Option<Waker> {
  let mut st = slot.borrow_mut();
  let prev = mem::replace(&mut *st, SyncSlotState::Done(res));
  match prev {
    SyncSlotState::Queued { waker } | SyncSlotState::InFlight { waker } => waker,
    SyncSlotState::Done(_) | SyncSlotState::Cancelled => None,
  }
}

/// Extracts a waiter's stored waker without changing its state (used for leadership handoff).
pub(crate) fn peek_slot_waker(slot: &Rc<RefCell<SyncSlotState>>) -> Option<Waker> {
  match &*slot.borrow() {
    SyncSlotState::Queued { waker } | SyncSlotState::InFlight { waker } => waker.clone(),
    SyncSlotState::Done(_) | SyncSlotState::Cancelled => None,
  }
}
