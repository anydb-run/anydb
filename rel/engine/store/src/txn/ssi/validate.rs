//! SSI predicate range validation, interval coalescing and scan bound clamping.

use std::{borrow::Cow, cell::OnceCell, cmp::Ordering, collections::BTreeMap, ops::Bound};

use anydb_base::TimeoutBudget;
use anydb_spi_kv::{KeyRange, KvBatch, KvErr, KvStore, KvTxn};
use anydb_spi_type::DeadlineMs;
use hio_exec::join_all;
use hlc_clock::HlcTs;
use ordkey::next_key;
use smallvec::SmallVec;

use super::super::types::{SCAN_PAGE_MAX, SsiRange};
use crate::{
  error::{Error, Result},
  scope::decode_epoch,
};

type KeyBoundPair<'a> = (Cow<'a, [u8]>, Cow<'a, [u8]>);

/// Disjoint, strictly separated half-open `[begin, end)` SSI range set.
///
/// Entries in `interval_map` maintain `begin < end` and `prev_end < next_begin`,
/// so each insertion visits only the immediate predecessor and overlapped or
/// adjacent successors in `O(log k + r)` time (`k` stored intervals, `r`
/// absorbed intervals).
#[derive(Debug, Default)]
pub(in crate::txn) struct RangeEpochSet {
  interval_map: BTreeMap<Vec<u8>, Vec<u8>>,
  snapshot: OnceCell<Vec<SsiRange>>,
}

impl RangeEpochSet {
  /// Creates an empty interval set.
  #[inline]
  pub(in crate::txn) const fn new() -> Self {
    Self {
      interval_map: BTreeMap::new(),
      snapshot: OnceCell::new(),
    }
  }

  /// Whether no interval is tracked.
  #[inline]
  pub(in crate::txn) fn is_empty(&self) -> bool {
    self.interval_map.is_empty()
  }

  /// Iterates tracked disjoint intervals in ascending key order.
  #[inline]
  pub(in crate::txn) fn iter(&self) -> impl Iterator<Item = (&[u8], &[u8])> {
    self
      .interval_map
      .iter()
      .map(|(begin, end)| (begin.as_slice(), end.as_slice()))
  }

  /// Materializes and caches the ordered disjoint interval slice on demand.
  #[inline]
  pub(in crate::txn) fn as_slice(&self) -> &[SsiRange] {
    self
      .snapshot
      .get_or_init(|| {
        self
          .interval_map
          .iter()
          .map(|(begin, end)| (begin.clone(), end.clone()))
          .collect()
      })
      .as_slice()
  }

  /// Inserts half-open `[begin, end)` and coalesces overlapping or adjacent
  /// intervals. Returns `true` when the represented union changed.
  pub(in crate::txn) fn insert(&mut self, begin: Vec<u8>, end: Vec<u8>) -> bool {
    if begin >= end {
      return false;
    }
    let mut merge_prev = false;
    if let Some((_, prev_end)) = self
      .interval_map
      .range::<[u8], _>((Bound::Unbounded, Bound::Included(begin.as_slice())))
      .next_back()
      && prev_end.as_slice() >= begin.as_slice()
    {
      if prev_end.as_slice() >= end.as_slice() {
        return false;
      }
      merge_prev = true;
    }

    let mut merged_end = end;
    let mut remove_li: SmallVec<[Vec<u8>; 4]> = SmallVec::new();
    for (succ_begin, _) in self.interval_map.range::<[u8], _>((
      Bound::Excluded(begin.as_slice()),
      Bound::Included(merged_end.as_slice()),
    )) {
      remove_li.push(succ_begin.clone());
    }
    for key in remove_li {
      if let Some(removed_end) = self.interval_map.remove(&key)
        && removed_end > merged_end
      {
        merged_end = removed_end;
      }
    }

    if merge_prev {
      if let Some((_, prev_end)) = self
        .interval_map
        .range_mut::<[u8], _>((Bound::Unbounded, Bound::Included(begin.as_slice())))
        .next_back()
      {
        *prev_end = merged_end;
      }
    } else {
      self.interval_map.insert(begin, merged_end);
    }
    let _ = self.snapshot.take();
    true
  }
}

/// Returns `true` if any key in `key_li` changed its committed [`anydb_spi_kv::KeyVersion`]
/// between `start_hlc` and `LATEST`.
pub(in crate::txn) async fn read_set_version_conflict<B: KvStore>(
  backend: &B,
  key_li: &[&[u8]],
  start_hlc: HlcTs,
  deadline: Option<DeadlineMs>,
) -> Result<bool> {
  if key_li.is_empty() {
    return Ok(false);
  }
  if let [key] = key_li {
    let at_start = backend
      .get_versioned(key, Some(start_hlc), deadline)
      .await?;
    let at_latest = backend.get_versioned(key, None, deadline).await?;
    return Ok(at_start.map(|v| v.version) != at_latest.map(|v| v.version));
  }
  let start_li = join_all(
    key_li
      .iter()
      .map(|key| backend.get_versioned(key, Some(start_hlc), deadline)),
  )
  .await;
  let latest_li = join_all(
    key_li
      .iter()
      .map(|key| backend.get_versioned(key, None, deadline)),
  )
  .await;
  for (at_start, at_latest) in start_li.into_iter().zip(latest_li) {
    if at_start?.map(|v| v.version) != at_latest?.map(|v| v.version) {
      return Ok(true);
    }
  }
  Ok(false)
}

/// Validates that every key in `key_li` still carries the same committed
/// [`anydb_spi_kv::KeyVersion`] as at `start_hlc` and matches `latest_val_li`.
pub(in crate::txn) async fn lock_set_version_conflict<B: KvStore>(
  backend: &B,
  key_li: &[&[u8]],
  latest_val_li: &[Option<Vec<u8>>],
  start_hlc: HlcTs,
  deadline: Option<DeadlineMs>,
) -> Result<bool> {
  if key_li.is_empty() {
    return Ok(false);
  }
  if latest_val_li.len() != key_li.len() {
    return Ok(true);
  }
  if let ([key], [latest_val]) = (key_li, latest_val_li) {
    let at_start = backend
      .get_versioned(key, Some(start_hlc), deadline)
      .await?;
    let at_latest = backend.get_versioned(key, None, deadline).await?;
    return Ok(
      at_start.as_ref().map(|v| v.version) != at_latest.as_ref().map(|v| v.version)
        || latest_val.as_deref() != at_start.as_ref().map(|v| v.val.as_slice()),
    );
  }
  let start_li = join_all(
    key_li
      .iter()
      .map(|key| backend.get_versioned(key, Some(start_hlc), deadline)),
  )
  .await;
  let latest_li = join_all(
    key_li
      .iter()
      .map(|key| backend.get_versioned(key, None, deadline)),
  )
  .await;
  for (latest_val, (at_start, at_latest)) in latest_val_li
    .iter()
    .zip(start_li.into_iter().zip(latest_li))
  {
    let at_start = at_start?;
    let at_latest = at_latest?;
    if at_start.as_ref().map(|v| v.version) != at_latest.as_ref().map(|v| v.version)
      || latest_val.as_deref() != at_start.as_ref().map(|v| v.val.as_slice())
    {
      return Ok(true);
    }
  }
  Ok(false)
}

/// Compares the original snapshot with the validation snapshot in key order
/// for every tracked SSI interval.
pub(in crate::txn) async fn validate_range_epochs<B: KvStore>(
  backend: &B,
  range_epoch_li: &RangeEpochSet,
  start_hlc: HlcTs,
  budget: TimeoutBudget,
) -> Result<()> {
  if range_epoch_li.is_empty() {
    return Ok(());
  }
  let deadline = budget.effective_deadline_checked()?;
  let probe = backend.begin(deadline).await?;
  let latest_hlc = probe.start_ts();
  let _ = probe.rollback().await;
  let mut compare = SnapshotCompare::new(backend, start_hlc, latest_hlc, budget);
  for (begin, end) in range_epoch_li.iter() {
    compare.validate(begin, end).await?;
  }
  Ok(())
}

/// Validation view comparing two snapshots while reusing paged `KvBatch` buffers.
struct SnapshotCompare<'a, B: KvStore> {
  old_scan: PageScan<'a, B>,
  new_scan: PageScan<'a, B>,
}

impl<'a, B: KvStore> SnapshotCompare<'a, B> {
  fn new(backend: &'a B, start_hlc: HlcTs, latest_hlc: HlcTs, budget: TimeoutBudget) -> Self {
    Self {
      old_scan: PageScan::new(backend, start_hlc, budget),
      new_scan: PageScan::new(backend, latest_hlc, budget),
    }
  }

  /// Streams the original and validation snapshots of one interval in key order.
  ///
  /// Keys visible only in the original snapshot were reclaimed historical
  /// epochs and are ignored. Keys visible only in the validation snapshot or
  /// carrying a different epoch token changed the predicate range.
  async fn validate(&mut self, begin: &[u8], end: &[u8]) -> Result<()> {
    self.old_scan.reset(begin, end);
    self.new_scan.reset(begin, end);
    let mut old_has = self.old_scan.ensure_ready().await?;
    let mut new_has = self.new_scan.ensure_ready().await?;
    loop {
      let old_cur = if old_has {
        Some(self.old_scan.current_epoch()?)
      } else {
        None
      };
      let new_cur = if new_has {
        Some(self.new_scan.current_epoch()?)
      } else {
        None
      };
      let step = match (old_cur, new_cur) {
        (None, None) => return Ok(()),
        (Some(_), None) => 1_u8,
        (None, Some(_)) => return Err(Error::Serialization("predicate range changed")),
        (Some((old_key, old_epoch)), Some((new_key, new_epoch))) => match old_key.cmp(new_key) {
          Ordering::Less => 1_u8,
          Ordering::Greater => return Err(Error::Serialization("predicate range changed")),
          Ordering::Equal => {
            if old_epoch != new_epoch {
              return Err(Error::Serialization("predicate range changed"));
            }
            3_u8
          }
        },
      };
      if step & 1 != 0 {
        old_has = self.old_scan.advance().await?;
      }
      if step & 2 != 0 {
        new_has = self.new_scan.advance().await?;
      }
    }
  }
}

/// Paged key-ordered scan over one `[begin, end)` interval at one snapshot.
///
/// Reuses one `KvBatch` arena across pages and intervals so validation memory
/// stays bounded without per-page or per-row vector allocations.
struct PageScan<'a, B: KvStore> {
  backend: &'a B,
  end: Vec<u8>,
  hlc: HlcTs,
  budget: TimeoutBudget,
  cursor: Vec<u8>,
  batch: KvBatch,
  pos: usize,
  done: bool,
}

impl<'a, B: KvStore> PageScan<'a, B> {
  fn new(backend: &'a B, hlc: HlcTs, budget: TimeoutBudget) -> Self {
    Self {
      backend,
      end: Vec::new(),
      hlc,
      budget,
      cursor: Vec::new(),
      batch: KvBatch::new(),
      pos: 0,
      done: true,
    }
  }

  fn reset(&mut self, begin: &[u8], end: &[u8]) {
    self.end.clear();
    self.end.extend_from_slice(end);
    self.cursor.clear();
    self.cursor.extend_from_slice(begin);
    self.batch.clear();
    self.pos = 0;
    self.done = !end.is_empty() && begin >= end;
  }

  fn current_epoch(&self) -> Result<(&[u8], u64)> {
    let (key, raw) = self
      .batch
      .iter()
      .nth(self.pos)
      .ok_or(Error::CorruptRow("SSI page cursor out of bounds"))?;
    Ok((key, decode_epoch(Some(raw))?))
  }

  async fn advance(&mut self) -> Result<bool> {
    self.pos = self.pos.saturating_add(1);
    self.ensure_ready().await
  }

  async fn ensure_ready(&mut self) -> Result<bool> {
    if self.pos < self.batch.len() {
      return Ok(true);
    }
    if self.done {
      return Ok(false);
    }
    self.batch.clear();
    self.pos = 0;
    let deadline = self.budget.effective_deadline_checked()?;
    let range = KeyRange::forward(
      self.cursor.as_slice(),
      self.end.as_slice(),
      SCAN_PAGE_MAX as usize,
    );
    let status = self
      .backend
      .scan_into(&range, Some(self.hlc), &mut self.batch, deadline)
      .await?;
    if self.batch.is_empty() {
      self.done = true;
      if status.has_more() {
        return Err(Error::Kv(KvErr::RowTooLarge));
      }
      return Ok(false);
    }
    if status.has_more()
      && let Some((last, _)) = self.batch.iter().next_back()
      && last >= self.cursor.as_slice()
    {
      self.cursor.clear();
      self.cursor.extend_from_slice(last);
      self.cursor.push(0);
      if !self.end.is_empty() && self.cursor.as_slice() >= self.end.as_slice() {
        self.done = true;
      }
    } else {
      self.done = true;
    }
    Ok(true)
  }
}

/// Tightens `[begin, end)` to the exact key span covered by a limit-bounded scan.
pub(in crate::txn) fn effective_scan_bounds<'a>(
  begin: &'a [u8],
  end: &'a [u8],
  limit: u32,
  reverse: bool,
  pair_li: &[SsiRange],
) -> KeyBoundPair<'a> {
  if limit == 0 || pair_li.len() < limit as usize {
    return (Cow::Borrowed(begin), Cow::Borrowed(end));
  }
  let Some((last_key, _)) = pair_li.last() else {
    return (Cow::Borrowed(begin), Cow::Borrowed(end));
  };
  if reverse {
    let eff_begin = if last_key.as_slice() > begin {
      Cow::Owned(last_key.clone())
    } else {
      Cow::Borrowed(begin)
    };
    (eff_begin, Cow::Borrowed(end))
  } else {
    let next = next_key(last_key);
    let eff_end = if end.is_empty() || next.as_slice() < end {
      Cow::Owned(next)
    } else {
      Cow::Borrowed(end)
    };
    (Cow::Borrowed(begin), eff_end)
  }
}
