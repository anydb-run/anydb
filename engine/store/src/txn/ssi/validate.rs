//! SSI predicate range validation, interval coalescing and scan bound clamping.

use std::{
  borrow::Cow, cell::OnceCell, cmp::Ordering, collections::BTreeMap, ops::Bound, time::Instant,
  vec::IntoIter,
};

use anydb_base::{TimeoutBudget, next_key};
use anydb_kv::{KvClient, ReadMode, ScanLockReq, ScanReq};
use anydb_kv_proto::kvrpcpb::Op;
use hipstr::LocalHipStr;
use smallvec::SmallVec;

use super::super::types::{SCAN_PAGE_MAX, SsiRange};
use crate::{
  error::{Error, Result},
  scope::decode_epoch,
};

type KeyBoundPair<'a> = (Cow<'a, [u8]>, Cow<'a, [u8]>);
type EpochRow = (Vec<u8>, Vec<u8>);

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

/// Checks every tracked SSI interval for live locks and compares the original
/// snapshot with the validation snapshot in key order.
pub(in crate::txn) async fn validate_range_epochs<B: KvClient>(
  backend: &B,
  range_epoch_li: &RangeEpochSet,
  start_ts: u64,
  budget: TimeoutBudget,
  request_source: &Option<LocalHipStr<'static>>,
) -> Result<()> {
  if range_epoch_li.is_empty() {
    return Ok(());
  }
  for (begin, end) in range_epoch_li.iter() {
    check_range_locks(backend, begin, end, start_ts, budget, request_source).await?;
  }
  let latest_ts = backend.tso().await?;
  let compare = SnapshotCompare {
    backend,
    start_ts,
    latest_ts,
    budget,
    source: request_source
      .clone()
      .unwrap_or_else(|| LocalHipStr::from("internal_sql")),
  };
  for (begin, end) in range_epoch_li.iter() {
    compare.validate(begin, end).await?;
  }
  Ok(())
}

/// Validation view of one stored range interval across two snapshots.
struct SnapshotCompare<'a, B: KvClient> {
  backend: &'a B,
  start_ts: u64,
  latest_ts: u64,
  budget: TimeoutBudget,
  source: LocalHipStr<'static>,
}

impl<B: KvClient> SnapshotCompare<'_, B> {
  /// Streams the original and validation snapshots of one interval in key order.
  ///
  /// Keys visible only in the original snapshot were reclaimed historical
  /// epochs and are ignored. Keys visible only in the validation snapshot or
  /// carrying a different epoch token changed the predicate range.
  async fn validate(&self, begin: &[u8], end: &[u8]) -> Result<()> {
    let mut old_scan = PageScan::new(
      self.backend,
      begin,
      end,
      self.start_ts,
      self.budget,
      self.source.clone(),
    );
    let mut new_scan = PageScan::new(
      self.backend,
      begin,
      end,
      self.latest_ts,
      self.budget,
      self.source.clone(),
    );
    let mut old_row = next_epoch_row(&mut old_scan).await?;
    let mut new_row = next_epoch_row(&mut new_scan).await?;
    loop {
      match (&old_row, &new_row) {
        (None, None) => return Ok(()),
        (Some(_), None) => old_row = next_epoch_row(&mut old_scan).await?,
        (None, Some(_)) => return Err(Error::Serialization("predicate range changed")),
        (Some((old_key, old_epoch)), Some((new_key, new_epoch))) => match old_key.cmp(new_key) {
          Ordering::Less => old_row = next_epoch_row(&mut old_scan).await?,
          Ordering::Greater => return Err(Error::Serialization("predicate range changed")),
          Ordering::Equal => {
            if old_epoch != new_epoch {
              return Err(Error::Serialization("predicate range changed"));
            }
            old_row = next_epoch_row(&mut old_scan).await?;
            new_row = next_epoch_row(&mut new_scan).await?;
          }
        },
      }
    }
  }
}

/// Reads and decodes one epoch row from a paged snapshot cursor.
async fn next_epoch_row<B: KvClient>(scan: &mut PageScan<'_, B>) -> Result<Option<(Vec<u8>, u64)>> {
  let Some((key, raw)) = scan.next().await? else {
    return Ok(None);
  };
  Ok(Some((key, decode_epoch(Some(&raw))?)))
}

/// Paged key-ordered scan over one `[begin, end)` interval at one snapshot.
///
/// Only one storage page is resident at a time, so validation memory stays
/// bounded by the page limit instead of the number of epoch keys.
struct PageScan<'a, B: KvClient> {
  backend: &'a B,
  end: Vec<u8>,
  ts: u64,
  budget: TimeoutBudget,
  source: LocalHipStr<'static>,
  cursor: Vec<u8>,
  page: IntoIter<EpochRow>,
  done: bool,
}

impl<'a, B: KvClient> PageScan<'a, B> {
  fn new(
    backend: &'a B,
    begin: &[u8],
    end: &[u8],
    ts: u64,
    budget: TimeoutBudget,
    source: LocalHipStr<'static>,
  ) -> Self {
    Self {
      backend,
      end: end.to_vec(),
      ts,
      budget,
      source,
      cursor: begin.to_vec(),
      page: Vec::new().into_iter(),
      done: false,
    }
  }

  async fn next(&mut self) -> Result<Option<EpochRow>> {
    loop {
      if let Some(row) = self.page.next() {
        return Ok(Some(row));
      }
      if self.done {
        return Ok(None);
      }
      // Drop the exhausted page buffer before requesting the next page.
      self.page = Vec::new().into_iter();
      let page = self
        .backend
        .scan(ScanReq {
          begin: self.cursor.clone(),
          end: self.end.clone(),
          limit: SCAN_PAGE_MAX,
          ts: self.ts,
          mode: ReadMode::Leader,
          busy_threshold_ms: 0,
          not_fill_cache: false,
          request_source: self.source.clone(),
          budget: self.budget,
          now: Instant::now(),
        })
        .await?;
      if page.is_empty() {
        self.done = true;
        return Ok(None);
      }
      let full_page = page.len() == SCAN_PAGE_MAX as usize;
      if full_page
        && let Some((last, _)) = page.last()
        && let next = next_key(last)
        && next > self.cursor
        && (self.end.is_empty() || next.as_slice() < self.end.as_slice())
      {
        self.cursor = next;
      } else {
        self.done = true;
      }
      self.page = page.into_iter();
    }
  }
}

/// Scans live locks inside `[begin, end)` to detect concurrent prewrite intents.
async fn check_range_locks<B: KvClient>(
  backend: &B,
  begin: &[u8],
  end: &[u8],
  start_ts: u64,
  budget: TimeoutBudget,
  request_source: &Option<LocalHipStr<'static>>,
) -> Result<()> {
  let mut cursor = begin.to_vec();
  loop {
    let resp = match backend
      .scan_lock(ScanLockReq {
        start: cursor,
        end: end.to_vec(),
        max_version: u64::MAX,
        limit: SCAN_PAGE_MAX,
        max_byte: 0,
        budget,
        now: Instant::now(),
        request_source: request_source.clone(),
      })
      .await
    {
      Ok(resp) => resp,
      Err(err) => return Err(Error::from(err)),
    };
    for lock in &resp.lock_li {
      if lock.lock_ts == start_ts {
        continue;
      }
      if lock.lock_type == Op::SharedLock as i32 && lock.shared_lock_li.is_empty() {
        continue;
      }
      // `min_commit_ts` on an async-commit lock is only a lower bound; the
      // writer could resolve a `commit_ts > latest_ts` before cleanup, so any
      // pending async-commit lock inside the scanned predicate interval conflicts.
      let _logical = backend.keyspace().strip_key(&lock.key)?;
      return Err(Error::Serialization("predicate range locked"));
    }
    let Some(next_start) = resp.next_start else {
      break;
    };
    if !end.is_empty() && next_start.as_slice() >= end {
      break;
    }
    cursor = next_start;
  }
  Ok(())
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
