//! Ordered scan batch writer and linear two-pointer merge over staged transaction writes.

use core::cmp::Ordering;
use std::{collections::BTreeMap, ops::Bound};

use anydb_kv_rpc::{KvLocalStore, map_rpc_to_kv_err};
use anydb_spi_kv::{
  KeyRange, KvBatch, KvBatchPushErr, KvErr, KvPair, KvResult, ScanStatus, ScanStop, WriteItem,
  WriteOp,
};
use anydb_spi_type::{DeadlineMs, Epoch};
use hlc_clock::HlcTs;

use super::RemoteKvStore;

pub(super) type StagedWriteRef<'a> = (&'a [u8], Option<&'a [u8]>);

/// Pushes already-ordered `(key, val)` items directly into `out` without `BTreeMap` allocation.
pub(in crate::server) fn push_ordered_into_batch<'a, I>(
  iter: I,
  limit: usize,
  server_has_more: bool,
  out: &mut KvBatch,
) -> KvResult<ScanStatus>
where
  I: Iterator<Item = (&'a [u8], &'a [u8])>,
{
  out.clear();
  if limit == 0 {
    return Ok(ScanStatus::Exhausted);
  }
  let mut pushed = 0_usize;
  for (k, v) in iter {
    if pushed >= limit {
      return Ok(ScanStatus::More(ScanStop::Limit));
    }
    match out.try_push_pair(k, v) {
      Ok(()) => pushed += 1,
      Err(KvBatchPushErr::BatchFull) => return Ok(ScanStatus::More(ScanStop::BatchFull)),
      Err(KvBatchPushErr::RowTooLarge) => {
        return if pushed == 0 {
          Err(KvErr::RowTooLarge)
        } else {
          Ok(ScanStatus::More(ScanStop::BatchFull))
        };
      }
    }
  }
  if server_has_more && pushed >= limit {
    Ok(ScanStatus::More(ScanStop::Limit))
  } else {
    Ok(ScanStatus::Exhausted)
  }
}

pub(super) async fn fetch_scan_with_writes<'a, S: KvLocalStore + 'static>(
  store: &RemoteKvStore<S>,
  write_map: &'a BTreeMap<Vec<u8>, WriteItem>,
  range: &KeyRange,
  read_ts: HlcTs,
  deadline: Option<DeadlineMs>,
) -> KvResult<(Vec<KvPair>, Vec<StagedWriteRef<'a>>, bool)> {
  let bounds = if range.end.is_empty() {
    write_map.range::<[u8], _>((Bound::Included(range.start.as_slice()), Bound::Unbounded))
  } else {
    write_map.range::<[u8], _>((
      Bound::Included(range.start.as_slice()),
      Bound::Excluded(range.end.as_slice()),
    ))
  };
  let staged: Vec<StagedWriteRef<'a>> = if range.reverse {
    bounds
      .rev()
      .map(|(k, item)| {
        let val = match &item.op {
          WriteOp::Put(v) => Some(v.as_slice()),
          WriteOp::Delete => None,
        };
        (k.as_slice(), val)
      })
      .collect()
  } else {
    bounds
      .map(|(k, item)| {
        let val = match &item.op {
          WriteOp::Put(v) => Some(v.as_slice()),
          WriteOp::Delete => None,
        };
        (k.as_slice(), val)
      })
      .collect()
  };

  let mut fetch_range = range.clone();
  if !staged.is_empty() {
    fetch_range.limit = range.limit.saturating_add(staged.len());
  }
  let (pairs, server_has_more) = store
    .coord
    .scan_page(&fetch_range, read_ts, deadline)
    .await
    .map_err(|err| map_rpc_to_kv_err(err, Epoch::new(0)))?;
  Ok((pairs, staged, server_has_more))
}

pub(super) fn for_each_merged_entry<'a, F>(
  pairs: &'a [KvPair],
  staged: &[StagedWriteRef<'a>],
  reverse: bool,
  mut emit: F,
) where
  F: FnMut(&'a [u8], &'a [u8]) -> bool,
{
  let (mut p_idx, mut w_idx) = (0_usize, 0_usize);
  while p_idx < pairs.len() && w_idx < staged.len() {
    let p = &pairs[p_idx];
    let (w_key, w_val) = staged[w_idx];
    let cmp = p.key.as_slice().cmp(w_key);
    let take_server = if reverse {
      cmp == Ordering::Greater
    } else {
      cmp == Ordering::Less
    };
    let take_write = if reverse {
      cmp == Ordering::Less
    } else {
      cmp == Ordering::Greater
    };
    if take_server {
      if !emit(p.key.as_slice(), p.val.as_slice()) {
        return;
      }
      p_idx += 1;
    } else if take_write {
      if let Some(val) = w_val
        && !emit(w_key, val)
      {
        return;
      }
      w_idx += 1;
    } else {
      if let Some(val) = w_val
        && !emit(w_key, val)
      {
        return;
      }
      p_idx += 1;
      w_idx += 1;
    }
  }
  while p_idx < pairs.len() {
    let p = &pairs[p_idx];
    if !emit(p.key.as_slice(), p.val.as_slice()) {
      return;
    }
    p_idx += 1;
  }
  while w_idx < staged.len() {
    let (w_key, w_val) = staged[w_idx];
    if let Some(val) = w_val
      && !emit(w_key, val)
    {
      return;
    }
    w_idx += 1;
  }
}
