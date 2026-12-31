//! Trait implementations (`KvStore`, `CdcSource`) for [`MemKvStore`].

use std::{collections::BTreeMap, ops::Bound, rc::Rc};

use anydb_spi_kv::{
  CdcCursor, CdcEvent, CdcOldEvent, CdcOldPage, CdcOldValue, CdcOp, CdcPage, CdcSource, KeyRange,
  KvBatch, KvErr, KvResult, KvStore, ScanStatus, ShardFence, VersionedVal, WriteCond, WriteItem,
  WriteOp, prev_cdc_read_ts,
};
use anydb_spi_type::{DeadlineMs, Epoch};
use hlc_clock::HlcTs;
use ihash::{HashSet, HashSetExt};

use super::{
  MemKvStore, MemKvTxn,
  state::{check_deadline, latest_from_ver},
};

impl MemKvStore {
  pub(super) fn poll_cdc_with_filter<F>(
    &self,
    after: CdcCursor,
    limit: usize,
    deadline: Option<DeadlineMs>,
    mut map_key: F,
  ) -> KvResult<CdcPage>
  where
    F: FnMut(&[u8]) -> Option<Vec<u8>>,
  {
    check_deadline(deadline)?;
    if limit == 0 {
      return Ok(CdcPage {
        event_li: Vec::new(),
        next_cursor: after,
        has_more: false,
      });
    }
    let state = self.state.borrow();
    let start = state.cdc_log.partition_point(|ev| ev.cursor() <= after);
    let avail = &state.cdc_log[start..];
    let mut event_li = Vec::with_capacity(limit.min(avail.len()));
    let mut has_more = false;
    for ev in avail {
      if let Some(key) = map_key(&ev.key) {
        if event_li.len() >= limit {
          has_more = true;
          break;
        }
        event_li.push(CdcEvent {
          start_ts: ev.start_ts,
          commit_ts: ev.commit_ts,
          seq: ev.seq,
          txn_source: ev.txn_source,
          op: ev.op,
          key,
          val: ev.val.clone(),
        });
      }
    }
    let next_cursor = event_li.last().map_or_else(
      || avail.last().map_or(after, CdcEvent::cursor),
      CdcEvent::cursor,
    );
    Ok(CdcPage {
      event_li,
      next_cursor,
      has_more,
    })
  }

  pub(super) async fn write_batch_inner(
    &self,
    fence_li: &[ShardFence],
    item_li: &[WriteItem],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<HlcTs> {
    check_deadline(deadline)?;
    let mut state = self.state.borrow_mut();
    state.verify_fence_li(fence_li)?;
    let mut merged: BTreeMap<&[u8], (&WriteOp, WriteCond)> = BTreeMap::new();
    for item in item_li {
      state.validate_key(&item.key)?;
      state.check_write_lock(&item.key, None)?;
      if let Some(prev) = merged.get_mut(item.key.as_slice()) {
        prev.1 = prev.1.merge(item.cond)?;
        prev.0 = &item.op;
      } else {
        merged.insert(item.key.as_slice(), (&item.op, item.cond));
      }
    }
    let head_ts = state.clock;
    let mut folded = Vec::with_capacity(merged.len());
    for (key, (op, cond)) in merged {
      state.validate_cond(key, cond, head_ts)?;
      folded.push(WriteItem {
        key: key.to_vec(),
        op: match op {
          WriteOp::Put(v) => WriteOp::Put(v.clone()),
          WriteOp::Delete => WriteOp::Delete,
        },
        cond,
      });
    }
    let commit_ts = state.next_ts()?;
    state.apply_all(&folded, 0, commit_ts, commit_ts);
    Ok(commit_ts)
  }

  pub(super) async fn delete_range_inner(
    &self,
    fence_li: &[ShardFence],
    start: &[u8],
    end: &[u8],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<u64> {
    check_deadline(deadline)?;
    if !end.is_empty() && start > end {
      return Err(KvErr::InvalidRange);
    }
    let mut state = self.state.borrow_mut();
    state.verify_fence_li(fence_li)?;
    if !end.is_empty() && start == end {
      return Ok(0);
    }
    let upper = if end.is_empty() {
      Bound::Unbounded
    } else {
      Bound::Excluded(end)
    };
    if state
      .locks
      .range::<[u8], _>((Bound::Included(start), upper))
      .next()
      .is_some()
    {
      return Err(KvErr::KeyLocked);
    }
    let head_ts = state.clock;
    let live_key_li: Vec<Vec<u8>> = state
      .data
      .range::<[u8], _>((Bound::Included(start), upper))
      .filter_map(|(k, ver_li)| latest_from_ver(ver_li, head_ts).map(|_| k.clone()))
      .collect();
    if live_key_li.is_empty() {
      return Ok(0);
    }
    let removed_live = live_key_li.len() as u64;
    let commit_ts = state.next_ts()?;
    for (idx, key) in live_key_li.into_iter().enumerate() {
      // Preserve prior MVCC versions with a delete tombstone for snapshot isolation.
      state
        .data
        .entry(key.clone())
        .or_default()
        .push((commit_ts, None));
      let seq = u32::try_from(idx.saturating_add(1)).unwrap_or(u32::MAX);
      state.cdc_log.push(CdcEvent {
        start_ts: commit_ts,
        commit_ts,
        seq,
        txn_source: 0,
        op: CdcOp::Delete,
        key,
        val: None,
      });
    }
    Ok(removed_live)
  }
}

impl KvStore for MemKvStore {
  type Txn = MemKvTxn;

  fn epoch(&self) -> Epoch {
    Epoch::new(self.state.borrow().epoch)
  }

  fn shard_fence(&self, key: &[u8]) -> KvResult<ShardFence> {
    let state = self.state.borrow();
    if key.len() > state.max_key_len {
      return Err(KvErr::KeyTooLarge);
    }
    Ok(state.current_fence())
  }

  async fn get(
    &self,
    key: &[u8],
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Option<Vec<u8>>> {
    check_deadline(deadline)?;
    let state = self.state.borrow();
    let ts = read_ts.unwrap_or(state.clock);
    Ok(state.latest_at(key, ts))
  }

  async fn get_versioned(
    &self,
    key: &[u8],
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Option<VersionedVal>> {
    check_deadline(deadline)?;
    let state = self.state.borrow();
    let ts = read_ts.unwrap_or(state.clock);
    Ok(state.latest_versioned_at(key, ts))
  }

  async fn batch_get(
    &self,
    key_li: &[&[u8]],
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Vec<Option<Vec<u8>>>> {
    check_deadline(deadline)?;
    let state = self.state.borrow();
    let ts = read_ts.unwrap_or(state.clock);
    Ok(key_li.iter().map(|k| state.latest_at(k, ts)).collect())
  }

  async fn scan_into(
    &self,
    range: &KeyRange,
    read_ts: Option<HlcTs>,
    out: &mut KvBatch,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<ScanStatus> {
    self
      .scan_mapped_into(range, read_ts, out, deadline, |k| Ok(k))
      .await
  }

  async fn write_batch(
    &self,
    fence_li: &[ShardFence],
    item_li: &[WriteItem],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<HlcTs> {
    self.write_batch_inner(fence_li, item_li, deadline).await
  }

  async fn delete_range(
    &self,
    fence_li: &[ShardFence],
    start: &[u8],
    end: &[u8],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<u64> {
    self
      .delete_range_inner(fence_li, start, end, deadline)
      .await
  }

  async fn begin(&self, deadline: Option<DeadlineMs>) -> KvResult<Self::Txn> {
    check_deadline(deadline)?;
    let mut state = self.state.borrow_mut();
    let start_ts = state.next_ts()?;
    let txn_id = state.alloc_txn_id();
    Ok(MemKvTxn {
      state: Rc::clone(&self.state),
      txn_id,
      start_ts,
      txn_source: 0,
      write_map: BTreeMap::new(),
      held_lock_set: HashSet::new(),
      lock_ts_map: BTreeMap::new(),
    })
  }
}

impl CdcSource for MemKvStore {
  #[inline]
  fn is_keyspace_scoped(&self) -> bool {
    false
  }

  async fn poll_cdc(
    &self,
    after: CdcCursor,
    limit: usize,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<CdcPage> {
    self.poll_cdc_with_filter(after, limit, deadline, |k| Some(k.to_vec()))
  }

  async fn poll_cdc_with_old(
    &self,
    after: CdcCursor,
    limit: usize,
    old_value: bool,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<CdcOldPage> {
    let page = self.poll_cdc(after, limit, deadline).await?;
    let mut event_li = Vec::with_capacity(page.event_li.len());
    for event in page.event_li {
      let old = if old_value {
        let read_ts = prev_cdc_read_ts(event.commit_ts);
        CdcOldValue::from_option(self.get(&event.key, Some(read_ts), deadline).await?)
      } else {
        CdcOldValue::NotRequested
      };
      event_li.push(CdcOldEvent {
        event,
        old_value: old,
      });
    }
    Ok(CdcOldPage {
      event_li,
      next_cursor: page.next_cursor,
      has_more: page.has_more,
    })
  }
}
