//! Remote KV RPC client, 2PC coordinator transaction, and bounded per-core CDC ring (`P02`).

use std::{
  cell::{Cell, RefCell},
  collections::{BTreeMap, BTreeSet, VecDeque},
  mem,
  ops::Bound,
  rc::Rc,
};

use anydb_kv_rpc::{
  ClusterTxnCoord, KV_WIRE_VERSION, KvLocalStore, KvRpcClient, KvRpcErr, KvScanItem, KvScanReq,
  KvTxnDeleteRangeReq, KvTxnGetResp, KvTxnLockReq, KvTxnUnlockPessReq, LOCK_MODE_EXCLUSIVE,
  LOCK_MODE_SHARED, LOCK_WAIT_BLOCK, LOCK_WAIT_NO_WAIT, TxnCommitCtx, map_rpc_to_kv_err,
  merge_write_cond, scan_map_into_batch,
};
use anydb_spi_kv::{
  CdcCursor, CdcEvent, CdcOp, CommitRes, KeyRange, KvBatch, KvErr, KvPair, KvResult, KvTxn,
  LockMode, LockWaitPolicy, ScanStatus, ShardFence, WriteCond, WriteItem, WriteOp,
};
use anydb_spi_type::{DeadlineMs, Epoch, NodeId, ShardId};
use hio::PlatDriver;
use hio_exec::spawn_local;
use hio_rpc::CallBudget;
use hio_sync::Notify;
use hlc_clock::{DEFAULT_MAX_DRIFT_MS, HlcClock, HlcTs, SysWallClock};

/// Bounded per-core CDC ring retaining recent committed writes without unbounded growth.
pub(super) const MAX_CDC_EVENTS: usize = 4096;
const MAX_KEY_LEN: usize = 4096;
const DEFAULT_PESS_LEASE_TTL_MS: u64 = 30_000;
const DELETE_RANGE_PAGE_LIMIT: usize = 4096;

/// Empty `KvLocalStore` used on query-only / remote-client cores with zero local shards.
#[derive(Clone, Copy, Default)]
pub struct NoLocalKv;

impl KvLocalStore for NoLocalKv {
  async fn get(&self, _: ShardId, _: Option<Epoch>, _: &[u8]) -> Result<Option<Vec<u8>>, KvRpcErr> {
    Err(KvRpcErr::NotHeld(ShardId(0)))
  }
  async fn put(&self, _: ShardId, _: Option<Epoch>, _: Vec<u8>, _: Vec<u8>) -> Result<(), KvRpcErr> {
    Err(KvRpcErr::NotHeld(ShardId(0)))
  }
  async fn delete(&self, _: ShardId, _: Option<Epoch>, _: Vec<u8>) -> Result<(), KvRpcErr> {
    Err(KvRpcErr::NotHeld(ShardId(0)))
  }
  async fn scan(&self, _: ShardId, _: Option<Epoch>, _: &KvScanReq) -> Result<Vec<KvScanItem>, KvRpcErr> {
    Err(KvRpcErr::NotHeld(ShardId(0)))
  }
  async fn txn_get(
    &self,
    _: ShardId,
    _: Option<Epoch>,
    _: anydb_kv_rpc::KvTxnGetReq,
  ) -> Result<KvTxnGetResp, KvRpcErr> {
    Err(KvRpcErr::NotHeld(ShardId(0)))
  }
}

pub(super) fn map_rpc_err_with_fences(err: KvRpcErr, fence_li: &[ShardFence]) -> KvErr {
  let actual = match &err {
    KvRpcErr::StaleEpoch { shard, .. } => fence_li
      .iter()
      .find(|f| f.shard == *shard)
      .map_or(Epoch::new(0), |f| f.epoch),
    _ => Epoch::new(0),
  };
  map_rpc_to_kv_err(err, actual)
}

#[derive(Default)]
pub(super) struct CdcRing {
  pub(super) events: VecDeque<CdcEvent>,
  pub(super) evicted_through: Option<CdcCursor>,
}

pub(super) fn record_cdc_events(
  cdc_log: &RefCell<CdcRing>,
  commit_wake: Option<&Rc<Notify>>,
  commit_ts: HlcTs,
  txn_source: u8,
  item_li: &[WriteItem],
) {
  if item_li.is_empty() {
    return;
  }
  {
    let mut ring = cdc_log.borrow_mut();
    for (idx, item) in item_li.iter().enumerate() {
      if ring.events.len() >= MAX_CDC_EVENTS
        && let Some(evicted) = ring.events.pop_front()
      {
        let cur = evicted.cursor();
        ring.evicted_through = Some(match ring.evicted_through {
          Some(prev) if prev >= cur => prev,
          _ => cur,
        });
      }
      let seq = u32::try_from(idx.saturating_add(1)).unwrap_or(u32::MAX);
      let (op, val) = match &item.op {
        WriteOp::Put(v) => (CdcOp::Put, Some(v.clone())),
        WriteOp::Delete => (CdcOp::Delete, None),
      };
      ring.events.push_back(CdcEvent {
        commit_ts,
        seq,
        txn_source,
        op,
        key: item.key.clone(),
        val,
      });
    }
  }
  if let Some(wake) = commit_wake {
    wake.notify_one();
  }
}

/// Shared remote KV client and 2PC coordinator for query-only / stateless cores.
pub struct RemoteKvStore<S: KvLocalStore + 'static = NoLocalKv> {
  pub(super) client: Rc<KvRpcClient<PlatDriver, S>>,
  pub(super) coord: Rc<ClusterTxnCoord<PlatDriver, S, SysWallClock>>,
  pub(super) clock: Rc<HlcClock<SysWallClock>>,
  pub(super) now_ms: Rc<Cell<u64>>,
}

impl<S: KvLocalStore + 'static> Clone for RemoteKvStore<S> {
  fn clone(&self) -> Self {
    Self {
      client: Rc::clone(&self.client),
      coord: Rc::clone(&self.coord),
      clock: Rc::clone(&self.clock),
      now_ms: Rc::clone(&self.now_ms),
    }
  }
}

impl<S: KvLocalStore + 'static> RemoteKvStore<S> {
  /// Constructs a remote KV store backed by `client` and its `ClusterRouter`.
  pub fn new(client: Rc<KvRpcClient<PlatDriver, S>>) -> KvResult<Self> {
    let clock = Rc::new(
      HlcClock::new(SysWallClock, DEFAULT_MAX_DRIFT_MS)
        .map_err(|err| KvErr::Internal(err.to_string().into()))?,
    );
    let init_now = hio_exec::try_now_ms().unwrap_or(0);
    let now_ms = Rc::new(Cell::new(init_now));
    let coord = Rc::new(ClusterTxnCoord::new(
      Rc::clone(&client),
      Rc::clone(&clock),
      Rc::clone(&now_ms),
    ));
    Ok(Self {
      client,
      coord,
      clock,
      now_ms,
    })
  }

  pub(super) fn refresh_now(&self) -> KvResult<u64> {
    let now = hio_exec::try_now_ms()
      .map_err(|_| KvErr::Internal(Box::from("hio runtime monotonic clock unavailable")))?;
    self.now_ms.set(now);
    Ok(now)
  }
}

/// Active transaction on [`RemoteKvStore`].
pub struct RemoteKvTxn<S: KvLocalStore + 'static = NoLocalKv> {
  pub(super) store: RemoteKvStore<S>,
  pub(super) cdc_log: Rc<RefCell<CdcRing>>,
  pub(super) commit_wake: Option<Rc<Notify>>,
  pub(super) txn_id: u64,
  pub(super) start_ts: HlcTs,
  pub(super) txn_source: u8,
  pub(super) write_map: BTreeMap<Vec<u8>, WriteItem>,
  pub(super) held_locks: BTreeSet<Vec<u8>>,
  pub(super) lock_ts_map: BTreeMap<Vec<u8>, HlcTs>,
}

impl<S: KvLocalStore + 'static> Drop for RemoteKvTxn<S> {
  fn drop(&mut self) {
    if self.held_locks.is_empty() {
      return;
    }
    let keys: Vec<Vec<u8>> = mem::take(&mut self.held_locks).into_iter().collect();
    self.lock_ts_map.clear();
    let store = self.store.clone();
    let txn_id = self.txn_id;
    drop(spawn_local(async move {
      let _ = release_key_list(&store, txn_id, keys).await;
    }));
  }
}

impl<S: KvLocalStore + 'static> RemoteKvTxn<S> {
  fn validate_key(key: &[u8]) -> KvResult<()> {
    if key.is_empty() {
      return Err(KvErr::InvalidRange);
    }
    if key.len() > MAX_KEY_LEN {
      return Err(KvErr::KeyTooLarge);
    }
    Ok(())
  }

  fn stage(&mut self, key: Vec<u8>, op: WriteOp, cond: WriteCond) -> KvResult<()> {
    Self::validate_key(&key)?;
    let merged_cond = match self.write_map.get(&key) {
      Some(prev) => merge_write_cond(prev.cond, cond)?,
      None => cond,
    };
    self.write_map.insert(
      key.clone(),
      WriteItem {
        key,
        op,
        cond: merged_cond,
      },
    );
    Ok(())
  }
}

impl<S: KvLocalStore + 'static> KvTxn for RemoteKvTxn<S> {
  fn start_ts(&self) -> HlcTs {
    self.start_ts
  }

  async fn get(&self, key: &[u8], deadline: Option<DeadlineMs>) -> KvResult<Option<Vec<u8>>> {
    check_remote_deadline(&self.store, deadline)?;
    if let Some(item) = self.write_map.get(key) {
      return Ok(match &item.op {
        WriteOp::Put(val) => Some(val.clone()),
        WriteOp::Delete => None,
      });
    }
    self
      .store
      .coord
      .get_versioned_at(key, self.start_ts, deadline)
      .await
      .map(|opt| opt.map(|v| v.val))
      .map_err(|err| map_rpc_to_kv_err(err, Epoch::new(0)))
  }

  async fn batch_get(
    &self,
    key_li: &[&[u8]],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Vec<Option<Vec<u8>>>> {
    let mut out = Vec::with_capacity(key_li.len());
    for key in key_li {
      out.push(self.get(key, deadline).await?);
    }
    Ok(out)
  }

  async fn scan(&self, range: &KeyRange, deadline: Option<DeadlineMs>) -> KvResult<Vec<KvPair>> {
    check_remote_deadline(&self.store, deadline)?;
    if !range.end.is_empty() && range.start > range.end {
      return Err(KvErr::InvalidRange);
    }
    if range.limit == 0 || (!range.end.is_empty() && range.start == range.end) {
      return Ok(Vec::new());
    }
    let (merged, _) =
      scan_merged_map(&self.store, &self.write_map, range, self.start_ts, deadline).await?;
    let mut out = Vec::new();
    if range.reverse {
      for (key, val_opt) in merged.into_iter().rev() {
        if let Some(val) = val_opt {
          out.push(KvPair { key, val });
          if out.len() >= range.limit {
            break;
          }
        }
      }
    } else {
      for (key, val_opt) in merged {
        if let Some(val) = val_opt {
          out.push(KvPair { key, val });
          if out.len() >= range.limit {
            break;
          }
        }
      }
    }
    Ok(out)
  }

  async fn scan_into(
    &self,
    range: &KeyRange,
    out: &mut KvBatch,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<ScanStatus> {
    out.clear();
    check_remote_deadline(&self.store, deadline)?;
    if !range.end.is_empty() && range.start > range.end {
      return Err(KvErr::InvalidRange);
    }
    if range.limit == 0 || (!range.end.is_empty() && range.start == range.end) {
      return Ok(ScanStatus::Exhausted);
    }
    let (merged, server_has_more) =
      scan_merged_map(&self.store, &self.write_map, range, self.start_ts, deadline).await?;
    scan_map_into_batch(merged, range.reverse, range.limit, server_has_more, out)
  }

  fn put(&mut self, key: Vec<u8>, val: Vec<u8>) -> KvResult<()> {
    self.stage(key, WriteOp::Put(val), WriteCond::None)
  }

  fn put_cond(&mut self, key: Vec<u8>, val: Vec<u8>, cond: WriteCond) -> KvResult<()> {
    self.stage(key, WriteOp::Put(val), cond)
  }

  fn delete(&mut self, key: Vec<u8>) -> KvResult<()> {
    self.stage(key, WriteOp::Delete, WriteCond::None)
  }

  fn delete_cond(&mut self, key: Vec<u8>, cond: WriteCond) -> KvResult<()> {
    self.stage(key, WriteOp::Delete, cond)
  }

  fn set_txn_source(&mut self, txn_source: u64) {
    self.txn_source = (txn_source & 0xFF) as u8;
  }

  async fn lock_keys(
    &mut self,
    key_li: &[&[u8]],
    mode: LockMode,
    wait: LockWaitPolicy,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<()> {
    for key in key_li {
      Self::validate_key(key)?;
    }
    check_remote_deadline(&self.store, deadline)?;
    if key_li.is_empty() {
      return Ok(());
    }
    let now_ms = self.store.now_ms.get();
    let budget = self
      .store
      .client
      .call_budget(deadline)
      .map_err(|e| map_rpc_to_kv_err(e, Epoch::new(0)))?;

    let mut sorted_keys: Vec<Vec<u8>> = key_li.iter().map(|k| (*k).to_vec()).collect();
    sorted_keys.sort();
    sorted_keys.dedup();
    let primary_key = self
      .write_map
      .keys()
      .next()
      .map_or_else(|| sorted_keys[0].clone(), |k| k.min(&sorted_keys[0]).clone());

    let mode_wire = match mode {
      LockMode::Exclusive => LOCK_MODE_EXCLUSIVE,
      LockMode::Shared => LOCK_MODE_SHARED,
    };
    let wait_wire = match wait {
      LockWaitPolicy::Block => LOCK_WAIT_BLOCK,
      LockWaitPolicy::NoWait => LOCK_WAIT_NO_WAIT,
    };

    // Group contiguous keys by shard in canonical sorted order to prevent cross-shard deadlocks.
    type ShardKeyBatch = (Vec<u8>, Vec<Vec<u8>>);
    let mut batches: Vec<ShardKeyBatch> = Vec::new();
    let mut cur_shard: Option<ShardId> = None;
    for key in &sorted_keys {
      let target = self
        .store
        .client
        .route_key(key, now_ms)
        .map_err(|err| KvErr::Internal(err.to_string().into()))?;
      if cur_shard == Some(target.shard)
        && let Some(last) = batches.last_mut()
      {
        last.1.push(key.clone());
      } else {
        cur_shard = Some(target.shard);
        batches.push((key.clone(), vec![key.clone()]));
      }
    }

    let mut newly_locked_all: Vec<Vec<u8>> = Vec::new();
    for (route_key, batch_keys) in batches {
      let req = KvTxnLockReq {
        wire_ver: KV_WIRE_VERSION,
        shard_id: 0,
        epoch: None,
        txn_id: self.txn_id,
        key_li: batch_keys.clone(),
        primary_key: primary_key.clone(),
        mode: mode_wire,
        wait: wait_wire,
        lease_ttl_ms: DEFAULT_PESS_LEASE_TTL_MS,
      };
      match self
        .store
        .client
        .txn_lock_with_budget(&route_key, req, now_ms, budget)
        .await
      {
        Ok(resp) => {
          let lock_ts = HlcTs::new(resp.lock_ms, resp.lock_log);
          for k in batch_keys {
            if !self.held_locks.contains(&k) {
              newly_locked_all.push(k.clone());
            }
            self.held_locks.insert(k.clone());
            self.lock_ts_map.insert(k, lock_ts);
          }
        }
        Err(err) => {
          if !newly_locked_all.is_empty() {
            for k in &newly_locked_all {
              self.held_locks.remove(k);
              self.lock_ts_map.remove(k);
            }
            let _ = release_key_list(&self.store, self.txn_id, newly_locked_all).await;
          }
          return Err(map_rpc_to_kv_err(err, Epoch::new(0)));
        }
      }
    }
    Ok(())
  }

  async fn unlock_keys(&mut self, key_li: &[&[u8]]) -> KvResult<()> {
    if key_li.is_empty() {
      return Ok(());
    }
    let keys: Vec<Vec<u8>> = key_li.iter().map(|k| (*k).to_vec()).collect();
    for k in &keys {
      self.held_locks.remove(k);
      self.lock_ts_map.remove(k);
    }
    release_key_list(&self.store, self.txn_id, keys).await
  }

  async fn commit(
    mut self,
    fence_li: &[ShardFence],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<CommitRes> {
    check_remote_deadline(&self.store, deadline)?;
    let item_li: Vec<WriteItem> = mem::take(&mut self.write_map).into_values().collect();
    if let Err(err) = check_remote_fences(&self.store, fence_li, &item_li) {
      let keys: Vec<Vec<u8>> = mem::take(&mut self.held_locks).into_iter().collect();
      self.lock_ts_map.clear();
      let _ = release_key_list(&self.store, self.txn_id, keys).await;
      return Err(err);
    }

    let lock_ts_map = mem::take(&mut self.lock_ts_map);
    let res = self
      .store
      .coord
      .commit_items(TxnCommitCtx {
        txn_id: self.txn_id,
        start_ts: self.start_ts,
        lock_ts_map,
        fence_li: fence_li.to_vec(),
        item_li: item_li.clone(),
        txn_source: self.txn_source,
        deadline,
      })
      .await
      .map_err(|err| map_rpc_err_with_fences(err, fence_li));

    if !self.held_locks.is_empty() {
      let keys: Vec<Vec<u8>> = mem::take(&mut self.held_locks).into_iter().collect();
      let _ = release_key_list(&self.store, self.txn_id, keys).await;
    }

    let res = res?;
    record_cdc_events(
      &self.cdc_log,
      self.commit_wake.as_ref(),
      res.commit_ts,
      self.txn_source,
      &item_li,
    );
    Ok(res)
  }

  async fn rollback(mut self) -> KvResult<()> {
    self.write_map.clear();
    self.lock_ts_map.clear();
    if !self.held_locks.is_empty() {
      let keys: Vec<Vec<u8>> = mem::take(&mut self.held_locks).into_iter().collect();
      release_key_list(&self.store, self.txn_id, keys).await?;
    }
    Ok(())
  }
}

async fn release_key_list<S: KvLocalStore + 'static>(
  store: &RemoteKvStore<S>,
  txn_id: u64,
  keys: Vec<Vec<u8>>,
) -> KvResult<()> {
  if keys.is_empty() {
    return Ok(());
  }
  let now_ms = hio_exec::try_now_ms().unwrap_or_else(|_| store.now_ms.get());
  type ShardKeyBatch = (Vec<u8>, Vec<Vec<u8>>);
  let mut by_shard: BTreeMap<ShardId, ShardKeyBatch> = BTreeMap::new();
  for k in keys {
    if let Ok(target) = store.client.route_key(&k, now_ms) {
      by_shard
        .entry(target.shard)
        .or_insert_with(|| (k.clone(), Vec::new()))
        .1
        .push(k);
    }
  }
  let budget = CallBudget::from_timeout(store.client.timeout());
  let mut first_err: Option<KvErr> = None;
  for (_, (route_key, key_li)) in by_shard {
    let req = KvTxnUnlockPessReq {
      wire_ver: KV_WIRE_VERSION,
      shard_id: 0,
      epoch: None,
      txn_id,
      key_li,
    };
    if let Err(err) = store
      .client
      .txn_unlock_pess_with_budget(&route_key, req, now_ms, budget)
      .await
      && first_err.is_none()
    {
      first_err = Some(map_rpc_to_kv_err(err, Epoch::new(0)));
    }
  }
  match first_err {
    Some(err) => Err(err),
    None => Ok(()),
  }
}

async fn scan_merged_map<S: KvLocalStore + 'static>(
  store: &RemoteKvStore<S>,
  write_map: &BTreeMap<Vec<u8>, WriteItem>,
  range: &KeyRange,
  read_ts: HlcTs,
  deadline: Option<DeadlineMs>,
) -> KvResult<(BTreeMap<Vec<u8>, Option<Vec<u8>>>, bool)> {
  let write_bounds = if range.end.is_empty() {
    write_map.range::<[u8], _>((Bound::Included(range.start.as_slice()), Bound::Unbounded))
  } else {
    write_map.range::<[u8], _>((
      Bound::Included(range.start.as_slice()),
      Bound::Excluded(range.end.as_slice()),
    ))
  };
  let staged_in_range: Vec<(&Vec<u8>, &WriteItem)> = write_bounds.collect();
  let mut fetch_range = range.clone();
  if !staged_in_range.is_empty() {
    fetch_range.limit = range.limit.saturating_add(staged_in_range.len());
  }

  let (pairs, server_has_more) = store
    .coord
    .scan_page(&fetch_range, read_ts, deadline)
    .await
    .map_err(|err| map_rpc_to_kv_err(err, Epoch::new(0)))?;

  let mut merged: BTreeMap<Vec<u8>, Option<Vec<u8>>> = BTreeMap::new();
  for pair in pairs {
    merged.insert(pair.key, Some(pair.val));
  }
  for (k, item) in staged_in_range {
    let val = match &item.op {
      WriteOp::Put(val) => Some(val.clone()),
      WriteOp::Delete => None,
    };
    merged.insert(k.clone(), val);
  }
  Ok((merged, server_has_more))
}

pub(super) struct RemoteDeleteRangeCtx<'a, S: KvLocalStore + 'static = NoLocalKv> {
  pub(super) remote: &'a RemoteKvStore<S>,
  pub(super) cdc_log: &'a RefCell<CdcRing>,
  pub(super) commit_wake: Option<&'a Rc<Notify>>,
  pub(super) fence_li: &'a [ShardFence],
  pub(super) deadline: Option<DeadlineMs>,
}

pub(super) async fn remote_delete_range<S: KvLocalStore + 'static>(
  ctx: RemoteDeleteRangeCtx<'_, S>,
  start: &[u8],
  end: &[u8],
) -> KvResult<u64> {
  let RemoteDeleteRangeCtx {
    remote,
    cdc_log,
    commit_wake,
    fence_li,
    deadline,
  } = ctx;
  check_remote_deadline(remote, deadline)?;
  if !end.is_empty() && start > end {
    return Err(KvErr::InvalidRange);
  }
  check_remote_fences(remote, fence_li, &[])?;

  // Validate every caller shard fence and range locks on authoritative shard holders even for empty ranges.
  let budget = remote
    .client
    .call_budget(deadline)
    .map_err(|err| map_rpc_to_kv_err(err, Epoch::new(0)))?;
  for fence in fence_li {
    let req = KvTxnDeleteRangeReq {
      wire_ver: KV_WIRE_VERSION,
      shard_id: fence.shard.0,
      epoch: Some(fence.epoch.0),
      start: start.to_vec(),
      end: end.to_vec(),
      check_only: true,
    };
    remote
      .client
      .txn_delete_range_fenced(fence.owner, fence.shard, fence.epoch, req, budget)
      .await
      .map_err(|err| map_rpc_err_with_fences(err, fence_li))?;
  }
  if !end.is_empty() && start == end {
    return Ok(0);
  }
  let start_ts = remote
    .clock
    .now()
    .map_err(|err| KvErr::Internal(err.to_string().into()))?;
  let mut cursor = start.to_vec();
  let mut items: Vec<WriteItem> = Vec::new();
  loop {
    check_remote_deadline(remote, deadline)?;
    let page_range = KeyRange::forward(cursor.clone(), end, DELETE_RANGE_PAGE_LIMIT);
    let (pairs, has_more) = remote
      .coord
      .scan_page(&page_range, start_ts, deadline)
      .await
      .map_err(|err| map_rpc_err_with_fences(err, fence_li))?;
    if pairs.is_empty() {
      break;
    }
    let last_key = pairs.last().map(|p| p.key.clone()).unwrap_or_default();
    for pair in pairs {
      items.push(WriteItem {
        key: pair.key,
        op: WriteOp::Delete,
        cond: WriteCond::None,
      });
    }
    if !has_more {
      break;
    }
    cursor = last_key;
    cursor.push(0x00);
    if !end.is_empty() && cursor.as_slice() >= end {
      break;
    }
  }
  if items.is_empty() {
    return Ok(0);
  }
  check_remote_fences(remote, fence_li, &items)?;
  let count = u64::try_from(items.len())
    .map_err(|_| KvErr::Internal(Box::from("delete_range pair count overflow")))?;
  let txn_id = remote.coord.alloc_txn_id();
  let commit_res = remote
    .coord
    .commit_items(TxnCommitCtx {
      txn_id,
      start_ts,
      lock_ts_map: BTreeMap::new(),
      fence_li: fence_li.to_vec(),
      item_li: items.clone(),
      txn_source: 0,
      deadline,
    })
    .await
    .map_err(|err| map_rpc_err_with_fences(err, fence_li))?;
  record_cdc_events(cdc_log, commit_wake, commit_res.commit_ts, 0, &items);
  Ok(count)
}

/// Rejects already-expired deadlines cleanly on the remote path.
pub(super) fn check_remote_deadline<S: KvLocalStore + 'static>(
  remote: &RemoteKvStore<S>,
  deadline: Option<DeadlineMs>,
) -> KvResult<()> {
  let now = remote.refresh_now()?;
  match deadline {
    Some(dl) if dl.get() == 0 || now >= dl.get() => Err(KvErr::LockTimeout),
    _ => Ok(()),
  }
}

fn verify_target_fence(fence: ShardFence, owner: NodeId, shard_epoch: Option<Epoch>) -> KvResult<()> {
  if fence.owner != owner {
    return Err(KvErr::NotOwner { expected: owner, actual: fence.owner });
  }
  if let Some(expected) = shard_epoch && fence.epoch != expected {
    return Err(KvErr::StaleEpoch { expected, actual: fence.epoch });
  }
  Ok(())
}

/// Validates caller shard fences against the client's current routing epoch and shard owner.
pub(super) fn check_remote_fences<S: KvLocalStore + 'static>(
  remote: &RemoteKvStore<S>,
  fence_li: &[ShardFence],
  item_li: &[WriteItem],
) -> KvResult<()> {
  let now_ms = remote.refresh_now()?;
  if fence_li.is_empty() {
    let expected = item_li
      .first()
      .and_then(|item| remote.client.route_key(&item.key, now_ms).ok())
      .and_then(|t| t.shard_epoch)
      .unwrap_or_else(|| Epoch::new(0));
    return Err(KvErr::StaleEpoch { expected, actual: Epoch::new(0) });
  }
  let mut fence_map: BTreeMap<ShardId, ShardFence> = BTreeMap::new();
  for &fence in fence_li {
    if let Some(prev) = fence_map.insert(fence.shard, fence) && prev != fence {
      return Err(KvErr::StaleEpoch { expected: prev.epoch, actual: fence.epoch });
    }
  }
  if item_li.is_empty() {
    for &fence in fence_map.values() {
      let target = remote.client.route_shard(fence.shard, now_ms).map_err(|e| KvErr::Internal(e.to_string().into()))?;
      verify_target_fence(fence, target.owner, target.shard_epoch)?;
    }
    return Ok(());
  }
  for item in item_li {
    let target = remote.client.route_key(&item.key, now_ms).map_err(|e| KvErr::Internal(e.to_string().into()))?;
    let Some(&fence) = fence_map.get(&target.shard) else {
      return Err(KvErr::StaleEpoch {
        expected: target.shard_epoch.unwrap_or_else(|| Epoch::new(0)),
        actual: Epoch::new(0),
      });
    };
    verify_target_fence(fence, target.owner, target.shard_epoch)?;
  }
  Ok(())
}

/// Derives route lookup shard fence from a remote client.
pub(super) fn remote_shard_fence<S: KvLocalStore + 'static>(
  remote: &RemoteKvStore<S>,
  key: &[u8],
) -> KvResult<ShardFence> {
  if key.len() > MAX_KEY_LEN {
    return Err(KvErr::KeyTooLarge);
  }
  let now_ms = remote.refresh_now()?;
  let target = remote
    .client
    .route_key(key, now_ms)
    .map_err(|err| KvErr::Internal(err.to_string().into()))?;
  let epoch = target.shard_epoch.unwrap_or_else(|| Epoch::new(1));
  Ok(ShardFence::new(target.shard, target.owner, epoch))
}
