//! Unified per-core `!Send` `KvStore + CdcSource` adapter across local shards and remote KV RPC (`P02` + `IF87`).

use std::{
  cell::RefCell,
  collections::{BTreeMap, BTreeSet},
  rc::Rc,
};

use anydb_kv_rpc::{
  KvLocalStore, KvRpcErr, KvScanItem, KvScanReq, KvTxnAbortReq, KvTxnCommitReq, KvTxnCommitResp,
  KvTxnDeleteRangeReq, KvTxnDeleteRangeResp, KvTxnGetReq, KvTxnGetResp, KvTxnLockReq,
  KvTxnLockResp, KvTxnPrepareReq, KvTxnPrepareResp, KvTxnScanReq, KvTxnScanResp, KvTxnStatusReq,
  KvTxnStatusResp, KvTxnUnlockPessReq, KvTxnUnlockReq, TxnCommitCtx, map_rpc_to_kv_err,
  scan_map_into_batch,
};
use anydb_spi_kv::{
  CdcCursor, CdcEvent, CdcPage, CdcSource, CommitRes, KeyRange, KvBatch, KvErr, KvPair, KvResult,
  KvStore, KvTxn, LockMode, LockWaitPolicy, ScanStatus, ShardFence, VersionedVal, WriteCond,
  WriteItem,
};
use anydb_spi_type::{DeadlineMs, Epoch, ShardId};
use hio_sync::Notify;
use hlc_clock::HlcTs;

#[cfg(all(feature = "role-kv", feature = "role-consensus"))]
use super::node_kv::NodeCoreKvDispatch;
#[cfg(feature = "role-sql")]
use super::obj_adapter::NodeObjStore;
pub use super::kv_remote::NoLocalKv;
use super::kv_remote::{
  CdcRing, RemoteDeleteRangeCtx, check_remote_deadline, check_remote_fences,
  map_rpc_err_with_fences, record_cdc_events, remote_delete_range, remote_shard_fence,
};

/// Single-variant local dispatch wrapper keeping [`NodeKvBackend`] layout compact (`IF87`).
#[derive(Clone)]
pub enum NodeLocalKv {
  /// Empty store on pure-remote / query-only cores.
  Empty(NoLocalKv),
  /// Core-local shard store + cross-core bounded mailbox router on KV nodes.
  #[cfg(all(feature = "role-kv", feature = "role-consensus"))]
  Sharded(NodeCoreKvDispatch),
}

impl Default for NodeLocalKv {
  fn default() -> Self {
    Self::Empty(NoLocalKv)
  }
}

impl KvLocalStore for NodeLocalKv {
  async fn get(&self, shard: ShardId, epoch: Option<Epoch>, key: &[u8]) -> Result<Option<Vec<u8>>, KvRpcErr> {
    match self {
      Self::Empty(s) => s.get(shard, epoch, key).await,
      #[cfg(all(feature = "role-kv", feature = "role-consensus"))]
      Self::Sharded(s) => Box::pin(s.get(shard, epoch, key)).await,
    }
  }
  async fn put(&self, shard: ShardId, epoch: Option<Epoch>, key: Vec<u8>, val: Vec<u8>) -> Result<(), KvRpcErr> {
    match self {
      Self::Empty(s) => s.put(shard, epoch, key, val).await,
      #[cfg(all(feature = "role-kv", feature = "role-consensus"))]
      Self::Sharded(s) => Box::pin(s.put(shard, epoch, key, val)).await,
    }
  }
  async fn delete(&self, shard: ShardId, epoch: Option<Epoch>, key: Vec<u8>) -> Result<(), KvRpcErr> {
    match self {
      Self::Empty(s) => s.delete(shard, epoch, key).await,
      #[cfg(all(feature = "role-kv", feature = "role-consensus"))]
      Self::Sharded(s) => Box::pin(s.delete(shard, epoch, key)).await,
    }
  }
  async fn scan(&self, shard: ShardId, epoch: Option<Epoch>, req: &KvScanReq) -> Result<Vec<KvScanItem>, KvRpcErr> {
    match self {
      Self::Empty(s) => s.scan(shard, epoch, req).await,
      #[cfg(all(feature = "role-kv", feature = "role-consensus"))]
      Self::Sharded(s) => Box::pin(s.scan(shard, epoch, req)).await,
    }
  }
  async fn txn_prepare(&self, shard: ShardId, epoch: Option<Epoch>, req: KvTxnPrepareReq) -> Result<KvTxnPrepareResp, KvRpcErr> {
    match self {
      Self::Empty(s) => s.txn_prepare(shard, epoch, req).await,
      #[cfg(all(feature = "role-kv", feature = "role-consensus"))]
      Self::Sharded(s) => Box::pin(s.txn_prepare(shard, epoch, req)).await,
    }
  }
  async fn txn_commit(&self, shard: ShardId, epoch: Option<Epoch>, req: KvTxnCommitReq) -> Result<KvTxnCommitResp, KvRpcErr> {
    match self {
      Self::Empty(s) => s.txn_commit(shard, epoch, req).await,
      #[cfg(all(feature = "role-kv", feature = "role-consensus"))]
      Self::Sharded(s) => Box::pin(s.txn_commit(shard, epoch, req)).await,
    }
  }
  async fn txn_abort(&self, shard: ShardId, epoch: Option<Epoch>, req: KvTxnAbortReq) -> Result<(), KvRpcErr> {
    match self {
      Self::Empty(s) => s.txn_abort(shard, epoch, req).await,
      #[cfg(all(feature = "role-kv", feature = "role-consensus"))]
      Self::Sharded(s) => Box::pin(s.txn_abort(shard, epoch, req)).await,
    }
  }
  async fn txn_status(&self, shard: ShardId, epoch: Option<Epoch>, req: KvTxnStatusReq) -> Result<KvTxnStatusResp, KvRpcErr> {
    match self {
      Self::Empty(s) => s.txn_status(shard, epoch, req).await,
      #[cfg(all(feature = "role-kv", feature = "role-consensus"))]
      Self::Sharded(s) => Box::pin(s.txn_status(shard, epoch, req)).await,
    }
  }
  async fn txn_unlock(&self, shard: ShardId, epoch: Option<Epoch>, req: KvTxnUnlockReq) -> Result<(), KvRpcErr> {
    match self {
      Self::Empty(s) => s.txn_unlock(shard, epoch, req).await,
      #[cfg(all(feature = "role-kv", feature = "role-consensus"))]
      Self::Sharded(s) => Box::pin(s.txn_unlock(shard, epoch, req)).await,
    }
  }
  async fn txn_get(&self, shard: ShardId, epoch: Option<Epoch>, req: KvTxnGetReq) -> Result<KvTxnGetResp, KvRpcErr> {
    match self {
      Self::Empty(s) => s.txn_get(shard, epoch, req).await,
      #[cfg(all(feature = "role-kv", feature = "role-consensus"))]
      Self::Sharded(s) => Box::pin(s.txn_get(shard, epoch, req)).await,
    }
  }
  async fn txn_single_commit(&self, shard: ShardId, epoch: Option<Epoch>, req: KvTxnPrepareReq, commit_ts: HlcTs) -> Result<KvTxnCommitResp, KvRpcErr> {
    match self {
      Self::Empty(s) => s.txn_single_commit(shard, epoch, req, commit_ts).await,
      #[cfg(all(feature = "role-kv", feature = "role-consensus"))]
      Self::Sharded(s) => Box::pin(s.txn_single_commit(shard, epoch, req, commit_ts)).await,
    }
  }
  async fn txn_scan(&self, shard: ShardId, epoch: Option<Epoch>, req: KvTxnScanReq) -> Result<KvTxnScanResp, KvRpcErr> {
    match self {
      Self::Empty(s) => s.txn_scan(shard, epoch, req).await,
      #[cfg(all(feature = "role-kv", feature = "role-consensus"))]
      Self::Sharded(s) => Box::pin(s.txn_scan(shard, epoch, req)).await,
    }
  }
  async fn txn_lock(&self, shard: ShardId, epoch: Option<Epoch>, req: KvTxnLockReq, deadline: Option<DeadlineMs>) -> Result<KvTxnLockResp, KvRpcErr> {
    match self {
      Self::Empty(s) => s.txn_lock(shard, epoch, req, deadline).await,
      #[cfg(all(feature = "role-kv", feature = "role-consensus"))]
      Self::Sharded(s) => Box::pin(s.txn_lock(shard, epoch, req, deadline)).await,
    }
  }
  async fn txn_unlock_pess(&self, shard: ShardId, epoch: Option<Epoch>, req: KvTxnUnlockPessReq) -> Result<(), KvRpcErr> {
    match self {
      Self::Empty(s) => s.txn_unlock_pess(shard, epoch, req).await,
      #[cfg(all(feature = "role-kv", feature = "role-consensus"))]
      Self::Sharded(s) => Box::pin(s.txn_unlock_pess(shard, epoch, req)).await,
    }
  }
  async fn txn_delete_range(&self, shard: ShardId, epoch: Option<Epoch>, req: KvTxnDeleteRangeReq) -> Result<KvTxnDeleteRangeResp, KvRpcErr> {
    match self {
      Self::Empty(s) => s.txn_delete_range(shard, epoch, req).await,
      #[cfg(all(feature = "role-kv", feature = "role-consensus"))]
      Self::Sharded(s) => Box::pin(s.txn_delete_range(shard, epoch, req)).await,
    }
  }
}

/// Concrete `RemoteKvStore` type used by [`NodeKvBackend`].
pub type RemoteKvStore = super::kv_remote::RemoteKvStore<NodeLocalKv>;
/// Concrete `RemoteKvTxn` type used by [`NodeKvBackend`].
pub type RemoteKvTxn = super::kv_remote::RemoteKvTxn<NodeLocalKv>;

/// Static `!Send + Clone` `KvStore + CdcSource` backend wired into SQL/DNS/Mail/Worker engines.
#[derive(Clone)]
pub struct NodeKvBackend {
  inner: RemoteKvStore,
  cdc_log: Rc<RefCell<CdcRing>>,
  commit_wake: Option<Rc<Notify>>,
  #[cfg(feature = "role-sql")]
  obj: Option<NodeObjStore>,
}

impl NodeKvBackend {
  /// Wraps a local or remote routing KV store.
  #[must_use]
  pub fn remote(store: RemoteKvStore) -> Self {
    Self {
      inner: store,
      cdc_log: Rc::new(RefCell::new(CdcRing::default())),
      commit_wake: None,
      #[cfg(feature = "role-sql")]
      obj: None,
    }
  }

  /// Attaches a commit wakeup notifier signaled whenever committed writes enter the store.
  #[cfg(feature = "role-sql")]
  #[must_use]
  pub fn with_commit_wake(mut self, wake: Rc<Notify>) -> Self {
    self.commit_wake = Some(wake);
    self
  }

  /// Returns the commit wakeup notifier if configured.
  #[cfg(feature = "worker_workerd")]
  #[must_use]
  pub fn commit_wake(&self) -> Option<Rc<Notify>> {
    self.commit_wake.clone()
  }

  /// Attaches the co-located or remote object backend carried with this KV core.
  #[cfg(feature = "role-sql")]
  #[must_use]
  pub fn with_obj(mut self, obj: Option<NodeObjStore>) -> Self {
    self.obj = obj;
    self
  }

  /// Returns the co-located or remote object backend attached to this core.
  #[cfg(all(
    feature = "role-sql",
    any(
      feature = "role-obj",
      feature = "role-kv",
      feature = "role-s3",
      feature = "role-worker",
      feature = "role-compact",
      feature = "mail_send"
    )
  ))]
  #[must_use]
  pub fn obj(&self) -> Option<NodeObjStore> {
    self.obj.clone()
  }
}

/// Active transaction on [`NodeKvBackend`].
pub struct NodeKvTxn(RemoteKvTxn);

impl KvTxn for NodeKvTxn {
  fn start_ts(&self) -> HlcTs { self.0.start_ts() }
  async fn get(&self, key: &[u8], deadline: Option<DeadlineMs>) -> KvResult<Option<Vec<u8>>> {
    self.0.get(key, deadline).await
  }
  async fn batch_get(&self, key_li: &[&[u8]], deadline: Option<DeadlineMs>) -> KvResult<Vec<Option<Vec<u8>>>> {
    self.0.batch_get(key_li, deadline).await
  }
  async fn scan(&self, range: &KeyRange, deadline: Option<DeadlineMs>) -> KvResult<Vec<KvPair>> {
    self.0.scan(range, deadline).await
  }
  async fn scan_into(&self, range: &KeyRange, out: &mut KvBatch, deadline: Option<DeadlineMs>) -> KvResult<ScanStatus> {
    self.0.scan_into(range, out, deadline).await
  }
  fn put(&mut self, key: Vec<u8>, val: Vec<u8>) -> KvResult<()> { self.0.put(key, val) }
  fn put_cond(&mut self, key: Vec<u8>, val: Vec<u8>, cond: WriteCond) -> KvResult<()> { self.0.put_cond(key, val, cond) }
  fn delete(&mut self, key: Vec<u8>) -> KvResult<()> { self.0.delete(key) }
  fn delete_cond(&mut self, key: Vec<u8>, cond: WriteCond) -> KvResult<()> { self.0.delete_cond(key, cond) }
  fn set_txn_source(&mut self, txn_source: u64) { self.0.set_txn_source(txn_source); }
  async fn lock_keys(&mut self, key_li: &[&[u8]], mode: LockMode, wait: LockWaitPolicy, deadline: Option<DeadlineMs>) -> KvResult<()> {
    self.0.lock_keys(key_li, mode, wait, deadline).await
  }
  async fn unlock_keys(&mut self, key_li: &[&[u8]]) -> KvResult<()> { self.0.unlock_keys(key_li).await }
  async fn commit(self, fence_li: &[ShardFence], deadline: Option<DeadlineMs>) -> KvResult<CommitRes> {
    self.0.commit(fence_li, deadline).await
  }
  async fn rollback(self) -> KvResult<()> { self.0.rollback().await }
}

impl KvStore for NodeKvBackend {
  type Txn = NodeKvTxn;

  fn epoch(&self) -> Epoch { Epoch::new(self.inner.client.topo_ver()) }
  fn shard_fence(&self, key: &[u8]) -> KvResult<ShardFence> { remote_shard_fence(&self.inner, key) }

  async fn get(&self, key: &[u8], read_ts: Option<HlcTs>, deadline: Option<DeadlineMs>) -> KvResult<Option<Vec<u8>>> {
    Ok(self.get_versioned(key, read_ts, deadline).await?.map(|v| v.val))
  }

  async fn get_versioned(&self, key: &[u8], read_ts: Option<HlcTs>, deadline: Option<DeadlineMs>) -> KvResult<Option<VersionedVal>> {
    check_remote_deadline(&self.inner, deadline)?;
    let ts = match read_ts {
      Some(t) => t,
      None => self.inner.clock.now().map_err(|err| KvErr::Internal(err.to_string().into()))?,
    };
    self.inner.coord.get_versioned_at(key, ts, deadline).await.map_err(|err| map_rpc_to_kv_err(err, Epoch::new(0)))
  }

  async fn batch_get(&self, key_li: &[&[u8]], read_ts: Option<HlcTs>, deadline: Option<DeadlineMs>) -> KvResult<Vec<Option<Vec<u8>>>> {
    let mut out = Vec::with_capacity(key_li.len());
    for key in key_li {
      out.push(self.get(key, read_ts, deadline).await?);
    }
    Ok(out)
  }

  async fn scan(&self, range: &KeyRange, read_ts: Option<HlcTs>, deadline: Option<DeadlineMs>) -> KvResult<Vec<KvPair>> {
    check_remote_deadline(&self.inner, deadline)?;
    let ts = match read_ts {
      Some(t) => t,
      None => self.inner.clock.now().map_err(|err| KvErr::Internal(err.to_string().into()))?,
    };
    let (pairs, _) = self.inner.coord.scan_page(range, ts, deadline).await.map_err(|err| map_rpc_to_kv_err(err, Epoch::new(0)))?;
    Ok(pairs)
  }

  async fn scan_into(&self, range: &KeyRange, read_ts: Option<HlcTs>, out: &mut KvBatch, deadline: Option<DeadlineMs>) -> KvResult<ScanStatus> {
    out.clear();
    check_remote_deadline(&self.inner, deadline)?;
    if !range.end.is_empty() && range.start > range.end {
      return Err(KvErr::InvalidRange);
    }
    if range.limit == 0 || (!range.end.is_empty() && range.start == range.end) {
      return Ok(ScanStatus::Exhausted);
    }
    let ts = match read_ts {
      Some(t) => t,
      None => self.inner.clock.now().map_err(|err| KvErr::Internal(err.to_string().into()))?,
    };
    let (pairs, has_more) = self.inner.coord.scan_page(range, ts, deadline).await.map_err(|err| map_rpc_to_kv_err(err, Epoch::new(0)))?;
    let mut map: BTreeMap<Vec<u8>, Option<Vec<u8>>> = BTreeMap::new();
    for pair in pairs {
      map.insert(pair.key, Some(pair.val));
    }
    scan_map_into_batch(map, range.reverse, range.limit, has_more, out)
  }

  async fn write_batch(&self, fence_li: &[ShardFence], item_li: &[WriteItem], deadline: Option<DeadlineMs>) -> KvResult<HlcTs> {
    check_remote_deadline(&self.inner, deadline)?;
    for item in item_li {
      if item.key.is_empty() {
        return Err(KvErr::InvalidRange);
      }
      if item.key.len() > 4096 {
        return Err(KvErr::KeyTooLarge);
      }
    }
    check_remote_fences(&self.inner, fence_li, item_li)?;
    let start_ts = self.inner.clock.now().map_err(|err| KvErr::Internal(err.to_string().into()))?;
    let txn_id = self.inner.coord.alloc_txn_id();
    let res = self
      .inner
      .coord
      .commit_items(TxnCommitCtx {
        txn_id,
        start_ts,
        lock_ts_map: BTreeMap::new(),
        fence_li: fence_li.to_vec(),
        item_li: item_li.to_vec(),
        txn_source: 0,
        deadline,
      })
      .await
      .map_err(|err| map_rpc_err_with_fences(err, fence_li))?;
    record_cdc_events(&self.cdc_log, self.commit_wake.as_ref(), res.commit_ts, 0, item_li);
    Ok(res.commit_ts)
  }

  async fn delete_range(&self, fence_li: &[ShardFence], start: &[u8], end: &[u8], deadline: Option<DeadlineMs>) -> KvResult<u64> {
    remote_delete_range(
      RemoteDeleteRangeCtx {
        remote: &self.inner,
        cdc_log: &self.cdc_log,
        commit_wake: self.commit_wake.as_ref(),
        fence_li,
        deadline,
      },
      start,
      end,
    )
    .await
  }

  async fn begin(&self, deadline: Option<DeadlineMs>) -> KvResult<Self::Txn> {
    check_remote_deadline(&self.inner, deadline)?;
    let start_ts = self.inner.clock.now().map_err(|err| KvErr::Internal(err.to_string().into()))?;
    let txn_id = self.inner.coord.alloc_txn_id();
    Ok(NodeKvTxn(super::kv_remote::RemoteKvTxn {
      store: self.inner.clone(),
      cdc_log: Rc::clone(&self.cdc_log),
      commit_wake: self.commit_wake.clone(),
      txn_id,
      start_ts,
      txn_source: 0,
      write_map: BTreeMap::new(),
      held_locks: BTreeSet::new(),
      lock_ts_map: BTreeMap::new(),
    }))
  }
}

impl CdcSource for NodeKvBackend {
  async fn poll_cdc(&self, after: CdcCursor, limit: usize, deadline: Option<DeadlineMs>) -> KvResult<CdcPage> {
    check_remote_deadline(&self.inner, deadline)?;
    if limit == 0 {
      return Ok(CdcPage { event_li: Vec::new(), next_cursor: after, has_more: false });
    }
    let ring = self.cdc_log.borrow();
    if let Some(evicted) = ring.evicted_through
      && after < evicted
    {
      return Err(KvErr::Internal(
        format!("cdc cursor {after:?} lagged behind evicted watermark {evicted:?}").into(),
      ));
    }
    let mut event_li = Vec::new();
    let mut has_more = false;
    for ev in &ring.events {
      if ev.cursor() > after {
        if event_li.len() >= limit {
          has_more = true;
          break;
        }
        event_li.push(ev.clone());
      }
    }
    let next_cursor = event_li.last().map_or(after, CdcEvent::cursor);
    Ok(CdcPage { event_li, next_cursor, has_more })
  }
}
