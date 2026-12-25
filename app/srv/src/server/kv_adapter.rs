//! Unified per-core `!Send` `KvStore + CdcSource` adapter across local shards and remote KV RPC (`P02` + `IF87`).

use core::{
  future::{Future, poll_fn},
  pin::Pin,
  task::Poll,
};
use std::{
  collections::{BTreeMap, BTreeSet},
  rc::Rc,
};

use anydb_kv_rpc::{
  KV_WIRE_VERSION, KvLocalStore, KvPollCdcReq, KvPollCdcResp, KvRpcErr, KvScanItem, KvScanReq,
  KvTxnAbortReq, KvTxnCommitReq, KvTxnCommitResp, KvTxnDeleteRangeReq, KvTxnDeleteRangeResp,
  KvTxnGetReq, KvTxnGetResp, KvTxnLockReq, KvTxnLockResp, KvTxnPrepareReq, KvTxnPrepareResp,
  KvTxnScanReq, KvTxnScanResp, KvTxnStatusReq, KvTxnStatusResp, KvTxnUnlockPessReq, KvTxnUnlockReq,
  TxnCommitCtx, map_rpc_to_kv_err, merge_cdc_pages, scan_map_into_batch,
};
use anydb_spi_kv::{
  CdcCursor, CdcPage, CdcSource, CommitRes, KeyRange, KvBatch, KvErr, KvPair, KvResult, KvStore,
  KvTxn, LockMode, LockWaitPolicy, ScanStatus, ShardFence, VersionedVal, WriteCond, WriteItem,
  WriteOp,
};
use anydb_spi_type::{DeadlineMs, Epoch, ShardId};
use hio_sync::Notify;
use hlc_clock::HlcTs;

use super::kv_remote::{
  check_remote_deadline, check_remote_fences, map_rpc_err_with_fences, remote_shard_fence,
};
#[cfg(feature = "role-kv")]
use super::node_kv::NodeCoreKvDispatch;
#[cfg(feature = "role-sql")]
use super::obj_adapter::NodeObjStore;

const DELETE_RANGE_PAGE_LIMIT: usize = 4096;

fn log_kv_err(op: &str, err: KvErr) -> KvErr {
  if matches!(
    err,
    KvErr::LockTimeout | KvErr::Internal(_) | KvErr::Unavailable(_)
  ) {
    log::warn!("kv_adapter {op} failed: {err}");
  }
  err
}

/// Single-variant local dispatch wrapper keeping [`NodeKvBackend`] layout compact (`IF87` + `IF153`).
#[derive(Clone, Default)]
pub enum NodeLocalKv {
  /// Absent local KV store on pure-remote / query-only cores.
  #[default]
  Absent,
  /// Core-local shard store + cross-core bounded mailbox router on KV nodes.
  #[cfg(feature = "role-kv")]
  Sharded(NodeCoreKvDispatch),
}

impl KvLocalStore for NodeLocalKv {
  async fn get(
    &self,
    shard: ShardId,
    epoch: Option<Epoch>,
    key: &[u8],
  ) -> Result<Option<Vec<u8>>, KvRpcErr> {
    #[cfg(not(feature = "role-kv"))]
    let _ = (epoch, key);
    match self {
      Self::Absent => Err(KvRpcErr::NotHeld(shard)),
      #[cfg(feature = "role-kv")]
      Self::Sharded(s) => Box::pin(s.get(shard, epoch, key)).await,
    }
  }
  async fn put(
    &self,
    shard: ShardId,
    epoch: Option<Epoch>,
    key: Vec<u8>,
    val: Vec<u8>,
  ) -> Result<(), KvRpcErr> {
    #[cfg(not(feature = "role-kv"))]
    let _ = (epoch, key, val);
    match self {
      Self::Absent => Err(KvRpcErr::NotHeld(shard)),
      #[cfg(feature = "role-kv")]
      Self::Sharded(s) => Box::pin(s.put(shard, epoch, key, val)).await,
    }
  }
  async fn delete(
    &self,
    shard: ShardId,
    epoch: Option<Epoch>,
    key: Vec<u8>,
  ) -> Result<(), KvRpcErr> {
    #[cfg(not(feature = "role-kv"))]
    let _ = (epoch, key);
    match self {
      Self::Absent => Err(KvRpcErr::NotHeld(shard)),
      #[cfg(feature = "role-kv")]
      Self::Sharded(s) => Box::pin(s.delete(shard, epoch, key)).await,
    }
  }
  async fn scan(
    &self,
    shard: ShardId,
    epoch: Option<Epoch>,
    req: &KvScanReq,
  ) -> Result<Vec<KvScanItem>, KvRpcErr> {
    #[cfg(not(feature = "role-kv"))]
    let _ = (epoch, req);
    match self {
      Self::Absent => Err(KvRpcErr::NotHeld(shard)),
      #[cfg(feature = "role-kv")]
      Self::Sharded(s) => Box::pin(s.scan(shard, epoch, req)).await,
    }
  }
  async fn txn_prepare(
    &self,
    shard: ShardId,
    epoch: Option<Epoch>,
    req: KvTxnPrepareReq,
  ) -> Result<KvTxnPrepareResp, KvRpcErr> {
    #[cfg(not(feature = "role-kv"))]
    let _ = (epoch, req);
    match self {
      Self::Absent => Err(KvRpcErr::NotHeld(shard)),
      #[cfg(feature = "role-kv")]
      Self::Sharded(s) => Box::pin(s.txn_prepare(shard, epoch, req)).await,
    }
  }
  async fn txn_commit(
    &self,
    shard: ShardId,
    epoch: Option<Epoch>,
    req: KvTxnCommitReq,
  ) -> Result<KvTxnCommitResp, KvRpcErr> {
    #[cfg(not(feature = "role-kv"))]
    let _ = (epoch, req);
    match self {
      Self::Absent => Err(KvRpcErr::NotHeld(shard)),
      #[cfg(feature = "role-kv")]
      Self::Sharded(s) => Box::pin(s.txn_commit(shard, epoch, req)).await,
    }
  }
  async fn txn_abort(
    &self,
    shard: ShardId,
    epoch: Option<Epoch>,
    req: KvTxnAbortReq,
  ) -> Result<(), KvRpcErr> {
    #[cfg(not(feature = "role-kv"))]
    let _ = (epoch, req);
    match self {
      Self::Absent => Err(KvRpcErr::NotHeld(shard)),
      #[cfg(feature = "role-kv")]
      Self::Sharded(s) => Box::pin(s.txn_abort(shard, epoch, req)).await,
    }
  }
  async fn txn_status(
    &self,
    shard: ShardId,
    epoch: Option<Epoch>,
    req: KvTxnStatusReq,
  ) -> Result<KvTxnStatusResp, KvRpcErr> {
    #[cfg(not(feature = "role-kv"))]
    let _ = (epoch, req);
    match self {
      Self::Absent => Err(KvRpcErr::NotHeld(shard)),
      #[cfg(feature = "role-kv")]
      Self::Sharded(s) => Box::pin(s.txn_status(shard, epoch, req)).await,
    }
  }
  async fn txn_unlock(
    &self,
    shard: ShardId,
    epoch: Option<Epoch>,
    req: KvTxnUnlockReq,
  ) -> Result<(), KvRpcErr> {
    #[cfg(not(feature = "role-kv"))]
    let _ = (epoch, req);
    match self {
      Self::Absent => Err(KvRpcErr::NotHeld(shard)),
      #[cfg(feature = "role-kv")]
      Self::Sharded(s) => Box::pin(s.txn_unlock(shard, epoch, req)).await,
    }
  }
  async fn txn_get(
    &self,
    shard: ShardId,
    epoch: Option<Epoch>,
    req: KvTxnGetReq,
  ) -> Result<KvTxnGetResp, KvRpcErr> {
    #[cfg(not(feature = "role-kv"))]
    let _ = (epoch, req);
    match self {
      Self::Absent => Err(KvRpcErr::NotHeld(shard)),
      #[cfg(feature = "role-kv")]
      Self::Sharded(s) => Box::pin(s.txn_get(shard, epoch, req)).await,
    }
  }
  async fn txn_single_commit(
    &self,
    shard: ShardId,
    epoch: Option<Epoch>,
    req: KvTxnPrepareReq,
    commit_ts: HlcTs,
  ) -> Result<KvTxnCommitResp, KvRpcErr> {
    #[cfg(not(feature = "role-kv"))]
    let _ = (epoch, req, commit_ts);
    match self {
      Self::Absent => Err(KvRpcErr::NotHeld(shard)),
      #[cfg(feature = "role-kv")]
      Self::Sharded(s) => Box::pin(s.txn_single_commit(shard, epoch, req, commit_ts)).await,
    }
  }
  async fn txn_scan(
    &self,
    shard: ShardId,
    epoch: Option<Epoch>,
    req: KvTxnScanReq,
  ) -> Result<KvTxnScanResp, KvRpcErr> {
    #[cfg(not(feature = "role-kv"))]
    let _ = (epoch, req);
    match self {
      Self::Absent => Err(KvRpcErr::NotHeld(shard)),
      #[cfg(feature = "role-kv")]
      Self::Sharded(s) => Box::pin(s.txn_scan(shard, epoch, req)).await,
    }
  }
  async fn txn_lock(
    &self,
    shard: ShardId,
    epoch: Option<Epoch>,
    req: KvTxnLockReq,
    deadline: Option<DeadlineMs>,
  ) -> Result<KvTxnLockResp, KvRpcErr> {
    #[cfg(not(feature = "role-kv"))]
    let _ = (epoch, req, deadline);
    match self {
      Self::Absent => Err(KvRpcErr::NotHeld(shard)),
      #[cfg(feature = "role-kv")]
      Self::Sharded(s) => Box::pin(s.txn_lock(shard, epoch, req, deadline)).await,
    }
  }
  async fn txn_unlock_pess(
    &self,
    shard: ShardId,
    epoch: Option<Epoch>,
    req: KvTxnUnlockPessReq,
  ) -> Result<(), KvRpcErr> {
    #[cfg(not(feature = "role-kv"))]
    let _ = (epoch, req);
    match self {
      Self::Absent => Err(KvRpcErr::NotHeld(shard)),
      #[cfg(feature = "role-kv")]
      Self::Sharded(s) => Box::pin(s.txn_unlock_pess(shard, epoch, req)).await,
    }
  }
  async fn txn_delete_range(
    &self,
    shard: ShardId,
    epoch: Option<Epoch>,
    req: KvTxnDeleteRangeReq,
  ) -> Result<KvTxnDeleteRangeResp, KvRpcErr> {
    #[cfg(not(feature = "role-kv"))]
    let _ = (epoch, req);
    match self {
      Self::Absent => Err(KvRpcErr::NotHeld(shard)),
      #[cfg(feature = "role-kv")]
      Self::Sharded(s) => Box::pin(s.txn_delete_range(shard, epoch, req)).await,
    }
  }
  async fn poll_cdc(
    &self,
    shard: ShardId,
    epoch: Option<Epoch>,
    req: KvPollCdcReq,
  ) -> Result<KvPollCdcResp, KvRpcErr> {
    #[cfg(not(feature = "role-kv"))]
    let _ = (epoch, req);
    match self {
      Self::Absent => Err(KvRpcErr::NotHeld(shard)),
      #[cfg(feature = "role-kv")]
      Self::Sharded(s) => Box::pin(s.poll_cdc(shard, epoch, req)).await,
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
  /// Returns the count of pending background lock releases on this core (`IF152`).
  #[must_use]
  pub fn pending_unlock_cnt(&self) -> usize {
    self.inner.pending_unlock_cnt()
  }
}

/// Active transaction on [`NodeKvBackend`].
pub struct NodeKvTxn(RemoteKvTxn);

impl NodeKvTxn {
  /// Returns the number of pessimistic locks currently retained locally (`IF152`).
  #[must_use]
  pub fn held_lock_cnt(&self) -> usize {
    self.0.held_lock_map.len()
  }
}

impl KvTxn for NodeKvTxn {
  fn start_ts(&self) -> HlcTs {
    self.0.start_ts()
  }
  async fn get(&self, key: &[u8], deadline: Option<DeadlineMs>) -> KvResult<Option<Vec<u8>>> {
    self.0.get(key, deadline).await
  }
  async fn batch_get(
    &self,
    key_li: &[&[u8]],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Vec<Option<Vec<u8>>>> {
    self.0.batch_get(key_li, deadline).await
  }
  async fn scan(&self, range: &KeyRange, deadline: Option<DeadlineMs>) -> KvResult<Vec<KvPair>> {
    self.0.scan(range, deadline).await
  }
  async fn scan_into(
    &self,
    range: &KeyRange,
    out: &mut KvBatch,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<ScanStatus> {
    self.0.scan_into(range, out, deadline).await
  }
  fn put(&mut self, key: Vec<u8>, val: Vec<u8>) -> KvResult<()> {
    self.0.put(key, val)
  }
  fn put_cond(&mut self, key: Vec<u8>, val: Vec<u8>, cond: WriteCond) -> KvResult<()> {
    self.0.put_cond(key, val, cond)
  }
  fn delete(&mut self, key: Vec<u8>) -> KvResult<()> {
    self.0.delete(key)
  }
  fn delete_cond(&mut self, key: Vec<u8>, cond: WriteCond) -> KvResult<()> {
    self.0.delete_cond(key, cond)
  }
  fn set_txn_source(&mut self, txn_source: u64) {
    self.0.set_txn_source(txn_source);
  }
  async fn lock_keys(
    &mut self,
    key_li: &[&[u8]],
    mode: LockMode,
    wait: LockWaitPolicy,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<()> {
    self.0.lock_keys(key_li, mode, wait, deadline).await
  }
  async fn unlock_keys(&mut self, key_li: &[&[u8]]) -> KvResult<()> {
    self.0.unlock_keys(key_li).await
  }
  async fn commit(
    self,
    fence_li: &[ShardFence],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<CommitRes> {
    self.0.commit(fence_li, deadline).await
  }
  async fn rollback(self) -> KvResult<()> {
    self.0.rollback().await
  }
}

impl KvStore for NodeKvBackend {
  type Txn = NodeKvTxn;

  fn epoch(&self) -> Epoch {
    let now_ms = hio_exec::try_now_ms().unwrap_or_else(|_| self.inner.now_ms.get());
    let shard_cnt = self.inner.client.shard_count();
    let mut local_max: Option<Epoch> = None;
    let mut any_max: Option<Epoch> = None;
    for sid in 0..shard_cnt {
      if let Ok(target) = self
        .inner
        .client
        .route_shard(ShardId(u64::from(sid)), now_ms)
        && let Some(ep) = target.shard_epoch
      {
        any_max = Some(any_max.map_or(ep, |prev| prev.max(ep)));
        if target.is_local {
          local_max = Some(local_max.map_or(ep, |prev| prev.max(ep)));
        }
      }
    }
    local_max.or(any_max).unwrap_or_else(|| Epoch::new(0))
  }
  fn shard_fence(&self, key: &[u8]) -> KvResult<ShardFence> {
    remote_shard_fence(&self.inner, key)
  }

  async fn get(
    &self,
    key: &[u8],
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Option<Vec<u8>>> {
    Ok(
      self
        .get_versioned(key, read_ts, deadline)
        .await?
        .map(|v| v.val),
    )
  }

  async fn get_versioned(
    &self,
    key: &[u8],
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Option<VersionedVal>> {
    check_remote_deadline(&self.inner, deadline).map_err(|err| log_kv_err("get_versioned", err))?;
    let ts = match read_ts {
      Some(t) => t,
      None => self.inner.clock.now().map_err(|err| {
        log_kv_err(
          "get_versioned_clock",
          KvErr::Internal(err.to_string().into()),
        )
      })?,
    };
    self
      .inner
      .coord
      .get_versioned_at(key, ts, deadline)
      .await
      .map_err(|err| log_kv_err("get_versioned", map_rpc_to_kv_err(err, Epoch::new(0))))
  }

  async fn batch_get(
    &self,
    key_li: &[&[u8]],
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Vec<Option<Vec<u8>>>> {
    check_remote_deadline(&self.inner, deadline).map_err(|err| log_kv_err("batch_get", err))?;
    if key_li.is_empty() {
      return Ok(Vec::new());
    }
    let ts = match read_ts {
      Some(t) => t,
      None => self
        .inner
        .clock
        .now()
        .map_err(|err| log_kv_err("batch_get_clock", KvErr::Internal(err.to_string().into())))?,
    };
    let mut out = Vec::with_capacity(key_li.len());
    for key in key_li {
      let val = self
        .inner
        .coord
        .get_versioned_at(key, ts, deadline)
        .await
        .map_err(|err| log_kv_err("batch_get", map_rpc_to_kv_err(err, Epoch::new(0))))?
        .map(|v| v.val);
      out.push(val);
    }
    Ok(out)
  }

  async fn scan(
    &self,
    range: &KeyRange,
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Vec<KvPair>> {
    check_remote_deadline(&self.inner, deadline).map_err(|err| log_kv_err("scan", err))?;
    let ts = match read_ts {
      Some(t) => t,
      None => self
        .inner
        .clock
        .now()
        .map_err(|err| log_kv_err("scan_clock", KvErr::Internal(err.to_string().into())))?,
    };
    let (pairs, _) = self
      .inner
      .coord
      .scan_page(range, ts, deadline)
      .await
      .map_err(|err| log_kv_err("scan_page", map_rpc_to_kv_err(err, Epoch::new(0))))?;
    Ok(pairs)
  }

  async fn scan_into(
    &self,
    range: &KeyRange,
    read_ts: Option<HlcTs>,
    out: &mut KvBatch,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<ScanStatus> {
    out.clear();
    check_remote_deadline(&self.inner, deadline).map_err(|err| log_kv_err("scan_into", err))?;
    if !range.end.is_empty() && range.start > range.end {
      return Err(KvErr::InvalidRange);
    }
    if range.limit == 0 || (!range.end.is_empty() && range.start == range.end) {
      return Ok(ScanStatus::Exhausted);
    }
    let ts = match read_ts {
      Some(t) => t,
      None => self
        .inner
        .clock
        .now()
        .map_err(|err| log_kv_err("scan_into_clock", KvErr::Internal(err.to_string().into())))?,
    };
    let (pairs, has_more) = self
      .inner
      .coord
      .scan_page(range, ts, deadline)
      .await
      .map_err(|err| log_kv_err("scan_page", map_rpc_to_kv_err(err, Epoch::new(0))))?;
    let mut map: BTreeMap<Vec<u8>, Option<Vec<u8>>> = BTreeMap::new();
    for pair in pairs {
      map.insert(pair.key, Some(pair.val));
    }
    scan_map_into_batch(map, range.reverse, range.limit, has_more, out)
  }

  async fn write_batch(
    &self,
    fence_li: &[ShardFence],
    item_li: &[WriteItem],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<HlcTs> {
    check_remote_deadline(&self.inner, deadline).map_err(|err| log_kv_err("write_batch", err))?;
    for item in item_li {
      if item.key.is_empty() {
        return Err(KvErr::InvalidRange);
      }
      if item.key.len() > 4096 {
        return Err(KvErr::KeyTooLarge);
      }
    }
    check_remote_fences(&self.inner, fence_li, item_li)?;
    let start_ts = self
      .inner
      .clock
      .now()
      .map_err(|err| log_kv_err("write_batch_clock", KvErr::Internal(err.to_string().into())))?;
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
      .map_err(|err| log_kv_err("write_batch_commit", map_rpc_err_with_fences(err, fence_li)))?;
    if !item_li.is_empty()
      && let Some(wake) = &self.commit_wake
    {
      wake.notify_one();
    }
    Ok(res.commit_ts)
  }

  async fn delete_range(
    &self,
    fence_li: &[ShardFence],
    start: &[u8],
    end: &[u8],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<u64> {
    check_remote_deadline(&self.inner, deadline)?;
    if !end.is_empty() && start > end {
      return Err(KvErr::InvalidRange);
    }
    check_remote_fences(&self.inner, fence_li, &[])?;

    // Validate every caller shard fence and range locks on authoritative shard holders even for empty ranges.
    let budget = self
      .inner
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
      self
        .inner
        .client
        .txn_delete_range_fenced(fence.owner, fence.shard, fence.epoch, req, budget)
        .await
        .map_err(|err| {
          log_kv_err(
            "delete_range_fenced",
            map_rpc_err_with_fences(err, fence_li),
          )
        })?;
    }
    if !end.is_empty() && start == end {
      return Ok(0);
    }
    let start_ts = self
      .inner
      .clock
      .now()
      .map_err(|err| KvErr::Internal(err.to_string().into()))?;
    let mut cursor = start.to_vec();
    let mut items: Vec<WriteItem> = Vec::new();
    loop {
      check_remote_deadline(&self.inner, deadline)?;
      let page_range = KeyRange::forward(cursor.clone(), end, DELETE_RANGE_PAGE_LIMIT);
      let (pairs, has_more) = self
        .inner
        .coord
        .scan_page(&page_range, start_ts, deadline)
        .await
        .map_err(|err| log_kv_err("delete_range_scan", map_rpc_err_with_fences(err, fence_li)))?;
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
    check_remote_fences(&self.inner, fence_li, &items)?;
    let count = u64::try_from(items.len())
      .map_err(|_| KvErr::Internal(Box::from("delete_range pair count overflow")))?;
    let txn_id = self.inner.coord.alloc_txn_id();
    let commit_res = self
      .inner
      .coord
      .commit_items(TxnCommitCtx {
        txn_id,
        start_ts,
        lock_ts_map: BTreeMap::new(),
        fence_li: fence_li.to_vec(),
        item_li: items,
        txn_source: 0,
        deadline,
      })
      .await
      .map_err(|err| {
        log_kv_err(
          "delete_range_commit",
          map_rpc_err_with_fences(err, fence_li),
        )
      })?;
    let _ = commit_res;
    if let Some(wake) = &self.commit_wake {
      wake.notify_one();
    }
    Ok(count)
  }

  async fn begin(&self, deadline: Option<DeadlineMs>) -> KvResult<Self::Txn> {
    check_remote_deadline(&self.inner, deadline).map_err(|err| log_kv_err("begin", err))?;
    let start_ts = self
      .inner
      .clock
      .now()
      .map_err(|err| log_kv_err("begin_clock", KvErr::Internal(err.to_string().into())))?;
    let txn_id = self.inner.coord.alloc_txn_id();
    Ok(NodeKvTxn(super::kv_remote::RemoteKvTxn {
      store: self.inner.clone(),
      commit_wake: self.commit_wake.clone(),
      txn_id,
      start_ts,
      txn_source: 0,
      write_map: BTreeMap::new(),
      held_lock_map: BTreeMap::new(),
      lock_ts_map: BTreeMap::new(),
    }))
  }
}

impl<S: KvLocalStore + 'static> CdcSource for super::kv_remote::RemoteKvStore<S> {
  async fn poll_cdc(
    &self,
    after: CdcCursor,
    limit: usize,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<CdcPage> {
    check_remote_deadline(self, deadline)?;
    if limit == 0 {
      return Ok(CdcPage {
        event_li: Vec::new(),
        next_cursor: after,
        has_more: false,
      });
    }
    let budget = self
      .client
      .call_budget(deadline)
      .map_err(|err| map_rpc_to_kv_err(err, Epoch::new(0)))?;
    let now_ms = self.now_ms.get();
    let targets = self
      .client
      .scan_targets(b"", b"", now_ms)
      .map_err(|err| KvErr::Internal(err.to_string().into()))?;
    let mut shard_targets = Vec::with_capacity(targets.len());
    let mut seen_shards = BTreeSet::new();
    for t in targets {
      if seen_shards.insert(t.shard) {
        shard_targets.push(t);
      }
    }
    if shard_targets.is_empty() {
      return Ok(CdcPage {
        event_li: Vec::new(),
        next_cursor: after,
        has_more: false,
      });
    }
    if shard_targets.len() == 1 {
      let target = shard_targets[0];
      let req = KvPollCdcReq {
        wire_ver: KV_WIRE_VERSION,
        shard_id: target.shard.0,
        epoch: target.shard_epoch.map(|e| e.0),
        after_ms: after.commit_ts.physical_ms,
        after_log: after.commit_ts.logical,
        after_seq: after.seq,
        limit: u32::try_from(limit).unwrap_or(u32::MAX),
        include_same_ts: false,
      };
      let resp = self
        .client
        .poll_cdc_shard_with_budget(target, req, budget, now_ms)
        .await
        .map_err(|err| {
          log_kv_err(
            "poll_cdc",
            map_rpc_to_kv_err(err, target.shard_epoch.unwrap_or_else(|| Epoch::new(0))),
          )
        })?;
      return Ok(resp.into_page_and_resolved().0);
    }

    let include_same_ts = after > CdcCursor::ZERO;
    let fetch_limit = u32::try_from(limit.saturating_add(1)).unwrap_or(u32::MAX);
    let fut_li: Vec<_> = shard_targets
      .into_iter()
      .map(|target| async move {
        let ep = target.shard_epoch.unwrap_or_else(|| Epoch::new(0));
        let req = KvPollCdcReq {
          wire_ver: KV_WIRE_VERSION,
          shard_id: target.shard.0,
          epoch: target.shard_epoch.map(|e| e.0),
          after_ms: after.commit_ts.physical_ms,
          after_log: after.commit_ts.logical,
          after_seq: after.seq,
          limit: fetch_limit,
          include_same_ts,
        };
        let resp = self
          .client
          .poll_cdc_shard_with_budget(target, req, budget, now_ms)
          .await
          .map_err(|err| log_kv_err("poll_cdc_multi", map_rpc_to_kv_err(err, ep)))?;
        let (mut page, mut resolved_ts) = resp.into_page_and_resolved();
        while include_same_ts
          && page.has_more
          && page
            .event_li
            .last()
            .is_some_and(|ev| ev.commit_ts == after.commit_ts)
        {
          let cont_req = KvPollCdcReq {
            wire_ver: KV_WIRE_VERSION,
            shard_id: target.shard.0,
            epoch: target.shard_epoch.map(|e| e.0),
            after_ms: page.next_cursor.commit_ts.physical_ms,
            after_log: page.next_cursor.commit_ts.logical,
            after_seq: page.next_cursor.seq,
            limit: fetch_limit.max(256),
            include_same_ts: false,
          };
          let cont = self
            .client
            .poll_cdc_shard_with_budget(target, cont_req, budget, now_ms)
            .await
            .map_err(|err| log_kv_err("poll_cdc_cont", map_rpc_to_kv_err(err, ep)))?;
          let (next_page, next_res) = cont.into_page_and_resolved();
          resolved_ts = resolved_ts.min(next_res);
          page.has_more = next_page.has_more;
          page.next_cursor = next_page.next_cursor;
          page.event_li.extend(next_page.event_li);
        }
        Ok::<_, KvErr>((page, resolved_ts))
      })
      .collect();
    let res_li = join_concurrent_local(fut_li).await;
    let mut shard_pages = Vec::with_capacity(res_li.len());
    for res in res_li {
      shard_pages.push(res?);
    }
    Ok(merge_cdc_pages(shard_pages, after, limit))
  }
}

async fn join_concurrent_local<F: Future>(fut_li: Vec<F>) -> Vec<F::Output> {
  let len = fut_li.len();
  let mut slot_li: Vec<Option<Pin<Box<F>>>> =
    fut_li.into_iter().map(|f| Some(Box::pin(f))).collect();
  let mut out_li: Vec<Option<F::Output>> = (0..len).map(|_| None).collect();
  let mut done = 0_usize;
  poll_fn(|cx| {
    for (idx, slot) in slot_li.iter_mut().enumerate() {
      let Some(fut) = slot.as_mut() else { continue };
      if let Poll::Ready(res) = fut.as_mut().poll(cx) {
        out_li[idx] = Some(res);
        *slot = None;
        done += 1;
      }
    }
    if done == len {
      Poll::Ready(())
    } else {
      Poll::Pending
    }
  })
  .await;
  out_li.into_iter().flatten().collect()
}

impl CdcSource for NodeKvBackend {
  async fn poll_cdc(
    &self,
    after: CdcCursor,
    limit: usize,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<CdcPage> {
    self.inner.poll_cdc(after, limit, deadline).await
  }
}
