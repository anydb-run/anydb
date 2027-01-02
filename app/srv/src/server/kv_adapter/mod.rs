//! Unified per-core `!Send` `KvStore + CdcSource` adapter across local shards and remote KV RPC (`P02` + `IF87`).

use std::{cell::Cell, collections::BTreeMap, rc::Rc};

use anydb_cluster_route::{RouteErr, TransportKind};
use anydb_kv_rpc::{KvRpcErr, TxnCommitCtx, map_rpc_to_kv_err};
use anydb_spi_kv::{
  FenceSet, KeyRange, KvBatch, KvErr, KvPair, KvResult, KvStore, ScanStatus, ShardFence,
  VersionedVal, WriteCond, WriteItem, WriteOp,
};
use anydb_spi_type::{DeadlineMs, Epoch, NodeId, ShardId};
use hio_sync::Notify;
use hlc_clock::HlcTs;

mod bootstrap_probe;
#[cfg(feature = "role-kv")]
mod bypass;
mod cdc;
mod local;
mod txn;

pub use bootstrap_probe::PassiveBootstrapKv;
pub(in crate::server) use bootstrap_probe::run_passive_bootstrap_wait;
pub use local::NodeLocalKv;
pub use txn::NodeKvTxn;

use super::kv_remote::{
  LATEST, ReaderLeaseSlot, check_remote_deadline, check_remote_fences, finish_one_shot,
  map_rpc_err_with_fences, push_ordered_into_batch, remote_shard_fence,
};
#[cfg(feature = "role-sql")]
use super::obj_adapter::NodeObjStore;

const DELETE_RANGE_PAGE_LIMIT: usize = 4096;

pub(super) fn log_kv_err(op: &str, err: KvErr) -> KvErr {
  if matches!(
    err,
    KvErr::LockTimeout | KvErr::Internal(_) | KvErr::Unavailable(_)
  ) {
    log::warn!("kv_adapter {op} failed: {err}");
  }
  err
}

pub(super) fn map_route_err(err: RouteErr) -> KvErr {
  match err {
    RouteErr::StaleEpoch { expected, .. } => KvErr::StaleEpoch {
      expected,
      actual: Epoch::new(0),
    },
    RouteErr::Transport {
      kind: TransportKind::Timeout,
      ..
    } => KvErr::LockTimeout,
    RouteErr::NoActiveNode
    | RouteErr::NotRoutable(_)
    | RouteErr::RetryExhausted { .. }
    | RouteErr::Transport { .. } => KvErr::Unavailable(err.to_string().into()),
    other => KvErr::Internal(other.to_string().into()),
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

/// Owns a one-shot historical reader slot and releases abandoned leases when dropped.
///
/// A cancelled one-shot read still returns its snapshot to the slot through the slot drop guard,
/// and this owner then hands any remaining bound leases to a detached release task.
struct OneShotLease<'a> {
  store: &'a RemoteKvStore,
  slot: ReaderLeaseSlot,
}

impl<'a> OneShotLease<'a> {
  fn new(store: &'a RemoteKvStore, read_ts: HlcTs) -> Self {
    Self {
      store,
      slot: ReaderLeaseSlot::new(read_ts),
    }
  }

  fn slot(&self) -> &ReaderLeaseSlot {
    &self.slot
  }

  async fn release(&self) -> Option<KvErr> {
    #[cfg(feature = "role-kv")]
    let local_err = bypass::release_local_reader_leases(self.store, &self.slot).await;
    #[cfg(not(feature = "role-kv"))]
    let local_err: Option<KvErr> = None;
    let remote_err = self.slot.release(&self.store.coord).await;
    local_err.or(remote_err)
  }
}

impl Drop for OneShotLease<'_> {
  fn drop(&mut self) {
    let Some(snapshot) = self.slot.take_bound_snapshot() else {
      return;
    };
    ReaderLeaseSlot::spawn_release(&self.store.coord, snapshot, "kv_adapter one-shot read");
  }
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
  #[cfg(any(feature = "role-sql", feature = "worker_workerd"))]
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

  /// Returns the count of lock entries dropped due to background unlock queue overflow.
  #[must_use]
  pub fn dropped_unlock_cnt(&self) -> u64 {
    self.inner.dropped_unlock_cnt()
  }

  async fn commit_delete_page(
    &self,
    start_ts: HlcTs,
    pairs: Vec<KvPair>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<u64> {
    let mut fence_set = FenceSet::new();
    for pair in &pairs {
      fence_set.push(self, &pair.key)?;
    }
    let mut fence_li = fence_set.as_slice().to_vec();
    fence_li.sort_unstable_by_key(|fence| fence.shard);
    let page_items: Vec<WriteItem> = pairs
      .into_iter()
      .map(|pair| WriteItem {
        key: pair.key,
        op: WriteOp::Delete,
        cond: WriteCond::None,
      })
      .collect();
    #[cfg(feature = "role-kv")]
    bypass::check_local_fences(&self.inner, &fence_li)?;
    check_remote_fences(&self.inner, &fence_li, &page_items)?;
    let page_cnt = u64::try_from(page_items.len())
      .map_err(|_| KvErr::Internal(Box::from("delete_range pair count overflow")))?;
    let txn_id = self.inner.coord.alloc_txn_id();
    self
      .inner
      .coord
      .commit_items(TxnCommitCtx {
        txn_id,
        start_ts,
        lock_ts_map: BTreeMap::new(),
        fence_li: fence_li.clone(),
        item_li: page_items,
        txn_source: 0,
        deadline,
      })
      .await
      .map_err(|err| {
        log_kv_err(
          "delete_range_commit",
          map_rpc_err_with_fences(err, &fence_li),
        )
      })?;
    Ok(page_cnt)
  }

  /// Verifies that `fence_li` authorizes deleting the range starting at `start`.
  fn check_range_auth(&self, fence_li: &[ShardFence], start: &[u8]) -> KvResult<()> {
    let auth = remote_shard_fence(&self.inner, start)?;
    if fence_li.iter().any(|fence| fence.shard == auth.shard) {
      return Ok(());
    }
    Err(KvErr::StaleEpoch {
      expected: auth.epoch,
      actual: Epoch::new(0),
    })
  }

  /// Selects `LATEST` only when every key in `key_li` routes to one `(owner, shard)` target.
  ///
  /// Multi-shard unpinned reads pin a fresh HLC snapshot so concurrent multi-shard commits
  /// cannot produce a torn read across shards.
  fn resolve_unpinned_batch_ts(&self, key_li: &[&[u8]]) -> KvResult<HlcTs> {
    let now_ms = self.inner.now_ms.get();
    let mut first_target: Option<(NodeId, ShardId)> = None;
    let mut single_target = true;
    for &key in key_li {
      let target = self
        .inner
        .client
        .route_key(key, now_ms)
        .map_err(map_route_err)?;
      let key_target = (target.owner, target.shard);
      match first_target {
        None => first_target = Some(key_target),
        Some(first) if first != key_target => single_target = false,
        Some(_) => {}
      }
    }
    if single_target {
      Ok(LATEST)
    } else {
      self
        .inner
        .clock
        .now()
        .map_err(|err| KvErr::Internal(err.to_string().into()))
    }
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
    #[cfg(feature = "role-kv")]
    if let Some(fence) = bypass::check_local_shard_fence(&self.inner, key)? {
      return Ok(fence);
    }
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
    // Single-key latest point reads stay on the LATEST fast path while historical reads stay leased.
    let ts = read_ts.unwrap_or(LATEST);
    #[cfg(feature = "role-kv")]
    if ts == LATEST
      && let Some(val) = bypass::direct_get_latest(&self.inner, key, deadline)
        .await
        .map_err(|err| log_kv_err("get_versioned", err))?
    {
      return Ok(val);
    }
    let lease = OneShotLease::new(&self.inner, ts);
    #[cfg(feature = "role-kv")]
    if ts != LATEST {
      match bypass::direct_leased_get_versioned(&self.inner, lease.slot(), key, deadline).await {
        Ok(Some(val)) => {
          let release_err = lease.release().await;
          return finish_one_shot(Ok(val), release_err)
            .map_err(|err| log_kv_err("get_versioned", err));
        }
        Ok(None) => {}
        Err(err) => {
          let release_err = lease.release().await;
          return finish_one_shot(Err(err), release_err)
            .map_err(|err| log_kv_err("get_versioned", err));
        }
      }
    }
    let res = lease
      .slot()
      .get_versioned(&self.inner.coord, key, deadline)
      .await;
    let release_err = lease.release().await;
    finish_one_shot(res, release_err).map_err(|err| log_kv_err("get_versioned", err))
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
    #[cfg(feature = "role-kv")]
    if read_ts.is_none()
      && let Some(vals) =
        bypass::direct_batch_get_latest_single_shard(&self.inner, key_li, deadline)
          .await
          .map_err(|err| log_kv_err("batch_get", err))?
    {
      return Ok(vals);
    }
    // Single-shard unpinned reads stay on the 1-RPC LATEST fast path; multi-shard reads pin one snapshot.
    let ts = match read_ts {
      Some(ts) => ts,
      None => self
        .resolve_unpinned_batch_ts(key_li)
        .map_err(|err| log_kv_err("batch_get", err))?,
    };
    let lease = OneShotLease::new(&self.inner, ts);
    #[cfg(feature = "role-kv")]
    if ts != LATEST {
      match bypass::direct_leased_batch_get(&self.inner, lease.slot(), key_li, deadline).await {
        Ok(Some(vals)) => {
          let release_err = lease.release().await;
          return finish_one_shot(Ok(vals), release_err)
            .map_err(|err| log_kv_err("batch_get", err));
        }
        Ok(None) => {}
        Err(err) => {
          let release_err = lease.release().await;
          return finish_one_shot(Err(err), release_err)
            .map_err(|err| log_kv_err("batch_get", err));
        }
      }
    }
    let res = lease
      .slot()
      .batch_get(&self.inner.coord, key_li, deadline)
      .await;
    let release_err = lease.release().await;
    finish_one_shot(res, release_err).map_err(|err| log_kv_err("batch_get", err))
  }

  fn snapshot_ts(&self) -> KvResult<Option<HlcTs>> {
    self
      .inner
      .clock
      .now()
      .map(Some)
      .map_err(|err| log_kv_err("snapshot_ts_clock", KvErr::Internal(err.to_string().into())))
  }

  async fn batch_get_unpinned_at(
    &self,
    key_li: &[&[u8]],
    read_ts: HlcTs,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Vec<Option<Vec<u8>>>> {
    check_remote_deadline(&self.inner, deadline)
      .map_err(|err| log_kv_err("batch_get_unpinned_at", err))?;
    if key_li.is_empty() {
      return Ok(Vec::new());
    }
    #[cfg(feature = "role-kv")]
    if let Some(vals) =
      bypass::direct_batch_get_unpinned(&self.inner, key_li, Some(read_ts), deadline)
        .await
        .map_err(|err| log_kv_err("batch_get_unpinned_at", err))?
    {
      return Ok(vals);
    }
    self
      .inner
      .coord
      .batch_get_unpinned_fast(key_li, read_ts, deadline)
      .await
      .map_err(|err| {
        log_kv_err(
          "batch_get_unpinned_at",
          map_rpc_to_kv_err(err, Epoch::new(0)),
        )
      })
  }

  async fn batch_get_unpinned_fast(
    &self,
    key_li: &[&[u8]],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Vec<Option<Vec<u8>>>> {
    check_remote_deadline(&self.inner, deadline)
      .map_err(|err| log_kv_err("batch_get_unpinned_fast", err))?;
    if key_li.is_empty() {
      return Ok(Vec::new());
    }
    #[cfg(feature = "role-kv")]
    match bypass::direct_batch_get_unpinned(&self.inner, key_li, None, deadline).await {
      Ok(Some(vals)) => return Ok(vals),
      Ok(None) => {}
      Err(KvErr::SnapshotTooOld) => return self.batch_get(key_li, None, deadline).await,
      Err(err) => return Err(log_kv_err("batch_get_unpinned_fast", err)),
    }
    let ts = self
      .resolve_unpinned_batch_ts(key_li)
      .map_err(|err| log_kv_err("batch_get_unpinned_fast", err))?;
    let res = self
      .inner
      .coord
      .batch_get_unpinned_fast(key_li, ts, deadline)
      .await;
    match res {
      Ok(vals) => Ok(vals),
      Err(KvRpcErr::SnapshotTooOld) if ts != LATEST => self.batch_get(key_li, None, deadline).await,
      Err(err) => Err(log_kv_err(
        "batch_get_unpinned_fast",
        map_rpc_to_kv_err(err, Epoch::new(0)),
      )),
    }
  }

  async fn scan(
    &self,
    range: &KeyRange,
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Vec<KvPair>> {
    check_remote_deadline(&self.inner, deadline).map_err(|err| log_kv_err("scan", err))?;
    // Unpinned latest scans stay on the LATEST fast path while historical scans stay leased.
    let ts = read_ts.unwrap_or(LATEST);
    #[cfg(feature = "role-kv")]
    if ts == LATEST
      && let Some(pairs) = bypass::direct_scan_latest(&self.inner, range, deadline)
        .await
        .map_err(|err| log_kv_err("scan", err))?
    {
      return Ok(pairs);
    }
    let lease = OneShotLease::new(&self.inner, ts);
    let res = lease
      .slot()
      .scan_page(&self.inner.coord, range, deadline)
      .await;
    let release_err = lease.release().await;
    let (pairs, _) =
      finish_one_shot(res, release_err).map_err(|err| log_kv_err("scan_page", err))?;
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
    // Unpinned latest scans stay on the LATEST fast path while historical scans stay leased.
    let ts = read_ts.unwrap_or(LATEST);
    #[cfg(feature = "role-kv")]
    if ts == LATEST
      && let Some(status) = bypass::direct_scan_into_latest(&self.inner, range, out, deadline)
        .await
        .map_err(|err| log_kv_err("scan_into", err))?
    {
      return Ok(status);
    }
    let lease = OneShotLease::new(&self.inner, ts);
    let res = lease
      .slot()
      .scan_page(&self.inner.coord, range, deadline)
      .await;
    let release_err = lease.release().await;
    let (pairs, has_more) =
      finish_one_shot(res, release_err).map_err(|err| log_kv_err("scan_page", err))?;
    push_ordered_into_batch(
      pairs
        .iter()
        .map(|pair| (pair.key.as_slice(), pair.val.as_slice())),
      range.limit,
      has_more,
      out,
    )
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
    #[cfg(feature = "role-kv")]
    bypass::check_local_fences(&self.inner, fence_li)?;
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
    #[cfg(feature = "role-kv")]
    bypass::check_local_fences(&self.inner, fence_li)?;
    check_remote_fences(&self.inner, fence_li, &[])?;
    self.check_range_auth(fence_li, start)?;
    if !end.is_empty() && start == end {
      return Ok(0);
    }

    let start_ts = self
      .inner
      .clock
      .now()
      .map_err(|err| KvErr::Internal(err.to_string().into()))?;
    let range = KeyRange::forward(start, end, DELETE_RANGE_PAGE_LIMIT);
    let total_deleted = if start_ts == LATEST {
      let mut cursor = self
        .inner
        .coord
        .scan_keys_cursor(range, start_ts, deadline)
        .map_err(|err| log_kv_err("delete_range_scan", map_rpc_err_with_fences(err, fence_li)))?;
      let mut total = 0_u64;
      loop {
        check_remote_deadline(&self.inner, deadline)?;
        let (pairs, has_more) = cursor
          .next_page()
          .await
          .map_err(|err| log_kv_err("delete_range_scan", map_rpc_err_with_fences(err, fence_li)))?;
        if pairs.is_empty() {
          break;
        }
        let page_cnt = self.commit_delete_page(start_ts, pairs, deadline).await?;
        total = total.saturating_add(page_cnt);
        if !has_more {
          break;
        }
      }
      total
    } else {
      let lease = OneShotLease::new(&self.inner, start_ts);
      let deleted = Cell::new(0_u64);
      let this = self;
      let inner = &self.inner;
      let deleted_ref = &deleted;
      let ts_ref = &start_ts;
      let deadline_ref = &deadline;
      let read_res = lease
        .slot()
        .scan_pages(
          &self.inner.coord,
          range,
          deadline,
          true,
          |pairs| async move {
            check_remote_deadline(inner, *deadline_ref)?;
            let page_cnt = this
              .commit_delete_page(*ts_ref, pairs, *deadline_ref)
              .await?;
            deleted_ref.set(deleted_ref.get().saturating_add(page_cnt));
            Ok(())
          },
        )
        .await
        .map(|()| deleted.get());
      let release_err = lease
        .release()
        .await
        .map(|err| log_kv_err("delete_range_release", err));
      match (read_res, release_err) {
        (Ok(total), None) => total,
        (Ok(total), Some(err)) => {
          // Committed pages are already durable, so a release failure must not hide progress.
          log::warn!("kv_adapter delete_range reader lease release failed after commit: {err}");
          total
        }
        (Err(err), Some(release_err)) => {
          log::warn!("kv_adapter delete_range reader lease release failed: {release_err}");
          return Err(err);
        }
        (Err(err), None) => return Err(err),
      }
    };

    if total_deleted > 0
      && let Some(wake) = &self.commit_wake
    {
      wake.notify_one();
    }
    Ok(total_deleted)
  }

  async fn begin(&self, deadline: Option<DeadlineMs>) -> KvResult<Self::Txn> {
    check_remote_deadline(&self.inner, deadline).map_err(|err| log_kv_err("begin", err))?;
    self
      .inner
      .begin_txn(self.commit_wake.clone())
      .map(NodeKvTxn)
      .map_err(|err| log_kv_err("begin_clock", err))
  }
}
