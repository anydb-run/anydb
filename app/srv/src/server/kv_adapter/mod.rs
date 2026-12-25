//! Unified per-core `!Send` `KvStore + CdcSource` adapter across local shards and remote KV RPC (`P02` + `IF87`).

use std::{cell::Cell, collections::BTreeMap, rc::Rc};

use anydb_kv_rpc::{TxnCommitCtx, map_rpc_to_kv_err};
use anydb_spi_kv::{
  KeyRange, KvBatch, KvErr, KvPair, KvResult, KvStore, ScanStatus, ShardFence, VersionedVal,
  WriteCond, WriteItem, WriteOp,
};
use anydb_spi_type::{DeadlineMs, Epoch, ShardId};
use hio_sync::Notify;
use hlc_clock::HlcTs;
use ihash::{HashMap, HashMapExt};

mod cdc;
mod local;
mod txn;

pub use local::NodeLocalKv;
pub use txn::NodeKvTxn;

use super::kv_remote::{
  MAX_SHARD_CONCURRENCY, check_remote_deadline, check_remote_fences, map_rpc_err_with_fences,
  push_ordered_into_batch, remote_shard_fence, run_bounded,
};
#[cfg(feature = "role-sql")]
use super::obj_adapter::NodeObjStore;

const DELETE_RANGE_PAGE_LIMIT: usize = 4096;

type IndexedKey = (usize, Vec<u8>);
type ShardKeyGroupMap = BTreeMap<ShardId, Vec<IndexedKey>>;

pub(super) fn log_kv_err(op: &str, err: KvErr) -> KvErr {
  if matches!(
    err,
    KvErr::LockTimeout | KvErr::Internal(_) | KvErr::Unavailable(_)
  ) {
    log::warn!("kv_adapter {op} failed: {err}");
  }
  err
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

  /// Returns the count of lock entries dropped due to background unlock queue overflow.
  #[must_use]
  pub fn dropped_unlock_cnt(&self) -> u64 {
    self.inner.dropped_unlock_cnt()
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
    if key_li.len() == 1 {
      let val = self
        .inner
        .coord
        .get_versioned_at(key_li[0], ts, deadline)
        .await
        .map_err(|err| log_kv_err("batch_get", map_rpc_to_kv_err(err, Epoch::new(0))))?
        .map(|v| v.val);
      return Ok(vec![val]);
    }

    let now_ms = self.inner.now_ms.get();
    let mut slot_uid = Vec::with_capacity(key_li.len());
    let mut unique_map: HashMap<&[u8], usize> = HashMap::new();
    let mut by_shard: ShardKeyGroupMap = BTreeMap::new();
    let mut unique_cnt = 0_usize;

    for &key in key_li {
      if let Some(&uid) = unique_map.get(key) {
        slot_uid.push(uid);
        continue;
      }
      let uid = unique_cnt;
      unique_cnt += 1;
      unique_map.insert(key, uid);
      slot_uid.push(uid);
      let shard = self
        .inner
        .client
        .route_key(key, now_ms)
        .map_or(ShardId(0), |t| t.shard);
      by_shard.entry(shard).or_default().push((uid, key.to_vec()));
    }

    let mut tasks = Vec::with_capacity(unique_cnt);
    for (_shard, group) in by_shard {
      tasks.extend(group);
    }
    let coord = Rc::clone(&self.inner.coord);
    let aborted = Rc::new(Cell::new(false));
    let res_li = run_bounded(tasks, MAX_SHARD_CONCURRENCY, move |(uid, key)| {
      let coord = Rc::clone(&coord);
      let aborted = Rc::clone(&aborted);
      async move {
        if aborted.get() {
          return Err(KvErr::LockTimeout);
        }
        match coord.get_versioned_at(&key, ts, deadline).await {
          Ok(opt) => Ok((uid, opt.map(|v| v.val))),
          Err(err) => {
            aborted.set(true);
            Err(log_kv_err(
              "batch_get",
              map_rpc_to_kv_err(err, Epoch::new(0)),
            ))
          }
        }
      }
    })
    .await;

    let mut unique_vals: Vec<Option<Vec<u8>>> = vec![None; unique_cnt];
    for res in res_li {
      let (uid, val) = res?;
      unique_vals[uid] = val;
    }

    let mut out = Vec::with_capacity(key_li.len());
    for uid in slot_uid {
      out.push(unique_vals[uid].clone());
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
    if !end.is_empty() && start == end {
      return Ok(0);
    }

    let start_ts = self
      .inner
      .clock
      .now()
      .map_err(|err| KvErr::Internal(err.to_string().into()))?;
    let mut cursor = start.to_vec();
    let mut total_deleted = 0_u64;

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
      let page_items: Vec<WriteItem> = pairs
        .into_iter()
        .map(|pair| WriteItem {
          key: pair.key,
          op: WriteOp::Delete,
          cond: WriteCond::None,
        })
        .collect();
      check_remote_fences(&self.inner, fence_li, &page_items)?;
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
          fence_li: fence_li.to_vec(),
          item_li: page_items,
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
      total_deleted = total_deleted.saturating_add(page_cnt);
      if !has_more {
        break;
      }
      cursor = last_key;
      cursor.push(0x00);
      if !end.is_empty() && cursor.as_slice() >= end {
        break;
      }
    }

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
