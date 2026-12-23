//! Keyspace-isolated cluster simulator built on [`MemKvStore`] and [`KeyspaceCodec`].

use std::{cell::RefCell, rc::Rc};

use anydb_spi_kv::{
  CdcCursor, CdcEvent, CdcPage, CdcSource, CommitRes, KeyRange, KvBatch, KvErr, KvPair, KvResult,
  KvStore, KvTxn, LockMode, LockWaitPolicy, ScanStatus, ShardFence, TenantUsage, UsageSink,
  VersionedVal, WriteCond, WriteItem, WriteOp,
};
use anydb_spi_type::{DeadlineMs, Epoch, KeyspaceCodec, KeyspaceId, KeyspaceLayout, KeyspaceSlot};
use hlc_clock::HlcTs;
use ihash::{HashMap, HashMapExt};

use super::{MemKvStore, MemKvTxn};

struct ClusterInner {
  store: MemKvStore,
  next_id: u32,
  codec_map: HashMap<String, KeyspaceCodec>,
}

/// Multi-keyspace deterministic cluster helper wrapping [`MemKvStore`].
///
/// Each keyspace gets a 4-byte `x{keyspace_id}` physical prefix via
/// [`KeyspaceCodec`], isolating keys, scans, range deletes, and CDC streams
/// across slots while sharing one underlying MVCC store and HLC clock.
#[derive(Clone)]
pub struct MockKvCluster {
  inner: Rc<RefCell<ClusterInner>>,
}

impl Default for MockKvCluster {
  fn default() -> Self {
    Self::new()
  }
}

impl MockKvCluster {
  /// Constructs a cluster with the default `"anydb"` keyspace (`id = 1`).
  pub fn new() -> Self {
    Self::with_store(MemKvStore::new())
  }

  /// Constructs a cluster backed by an existing [`MemKvStore`].
  pub fn with_store(store: MemKvStore) -> Self {
    let mut codec_map = HashMap::new();
    if let Ok(id) = KeyspaceId::new(1) {
      codec_map.insert(String::from("anydb"), KeyspaceCodec::new(id, "anydb"));
    }
    Self {
      inner: Rc::new(RefCell::new(ClusterInner {
        store,
        next_id: 2,
        codec_map,
      })),
    }
  }

  /// Underlying shared physical [`MemKvStore`].
  pub fn store(&self) -> MemKvStore {
    self.inner.borrow().store.clone()
  }

  /// Advances the store routing epoch.
  pub fn set_epoch(&self, epoch: u64) {
    self.inner.borrow().store.set_epoch(epoch);
  }

  /// Returns the total number of KV `scan` calls observed across the backing store.
  pub fn scan_call_cnt(&self) -> u64 {
    self.inner.borrow().store.scan_call_cnt()
  }

  /// Returns all `range.limit` values observed across non-empty KV `scan` calls.
  pub fn scan_limit_li(&self) -> Vec<u32> {
    self.inner.borrow().store.scan_limit_li()
  }

  /// Enables or disables deterministic task yields around each KV `scan` call.
  pub fn set_yield_each_call(&self, enabled: bool) {
    self.inner.borrow().store.set_yield_each_call(enabled);
  }

  /// Grants one un-yielded entry into the next KV `scan` call while yield gating is enabled.
  pub fn grant_yield_call(&self) {
    self.inner.borrow().store.grant_yield_call();
  }

  /// Counts non-empty lock batches, including failed calls but excluding wait retries.
  pub fn lock_call_cnt(&self) -> u64 {
    self.inner.borrow().store.state.borrow().lock_call_cnt
  }

  /// Registers (or returns existing) keyspace `name` and allocates its 24-bit ID.
  pub fn register_keyspace(&self, name: &str) -> KvResult<KeyspaceCodec> {
    let mut inner = self.inner.borrow_mut();
    if let Some(existing) = inner.codec_map.get(name) {
      return Ok(existing.clone());
    }
    let raw_id = inner.next_id;
    let id = KeyspaceId::new(raw_id)
      .map_err(|e| KvErr::Internal(e.to_string().into_boxed_str()))?;
    inner.next_id = raw_id.saturating_add(1);
    let codec = KeyspaceCodec::new(id, name);
    inner.codec_map.insert(name.to_owned(), codec.clone());
    Ok(codec)
  }

  /// Looks up a previously registered keyspace codec by name.
  pub fn codec(&self, name: &str) -> KvResult<KeyspaceCodec> {
    self
      .inner
      .borrow()
      .codec_map
      .get(name)
      .cloned()
      .ok_or_else(|| KvErr::Internal(format!("unknown keyspace: {name}").into_boxed_str()))
  }

  /// Returns a keyspace-scoped store view bound to `codec`.
  pub fn scoped(&self, codec: KeyspaceCodec) -> ScopedMemKvStore {
    ScopedMemKvStore {
      store: self.store(),
      codec,
    }
  }

  /// Registers (if needed) and returns a scoped store view for `name`.
  pub fn scoped_by_name(&self, name: &str) -> KvResult<ScopedMemKvStore> {
    let codec = self.register_keyspace(name)?;
    Ok(self.scoped(codec))
  }

  /// Registers (if needed) and returns a scoped store view for one `KeyspaceSlot`.
  pub fn scoped_slot(&self, layout: &KeyspaceLayout, slot: KeyspaceSlot) -> KvResult<ScopedMemKvStore> {
    let name = layout.name_for(slot);
    self.scoped_by_name(&name)
  }
}

/// Keyspace-scoped [`KvStore`] view packing and stripping `x{keyspace_id}` prefixes.
#[derive(Clone)]
pub struct ScopedMemKvStore {
  store: MemKvStore,
  codec: KeyspaceCodec,
}

impl ScopedMemKvStore {
  /// Keyspace codec enforcing physical prefix isolation.
  #[inline]
  pub fn codec(&self) -> &KeyspaceCodec {
    &self.codec
  }

  /// Underlying shared physical store.
  #[inline]
  pub fn inner_store(&self) -> &MemKvStore {
    &self.store
  }

  fn strip_pair(&self, pair: KvPair) -> KvResult<KvPair> {
    let logical = self
      .codec
      .strip_key(&pair.key)
      .map_err(|e| KvErr::Internal(e.to_string().into_boxed_str()))?
      .to_vec();
    Ok(KvPair {
      key: logical,
      val: pair.val,
    })
  }
}

/// Active transaction scoped to one [`KeyspaceCodec`] prefix.
pub struct ScopedMemKvTxn {
  txn: MemKvTxn,
  codec: KeyspaceCodec,
}

impl KvTxn for ScopedMemKvTxn {
  fn start_ts(&self) -> HlcTs {
    self.txn.start_ts()
  }

  fn set_txn_source(&mut self, txn_source: u64) {
    self.txn.set_txn_source(txn_source);
  }

  async fn get(&self, key: &[u8], deadline: Option<DeadlineMs>) -> KvResult<Option<Vec<u8>>> {
    let physical = self.codec.pack_key(key);
    self.txn.get(&physical, deadline).await
  }

  async fn batch_get(
    &self,
    key_li: &[&[u8]],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Vec<Option<Vec<u8>>>> {
    let owned: Vec<Vec<u8>> = key_li.iter().map(|k| self.codec.pack_key(k)).collect();
    let ref_li: Vec<&[u8]> = owned.iter().map(Vec::as_slice).collect();
    self.txn.batch_get(&ref_li, deadline).await
  }

  async fn scan(&self, range: &KeyRange, deadline: Option<DeadlineMs>) -> KvResult<Vec<KvPair>> {
    if !range.end.is_empty() && range.start > range.end {
      return Err(KvErr::InvalidRange);
    }
    let (start, end) = self.codec.pack_range(&range.start, &range.end);
    let phys_range = KeyRange {
      start,
      end,
      reverse: range.reverse,
      limit: range.limit,
    };
    let rows = self.txn.scan(&phys_range, deadline).await?;
    rows
      .into_iter()
      .map(|pair| {
        let key = self
          .codec
          .strip_key(&pair.key)
          .map_err(|e| KvErr::Internal(e.to_string().into_boxed_str()))?
          .to_vec();
        Ok(KvPair { key, val: pair.val })
      })
      .collect()
  }

  async fn scan_into(
    &self,
    range: &KeyRange,
    out: &mut KvBatch,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<ScanStatus> {
    if !range.end.is_empty() && range.start > range.end {
      out.clear();
      return Err(KvErr::InvalidRange);
    }
    let (start, end) = self.codec.pack_range(&range.start, &range.end);
    let phys_range = KeyRange {
      start,
      end,
      reverse: range.reverse,
      limit: range.limit,
    };
    self
      .txn
      .scan_mapped_into(&phys_range, out, deadline, |k| {
        self
          .codec
          .strip_key(k)
          .map_err(|e| KvErr::Internal(e.to_string().into_boxed_str()))
      })
      .await
  }

  fn put(&mut self, key: Vec<u8>, val: Vec<u8>) -> KvResult<()> {
    if key.is_empty() {
      return Err(KvErr::InvalidRange);
    }
    self.txn.put(self.codec.pack_key(&key), val)
  }

  fn put_cond(&mut self, key: Vec<u8>, val: Vec<u8>, cond: WriteCond) -> KvResult<()> {
    if key.is_empty() {
      return Err(KvErr::InvalidRange);
    }
    self.txn.put_cond(self.codec.pack_key(&key), val, cond)
  }

  fn delete(&mut self, key: Vec<u8>) -> KvResult<()> {
    if key.is_empty() {
      return Err(KvErr::InvalidRange);
    }
    self.txn.delete(self.codec.pack_key(&key))
  }

  fn delete_cond(&mut self, key: Vec<u8>, cond: WriteCond) -> KvResult<()> {
    if key.is_empty() {
      return Err(KvErr::InvalidRange);
    }
    self.txn.delete_cond(self.codec.pack_key(&key), cond)
  }

  async fn lock_keys(
    &mut self,
    key_li: &[&[u8]],
    mode: LockMode,
    wait: LockWaitPolicy,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<()> {
    if key_li.iter().any(|k| k.is_empty()) {
      return Err(KvErr::InvalidRange);
    }
    let owned: Vec<Vec<u8>> = key_li.iter().map(|k| self.codec.pack_key(k)).collect();
    let ref_li: Vec<&[u8]> = owned.iter().map(Vec::as_slice).collect();
    self.txn.lock_keys(&ref_li, mode, wait, deadline).await
  }

  async fn unlock_keys(&mut self, key_li: &[&[u8]]) -> KvResult<()> {
    let owned: Vec<Vec<u8>> = key_li.iter().map(|k| self.codec.pack_key(k)).collect();
    let ref_li: Vec<&[u8]> = owned.iter().map(Vec::as_slice).collect();
    self.txn.unlock_keys(&ref_li).await
  }

  async fn commit(self, deadline: Option<DeadlineMs>) -> KvResult<CommitRes> {
    self.txn.commit(deadline).await
  }

  async fn commit_fenced(
    self,
    fence_li: &[ShardFence],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<CommitRes> {
    self.txn.commit_fenced(fence_li, deadline).await
  }

  async fn rollback(self) -> KvResult<()> {
    self.txn.rollback().await
  }
}

impl KvStore for ScopedMemKvStore {
  type Txn = ScopedMemKvTxn;

  fn epoch(&self) -> Epoch {
    self.store.epoch()
  }

  fn shard_fence(&self, key: &[u8]) -> KvResult<ShardFence> {
    let physical = self.codec.pack_key(key);
    self.store.shard_fence(&physical)
  }

  async fn get(
    &self,
    key: &[u8],
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Option<Vec<u8>>> {
    let physical = self.codec.pack_key(key);
    self.store.get(&physical, read_ts, deadline).await
  }

  async fn get_versioned(
    &self,
    key: &[u8],
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Option<VersionedVal>> {
    let physical = self.codec.pack_key(key);
    self.store.get_versioned(&physical, read_ts, deadline).await
  }

  async fn batch_get(
    &self,
    key_li: &[&[u8]],
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Vec<Option<Vec<u8>>>> {
    let owned: Vec<Vec<u8>> = key_li.iter().map(|k| self.codec.pack_key(k)).collect();
    let ref_li: Vec<&[u8]> = owned.iter().map(Vec::as_slice).collect();
    self.store.batch_get(&ref_li, read_ts, deadline).await
  }

  async fn scan(
    &self,
    range: &KeyRange,
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Vec<KvPair>> {
    if !range.end.is_empty() && range.start > range.end {
      return Err(KvErr::InvalidRange);
    }
    let (start, end) = self.codec.pack_range(&range.start, &range.end);
    let phys_range = KeyRange {
      start,
      end,
      reverse: range.reverse,
      limit: range.limit,
    };
    let rows = self.store.scan(&phys_range, read_ts, deadline).await?;
    rows.into_iter().map(|p| self.strip_pair(p)).collect()
  }

  async fn scan_into(
    &self,
    range: &KeyRange,
    read_ts: Option<HlcTs>,
    out: &mut KvBatch,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<ScanStatus> {
    if !range.end.is_empty() && range.start > range.end {
      out.clear();
      return Err(KvErr::InvalidRange);
    }
    let (start, end) = self.codec.pack_range(&range.start, &range.end);
    let phys_range = KeyRange {
      start,
      end,
      reverse: range.reverse,
      limit: range.limit,
    };
    self
      .store
      .scan_mapped_into(&phys_range, read_ts, out, deadline, |k| {
        self
          .codec
          .strip_key(k)
          .map_err(|e| KvErr::Internal(e.to_string().into_boxed_str()))
      })
      .await
  }

  async fn write_batch(
    &self,
    item_li: &[WriteItem],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<HlcTs> {
    let mut packed = Vec::with_capacity(item_li.len());
    for item in item_li {
      if item.key.is_empty() {
        return Err(KvErr::InvalidRange);
      }
      packed.push(WriteItem {
        key: self.codec.pack_key(&item.key),
        op: match &item.op {
          WriteOp::Put(v) => WriteOp::Put(v.clone()),
          WriteOp::Delete => WriteOp::Delete,
        },
        cond: item.cond,
      });
    }
    self.store.write_batch(&packed, deadline).await
  }

  async fn write_batch_fenced(
    &self,
    fence_li: &[ShardFence],
    item_li: &[WriteItem],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<HlcTs> {
    let mut packed = Vec::with_capacity(item_li.len());
    for item in item_li {
      if item.key.is_empty() {
        return Err(KvErr::InvalidRange);
      }
      packed.push(WriteItem {
        key: self.codec.pack_key(&item.key),
        op: match &item.op {
          WriteOp::Put(v) => WriteOp::Put(v.clone()),
          WriteOp::Delete => WriteOp::Delete,
        },
        cond: item.cond,
      });
    }
    self
      .store
      .write_batch_fenced(fence_li, &packed, deadline)
      .await
  }

  async fn delete_range(
    &self,
    start: &[u8],
    end: &[u8],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<u64> {
    if !end.is_empty() && start > end {
      return Err(KvErr::InvalidRange);
    }
    let (phys_start, phys_end) = self.codec.pack_range(start, end);
    self.store.delete_range(&phys_start, &phys_end, deadline).await
  }

  async fn delete_range_fenced(
    &self,
    fence_li: &[ShardFence],
    start: &[u8],
    end: &[u8],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<u64> {
    if !end.is_empty() && start > end {
      return Err(KvErr::InvalidRange);
    }
    let (phys_start, phys_end) = self.codec.pack_range(start, end);
    self
      .store
      .delete_range_fenced(fence_li, &phys_start, &phys_end, deadline)
      .await
  }

  async fn begin(&self, deadline: Option<DeadlineMs>) -> KvResult<Self::Txn> {
    let txn = self.store.begin(deadline).await?;
    Ok(ScopedMemKvTxn {
      txn,
      codec: self.codec.clone(),
    })
  }
}

impl CdcSource for ScopedMemKvStore {
  async fn poll_cdc(
    &self,
    after: CdcCursor,
    limit: usize,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<CdcPage> {
    if limit == 0 {
      return Ok(CdcPage {
        event_li: Vec::new(),
        next_cursor: after,
        has_more: false,
      });
    }
    let chunk_cap = limit.clamp(1, 256);
    let mut cursor = after;
    let mut event_li = Vec::new();
    loop {
      let page = self.store.poll_cdc(cursor, chunk_cap, deadline).await?;
      for (idx, ev) in page.event_li.iter().enumerate() {
        if let Some(logical) = self.codec.try_strip_key(&ev.key) {
          event_li.push(CdcEvent {
            commit_ts: ev.commit_ts,
            seq: ev.seq,
            txn_source: ev.txn_source,
            op: ev.op,
            key: logical.to_vec(),
            val: ev.val.clone(),
          });
          if event_li.len() >= limit {
            let rest_has = page.has_more
              || page.event_li[idx + 1..]
                .iter()
                .any(|rem| self.codec.try_strip_key(&rem.key).is_some());
            return Ok(CdcPage {
              event_li,
              next_cursor: ev.cursor(),
              has_more: rest_has,
            });
          }
        }
      }
      cursor = page.next_cursor;
      if !page.has_more {
        return Ok(CdcPage {
          event_li,
          next_cursor: cursor,
          has_more: false,
        });
      }
    }
  }
}

impl UsageSink for ScopedMemKvStore {
  async fn report_usage(&self, usage: TenantUsage, deadline: Option<DeadlineMs>) -> KvResult<()> {
    self.store.report_usage(usage, deadline).await
  }
}
