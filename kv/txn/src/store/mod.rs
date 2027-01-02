//! `KvStore` implementation with single-shard fast path and cross-shard 2PC.

mod batch_get;
mod cdc;
mod intent;
mod lock_mgr;
mod meter;
mod readers;
mod scan;
mod txn;
mod util;

use std::{
  cell::{Cell, RefCell},
  collections::VecDeque,
  rc::Rc,
};

use anydb_kv_format::FilterKeyDomain;
use anydb_spi_kv::{
  KeyRange, KeyVersion, KvBatch, KvErr, KvPair, KvResult, KvStore, KvTxn, ScanStatus, ShardFence,
  VersionedVal, WriteItem, WriteOp,
};
use anydb_spi_obj::{ObjStore, ObjStreamStore};
use anydb_spi_type::{DeadlineMs, Epoch, NodeId, ShardId, colocation_shard_slice};
use hio_exec::cold_stack;
use hio_trait::FsExtDriver;
use hlc_clock::{HlcClock, HlcTs, WallClock};
use ihash::{HashMap, HashMapExt, HashSet, HashSetExt};
pub use intent::KeyGateMgr;
pub use lock_mgr::{
  PessAcquireCtx, PessBatchGuard, PessLockClock, PessLockMgr, PessTryAcquire, PessWaitCtx,
  PessWaiterGuard,
};
use memento_hash::bucket_in;
pub use meter::{CommitUsageMeter, KvNamespace, NamespaceUsageDelta};
use readers::{ReadPin, Readers};
pub use scan::{ScanProjection, ScanWindow, scan_shard_mvcc_page, scan_shard_mvcc_window};
pub use txn::LsmKvTxn;
use util::{check_deadline, deadline_to_ns};

const PENDING_CONFIRM_DRAIN_THRESHOLD: usize = 64;
const PENDING_CONFIRM_AUTO_BATCH: usize = 32;
const PENDING_CONFIRM_FAIL_BACKOFF: u8 = 8;
const MAX_PENDING_CONFIRM_Q: usize = 1024;
type PendingConfirm = (usize, u64, HlcTs, Vec<u64>);

use anydb_kv_lsm::LsmEngine;

use crate::{
  cdc::ShardWalCdcCache,
  participant_cleanup::{
    TxnCleanupSafePoint, TxnCleanupStats, cleanup_txns_with_filter, participant_pending_shards,
  },
  participant_read::scan_intents_in_range,
  ts::prev_ts,
};

/// Default maximum encoded key length enforced by [`LsmKvStore`].
pub const MAX_KEY_LEN: usize = 4096;
/// Default durable 2PC lock TTL in milliseconds.
const DEFAULT_LOCK_TTL_MS: u64 = 5_000;

struct SameTsMergeCache {
  commit_ts: HlcTs,
  global_seq: u32,
  watermarks: Vec<u64>,
  shard_seqs: Vec<u32>,
}

struct Shared<O, C: WallClock, D: FsExtDriver> {
  clock: HlcClock<C>,
  readers: Rc<Readers>,
  shard_li: Vec<LsmEngine<O, D>>,
  shard_epochs: Vec<Cell<Epoch>>,
  shard_map: HashMap<ShardId, usize>,
  cdc_cache_li: Vec<RefCell<ShardWalCdcCache>>,
  same_ts_cache: RefCell<Option<SameTsMergeCache>>,
  lock_mgr: PessLockMgr,
  key_gates: KeyGateMgr,
  pending_confirm_q: RefCell<VecDeque<PendingConfirm>>,
  confirm_drain_gate: intent::ConfirmDrainGate,
  confirm_backoff_left: Cell<u8>,
  confirm_overflow_max_ts: Cell<Option<HlcTs>>,
  commit_meter: RefCell<Option<Rc<CommitUsageMeter>>>,
  next_txn_id: Cell<u64>,
  cross_shard_coord_cnt: Cell<u64>,
  owner: Cell<NodeId>,
  max_key_len: usize,
  lock_ttl_ms: u64,
  epoch: u64,
}

/// Physical ordering is fixed before WAL replay and cannot be changed during assembly.
pub(crate) fn check_mvcc_domain(domain: FilterKeyDomain) -> KvResult<()> {
  if domain != FilterKeyDomain::UserKeyPrefix {
    return Err(KvErr::Internal(Box::from("MVCC requires LsmCfg::mvcc")));
  }
  Ok(())
}

/// Multi-shard MVCC KV store backed by [`LsmEngine`] and [`HlcClock`].
pub struct LsmKvStore<O, C: WallClock, D: FsExtDriver> {
  shared: Rc<Shared<O, C, D>>,
}

impl<O, C: WallClock, D: FsExtDriver> Clone for LsmKvStore<O, C, D> {
  fn clone(&self) -> Self {
    Self {
      shared: Rc::clone(&self.shared),
    }
  }
}

impl<O: ObjStore, C: WallClock, D: FsExtDriver> LsmKvStore<O, C, D> {
  /// Constructs a KV store routing keys across `shard_li` using deterministic hashing.
  pub fn new(clock: HlcClock<C>, shard_li: Vec<LsmEngine<O, D>>, epoch: u64) -> KvResult<Self> {
    if shard_li.is_empty() {
      return Err(KvErr::Internal(Box::from("shard_li cannot be empty")));
    }
    let mut shard_map = HashMap::with_capacity(shard_li.len());
    let mut shard_epochs = Vec::with_capacity(shard_li.len());
    for (idx, shard) in shard_li.iter().enumerate() {
      check_mvcc_domain(shard.key_domain())?;
      shard_map.insert(ShardId::new(shard.shard_id()), idx);
      shard_epochs.push(Cell::new(shard.epoch()));
    }
    let cdc_cache_li = (0..shard_li.len())
      .map(|_| RefCell::new(ShardWalCdcCache::new()))
      .collect();
    Ok(Self {
      shared: Rc::new(Shared {
        clock,
        readers: Rc::default(),
        shard_li,
        shard_epochs,
        shard_map,
        cdc_cache_li,
        same_ts_cache: RefCell::new(None),
        lock_mgr: PessLockMgr::new(),
        key_gates: KeyGateMgr::new(),
        pending_confirm_q: RefCell::new(VecDeque::new()),
        confirm_drain_gate: intent::ConfirmDrainGate::default(),
        confirm_backoff_left: Cell::new(0),
        confirm_overflow_max_ts: Cell::new(None),
        commit_meter: RefCell::new(None),
        next_txn_id: Cell::new(1),
        cross_shard_coord_cnt: Cell::new(0),
        owner: Cell::new(NodeId::new(1)),
        max_key_len: MAX_KEY_LEN,
        lock_ttl_ms: DEFAULT_LOCK_TTL_MS,
        epoch,
      }),
    })
  }

  /// Oldest live transaction or standalone read on this store and its clones.
  /// This excludes remote readers and other stores. It is not a shard-wide GC safe point.
  pub fn oldest_local_read_ts(&self) -> Option<HlcTs> {
    self.shared.readers.oldest()
  }

  fn pin_read(&self, read_ts: Option<HlcTs>) -> KvResult<ReadPin> {
    let ts = match read_ts {
      Some(ts) => ts,
      None => self
        .shared
        .clock
        .now()
        .map_err(|e| KvErr::Internal(e.to_string().into()))?,
    };
    Ok(self.shared.readers.pin(ts))
  }

  /// Overrides the lease owner identifier reported in [`ShardFence`].
  pub fn set_owner(&self, owner: NodeId) {
    self.shared.owner.set(owner);
  }

  #[inline]
  pub(super) fn shard_epoch(&self, shard_idx: usize) -> Epoch {
    self.shared.shard_epochs[shard_idx].get()
  }

  /// Advances or updates the authoritative fencing epoch tracked for `shard`.
  pub fn set_shard_epoch(&self, shard: ShardId, epoch: Epoch) -> KvResult<()> {
    let Some(&idx) = self.shared.shard_map.get(&shard) else {
      return Err(KvErr::KeyNotFound);
    };
    self.shared.shard_epochs[idx].set(epoch);
    self
      .shared
      .lock_mgr
      .purge_shard_mismatched_epoch(shard, epoch);
    Ok(())
  }

  /// Registers a single-point commit-boundary namespace storage meter on this store.
  pub fn set_commit_meter(&self, meter: Rc<CommitUsageMeter>) {
    *self.shared.commit_meter.borrow_mut() = Some(meter);
  }

  pub(super) fn commit_meter(&self) -> Option<Rc<CommitUsageMeter>> {
    self.shared.commit_meter.borrow().as_ref().map(Rc::clone)
  }

  fn update_shared(self, f: impl FnOnce(&mut Shared<O, C, D>)) -> KvResult<Self> {
    let mut inner = Rc::try_unwrap(self.shared)
      .map_err(|_| KvErr::Internal(Box::from("cannot reconfigure shared store")))?;
    f(&mut inner);
    Ok(Self {
      shared: Rc::new(inner),
    })
  }

  /// Overrides the durable 2PC intent lock TTL in milliseconds.
  pub fn with_lock_ttl_ms(self, lock_ttl_ms: u64) -> KvResult<Self> {
    if lock_ttl_ms == 0 {
      return Err(KvErr::Internal(Box::from("lock_ttl_ms must be > 0")));
    }
    self.update_shared(|inner| inner.lock_ttl_ms = lock_ttl_ms)
  }

  pub(super) fn validate_key(&self, key: &[u8]) -> KvResult<()> {
    if key.is_empty() {
      return Err(KvErr::InvalidRange);
    }
    if key.len() > self.shared.max_key_len {
      return Err(KvErr::KeyTooLarge);
    }
    Ok(())
  }

  pub(super) fn verify_fence_li<I>(
    &self,
    touched_shards: I,
    fence_li: &[ShardFence],
  ) -> KvResult<()>
  where
    I: IntoIterator<Item = usize>,
  {
    let auth_owner = self.shared.owner.get();
    if fence_li.is_empty() {
      let fallback_epoch = self
        .shared
        .shard_li
        .first()
        .map_or(Epoch::new(self.shared.epoch), |_| self.shard_epoch(0));
      return Err(KvErr::StaleEpoch {
        expected: fallback_epoch,
        actual: Epoch::new(0),
      });
    }
    let mut inline_seen = [ShardId::new(0); 8];
    let mut inline_len = 0_usize;
    let mut seen_set = (fence_li.len() > 8).then(|| HashSet::with_capacity(fence_li.len()));
    for f in fence_li {
      if let Some(&idx) = self.shared.shard_map.get(&f.shard) {
        self.verify_fence_entry(*f, auth_owner, self.shard_epoch(idx))?;
        if let Some(set) = seen_set.as_mut() {
          set.insert(f.shard);
        } else if !inline_seen[..inline_len].contains(&f.shard) {
          inline_seen[inline_len] = f.shard;
          inline_len += 1;
        }
      }
    }
    for shard_idx in touched_shards {
      let eng = &self.shared.shard_li[shard_idx];
      let target = ShardId::new(eng.shard_id());
      let present = seen_set.as_ref().map_or_else(
        || inline_seen[..inline_len].contains(&target),
        |s| s.contains(&target),
      );
      if !present {
        return Err(KvErr::StaleEpoch {
          expected: self.shard_epoch(shard_idx),
          actual: Epoch::new(0),
        });
      }
    }
    Ok(())
  }

  /// Validates one fence epoch and owner against its live shard.
  fn verify_fence_entry(
    &self,
    fence: ShardFence,
    auth_owner: NodeId,
    expected_epoch: Epoch,
  ) -> KvResult<()> {
    if fence.epoch != expected_epoch {
      return Err(KvErr::StaleEpoch {
        expected: expected_epoch,
        actual: fence.epoch,
      });
    }
    if fence.owner != auth_owner {
      return Err(KvErr::NotOwner {
        expected: auth_owner,
        actual: fence.owner,
      });
    }
    Ok(())
  }

  /// Validates that `fence_li` is non-empty and every known fence is current.
  fn verify_fence_values(&self, fence_li: &[ShardFence]) -> KvResult<()> {
    let auth_owner = self.shared.owner.get();
    if fence_li.is_empty() {
      let fallback_epoch = self
        .shared
        .shard_li
        .first()
        .map_or(Epoch::new(self.shared.epoch), |_| self.shard_epoch(0));
      return Err(KvErr::StaleEpoch {
        expected: fallback_epoch,
        actual: Epoch::new(0),
      });
    }
    for fence in fence_li {
      if let Some(&idx) = self.shared.shard_map.get(&fence.shard) {
        self.verify_fence_entry(*fence, auth_owner, self.shard_epoch(idx))?;
      }
    }
    Ok(())
  }

  /// Resolves the live fencing epoch and owner for the shard owning `key`.
  fn shard_fence_for(&self, key: &[u8]) -> KvResult<ShardFence> {
    if key.len() > self.shared.max_key_len {
      return Err(KvErr::KeyTooLarge);
    }
    let shard_idx = self.shard_for(key)?;
    let engine = &self.shared.shard_li[shard_idx];
    Ok(ShardFence::new(
      ShardId::new(engine.shard_id()),
      self.shared.owner.get(),
      self.shard_epoch(shard_idx),
    ))
  }

  /// Validates that `fence_li` authorizes deleting the range starting at `start`.
  ///
  /// The caller only needs the current fence of the shard owning `start`.
  /// Additional supplied fences are still checked for a current epoch and owner.
  fn verify_range_auth(&self, fence_li: &[ShardFence], start: &[u8]) -> KvResult<()> {
    let auth = self.shard_fence_for(start)?;
    if fence_li.is_empty() {
      return Err(KvErr::StaleEpoch {
        expected: auth.epoch,
        actual: Epoch::new(0),
      });
    }
    self.verify_fence_values(fence_li)?;
    if fence_li.iter().any(|fence| fence.shard == auth.shard) {
      return Ok(());
    }
    Err(KvErr::StaleEpoch {
      expected: auth.epoch,
      actual: Epoch::new(0),
    })
  }

  /// Derives the current fence of every shard owning a key of one deletion page.
  fn page_fence_li(&self, key_li: &[Vec<u8>]) -> KvResult<Vec<ShardFence>> {
    let auth_owner = self.shared.owner.get();
    let mut fence_li: Vec<ShardFence> = Vec::new();
    for key in key_li {
      let idx = self.shard_for(key)?;
      let engine = &self.shared.shard_li[idx];
      let shard = ShardId::new(engine.shard_id());
      if fence_li.iter().any(|fence| fence.shard == shard) {
        continue;
      }
      fence_li.push(ShardFence::new(shard, auth_owner, self.shard_epoch(idx)));
    }
    fence_li.sort_unstable_by_key(|fence| fence.shard);
    Ok(fence_li)
  }

  /// Resolves the virtual shard index owning `key`.
  pub fn shard_for(&self, key: &[u8]) -> KvResult<usize> {
    let route_key =
      colocation_shard_slice(key).map_err(|e| KvErr::Internal(e.to_string().into()))?;
    let n = u32::try_from(self.shared.shard_li.len())
      .map_err(|_| KvErr::Internal(Box::from("shard count overflow")))?;
    let idx = bucket_in(route_key, n).map_err(|e| KvErr::Internal(e.to_string().into()))?;
    Ok(idx as usize)
  }

  pub(super) fn lock_shard_for(&self, key: &[u8]) -> KvResult<ShardId> {
    let idx = self.shard_for(key)?;
    Ok(ShardId::new(self.shared.shard_li[idx].shard_id()))
  }

  pub(super) fn release_txn_locks(&self, txn_id: u64) {
    for eng in &self.shared.shard_li {
      self
        .shared
        .lock_mgr
        .release_txn_shard(ShardId::new(eng.shard_id()), txn_id);
    }
  }

  /// Exposes this store's isolated per-core serialization gate manager.
  pub fn key_gates(&self) -> &KeyGateMgr {
    &self.shared.key_gates
  }

  /// Exposes a shard engine reference (for tests, flush, or compaction triggers).
  pub fn shard(&self, idx: usize) -> Option<&LsmEngine<O, D>> {
    self.shared.shard_li.get(idx)
  }

  /// Returns how many keys currently hold active 2PC or pessimistic locks.
  pub fn active_lock_cnt(&self) -> usize {
    self.shared.lock_mgr.active_lock_cnt()
  }

  /// Returns the total number of queued lock waiters across all keys.
  pub fn active_waiter_cnt(&self) -> usize {
    self.shared.lock_mgr.active_waiter_cnt()
  }

  /// Returns the number of queued lock waiters blocked specifically on `key`.
  pub fn waiter_cnt_on(&self, key: &[u8]) -> usize {
    let Ok(shard) = self.lock_shard_for(key) else {
      return 0;
    };
    self.shared.lock_mgr.waiter_cnt_on(shard, key)
  }

  /// Returns the primary key recorded on an active 2PC or pessimistic lock, if any.
  pub fn lock_primary(&self, key: &[u8]) -> Option<Vec<u8>> {
    let shard = self.lock_shard_for(key).ok()?;
    self.shared.lock_mgr.lock_primary(shard, key)
  }

  /// Returns how many 2PC confirmation items are currently queued.
  pub fn pending_confirm_cnt(&self) -> usize {
    self.shared.pending_confirm_q.borrow().len()
  }

  /// Counts persisted 2PC intents currently stored across all local shards.
  pub async fn durable_intent_cnt(&self) -> KvResult<usize> {
    let mut total = 0_usize;
    for shard in &self.shared.shard_li {
      total = total.saturating_add(scan_intents_in_range(shard, b"", b"").await?.len());
    }
    Ok(total)
  }
}

impl<O: ObjStore + ObjStreamStore, C: WallClock, D: FsExtDriver> LsmKvStore<O, C, D> {
  /// Reclaims confirmed terminal 2PC records covered by the durable absorbed safe point.
  pub async fn cleanup_confirmed_txns(
    &self,
    safe_ts: HlcTs,
    absorbed_seq: Option<u64>,
  ) -> KvResult<TxnCleanupStats> {
    let _drain_guard = self.shared.confirm_drain_gate.acquire().await;
    self.drain_pending_confirms_for_cleanup().await;
    let effective_safe_ts = self
      .oldest_local_read_ts()
      .map_or(safe_ts, |oldest| safe_ts.min(prev_ts(oldest)));
    self.reconcile_overflow_confirms(effective_safe_ts).await?;
    let safe_point = TxnCleanupSafePoint {
      safe_ts: effective_safe_ts,
      absorbed_seq,
      batch_limit: 0,
    };
    let mut total = TxnCleanupStats {
      cleaned_cnt: 0,
      retained_cnt: 0,
      persisted_safe_ts: HlcTs::ZERO,
      has_more: false,
    };
    for shard in &self.shared.shard_li {
      let sid = shard.shard_id();
      let stats = cleanup_txns_with_filter(shard, safe_point, &self.shared.key_gates, |rec| {
        let store = self;
        async move {
          if rec.is_primary || rec.primary_key.is_empty() {
            return Ok(true);
          }
          let primary_shard = store.shard_for(&rec.primary_key)?;
          let pending = participant_pending_shards(
            &store.shared.shard_li[primary_shard],
            rec.txn_id,
            rec.start_ts,
          )
          .await?;
          Ok(!pending.is_some_and(|shard_li| shard_li.contains(&sid)))
        }
      })
      .await?;
      total.cleaned_cnt = total.cleaned_cnt.saturating_add(stats.cleaned_cnt);
      total.retained_cnt = total.retained_cnt.saturating_add(stats.retained_cnt);
      total.persisted_safe_ts = total.persisted_safe_ts.max(stats.persisted_safe_ts);
      total.has_more = total.has_more || stats.has_more;
    }
    Ok(total)
  }

  async fn get_versioned_at(&self, key: &[u8], read_ts: HlcTs) -> KvResult<Option<VersionedVal>> {
    let shard_idx = self.shard_for(key)?;
    match self.resolve_and_point_read(shard_idx, key, read_ts).await? {
      Some((ver_ts, Some(val))) => Ok(Some(VersionedVal {
        val,
        version: KeyVersion::from_hlc(ver_ts),
      })),
      Some((_, None)) | None => Ok(None),
    }
  }

  async fn get_at(&self, key: &[u8], read_ts: HlcTs) -> KvResult<Option<Vec<u8>>> {
    cold_stack(self.get_versioned_at(key, read_ts))
      .await
      .map(|opt| opt.map(|v| v.val))
  }

  async fn scan_at(&self, range: &KeyRange, read_ts: HlcTs) -> KvResult<Vec<KvPair>> {
    cold_stack(self.scan_pairs_with_overlay(range, read_ts, None)).await
  }

  async fn scan_into_at(
    &self,
    range: &KeyRange,
    read_ts: HlcTs,
    out: &mut KvBatch,
  ) -> KvResult<ScanStatus> {
    cold_stack(self.scan_batch_with_overlay(range, read_ts, None, out)).await
  }
  async fn delete_range_inner(
    &self,
    fence_li: &[ShardFence],
    start: &[u8],
    end: &[u8],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<u64> {
    const DELETE_RANGE_BATCH: usize = 1024;
    const DELETE_RANGE_BYTES: usize = 64 * 1024;
    check_deadline(deadline)?;
    if !end.is_empty() && start > end {
      return Err(KvErr::InvalidRange);
    }
    self.verify_range_auth(fence_li, start)?;
    if !end.is_empty() && start == end {
      return Ok(0);
    }
    let is_locked = self.shared.shard_li.iter().any(|eng| {
      self
        .shared
        .lock_mgr
        .has_lock_in_range(ShardId::new(eng.shard_id()), start, end, None)
    });
    if is_locked {
      return Err(KvErr::KeyLocked);
    }

    let snapshot = self.pin_read(None)?;
    let mut cursor = start.to_vec();
    let mut total_deleted = 0_u64;

    loop {
      check_deadline(deadline)?;
      let (keys, has_more) = self
        .scan_keys_in_range(
          cursor.as_slice(),
          end,
          snapshot.ts,
          DELETE_RANGE_BATCH,
          DELETE_RANGE_BYTES,
        )
        .await?;
      let Some(last_k) = keys.last() else {
        break;
      };
      let mut next = Vec::with_capacity(last_k.len() + 1);
      next.extend_from_slice(last_k);
      next.push(0);
      let batch_cnt = u64::try_from(keys.len())
        .map_err(|_| KvErr::Internal(Box::from("delete_range key count overflow")))?;
      // Re-verify the caller's start-shard fence before every page commit so mid-loop epoch bumps fail closed.
      self.verify_range_auth(fence_li, start)?;
      let page_fence_li = self.page_fence_li(&keys)?;
      let mut txn = self.begin(deadline).await?;
      for key in keys {
        txn.delete(key)?;
      }
      txn.commit(&page_fence_li, deadline).await?;
      total_deleted = total_deleted.saturating_add(batch_cnt);
      if !has_more || (!end.is_empty() && next.as_slice() >= end) {
        break;
      }
      cursor = next;
    }
    Ok(total_deleted)
  }
}

impl<O: ObjStore + ObjStreamStore, C: WallClock, D: FsExtDriver> KvStore for LsmKvStore<O, C, D> {
  type Txn = LsmKvTxn<O, C, D>;

  fn epoch(&self) -> Epoch {
    Epoch::new(self.shared.epoch)
  }

  fn shard_fence(&self, key: &[u8]) -> KvResult<ShardFence> {
    self.shard_fence_for(key)
  }

  async fn get(
    &self,
    key: &[u8],
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Option<Vec<u8>>> {
    check_deadline(deadline)?;
    let snapshot = self.pin_read(read_ts)?;
    self.get_at(key, snapshot.ts).await
  }

  async fn get_versioned(
    &self,
    key: &[u8],
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Option<VersionedVal>> {
    check_deadline(deadline)?;
    let snapshot = self.pin_read(read_ts)?;
    self.get_versioned_at(key, snapshot.ts).await
  }

  async fn batch_get(
    &self,
    key_li: &[&[u8]],
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Vec<Option<Vec<u8>>>> {
    check_deadline(deadline)?;
    if key_li.is_empty() {
      return Ok(Vec::new());
    }
    let snapshot = self.pin_read(read_ts)?;
    if let &[key] = key_li {
      return Ok(vec![cold_stack(self.get_at(key, snapshot.ts)).await?]);
    }
    let mut out = vec![None; key_li.len()];
    let indexed: Vec<(usize, &[u8])> = key_li.iter().copied().enumerate().collect();
    cold_stack(self.batch_get_indexed_at(&indexed, snapshot.ts, &mut out)).await?;
    Ok(out)
  }

  async fn scan(
    &self,
    range: &KeyRange,
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Vec<KvPair>> {
    check_deadline(deadline)?;
    let snapshot = self.pin_read(read_ts)?;
    self.scan_at(range, snapshot.ts).await
  }

  async fn scan_into(
    &self,
    range: &KeyRange,
    read_ts: Option<HlcTs>,
    out: &mut KvBatch,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<ScanStatus> {
    out.clear();
    check_deadline(deadline)?;
    let snapshot = self.pin_read(read_ts)?;
    self.scan_into_at(range, snapshot.ts, out).await
  }

  async fn write_batch(
    &self,
    fence_li: &[ShardFence],
    item_li: &[WriteItem],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<HlcTs> {
    let mut txn = self.begin(deadline).await?;
    for item in item_li {
      match &item.op {
        WriteOp::Put(val) => txn.put_cond(item.key.clone(), val.clone(), item.cond)?,
        WriteOp::Delete => txn.delete_cond(item.key.clone(), item.cond)?,
      }
    }
    let res = cold_stack(txn.commit(fence_li, deadline)).await?;
    Ok(res.commit_ts)
  }

  async fn delete_range(
    &self,
    fence_li: &[ShardFence],
    start: &[u8],
    end: &[u8],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<u64> {
    cold_stack(self.delete_range_inner(fence_li, start, end, deadline)).await
  }

  async fn begin(&self, deadline: Option<DeadlineMs>) -> KvResult<Self::Txn> {
    check_deadline(deadline)?;
    let snapshot = self.pin_read(None)?;
    let txn_id = self.shared.next_txn_id.get();
    self.shared.next_txn_id.set(txn_id.saturating_add(1));
    Ok(LsmKvTxn::new(self.clone(), txn_id, snapshot))
  }
}
