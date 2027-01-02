//! Persistent deferred EC shard garbage collection (`sys/pool/gc/`) and bounded sweep executor.

mod decomm;
mod drop_guard;
mod intent;
mod sweep;

use std::{
  cell::RefCell,
  rc::Rc,
  time::{Duration, Instant},
};

use anydb_spi_obj::{CodecKind, ObjErr, ObjKey, ObjStore, PutCond};
use anydb_spi_type::{PoolId, SetId};
use ihash::HashMap;

pub(crate) use self::drop_guard::{DropGcQueue, UnpublishedExtentGuard};
use self::intent::{GcIntent, GcOrigin, gc_intent_key};
use crate::{
  catalog::{EntryKind, GcHandoffKind, PersistedGcHandoff},
  cluster::PoolCluster,
  error::PoolResult,
  io::ReadTarget,
  types::PoolState,
};

pub(crate) const OBJ_GC_PREFIX: &str = "sys/pool/gc/";

/// Counters summarizing one [`PoolCluster::run_gc_pass`] sweep over `sys/pool/gc/`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct GcPassStats {
  /// Number of persisted GC intents inspected from `sys/pool/gc/`.
  pub scanned: usize,
  /// Number of eligible GC intents completely reclaimed and removed from `sys/pool/gc/`.
  pub reclaimed_intents: usize,
  /// Number of intents whose durable `next_chunk_idx` checkpoint advanced during this pass.
  pub advanced_intents: usize,
  /// Number of shard objects confirmed deleted or already absent across drives.
  pub deleted_shards: usize,
  /// Number of intents skipped because their GC-leader monotonic grace window has not elapsed.
  pub deferred_grace: usize,
  /// Scanned intents skipped for missing publication evidence, drive availability, or late shard confirmation.
  pub retry_later: usize,
  /// Total non-`NotFound` shard deletion errors observed across drives.
  pub shard_delete_errs: usize,
  /// Static classification of the first non-`NotFound` shard deletion error in this pass.
  pub first_err: Option<&'static str>,
}

/// Bounded execution budget for one single-instance GC sweep pass (`IF262`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct GcPassBudget {
  /// Maximum persisted GC intents inspected in one pass (`0` is a no-op).
  pub max_intents: usize,
  /// Optional ceiling on shard delete operations attempted in one pass.
  pub max_deleted_shards: Option<usize>,
  /// Optional wall-clock duration budget for one pass.
  pub max_duration: Option<Duration>,
}

impl Default for GcPassBudget {
  fn default() -> Self {
    Self {
      max_intents: 64,
      max_deleted_shards: Some(256),
      max_duration: Some(Duration::from_millis(25)),
    }
  }
}

/// Outcome of one bounded GC sweep or handoff+sweep cycle (`IF262`).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct GcBoundedOutcome {
  /// Number of durable handoffs promoted from `sys/pool/handoff/` before sweeping.
  pub replayed_handoffs: usize,
  /// Intent and shard reclamation counters for the sweep pass.
  pub stats: GcPassStats,
  /// Whether deferred, retried, or unvisited cursor entries remain after this pass.
  pub has_more: bool,
  /// Whether the pass stopped early due to shard or duration budget limits.
  pub budget_exhausted: bool,
}

/// Generational observation table tracking monotonic grace timestamps across multi-page GC scans.
#[derive(Default)]
pub(crate) struct GcSeenTable {
  entries: HashMap<Box<str>, (Instant, u64)>,
  scan_gen: u64,
  scan_active: bool,
}

impl GcSeenTable {
  pub(crate) fn new() -> Self {
    Self::default()
  }

  pub(crate) fn begin_scan(&mut self) -> u64 {
    self.scan_gen = self.scan_gen.wrapping_add(1);
    self.scan_active = true;
    self.scan_gen
  }

  pub(crate) const fn active_gen(&self) -> Option<u64> {
    if self.scan_active {
      Some(self.scan_gen)
    } else {
      None
    }
  }

  pub(crate) fn get_seen(&self, key: &str) -> Option<Instant> {
    self.entries.get(key).map(|entry| entry.0)
  }

  pub(crate) fn observe(&mut self, key: &str, now: Instant, scan_gen: Option<u64>) -> Duration {
    let stamp = scan_gen.unwrap_or(self.scan_gen);
    match self.entries.get_mut(key) {
      Some((seen_at, last_seen_gen)) => {
        if scan_gen.is_some() {
          *last_seen_gen = stamp;
        }
        now.saturating_duration_since(*seen_at)
      }
      None => {
        self.entries.insert(key.into(), (now, stamp));
        Duration::ZERO
      }
    }
  }

  pub(crate) fn remove(&mut self, key: &str) {
    self.entries.remove(key);
  }

  pub(crate) fn prune_stale(&mut self, completed_gen: u64) {
    if self.scan_active && self.scan_gen == completed_gen {
      self.entries.retain(|_, entry| entry.1 == completed_gen);
      self.scan_active = false;
    }
  }

  pub(crate) fn reset(&mut self) {
    self.entries.clear();
    self.scan_active = false;
    self.scan_gen = self.scan_gen.wrapping_add(1);
  }

  pub(crate) fn len(&self) -> usize {
    self.entries.len()
  }
}

#[derive(Clone, Copy, PartialEq, Eq, Hash)]
struct ExtentPinId {
  pool_id: u32,
  set_id: u32,
  version: u64,
}

/// Node-local extent pin table keyed by versioned identity plus a borrowed logical key.
///
/// This is strictly a single-instance fast path and does not protect extents across peers.
/// Cross-node safety relies on the GC leader's monotonic grace window and read/heal revalidation.
#[derive(Default)]
pub(crate) struct ExtentPinTable {
  buckets: HashMap<ExtentPinId, Vec<(Rc<str>, usize)>>,
  distinct: usize,
}

fn same_pin_key(stored: &Rc<str>, probe: &str) -> bool {
  &**stored == probe
}

impl ExtentPinTable {
  fn pin(&mut self, id: ExtentPinId, key: Rc<str>) {
    let bucket = self.buckets.entry(id).or_default();
    if let Some((_, cnt)) = bucket.iter_mut().find(|entry| same_pin_key(&entry.0, &key)) {
      *cnt += 1;
      return;
    }
    bucket.push((key, 1));
    self.distinct += 1;
  }

  fn unpin(&mut self, id: ExtentPinId, key: &str) {
    let Some(bucket) = self.buckets.get_mut(&id) else {
      return;
    };
    let Some(pos) = bucket.iter().position(|entry| same_pin_key(&entry.0, key)) else {
      return;
    };
    if bucket[pos].1 <= 1 {
      bucket.remove(pos);
      self.distinct = self.distinct.saturating_sub(1);
    } else {
      bucket[pos].1 -= 1;
    }
    let empty = bucket.is_empty();
    if empty {
      self.buckets.remove(&id);
    }
  }

  fn contains(&self, id: ExtentPinId, key: &str) -> bool {
    self
      .buckets
      .get(&id)
      .is_some_and(|bucket| bucket.iter().any(|entry| same_pin_key(&entry.0, key)))
  }

  const fn len(&self) -> usize {
    self.distinct
  }
}

/// RAII node-local fast-path lease against same-instance GC shard deletion until dropped.
///
/// Does not coordinate across nodes or separate `PoolCluster` instances; cross-node readers
/// and healers rely on monotonic GC grace plus catalog liveness revalidation.
pub struct ExtentPinGuard {
  map: Rc<RefCell<ExtentPinTable>>,
  id: ExtentPinId,
  key: Rc<str>,
}

impl Drop for ExtentPinGuard {
  fn drop(&mut self) {
    self.map.borrow_mut().unpin(self.id, &self.key);
  }
}

pub(crate) struct GcIntentReq<'a> {
  pub(crate) pool_id: PoolId,
  pub(crate) set_id: SetId,
  pub(crate) version: u64,
  pub(crate) chunk_cnt: u32,
  pub(crate) key: &'a ObjKey,
  pub(crate) kind: GcHandoffKind,
}

impl<B, M> PoolCluster<B, M> {
  /// Pins `(pool_id, set_id, version)` for `key` on this `PoolCluster` instance until dropped.
  ///
  /// Strictly a local fast path; does not coordinate across nodes or separate instances and must
  /// not be relied on as the sole cross-node GC protection.
  #[must_use]
  pub fn pin_extent(
    &self,
    key: &ObjKey,
    pool_id: PoolId,
    set_id: SetId,
    version: u64,
  ) -> ExtentPinGuard {
    let map = Rc::clone(&self.state.borrow().pinned_extents);
    let id = ExtentPinId {
      pool_id: pool_id.0,
      set_id: set_id.0,
      version,
    };
    let pinned_key: Rc<str> = Rc::from(key.as_str());
    map.borrow_mut().pin(id, Rc::clone(&pinned_key));
    ExtentPinGuard {
      map,
      id,
      key: pinned_key,
    }
  }

  pub(crate) fn pin_read_target(&self, key: &ObjKey, target: &ReadTarget<B>) -> ExtentPinGuard {
    self.pin_extent(
      key,
      target.loc.pool_id,
      target.loc.set_id,
      target.loc.version,
    )
  }

  pub(crate) fn is_extent_pinned(
    &self,
    key: &ObjKey,
    pool_id: PoolId,
    set_id: SetId,
    version: u64,
  ) -> bool {
    let id = ExtentPinId {
      pool_id: pool_id.0,
      set_id: set_id.0,
      version,
    };
    self
      .state
      .borrow()
      .pinned_extents
      .borrow()
      .contains(id, key.as_str())
  }

  /// Returns the number of distinct versioned extents currently pinned by active readers or repairs.
  #[must_use]
  pub fn active_extent_pin_cnt(&self) -> usize {
    self.state.borrow().pinned_extents.borrow().len()
  }

  /// Returns `true` when an incremental GC sweep cursor is positioned mid-queue.
  #[must_use]
  pub fn has_gc_cursor(&self) -> bool {
    self.state.borrow().gc_cursor.is_some()
  }

  /// Returns the number of tracked monotonic GC grace observation entries.
  #[must_use]
  pub fn gc_seen_len(&self) -> usize {
    self.state.borrow().gc_seen_at.len()
  }

  /// Clears leader-local GC grace observations and sweep cursor after losing the GC lease.
  pub fn reset_gc_lease_state(&self) {
    let mut st = self.state.borrow_mut();
    st.gc_seen_at.reset();
    st.gc_cursor = None;
  }
}

impl<B: ObjStore + Clone, M: ObjStore + Clone> PoolCluster<B, M> {
  /// Returns `true` when `key`'s latest catalog entry is `Live` with the exact
  /// `(pool_id, set_id, version)`.
  pub async fn is_extent_live(
    &self,
    key: &ObjKey,
    pool_id: PoolId,
    set_id: SetId,
    version: u64,
  ) -> PoolResult<bool> {
    let Some(entry) = self.load_latest_entry(key).await? else {
      return Ok(false);
    };
    Ok(
      entry.kind == EntryKind::Live
        && entry.loc.pool_id == pool_id
        && entry.loc.set_id == set_id
        && entry.loc.version == version,
    )
  }

  /// Registers a GC intent (with durable handoff fallback) for orphaned shards written after an
  /// object version was replaced or deleted.
  pub async fn enqueue_orphan_shards(
    &self,
    key: &ObjKey,
    pool_id: PoolId,
    set_id: SetId,
    version: u64,
    chunk_cnt: u32,
  ) -> PoolResult<()> {
    let handoff = PersistedGcHandoff {
      kind: GcHandoffKind::Obsolete,
      pool_id: pool_id.0,
      set_id: set_id.0,
      version,
      chunk_cnt,
      key: key.as_str().to_owned(),
    };
    self.enqueue_or_persist_gc_handoff(key, &handoff).await
  }

  pub(crate) async fn enqueue_gc_intent(&self, req: GcIntentReq<'_>) -> PoolResult<()> {
    let GcIntentReq {
      pool_id,
      set_id,
      version,
      chunk_cnt,
      key,
      kind,
    } = req;
    if chunk_cnt == 0 {
      return Ok(());
    }
    let defer_grace = kind.defer_grace();
    let meta = self.state.borrow().meta_store.clone();
    let intent = GcIntent {
      pool_id: pool_id.0,
      set_id: set_id.0,
      version,
      chunk_cnt,
      key: key.as_str().to_owned(),
      origin: match kind {
        GcHandoffKind::Obsolete => GcOrigin::Obsolete,
        GcHandoffKind::Unpublished => GcOrigin::Unpublished,
        GcHandoffKind::UnpublishedInflight => GcOrigin::UnpublishedInflight,
      },
      next_chunk_idx: 0,
    };
    let gkey = gc_intent_key(defer_grace, pool_id, set_id, version, key)?;
    let encoded = intent.encode()?;
    let cond = PutCond::if_absent().with_codec(CodecKind::Raw);
    match meta.put(&gkey, &encoded, cond.clone()).await {
      Ok(_) => Ok(()),
      Err(err @ (ObjErr::VersionConflict { .. } | ObjErr::AlreadyExists)) => {
        // Preserve existing `next_chunk_idx` and `UnpublishedConfirmed` state on replay.
        match meta.get(&gkey).await {
          Ok(existing) => {
            if let Ok(decoded) = GcIntent::decode(&existing.data)
              && decoded.pool_id == intent.pool_id
              && decoded.set_id == intent.set_id
              && decoded.version == intent.version
              && decoded.chunk_cnt == intent.chunk_cnt
              && decoded.key == intent.key
            {
              return Ok(());
            }
            Err(err.into())
          }
          Err(ObjErr::NotFound) => {
            let _ = meta.put(&gkey, &encoded, cond).await?;
            Ok(())
          }
          Err(_) => Err(err.into()),
        }
      }
      Err(err) => Err(err.into()),
    }
  }

  /// Returns `(pool_id, set_id, drives)` for every non-decommissioned erasure set.
  pub fn ec_partition_drives(&self) -> Vec<(PoolId, SetId, Vec<B>)> {
    let st = self.state.borrow();
    let mut out = Vec::new();
    for pool in &st.pool_li {
      if pool.state == PoolState::Decommissioned {
        continue;
      }
      for set in &pool.set_li {
        let drives = set.drive_li.iter().map(|d| d.store.clone()).collect();
        out.push((pool.pool_id, set.set_id, drives));
      }
    }
    out
  }
}
