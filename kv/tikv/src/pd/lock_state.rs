//! State, traits, and epoch-fenced store types for GC lock resolution.

use core::future::Future;
use std::{cell::RefCell, rc::Rc};

use anydb_base::TimeoutBudget;
use hio::sync::AbortToken;
use ihash::HashMap;

use super::gc::TxnSafePointAdvance;
use crate::error::{KvError, KvResult};

/// Default number of locks requested per `ScanLock` RPC page.
pub const DEFAULT_SCAN_LOCK_LIMIT: u32 = 1_024;
/// Default soft byte cap per `ScanLock` / resolution batch (1 MiB).
pub const DEFAULT_LOCK_BATCH_BYTE_LIMIT: usize = 1024 * 1024;
/// Default number of regions scanned concurrently by GC lock resolution.
pub const DEFAULT_LOCK_REGION_CONCURRENCY: usize = 4;
/// Default number of locks resolved concurrently per page.
pub const DEFAULT_LOCK_RESOLVE_CONCURRENCY: usize = 4;

/// Bounds controlling paginated lock scanning and concurrent resolution.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct GcLockCfg {
  /// Maximum number of lock entries requested per `ScanLock` page.
  pub scan_lock_limit: u32,
  /// Soft byte cap per `ScanLock` / resolution batch (`0` disables byte cap).
  pub batch_byte_limit: usize,
  /// Maximum number of regions scanned concurrently.
  pub region_concurrency: usize,
  /// Maximum number of locks resolved concurrently per batch.
  pub resolve_concurrency: usize,
}

impl Default for GcLockCfg {
  fn default() -> Self {
    Self {
      scan_lock_limit: DEFAULT_SCAN_LOCK_LIMIT,
      batch_byte_limit: DEFAULT_LOCK_BATCH_BYTE_LIMIT,
      region_concurrency: DEFAULT_LOCK_REGION_CONCURRENCY,
      resolve_concurrency: DEFAULT_LOCK_RESOLVE_CONCURRENCY,
    }
  }
}

impl GcLockCfg {
  /// Normalizes zero bounds so every scan makes bounded progress.
  #[inline]
  pub fn normalized(self) -> Self {
    Self {
      scan_lock_limit: self.scan_lock_limit.max(1),
      batch_byte_limit: self.batch_byte_limit,
      region_concurrency: self.region_concurrency.max(1),
      resolve_concurrency: self.resolve_concurrency.max(1),
    }
  }
}

/// Observability counters collected during one keyspace lock-resolution pass.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct GcLockMetric {
  /// Distinct region slices scanned (including split continuations).
  pub scanned_region_cnt: usize,
  /// Total `ScanLock` RPC round trips issued.
  pub rpc_round_cnt: usize,
  /// Total lock holders resolved across all pages.
  pub resolved_lock_cnt: usize,
  /// Peak active batch bytes observed across concurrent windows.
  pub peak_batch_byte: usize,
  /// Peak active lock-holder count observed across concurrent windows.
  pub peak_batch_lock_cnt: usize,
}

impl GcLockMetric {
  pub(super) fn merge_sequential(&mut self, other: Self) {
    self.scanned_region_cnt = self
      .scanned_region_cnt
      .saturating_add(other.scanned_region_cnt);
    self.rpc_round_cnt = self.rpc_round_cnt.saturating_add(other.rpc_round_cnt);
    self.resolved_lock_cnt = self
      .resolved_lock_cnt
      .saturating_add(other.resolved_lock_cnt);
    self.peak_batch_byte = self.peak_batch_byte.max(other.peak_batch_byte);
    self.peak_batch_lock_cnt = self.peak_batch_lock_cnt.max(other.peak_batch_lock_cnt);
  }
}

/// Contiguous exclusive upper bound confirmed by lock scanning so far.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub enum ConfirmedEnd {
  /// Nothing confirmed yet; scan starts at `range_start`.
  #[default]
  Empty,
  /// Contiguous prefix `[range_start, key)` is confirmed resolved.
  Key(Vec<u8>),
  /// Contiguous interval `[range_start, range_end)` is completely confirmed.
  Complete,
}

/// Durable or in-memory checkpoint of one keyspace's GC lock-resolution pass.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GcLockProgress {
  /// Target API v2 keyspace identifier.
  pub keyspace_id: u32,
  /// `SYS_GC_LEASE` epoch fencing this worker.
  pub lease_epoch: u64,
  /// `SYS_GC_LEASE` 128-bit owner identifier.
  pub owner_id: [u8; 16],
  /// Approved PD `actual_txn_safe_point`.
  pub txn_safe_point: u64,
  /// Inclusive lock timestamp upper bound (`txn_safe_point - 1`).
  pub max_version: u64,
  /// Inclusive logical start of the scan scope.
  pub range_start: Vec<u8>,
  /// Exclusive logical end of the scan scope (`[]` means keyspace end).
  pub range_end: Vec<u8>,
  /// Contiguous confirmed watermark inside `[range_start, range_end)`.
  pub confirmed_end: ConfirmedEnd,
  /// Accumulated observability counters.
  pub metric: GcLockMetric,
}

/// Verifiable completion proof that every lock `< txn_safe_point` is resolved.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GcLockProof {
  /// Target API v2 keyspace identifier.
  pub keyspace_id: u32,
  /// `SYS_GC_LEASE` epoch under which completion was confirmed.
  pub lease_epoch: u64,
  /// `SYS_GC_LEASE` 128-bit owner identifier.
  pub owner_id: [u8; 16],
  /// Approved PD `actual_txn_safe_point`.
  pub txn_safe_point: u64,
  /// Inclusive lock timestamp upper bound (`txn_safe_point - 1`).
  pub max_version: u64,
  /// Inclusive logical start of the confirmed scope.
  pub range_start: Vec<u8>,
  /// Exclusive logical end of the confirmed scope (`[]` means keyspace end).
  pub range_end: Vec<u8>,
  /// Always [`ConfirmedEnd::Complete`] for a valid proof.
  pub confirmed_end: ConfirmedEnd,
  /// Accumulated observability counters.
  pub metric: GcLockMetric,
}

impl GcLockProof {
  /// Whether this proof confirms complete coverage of a positive safe point.
  #[inline]
  pub fn is_complete(&self) -> bool {
    self.txn_safe_point > 0
      && self.max_version == self.txn_safe_point - 1
      && self.confirmed_end == ConfirmedEnd::Complete
  }

  /// Whether this proof authorizes `r5k5` to advance `gc_safe_point` for the
  /// given `(keyspace_id, lease_epoch, txn_safe_point)` over the full keyspace.
  #[inline]
  pub fn authorizes(&self, keyspace_id: u32, lease_epoch: u64, txn_safe_point: u64) -> bool {
    self.is_complete()
      && self.keyspace_id == keyspace_id
      && self.lease_epoch == lease_epoch
      && self.txn_safe_point == txn_safe_point
      && self.range_start.is_empty()
      && self.range_end.is_empty()
  }

  /// Whether this proof authorizes advancing physical `gc_safe_point` to `target`
  /// under the matching `SYS_GC_LEASE` `stamp` over the full keyspace.
  #[inline]
  pub fn authorizes_gc_advance(&self, stamp: GcLeaseStamp, target: u64) -> bool {
    target > 0
      && target <= self.txn_safe_point
      && self.authorizes(stamp.keyspace_id, stamp.lease_epoch, self.txn_safe_point)
      && self.owner_id == stamp.owner_id
  }
}

/// Lease identity fencing one GC lock-resolution pass against `SYS_GC_LEASE`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct GcLeaseStamp {
  /// Keyspace identifier governed by the lease.
  pub keyspace_id: u32,
  /// Process-unique 128-bit owner nonce from `SYS_GC_LEASE`.
  pub owner_id: [u8; 16],
  /// Monotonic `SYS_GC_LEASE` epoch (`lease_epoch`).
  pub lease_epoch: u64,
}

/// Authoritative `SYS_GC_LEASE` guard consulted before/during confirmation.
pub trait GcLeaseGuard {
  /// Verifies that `stamp` still holds a live `SYS_GC_LEASE` at current cluster time.
  fn verify_lease(
    &self,
    stamp: GcLeaseStamp,
    budget: TimeoutBudget,
  ) -> impl Future<Output = KvResult<bool>>;
}

/// Guard for callers without an external `SYS_GC_LEASE` store.
#[derive(Debug, Clone, Copy, Default)]
pub struct NoLeaseGuard;

impl GcLeaseGuard for NoLeaseGuard {
  async fn verify_lease(&self, _stamp: GcLeaseStamp, _budget: TimeoutBudget) -> KvResult<bool> {
    Ok(true)
  }
}

/// Epoch-fenced store for per-keyspace GC lock-resolution progress and proofs.
pub trait GcLockStore {
  /// Loads the latest persisted progress of `keyspace_id`.
  fn load_progress(
    &self,
    keyspace_id: u32,
  ) -> impl Future<Output = KvResult<Option<GcLockProgress>>>;

  /// Persists progress for `keyspace_id`, rejecting stale `lease_epoch` values.
  fn save_progress(&self, progress: &GcLockProgress) -> impl Future<Output = KvResult<()>>;

  /// Persists a completion proof for `keyspace_id`, rejecting stale `lease_epoch` values.
  fn save_proof(&self, proof: &GcLockProof) -> impl Future<Output = KvResult<()>>;

  /// Loads the latest completed proof of `keyspace_id`.
  fn load_proof(&self, keyspace_id: u32) -> impl Future<Output = KvResult<Option<GcLockProof>>>;
}

/// Stateless no-op store for callers that do not persist checkpoints across runs.
#[derive(Debug, Clone, Copy, Default)]
pub struct NoGcLockStore;

impl GcLockStore for NoGcLockStore {
  async fn load_progress(&self, _keyspace_id: u32) -> KvResult<Option<GcLockProgress>> {
    Ok(None)
  }

  async fn save_progress(&self, _progress: &GcLockProgress) -> KvResult<()> {
    Ok(())
  }

  async fn save_proof(&self, _proof: &GcLockProof) -> KvResult<()> {
    Ok(())
  }

  async fn load_proof(&self, _keyspace_id: u32) -> KvResult<Option<GcLockProof>> {
    Ok(None)
  }
}

#[derive(Default)]
struct MemorySlot {
  fenced_epoch: u64,
  progress: Option<GcLockProgress>,
  proof: Option<GcLockProof>,
}

/// Shareable in-memory epoch-fenced store for crash/takeover simulation.
#[derive(Clone, Default)]
pub struct MemoryGcLockStore {
  slot_map: Rc<RefCell<HashMap<u32, MemorySlot>>>,
}

impl MemoryGcLockStore {
  /// Creates an empty in-memory progress and proof store.
  pub fn new() -> Self {
    Self::default()
  }

  /// Synchronously updates the epoch fence for `keyspace_id` so older epochs fail.
  pub fn fence_epoch(&self, keyspace_id: u32, lease_epoch: u64) -> KvResult<()> {
    let mut map = self.slot_map.borrow_mut();
    let slot = map.entry(keyspace_id).or_default();
    if lease_epoch < slot.fenced_epoch {
      return Err(KvError::RegionError("stale gc lease epoch"));
    }
    slot.fenced_epoch = lease_epoch;
    Ok(())
  }
}

impl GcLockStore for MemoryGcLockStore {
  async fn load_progress(&self, keyspace_id: u32) -> KvResult<Option<GcLockProgress>> {
    Ok(
      self
        .slot_map
        .borrow()
        .get(&keyspace_id)
        .and_then(|slot| slot.progress.clone()),
    )
  }

  async fn save_progress(&self, progress: &GcLockProgress) -> KvResult<()> {
    let mut map = self.slot_map.borrow_mut();
    let slot = map.entry(progress.keyspace_id).or_default();
    if progress.lease_epoch < slot.fenced_epoch {
      return Err(KvError::RegionError("stale gc lease epoch"));
    }
    slot.fenced_epoch = progress.lease_epoch;
    slot.progress = Some(progress.clone());
    Ok(())
  }

  async fn save_proof(&self, proof: &GcLockProof) -> KvResult<()> {
    if !proof.is_complete() {
      return Err(KvError::RegionError("incomplete gc lock proof rejected"));
    }
    let mut map = self.slot_map.borrow_mut();
    let slot = map.entry(proof.keyspace_id).or_default();
    if proof.lease_epoch < slot.fenced_epoch {
      return Err(KvError::RegionError("stale gc lease epoch"));
    }
    slot.fenced_epoch = proof.lease_epoch;
    slot.proof = Some(proof.clone());
    Ok(())
  }

  async fn load_proof(&self, keyspace_id: u32) -> KvResult<Option<GcLockProof>> {
    Ok(
      self
        .slot_map
        .borrow()
        .get(&keyspace_id)
        .and_then(|slot| slot.proof.clone()),
    )
  }
}

/// Combined outcome of advancing `txn_safe_point` and resolving locks.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GcTxnResolveReport {
  /// PD transaction safe-point transition.
  pub advance: TxnSafePointAdvance,
  /// Completion proof when `advance.new_txn_safe_point > 0`; `None` when skipped at 0.
  pub proof: Option<GcLockProof>,
}

/// Parameters for one fenced lock-resolution pass.
pub struct GcResolveReq<'a, G: GcLeaseGuard, S: GcLockStore> {
  /// Approved transaction safe point (`actual_txn_safe_point`).
  pub actual_txn_safe_point: u64,
  /// `SYS_GC_LEASE` stamp fencing this worker.
  pub stamp: GcLeaseStamp,
  /// Authoritative `SYS_GC_LEASE` verifier.
  pub guard: &'a G,
  /// Progress and completion-proof store.
  pub store: &'a S,
  /// Inclusive logical start of the scan scope (`b""` for full keyspace).
  pub range_start: Vec<u8>,
  /// Exclusive logical end of the scan scope (`b""` for keyspace upper bound).
  pub range_end: Vec<u8>,
  /// Batch/concurrency limits.
  pub cfg: GcLockCfg,
  /// Shared timeout budget.
  pub budget: TimeoutBudget,
  /// Optional cooperative cancellation token.
  pub abort: Option<&'a AbortToken>,
}

/// Parameters for advancing physical `gc_safe_point` under an epoch-fenced lock proof.
pub struct GcAdvanceReq<'a, G: GcLeaseGuard, S: GcLockStore> {
  /// Target physical GC safe point (must be positive and `<= proof.txn_safe_point`).
  pub target: u64,
  /// `SYS_GC_LEASE` stamp fencing this worker.
  pub stamp: GcLeaseStamp,
  /// Authoritative `SYS_GC_LEASE` verifier.
  pub guard: &'a G,
  /// Progress and completion-proof store checked before advancing.
  pub store: &'a S,
  /// Full-keyspace lock-resolution completion proof covering `target`.
  pub proof: &'a GcLockProof,
  /// Shared timeout budget.
  pub budget: TimeoutBudget,
  /// Optional cooperative cancellation token.
  pub abort: Option<&'a AbortToken>,
}
