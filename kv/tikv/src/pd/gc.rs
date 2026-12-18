//! GC safe points, keyspace-scoped barriers and range destruction.

use core::future::ready;
use std::{string::String, time::Instant};

use anydb_base::{Error as BaseError, TimeoutBudget};
use anydb_kv_proto::pdpb;
use hio::sync::AbortToken;

use super::lock_state::{GcAdvanceReq, GcLeaseGuard, GcLockStore};
use crate::{
  backend::KvClient,
  error::{KvError, KvResult},
  keyspace::{KeyspaceCodec, MIN_PHYSICAL_TABLE_ID, unsafe_destroy_range},
};

/// One logical range destruction task.
pub type DestroyRangePair = (Vec<u8>, Vec<u8>);

/// One safe-point gated destroy batch.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GcDestroyTask<'a> {
  /// Safe point both boundaries passed before the ranges may be destroyed.
  pub safe_point: GcBound,
  /// Commit timestamp at which the ranges became unreachable.
  pub drop_ts: u64,
  /// Logical ranges to destroy.
  pub range_li: &'a [DestroyRangePair],
}

/// Parameters for [`GcCoordinator::drain_destroy_verified`].
#[derive(Debug, Clone, Copy)]
pub struct GcDestroyVerifiedReq<'a> {
  /// Commit timestamp at which the ranges became unreachable.
  pub drop_ts: u64,
  /// Logical ranges to destroy.
  pub range_li: &'a [DestroyRangePair],
  /// Shared timeout budget.
  pub budget: TimeoutBudget,
  /// Optional cooperative cancellation token.
  pub abort: Option<&'a AbortToken>,
}

/// One GC barrier installed on a keyspace.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct GcBarrier {
  /// Caller chosen barrier identifier.
  pub barrier_id: String,
  /// Timestamp the barrier protects.
  pub barrier_ts: u64,
  /// Seconds before the barrier expires.
  pub ttl_second: i64,
}

/// PD 9 GC state of one keyspace.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct GcState {
  /// Whether the keyspace owns an independent GC safe point.
  pub is_keyspace_level_gc: bool,
  /// Transaction safe point the barriers pin.
  pub txn_safe_point: u64,
  /// GC safe point published after lock resolution.
  pub gc_safe_point: u64,
  /// Barriers currently installed on the keyspace.
  pub barrier_li: Vec<GcBarrier>,
}

impl From<pdpb::GcBarrierInfo> for GcBarrier {
  fn from(value: pdpb::GcBarrierInfo) -> Self {
    Self {
      barrier_id: value.barrier_id,
      barrier_ts: value.barrier_ts,
      ttl_second: value.ttl_second,
    }
  }
}

impl GcState {
  /// PD redirects unified keyspaces to the global GC state. That state cannot
  /// authorize destruction inside an independently managed keyspace.
  pub(super) fn from_pd(id: u32, state: pdpb::GcState) -> KvResult<Self> {
    if !state.is_keyspace_level_gc
      || state.keyspace_scope.and_then(|scope| scope.keyspace_id) != Some(id)
    {
      return Err(KvError::InvalidKeyspace(
        "PD did not return independent GC state for this keyspace",
      ));
    }
    Ok(Self {
      is_keyspace_level_gc: true,
      txn_safe_point: state.txn_safe_point,
      gc_safe_point: state.gc_safe_point,
      barrier_li: state
        .gc_barrier_li
        .into_iter()
        .map(GcBarrier::from)
        .collect(),
    })
  }

  /// Returns the smallest installed barrier timestamp, or zero when unbarred.
  #[inline]
  pub fn barrier_floor(&self) -> u64 {
    self
      .barrier_li
      .iter()
      .map(|barrier| barrier.barrier_ts)
      .min()
      .unwrap_or(0)
  }
}

/// Result of one transaction safe-point advancement.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct TxnSafePointAdvance {
  /// Safe point before the update.
  pub old_txn_safe_point: u64,
  /// Safe point after the update.
  pub new_txn_safe_point: u64,
  /// Human readable reason when the safe point was not advanced.
  pub blocker_description: String,
}

/// Result of one physical GC safe-point advancement.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct GcSafePointAdvance {
  /// Physical GC safe point before the update.
  pub old_gc_safe_point: u64,
  /// Physical GC safe point after the update.
  pub new_gc_safe_point: u64,
}

/// Earliest timestamp still needed by every GC participant of one keyspace.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct GcBound {
  /// Transaction safe point pinned by barriers.
  pub txn_safe_point: u64,
  /// GC safe point published after lock resolution.
  pub gc_safe_point: u64,
}

impl GcBound {
  /// Builds the bound reported by one PD GC state.
  #[inline]
  pub const fn from_state(state: &GcState) -> Self {
    Self {
      txn_safe_point: state.txn_safe_point,
      gc_safe_point: state.gc_safe_point,
    }
  }

  /// Earliest point protected by either boundary.
  #[inline]
  pub const fn min(self) -> u64 {
    if self.gc_safe_point < self.txn_safe_point {
      self.gc_safe_point
    } else {
      self.txn_safe_point
    }
  }

  /// Whether a range dropped at `drop_ts` is no longer visible to any reader.
  #[inline]
  pub const fn allows_destroy(self, drop_ts: u64) -> bool {
    self.min() >= drop_ts
  }
}

/// PD 9 GC barrier operations used by the GC coordinator.
pub trait GcPd {
  /// Reads the GC state of one keyspace.
  fn get_gc_state(&self, keyspace_id: u32) -> impl Future<Output = KvResult<GcState>>;

  /// Advances the transaction safe point of one keyspace.
  fn advance_txn_safe_point(
    &self,
    keyspace_id: u32,
    target: u64,
  ) -> impl Future<Output = KvResult<TxnSafePointAdvance>>;

  /// Advances the physical GC safe point of one keyspace.
  fn advance_gc_safe_point(
    &self,
    _keyspace_id: u32,
    _target: u64,
  ) -> impl Future<Output = KvResult<GcSafePointAdvance>> {
    ready(Err(KvError::RegionError(
      "pd advance_gc_safe_point is not implemented",
    )))
  }

  /// Installs or replaces one GC barrier.
  fn set_gc_barrier(
    &self,
    keyspace_id: u32,
    barrier_id: &str,
    barrier_ts: u64,
    ttl_second: i64,
  ) -> impl Future<Output = KvResult<GcBarrier>>;

  /// Removes one GC barrier. An expired or already removed barrier is a success.
  fn delete_gc_barrier(
    &self,
    keyspace_id: u32,
    barrier_id: &str,
  ) -> impl Future<Output = KvResult<()>>;
}

/// Per-keyspace GC coordinator.
///
/// Only the lease holder registered through `SYS_GC_LEASE` calls this type.
/// Every barrier identifier is namespaced by keyspace so two instances can
/// never overwrite each other's protected timestamp.
#[derive(Debug, Clone)]
pub struct GcCoordinator {
  keyspace: KeyspaceCodec,
  barrier_id: String,
}

impl GcCoordinator {
  /// Builds the coordinator and its namespaced barrier identifier.
  pub fn new(keyspace: &KeyspaceCodec, slot: u16) -> Self {
    Self {
      keyspace: keyspace.clone(),
      barrier_id: format!("anydb_ks{}_slot_{slot}", keyspace.id().get()),
    }
  }

  /// Keyspace codec bound to this coordinator.
  #[inline]
  pub const fn keyspace(&self) -> &KeyspaceCodec {
    &self.keyspace
  }

  /// Namespaced barrier identifier.
  #[inline]
  pub fn service_id(&self) -> &str {
    &self.barrier_id
  }

  /// Validates that `barrier_id` belongs to `keyspace_id`.
  pub fn validate_service_id(keyspace_id: u32, barrier_id: &str) -> KvResult<()> {
    if let Some((id, suffix)) = barrier_id
      .strip_prefix("anydb_ks")
      .and_then(|rest| rest.split_once('_'))
      && !suffix.is_empty()
      && !id.starts_with('+')
      && (id == "0" || !id.starts_with('0'))
      && id.parse::<u32>() == Ok(keyspace_id)
    {
      return Ok(());
    }
    Err(KvError::InvalidKeyspace(
      "gc barrier id is not namespaced by keyspace",
    ))
  }

  /// Installs the barrier and advances the transaction safe point, returning PD's
  /// approved transition.
  ///
  /// A zero candidate is rejected: advancing to the zero timestamp would pin
  /// the GC safe point below every live version and unlock premature destroys.
  pub async fn advance_txn<P: GcPd>(
    &self,
    pd: &P,
    candidate: u64,
    ttl: i64,
    budget: TimeoutBudget,
    abort: Option<&AbortToken>,
  ) -> KvResult<TxnSafePointAdvance> {
    if candidate == 0 {
      return Err(KvError::RegionError("gc candidate must be non-zero"));
    }
    let ks = self.keyspace.id().get();
    if abort.is_some_and(AbortToken::is_aborted) {
      return Err(KvError::Base(BaseError::Canceled));
    }
    if let Some(kind) = budget.expired_kind(Instant::now()) {
      return Err(KvError::Timeout(kind));
    }
    pd.set_gc_barrier(ks, &self.barrier_id, candidate, ttl)
      .await?;
    pd.advance_txn_safe_point(ks, candidate).await
  }

  /// Installs the barrier and advances the transaction safe point.
  ///
  /// A zero candidate is rejected: advancing to the zero timestamp would pin
  /// the GC safe point below every live version and unlock premature destroys.
  pub async fn advance<P: GcPd>(
    &self,
    pd: &P,
    candidate: u64,
    ttl: i64,
    budget: TimeoutBudget,
    abort: Option<&AbortToken>,
  ) -> KvResult<GcBound> {
    let adv = self.advance_txn(pd, candidate, ttl, budget, abort).await?;
    let state = pd.get_gc_state(self.keyspace.id().get()).await?;
    Ok(GcBound {
      txn_safe_point: state.txn_safe_point.max(adv.new_txn_safe_point),
      gc_safe_point: state.gc_safe_point,
    })
  }

  /// Advances the physical `gc_safe_point` of this keyspace after verifying
  /// lease ownership, a complete full-keyspace lock proof, and the re-read
  /// keyspace-scoped PD GC state.
  pub async fn advance_gc_safe_point<P: GcPd, G: GcLeaseGuard, S: GcLockStore>(
    &self,
    pd: &P,
    req: GcAdvanceReq<'_, G, S>,
  ) -> KvResult<GcBound> {
    let ks = self.keyspace.id().get();
    if req.stamp.keyspace_id != ks || req.proof.keyspace_id != ks {
      return Err(KvError::InvalidKeyspace("gc safe point keyspace mismatch"));
    }
    if req.abort.is_some_and(AbortToken::is_aborted) {
      return Err(KvError::Base(BaseError::Canceled));
    }
    if let Some(kind) = req.budget.expired_kind(Instant::now()) {
      return Err(KvError::Timeout(kind));
    }
    if req.target == 0 {
      return Err(KvError::RegionError("gc target must be non-zero"));
    }
    if !req.proof.authorizes_gc_advance(req.stamp, req.target) {
      return Err(KvError::RegionError(
        "gc lock proof does not authorize physical safe point advance",
      ));
    }
    verify_advance_authority(ks, &req).await?;

    let pre_state = pd.get_gc_state(ks).await?;
    if req.target > pre_state.txn_safe_point {
      return Err(KvError::RegionError(
        "gc target exceeds keyspace txn safe point",
      ));
    }
    if req.target < pre_state.gc_safe_point {
      return Err(KvError::RegionError(
        "gc safe point target regresses below current keyspace safe point",
      ));
    }

    let adv = match pd.advance_gc_safe_point(ks, req.target).await {
      Ok(adv) => adv,
      Err(err) => {
        // Re-verify lease and re-query keyspace GC state after a failed/timed-out
        // advance so lease takeover is surfaced immediately.
        if let Err(auth_err) = verify_advance_authority(ks, &req).await
          && auth_err.timeout_kind().is_none()
        {
          return Err(auth_err);
        }
        let _ = pd.get_gc_state(ks).await;
        return Err(err);
      }
    };

    if adv.new_gc_safe_point < adv.old_gc_safe_point
      || adv.new_gc_safe_point < pre_state.gc_safe_point
    {
      return Err(KvError::RegionError("pd regressed physical gc safe point"));
    }
    if adv.new_gc_safe_point > req.proof.txn_safe_point {
      return Err(KvError::RegionError(
        "pd advanced gc safe point past lock proof upper bound",
      ));
    }

    verify_advance_authority(ks, &req).await?;
    let post_state = pd.get_gc_state(ks).await?;
    if post_state.gc_safe_point < adv.new_gc_safe_point {
      return Err(KvError::RegionError("pd reread gc safe point regressed"));
    }
    if post_state.gc_safe_point > post_state.txn_safe_point {
      return Err(KvError::RegionError(
        "pd gc safe point exceeds txn safe point",
      ));
    }
    if post_state.gc_safe_point > req.proof.txn_safe_point {
      return Err(KvError::RegionError(
        "pd gc safe point exceeded lock proof upper bound",
      ));
    }
    Ok(GcBound::from_state(&post_state))
  }

  /// Re-reads the keyspace's own PD GC state before authorizing range destruction.
  pub async fn drain_destroy_verified<P: GcPd, B: KvClient>(
    &self,
    pd: &P,
    backend: &B,
    req: GcDestroyVerifiedReq<'_>,
  ) -> KvResult<usize> {
    let safe_point = self.current_bound(pd).await?;
    self
      .drain_destroy(
        backend,
        GcDestroyTask {
          safe_point,
          drop_ts: req.drop_ts,
          range_li: req.range_li,
        },
        req.budget,
        req.abort,
      )
      .await
  }

  /// Destroys the eligible ranges once both safe points passed `drop_ts`.
  ///
  /// Every range is guarded by the keyspace choke point and sent to every live
  /// replica store through the backend. An ineligible batch is left untouched.
  pub async fn drain_destroy<B: KvClient>(
    &self,
    backend: &B,
    task: GcDestroyTask<'_>,
    budget: TimeoutBudget,
    abort: Option<&AbortToken>,
  ) -> KvResult<usize> {
    if backend.keyspace().id() != self.keyspace.id() {
      return Err(KvError::InvalidKeyspace(
        "destroy backend keyspace mismatch",
      ));
    }
    if !task.safe_point.allows_destroy(task.drop_ts) {
      return Ok(0);
    }
    // Validate every bound of the batch before the first request leaves the
    // process, so a tampered later range cannot follow an already committed
    // destruction.
    let codec = backend.keyspace();
    for (start, end) in task.range_li {
      let physical_start = codec.pack_key(start);
      let physical_end = if end.is_empty() {
        codec.end_key().to_vec()
      } else {
        codec.pack_key(end)
      };
      codec.validate_unsafe_destroy_range(&physical_start, &physical_end, MIN_PHYSICAL_TABLE_ID)?;
    }
    let mut done = 0;
    for (start, end) in task.range_li {
      if abort.is_some_and(AbortToken::is_aborted) {
        return Err(KvError::Base(BaseError::Canceled));
      }
      unsafe_destroy_range(
        backend,
        start,
        end,
        MIN_PHYSICAL_TABLE_ID,
        budget,
        Instant::now(),
      )
      .await?;
      done += 1;
    }
    Ok(done)
  }

  /// Reads the current safe point without advancing it.
  pub async fn current_bound<P: GcPd>(&self, pd: &P) -> KvResult<GcBound> {
    Ok(GcBound::from_state(
      &pd.get_gc_state(self.keyspace.id().get()).await?,
    ))
  }
}

/// Checks live `SYS_GC_LEASE` ownership and durable proof epoch consistency.
async fn verify_advance_authority<G: GcLeaseGuard, S: GcLockStore>(
  ks: u32,
  req: &GcAdvanceReq<'_, G, S>,
) -> KvResult<()> {
  if !req.guard.verify_lease(req.stamp, req.budget).await? {
    return Err(KvError::RegionError("gc lease lost or epoch superseded"));
  }
  if let Some(stored) = req.store.load_proof(ks).await? {
    if stored.lease_epoch > req.stamp.lease_epoch {
      return Err(KvError::RegionError("stale gc lease epoch"));
    }
    if stored.lease_epoch == req.stamp.lease_epoch
      && (!stored.authorizes_gc_advance(req.stamp, req.target)
        || stored.txn_safe_point != req.proof.txn_safe_point)
    {
      return Err(KvError::RegionError(
        "stored gc lock proof does not match active proof",
      ));
    }
  }
  Ok(())
}
