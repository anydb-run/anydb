//! GC safe points, keyspace-scoped barriers and range destruction.

use std::{string::String, time::Instant};

use anydb_base::{Error as BaseError, TimeoutBudget};
use anydb_kv_proto::pdpb;
use hio::sync::AbortToken;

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
