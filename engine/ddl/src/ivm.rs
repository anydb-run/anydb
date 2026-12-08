//! Controlled CDC incremental view maintenance and its single-writer lease.
//!
//! Only algebraically maintainable views may consume a base-table delta: one
//! filtered/projected table, or one bounded PK/FK equality join, with reversible
//! `COUNT`, `SUM` and `AVG` aggregates.
//!
//! Lease expiry is driven exclusively by PD 9 TSO physical time, which is
//! globally monotonic across every stateless node. A local wall clock can
//! never steal a live lease, and a zero TTL is rejected instead of writing an
//! already-expired row. `mark_applied` uses an atomic host transaction that
//! verifies `(owner, epoch)` and the unexpired TSO before applying deltas.

use core::future::Future;

use anydb_base::TimeoutBudget;
use anydb_catalog::ivm_lease_key;
use log::debug;

use crate::error::{Error, Result};

/// Format byte of one `SYS_IVM_LEASE` value.
pub const IVM_LEASE_FORMAT: u8 = 1;
/// Encoded length of one lease value.
pub const IVM_LEASE_LEN: usize = 1 + 4 * 8;
/// Owner stored by [`release`] on a free lease row.
pub const LEASE_NO_OWNER: u64 = 0;

/// One materialized-view row mutation of an atomic incremental batch.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IvmMutation {
  /// Encoded row key.
  pub key: Vec<u8>,
  /// New value, or `None` for a delete.
  pub value: Option<Vec<u8>>,
}

/// Atomic delta application and `applied_ts` advance under one lease.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IvmApplyReq {
  /// Stored lease row key.
  pub lease_key: Vec<u8>,
  /// Writer the lease must still name.
  pub owner: u64,
  /// Epoch the writer must still own.
  pub epoch: u64,
  /// PD TSO physical millisecond observed by the writer.
  pub now_ms: u64,
  /// Base-table commit timestamp to publish.
  pub applied_ts: u64,
  /// Materialized-view row mutations of this batch.
  pub mutation_li: Vec<IvmMutation>,
}

/// Lease and atomic delta access to the `SYS_IVM_LEASE` rows.
pub trait IvmHost {
  /// Reads the raw stored lease row.
  fn read_lease(
    &self,
    key: &[u8],
    budget: TimeoutBudget,
  ) -> impl Future<Output = Result<Option<Vec<u8>>>>;

  /// Writes `value` only when the stored row still equals `expect`.
  fn put_lease(
    &mut self,
    key: &[u8],
    value: &[u8],
    expect: Option<&[u8]>,
    budget: TimeoutBudget,
  ) -> impl Future<Output = Result<bool>>;

  /// Allocates a PD 9 TSO physical millisecond.
  fn tso_ms(&self, budget: TimeoutBudget) -> impl Future<Output = Result<u64>>;

  /// Applies row mutations and advances `applied_ts` in one Percolator
  /// transaction, verifying the lease `(owner, epoch)` and its PD TSO expiry.
  ///
  /// Returns `false` when the lease was lost, so the coordinator can fence.
  fn apply_delta(
    &mut self,
    req: IvmApplyReq,
    budget: TimeoutBudget,
  ) -> impl Future<Output = Result<bool>>;
}

/// Durable single-writer lease of one materialized view.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct IvmLease {
  /// Globally unique writer id (node uuid plus core id) that owns the view.
  pub owner: u64,
  /// Monotonic lease epoch.
  pub epoch: u64,
  /// PD TSO physical expiry in milliseconds.
  pub lease_until_ms: u64,
  /// Last base-table commit timestamp applied to the view.
  pub applied_ts: u64,
}

impl IvmLease {
  /// Encodes the lease row value.
  pub fn encode(&self) -> [u8; IVM_LEASE_LEN] {
    let mut out = [0_u8; IVM_LEASE_LEN];
    out[0] = IVM_LEASE_FORMAT;
    out[1..9].copy_from_slice(&self.owner.to_be_bytes());
    out[9..17].copy_from_slice(&self.epoch.to_be_bytes());
    out[17..25].copy_from_slice(&self.lease_until_ms.to_be_bytes());
    out[25..33].copy_from_slice(&self.applied_ts.to_be_bytes());
    out
  }

  /// Decodes a stored lease row.
  pub fn decode(raw: &[u8]) -> Result<Self> {
    if raw.len() != IVM_LEASE_LEN || raw.first() != Some(&IVM_LEASE_FORMAT) {
      return Err(Error::Host("malformed IVM lease row"));
    }
    Ok(Self {
      owner: read_u64(raw, 1)?,
      epoch: read_u64(raw, 9)?,
      lease_until_ms: read_u64(raw, 17)?,
      applied_ts: read_u64(raw, 25)?,
    })
  }

  /// Whether the lease is still live at a PD TSO physical millisecond.
  #[inline]
  pub const fn is_live(&self, now_ms: u64) -> bool {
    self.lease_until_ms > now_ms
  }
}

/// Held lease together with the identity of its view.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct IvmLeaseGuard {
  /// Tenant owning the view.
  pub tenant_id: u64,
  /// Database owning the view.
  pub db_id: u64,
  /// Materialized view identifier.
  pub view_id: u64,
  lease: IvmLease,
}

impl IvmLeaseGuard {
  /// Current lease value.
  #[inline]
  pub const fn lease(&self) -> IvmLease {
    self.lease
  }

  /// Stored key of this lease.
  #[inline]
  pub fn key(&self) -> Vec<u8> {
    ivm_lease_key(self.tenant_id, self.db_id, self.view_id)
  }
}

/// Identity of one materialized-view lease row.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LeaseId {
  /// Tenant owning the view.
  pub tenant_id: u64,
  /// Database owning the view.
  pub db_id: u64,
  /// Materialized view identifier.
  pub view_id: u64,
}

/// Lease duration requested for an acquisition or renewal.
///
/// The start instant always comes from the host's PD TSO, never from the
/// caller's wall clock.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LeaseWindow {
  /// Requested lease duration in milliseconds.
  pub ttl_ms: u64,
}

/// Acquires or takes over the lease of one view.
pub async fn acquire<H: IvmHost>(
  host: &mut H,
  id: LeaseId,
  owner: u64,
  window: LeaseWindow,
  budget: TimeoutBudget,
) -> Result<IvmLeaseGuard> {
  if owner == LEASE_NO_OWNER {
    return Err(Error::IvmLeaseInvalidOwner);
  }
  if window.ttl_ms == 0 {
    return Err(Error::IvmLeaseInvalidTtl);
  }
  let now_ms = host.tso_ms(budget).await?;
  let key = ivm_lease_key(id.tenant_id, id.db_id, id.view_id);
  let current = host.read_lease(&key, budget).await?;
  let next = match current.as_deref() {
    Some(raw) => {
      let lease = IvmLease::decode(raw)?;
      if lease.owner != owner && lease.is_live(now_ms) {
        return Err(Error::IvmLeaseHeld {
          view_id: id.view_id,
        });
      }
      let epoch = lease
        .epoch
        .checked_add(1)
        .ok_or(Error::Host("IVM lease epoch overflow"))?;
      IvmLease {
        owner,
        epoch,
        lease_until_ms: now_ms
          .checked_add(window.ttl_ms)
          .ok_or(Error::Host("IVM lease expiry overflow"))?,
        applied_ts: lease.applied_ts,
      }
    }
    None => IvmLease {
      owner,
      epoch: 1,
      lease_until_ms: now_ms
        .checked_add(window.ttl_ms)
        .ok_or(Error::Host("IVM lease expiry overflow"))?,
      applied_ts: 0,
    },
  };
  if !host
    .put_lease(&key, &next.encode(), current.as_deref(), budget)
    .await?
  {
    return Err(Error::IvmLeaseFenced {
      view_id: id.view_id,
      epoch: next.epoch,
    });
  }
  debug!(
    "ivm lease acquired: view={} owner={owner} epoch={} until_ms={}",
    id.view_id, next.epoch, next.lease_until_ms
  );
  Ok(IvmLeaseGuard {
    tenant_id: id.tenant_id,
    db_id: id.db_id,
    view_id: id.view_id,
    lease: next,
  })
}

/// Extends a still-owned and still-live lease.
pub async fn renew<H: IvmHost>(
  host: &mut H,
  guard: &IvmLeaseGuard,
  ttl_ms: u64,
  budget: TimeoutBudget,
) -> Result<IvmLeaseGuard> {
  if ttl_ms == 0 {
    return Err(Error::IvmLeaseInvalidTtl);
  }
  let now_ms = host.tso_ms(budget).await?;
  let key = guard.key();
  let current = host
    .read_lease(&key, budget)
    .await?
    .ok_or_else(|| Error::IvmLeaseFenced {
      view_id: guard.view_id,
      epoch: guard.lease.epoch,
    })?;
  let lease = IvmLease::decode(&current)?;
  ensure_owner(guard, lease)?;
  // The expiry is exclusive and PD time is millisecond-granular: once
  // `now_ms` reaches it, another writer may already take over, so a renewal
  // in the same millisecond must fence instead of extending a dead lease.
  if now_ms >= lease.lease_until_ms {
    return Err(Error::IvmLeaseFenced {
      view_id: guard.view_id,
      epoch: guard.lease.epoch,
    });
  }
  let lease_until_ms = now_ms
    .checked_add(ttl_ms)
    .ok_or(Error::Host("IVM lease expiry overflow"))?;
  if lease_until_ms <= lease.lease_until_ms || lease_until_ms <= now_ms {
    return Err(Error::Host("IVM lease expiry would regress"));
  }
  let next = IvmLease {
    lease_until_ms,
    ..lease
  };
  if !host
    .put_lease(&key, &next.encode(), Some(&current), budget)
    .await?
  {
    return Err(Error::IvmLeaseFenced {
      view_id: guard.view_id,
      epoch: guard.lease.epoch,
    });
  }
  debug!(
    "ivm lease renewed: view={} owner={} epoch={} until_ms={}",
    guard.view_id, next.owner, next.epoch, next.lease_until_ms
  );
  Ok(IvmLeaseGuard {
    lease: next,
    ..*guard
  })
}

/// Applies one delta batch and advances the applied timestamp atomically.
///
/// The host verifies `(owner, epoch)` and the unexpired PD TSO and mutates the
/// materialized-view rows in the same Percolator transaction, so a crash or
/// takeover can never double-apply a non-idempotent algebraic delta.
pub async fn mark_applied<H: IvmHost>(
  host: &mut H,
  guard: &IvmLeaseGuard,
  applied_ts: u64,
  mutation_li: Vec<IvmMutation>,
  budget: TimeoutBudget,
) -> Result<IvmLeaseGuard> {
  // A lagging or equal batch would re-apply a base-table delta already folded
  // into the view and can only be a stale replay, so reject it before touching
  // the host transaction. Commit timestamps are unique, so equality means the
  // same batch was already applied.
  if applied_ts <= guard.lease.applied_ts {
    return Err(Error::IvmAppliedRegress {
      view_id: guard.view_id,
      current: guard.lease.applied_ts,
      applied_ts,
    });
  }
  let now_ms = host.tso_ms(budget).await?;
  let key = guard.key();
  let applied = host
    .apply_delta(
      IvmApplyReq {
        lease_key: key.to_vec(),
        owner: guard.lease.owner,
        epoch: guard.lease.epoch,
        now_ms,
        applied_ts,
        mutation_li,
      },
      budget,
    )
    .await?;
  if !applied {
    return Err(Error::IvmLeaseFenced {
      view_id: guard.view_id,
      epoch: guard.lease.epoch,
    });
  }
  let next = IvmLease {
    applied_ts: guard.lease.applied_ts.max(applied_ts),
    ..guard.lease
  };
  debug!(
    "ivm lease applied_ts advanced: view={} owner={} epoch={} applied_ts={}",
    guard.view_id, next.owner, next.epoch, next.applied_ts
  );
  Ok(IvmLeaseGuard {
    lease: next,
    ..*guard
  })
}

/// Releases the lease so another core can take over on its next attempt.
pub async fn release<H: IvmHost>(
  host: &mut H,
  guard: &IvmLeaseGuard,
  budget: TimeoutBudget,
) -> Result<()> {
  let key = guard.key();
  let Some(current) = host.read_lease(&key, budget).await? else {
    return Ok(());
  };
  let lease = IvmLease::decode(&current)?;
  ensure_owner(guard, lease)?;
  let next = IvmLease {
    owner: LEASE_NO_OWNER,
    lease_until_ms: 0,
    ..lease
  };
  if !host
    .put_lease(&key, &next.encode(), Some(&current), budget)
    .await?
  {
    return Err(Error::IvmLeaseFenced {
      view_id: guard.view_id,
      epoch: guard.lease.epoch,
    });
  }
  debug!(
    "ivm lease released: view={} epoch={}",
    guard.view_id, guard.lease.epoch
  );
  Ok(())
}

/// Aggregate functions whose delta is reversible.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AggKind {
  /// `COUNT(*)` or `COUNT(expr)`.
  Count,
  /// `SUM`.
  Sum,
  /// `AVG`, maintained as `SUM` and `COUNT`.
  Avg,
  /// Any other aggregate cannot be maintained incrementally.
  Other,
}

/// Query feature that disqualifies algebraic maintenance.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IvmFeature {
  /// `MIN`.
  Min,
  /// `MAX`.
  Max,
  /// `DISTINCT`.
  Distinct,
  /// Analytic or window function.
  Window,
  /// Set-returning or volatile expression.
  Other,
}

/// Shape of a join used by the view.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct JoinShape {
  /// Inner join only.
  pub inner: bool,
  /// Equality on a primary key to foreign key pair.
  pub equality_pk_fk: bool,
  /// Both sides are bounded by a finite key set.
  pub bounded: bool,
}

/// Algebraic shape of a materialized-view query.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ViewShape {
  /// Number of base relations.
  pub base_cnt: usize,
  /// Join shape when `base_cnt` is two.
  pub join: Option<JoinShape>,
  /// Aggregate functions in the view.
  pub agg_li: Vec<AggKind>,
  /// Disqualifying features.
  pub feature_li: Vec<IvmFeature>,
}

/// Eligibility verdict.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IvmVerdict {
  /// The view can consume deltas.
  Eligible,
  /// The view must be fully refreshed.
  Ineligible(&'static str),
}

impl IvmVerdict {
  /// Whether the view is eligible.
  pub const fn is_eligible(self) -> bool {
    matches!(self, Self::Eligible)
  }
}

impl ViewShape {
  /// Classifies the query for algebraic maintenance.
  pub fn eligibility(&self) -> IvmVerdict {
    if self.base_cnt == 0 || self.base_cnt > 2 {
      return IvmVerdict::Ineligible("only one table or one bounded PK/FK join is maintainable");
    }
    match (self.base_cnt, self.join) {
      (2, Some(join)) if join.inner && join.equality_pk_fk && join.bounded => {}
      (2, _) => {
        return IvmVerdict::Ineligible("join must be a bounded inner PK/FK equality join");
      }
      (_, Some(_)) => return IvmVerdict::Ineligible("single-table view must not declare a join"),
      _ => {}
    }
    if let Some(feature) = self.feature_li.first() {
      let reason = match feature {
        IvmFeature::Min => "MIN is not incrementally reversible",
        IvmFeature::Max => "MAX is not incrementally reversible",
        IvmFeature::Distinct => "DISTINCT is not maintainable",
        IvmFeature::Window => "window functions are not maintainable",
        IvmFeature::Other => "set-returning and volatile expressions are not maintainable",
      };
      return IvmVerdict::Ineligible(reason);
    }
    for agg in &self.agg_li {
      if *agg == AggKind::Other {
        return IvmVerdict::Ineligible("only COUNT, SUM and AVG are maintainable");
      }
    }
    IvmVerdict::Eligible
  }
}

/// One base-table change observed by the CDC stream.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BaseEvent {
  /// Row inserted.
  Insert,
  /// Row updated.
  Update,
  /// Row deleted.
  Delete,
  /// Base table truncated.
  Truncate,
  /// Base table altered.
  Alter,
}

/// Maintenance action for one event.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IvmAction {
  /// Apply a delta.
  Delta,
  /// Recompute the whole view.
  FullRefresh,
}

/// Chooses delta maintenance or a full refresh for one base event.
pub fn action_for(shape: &ViewShape, event: BaseEvent) -> IvmAction {
  match event {
    BaseEvent::Truncate | BaseEvent::Alter => IvmAction::FullRefresh,
    BaseEvent::Insert | BaseEvent::Update | BaseEvent::Delete => {
      if shape.eligibility().is_eligible() {
        IvmAction::Delta
      } else {
        IvmAction::FullRefresh
      }
    }
  }
}

/// Rejects a lease row owned by another owner or epoch.
fn ensure_owner(guard: &IvmLeaseGuard, lease: IvmLease) -> Result<()> {
  if lease.owner == guard.lease.owner && lease.epoch == guard.lease.epoch {
    Ok(())
  } else {
    Err(Error::IvmLeaseFenced {
      view_id: guard.view_id,
      epoch: guard.lease.epoch,
    })
  }
}

/// Reads one big-endian `u64` at `offset`.
fn read_u64(raw: &[u8], offset: usize) -> Result<u64> {
  let end = offset
    .checked_add(8)
    .ok_or(Error::Host("malformed IVM lease row"))?;
  let chunk = raw
    .get(offset..end)
    .ok_or(Error::Host("malformed IVM lease row"))?;
  let word: [u8; 8] = chunk
    .try_into()
    .map_err(|_| Error::Host("malformed IVM lease row"))?;
  Ok(u64::from_be_bytes(word))
}
