//! Controlled CDC incremental view maintenance and its single-writer lease.
//!
//! Only algebraically maintainable views may consume a base-table delta: one
//! filtered/projected table, or one bounded PK/FK equality join, with reversible
//! `COUNT`, `SUM` and `AVG` aggregates. `MIN`, `MAX`, `DISTINCT`, window
//! functions and unbounded joins fall back to a full refresh, as do
//! `TRUNCATE` and `ALTER` events on any base relation.
//!
//! Across several `anydbd` nodes the same view must never be applied twice.
//! Every refresh worker therefore holds an epoch-based lease row in
//! `SYS_IVM_LEASE`; the row is acquired, renewed and released with
//! compare-and-put writes, so a stale worker is fenced instead of overwriting a
//! newer epoch.

use anydb_catalog::SYS_IVM_LEASE;
use anydb_tuple::{RECORD_PREFIX_SEP, TABLE_PREFIX, encode_i64};
use log::debug;

use crate::{
  error::{Error, Result},
  host::IvmHost,
};

/// Format byte of one `SYS_IVM_LEASE` value.
pub const IVM_LEASE_FORMAT: u8 = 1;
/// Encoded length of one lease value.
pub const IVM_LEASE_LEN: usize = 1 + 4 * 8;
/// Owner stored by [`release`] on a free lease row.
pub const LEASE_NO_OWNER: u64 = 0;

/// Key of one materialized-view lease row.
///
/// The row lives beside the other catalog rows:
/// `b't' || encode_i64(SYS_IVM_LEASE) || b"_r" || tenant || database || view`.
pub fn ivm_lease_key(tenant_id: u64, db_id: u64, view_id: u64) -> Vec<u8> {
  let mut out = Vec::with_capacity(1 + 8 + 2 + 3 * 8);
  out.push(TABLE_PREFIX);
  out.extend_from_slice(&encode_i64(SYS_IVM_LEASE));
  out.extend_from_slice(&RECORD_PREFIX_SEP);
  out.extend_from_slice(&tenant_id.to_be_bytes());
  out.extend_from_slice(&db_id.to_be_bytes());
  out.extend_from_slice(&view_id.to_be_bytes());
  out
}

/// Durable single-writer lease of one materialized view.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct IvmLease {
  /// Globally unique writer id (node uuid plus core id) that owns the view.
  pub owner: u64,
  /// Monotonic lease epoch.
  pub epoch: u64,
  /// Wall-clock expiry in microseconds.
  pub lease_until_us: u64,
  /// Last base-table commit timestamp applied to the view.
  pub applied_ts: u64,
}

impl IvmLease {
  /// Encodes the lease row value.
  pub fn encode(&self) -> Vec<u8> {
    let mut out = Vec::with_capacity(IVM_LEASE_LEN);
    out.push(IVM_LEASE_FORMAT);
    out.extend_from_slice(&self.owner.to_be_bytes());
    out.extend_from_slice(&self.epoch.to_be_bytes());
    out.extend_from_slice(&self.lease_until_us.to_be_bytes());
    out.extend_from_slice(&self.applied_ts.to_be_bytes());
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
      lease_until_us: read_u64(raw, 17)?,
      applied_ts: read_u64(raw, 25)?,
    })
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
  pub const fn lease(&self) -> IvmLease {
    self.lease
  }

  /// Stored key of this lease.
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

/// Time window requested for an acquisition or renewal.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LeaseWindow {
  /// Caller's wall clock in microseconds.
  pub now_us: u64,
  /// Requested lease duration in microseconds.
  pub ttl_us: u64,
}

/// Acquires or takes over the lease of one view.
///
/// `owner` must be unique across every `anydbd` node and core and must not be
/// [`LEASE_NO_OWNER`], the sentinel written by [`release`]; a lease held by
/// another owner that has not expired rejects the acquisition. Taking over an
/// expired lease bumps the epoch, so the previous owner is fenced on its next
/// compare-and-put.
pub async fn acquire<H: IvmHost>(
  host: &mut H,
  id: LeaseId,
  owner: u64,
  window: LeaseWindow,
) -> Result<IvmLeaseGuard> {
  if owner == LEASE_NO_OWNER {
    return Err(Error::IvmLeaseInvalidOwner);
  }
  let key = ivm_lease_key(id.tenant_id, id.db_id, id.view_id);
  let current = host.read_lease(&key).await?;
  let next = match current.as_deref() {
    Some(raw) => {
      let lease = IvmLease::decode(raw)?;
      if lease.owner != owner && lease.lease_until_us > window.now_us {
        return Err(Error::IvmLeaseHeld {
          view_id: id.view_id,
        });
      }
      IvmLease {
        owner,
        epoch: lease.epoch.saturating_add(1),
        lease_until_us: window.now_us.saturating_add(window.ttl_us),
        applied_ts: lease.applied_ts,
      }
    }
    None => IvmLease {
      owner,
      epoch: 1,
      lease_until_us: window.now_us.saturating_add(window.ttl_us),
      applied_ts: 0,
    },
  };
  if !host
    .put_lease(&key, &next.encode(), current.as_deref())
    .await?
  {
    return Err(Error::IvmLeaseFenced {
      view_id: id.view_id,
      epoch: next.epoch,
    });
  }
  debug!(
    "ivm lease acquired: view={} owner={owner} epoch={} until_us={}",
    id.view_id, next.epoch, next.lease_until_us
  );
  Ok(IvmLeaseGuard {
    tenant_id: id.tenant_id,
    db_id: id.db_id,
    view_id: id.view_id,
    lease: next,
  })
}

/// Extends a still-owned lease.
pub async fn renew<H: IvmHost>(
  host: &mut H,
  guard: &IvmLeaseGuard,
  now_us: u64,
  ttl_us: u64,
) -> Result<IvmLeaseGuard> {
  let key = guard.key();
  let current = host
    .read_lease(&key)
    .await?
    .ok_or_else(|| Error::IvmLeaseFenced {
      view_id: guard.view_id,
      epoch: guard.lease.epoch,
    })?;
  let lease = IvmLease::decode(&current)?;
  ensure_owner(guard, lease)?;
  let next = IvmLease {
    lease_until_us: now_us.saturating_add(ttl_us),
    ..lease
  };
  if !host.put_lease(&key, &next.encode(), Some(&current)).await? {
    return Err(Error::IvmLeaseFenced {
      view_id: guard.view_id,
      epoch: guard.lease.epoch,
    });
  }
  debug!(
    "ivm lease renewed: view={} owner={} epoch={} until_us={}",
    guard.view_id, next.owner, next.epoch, next.lease_until_us
  );
  Ok(IvmLeaseGuard {
    lease: next,
    ..*guard
  })
}

/// Advances the applied base-table timestamp under the same lease.
///
/// The caller must apply the delta and persist this timestamp in one host
/// transaction (or make the delta idempotent). A crash between applying a
/// delta and this compare-and-put would otherwise replay the same delta after
/// a takeover.
pub async fn mark_applied<H: IvmHost>(
  host: &mut H,
  guard: &IvmLeaseGuard,
  applied_ts: u64,
) -> Result<IvmLeaseGuard> {
  let key = guard.key();
  let current = host
    .read_lease(&key)
    .await?
    .ok_or_else(|| Error::IvmLeaseFenced {
      view_id: guard.view_id,
      epoch: guard.lease.epoch,
    })?;
  let lease = IvmLease::decode(&current)?;
  ensure_owner(guard, lease)?;
  let next = IvmLease {
    applied_ts: lease.applied_ts.max(applied_ts),
    ..lease
  };
  if !host.put_lease(&key, &next.encode(), Some(&current)).await? {
    return Err(Error::IvmLeaseFenced {
      view_id: guard.view_id,
      epoch: guard.lease.epoch,
    });
  }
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
pub async fn release<H: IvmHost>(host: &mut H, guard: &IvmLeaseGuard) -> Result<()> {
  let key = guard.key();
  let Some(current) = host.read_lease(&key).await? else {
    return Ok(());
  };
  let lease = IvmLease::decode(&current)?;
  ensure_owner(guard, lease)?;
  let next = IvmLease {
    owner: LEASE_NO_OWNER,
    lease_until_us: 0,
    ..lease
  };
  if !host.put_lease(&key, &next.encode(), Some(&current)).await? {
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
///
/// Any shape this type does not model (`LIMIT`, `UNION`, `DISTINCT ON`, ...)
/// must be reported through [`IvmFeature::Other`]; the checker is conservative
/// only for the features it knows.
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

/// Rejects a lease row owned by another epoch.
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
