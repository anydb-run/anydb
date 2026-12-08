//! Lease-backed zero-RPC F1 schema validator.
//!
//! A compute node owns one [`crate::NodeLease`] and advances its applied schema
//! version from the CDC version fence instead of issuing a remote read per
//! commit. The check mirrors TiDB's `schema_checker.go`: a statement may commit
//! while its planned descriptor version is not newer than the locally applied
//! version. An expired lease invalidates the local proof, so the caller must
//! renew the node lease before it may skip the commit-time fence again.

use core::cell::Cell;

use anydb_base::{LeaseOwnerId, NodeId};

use crate::{CatalogInvalidation, Error, Result, SchemaFence, lease::NodeLease};

/// One node's local, lease-backed schema version proof.
#[derive(Debug)]
pub struct SchemaValidator {
  node_id: NodeId,
  owner_id: LeaseOwnerId,
  applied_ver: Cell<u64>,
  lease_expire_ms: Cell<u64>,
  epoch_floor: Cell<u64>,
}

impl SchemaValidator {
  /// Builds a validator with no applied version and no live lease.
  #[inline]
  pub const fn new(node_id: NodeId, owner_id: LeaseOwnerId) -> Self {
    Self {
      node_id,
      owner_id,
      applied_ver: Cell::new(0),
      lease_expire_ms: Cell::new(0),
      epoch_floor: Cell::new(0),
    }
  }

  /// Node identifier owned by this validator.
  #[inline]
  pub const fn node_id(&self) -> NodeId {
    self.node_id
  }

  /// Latest schema version this node has applied.
  #[inline]
  pub fn applied_ver(&self) -> u64 {
    self.applied_ver.get()
  }

  /// Whether the node lease is live at `now_ms`.
  #[inline]
  pub fn lease_live(&self, now_ms: u64) -> bool {
    self.lease_expire_ms.get() > now_ms
  }

  /// Installs the latest heartbeat of the node this validator represents.
  ///
  /// A heartbeat of another node or another process incarnation is ignored, so
  /// a stale lease can never raise this validator's version.
  pub fn observe_lease(&self, lease: &NodeLease, now_ms: u64) -> bool {
    if lease.node_id != self.node_id || lease.owner_id != self.owner_id {
      return false;
    }
    if !lease.is_live(now_ms) {
      self.lease_expire_ms.set(0);
      return false;
    }
    self.lease_expire_ms.set(lease.expire_ts_ms);
    self.apply_ver(lease.applied_schema_ver);
    true
  }

  /// Marks the local lease expired without waiting for a timeout check.
  #[inline]
  pub fn expire_lease(&self) {
    self.lease_expire_ms.set(0);
  }

  /// Advances the applied version monotonically.
  #[inline]
  pub fn apply_ver(&self, ver: u64) {
    let next = self.applied_ver.get().max(ver);
    self.applied_ver.set(next);
  }

  /// Applies one CDC invalidation to the local version fence.
  ///
  /// A targeted database or table invalidation carries no version, so it only
  /// advances the epoch floor; a schema-version row delivers the real value
  /// through [`Self::apply_ver`].
  pub fn apply_invalidation(&self, msg: CatalogInvalidation) {
    match msg {
      CatalogInvalidation::All { new_epoch } | CatalogInvalidation::Table { new_epoch, .. } => {
        let next = self.epoch_floor.get().max(new_epoch);
        self.epoch_floor.set(next);
      }
      CatalogInvalidation::Schema { .. } | CatalogInvalidation::Database { .. } => {
        self
          .epoch_floor
          .set(self.epoch_floor.get().saturating_add(1));
      }
    }
  }

  /// Epoch floor advanced by invalidations.
  #[inline]
  pub fn epoch_floor(&self) -> u64 {
    self.epoch_floor.get()
  }

  /// Validates one statement fence without any remote round trip.
  ///
  /// `Ok(())` means the statement may commit at exactly the applied version.
  /// Both a stale plan (`fence.version < applied`) and a future plan
  /// (`fence.version > applied`) are rejected, as is an applied version below
  /// the invalidation floor. A stale or ahead plan must reload its descriptor
  /// before it can commit.
  pub fn check(&self, fence: &SchemaFence, now_ms: u64) -> Result<()> {
    if !self.lease_live(now_ms) {
      return Err(Error::SchemaLeaseExpired {
        node_id: self.node_id.get(),
      });
    }
    let applied = self.applied_ver.get();
    let floor = self.epoch_floor.get();
    if fence.version != applied || applied < floor {
      return Err(Error::SchemaFence {
        table_id: fence.table_id,
        expected: fence.version,
        actual: applied.max(floor),
      });
    }
    Ok(())
  }
}
