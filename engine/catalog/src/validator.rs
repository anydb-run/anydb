//! Lease-backed zero-RPC F1 schema validator.
//!
//! A compute node owns one [`crate::NodeLease`] and advances its applied schema
//! version from the CDC version fence instead of issuing a remote read per
//! commit. The check mirrors TiDB's `schema_checker.go`: a statement may commit
//! without a remote fence read only after this core verified that exact table
//! descriptor version. An expired lease invalidates the local proof, so the
//! caller must renew the node lease before it may skip the commit-time fence
//! again.
//!
//! A node-wide `applied_schema_ver` is the cluster-global schema epoch
//! watermark, while a table carries its own descriptor version. The two belong
//! to different counters, so comparing them is a cross-dimension comparison
//! that both rejects fresh plans and accepts stale ones; a miss in the
//! per-table proof cache always falls back to the durable read.

use core::{cell::Cell, cmp::max, fmt};

use anydb_base::{BoundedLru, LeaseOwnerId, NodeId};

use crate::{CatalogInvalidation, Error, Result, SchemaFence, lease::NodeLease, model::TableKey};

/// Maximum per-table fence proofs retained inside one core's validator.
///
/// The cache evicts its least recently used proof once it is full, so a
/// multi-tenant cluster with far more tables never drops every proof at once.
const MAX_TABLE_PROOF_CNT: usize = 16_384;

/// One node's local, lease-backed schema version proof.
pub struct SchemaValidator {
  node_id: NodeId,
  owner_id: LeaseOwnerId,
  applied_ver: Cell<u64>,
  lease_expire_ms: Cell<u64>,
  epoch_floor: Cell<u64>,
  table_ver: BoundedLru<TableKey, u64>,
}

impl fmt::Debug for SchemaValidator {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.debug_struct("SchemaValidator")
      .field("node_id", &self.node_id)
      .field("owner_id", &self.owner_id)
      .field("applied_ver", &self.applied_ver.get())
      .field("lease_expire_ms", &self.lease_expire_ms.get())
      .field("epoch_floor", &self.epoch_floor.get())
      .field("table_proof_cnt", &self.table_ver.len())
      .finish()
  }
}

impl SchemaValidator {
  /// Builds a validator with no applied version and no live lease.
  #[inline]
  pub fn new(node_id: NodeId, owner_id: LeaseOwnerId) -> Self {
    Self {
      node_id,
      owner_id,
      applied_ver: Cell::new(0),
      lease_expire_ms: Cell::new(0),
      epoch_floor: Cell::new(0),
      table_ver: BoundedLru::with_const_cap::<MAX_TABLE_PROOF_CNT>(),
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
      self.table_ver.clear();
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
    self.table_ver.clear();
  }

  /// Records one commit-time verification of a single table descriptor version.
  ///
  /// Each table retains its own verified version without overwriting sibling
  /// tables or lowering the cluster invalidation floor for unaffected tables.
  /// The node heartbeat is the only lease extender: a table proof is accepted
  /// only while the observed lease is live, so a local read can never widen its
  /// own validity window past the PD TSO lease. Once the bounded cache is full,
  /// only its least recently used proof is evicted.
  pub fn record_table_verified(
    &self,
    owner_id: LeaseOwnerId,
    fence: &SchemaFence,
    now_ms: u64,
    expire_ts_ms: u64,
  ) -> bool {
    if owner_id != self.owner_id || expire_ts_ms <= now_ms || !self.lease_live(now_ms) {
      return false;
    }
    let key = TableKey::new(
      fence.tenant_id,
      fence.db_id,
      fence.schema_id,
      fence.table_id,
    );
    self.table_ver.insert(key, fence.version);
    true
  }

  /// Advances the applied cluster epoch watermark monotonically.
  ///
  /// The lease scalar is the node's applied schema epoch of the cluster-global
  /// sequence, so only a heartbeat of this node may raise it and a lower value
  /// never lowers it.
  #[inline]
  pub fn apply_ver(&self, ver: u64) {
    self.applied_ver.set(self.applied_ver.get().max(ver));
  }

  /// Applies one CDC invalidation to the local version fence.
  ///
  /// Targeted invalidations evict only matching per-table proofs so sibling
  /// tables with unchanged descriptor versions keep their local proof.
  pub fn apply_invalidation(&self, msg: CatalogInvalidation) {
    match msg {
      CatalogInvalidation::All { new_epoch } => {
        let next = self.epoch_floor.get().max(new_epoch);
        self.epoch_floor.set(next);
        // A full invalidation means this core's catalog snapshot is no longer
        // trustworthy, so the lease proof must be renewed by a fresh heartbeat
        // before any fence may skip the commit-time read again.
        self.expire_lease();
      }
      CatalogInvalidation::Table {
        tenant_id,
        db_id,
        schema_id,
        table_id,
        new_epoch,
      } => {
        let next = self.epoch_floor.get().max(new_epoch);
        self.epoch_floor.set(next);
        self.table_ver.remove(&TableKey {
          tenant_id,
          db_id,
          schema_id,
          table_id,
        });
      }
      CatalogInvalidation::Schema {
        tenant_id,
        db_id,
        schema_id,
      } => {
        self
          .epoch_floor
          .set(self.epoch_floor.get().saturating_add(1));
        let _ = self.table_ver.remove_where(|key, _| {
          key.tenant_id == tenant_id && key.db_id == db_id && key.schema_id == schema_id
        });
      }
      CatalogInvalidation::Database { tenant_id, db_id } => {
        self
          .epoch_floor
          .set(self.epoch_floor.get().saturating_add(1));
        let _ = self
          .table_ver
          .remove_where(|key, _| key.tenant_id == tenant_id && key.db_id == db_id);
      }
      CatalogInvalidation::Tenant { tenant_id } => {
        self
          .epoch_floor
          .set(self.epoch_floor.get().saturating_add(1));
        let _ = self
          .table_ver
          .remove_where(|key, _| key.tenant_id == tenant_id);
      }
    }
  }

  /// Epoch floor advanced by invalidations.
  ///
  /// Every invalidation carries the publishing change's cluster epoch (or a
  /// synthetic bump when its key names no version), so this floor tracks the
  /// same global sequence the lease heartbeat reports.
  #[inline]
  pub fn epoch_floor(&self) -> u64 {
    self.epoch_floor.get()
  }

  /// Validates one statement fence without any remote round trip.
  ///
  /// `Ok(())` means this core already verified the exact descriptor version of
  /// `fence`. A miss in the per-table proof cache is reported as a fence error
  /// so the caller reloads the descriptor: the applied cluster epoch watermark
  /// orders descriptor changes but is not the counter a table version counts,
  /// so the scalar can never prove an individual table version.
  pub fn check(&self, fence: &SchemaFence, now_ms: u64) -> Result<()> {
    if !self.lease_live(now_ms) {
      return Err(Error::SchemaLeaseExpired {
        node_id: self.node_id.get(),
      });
    }
    let key = TableKey::new(
      fence.tenant_id,
      fence.db_id,
      fence.schema_id,
      fence.table_id,
    );
    if let Some(ver) = self.table_ver.get(&key) {
      if fence.version == ver {
        return Ok(());
      }
      return Err(Error::SchemaFence {
        table_id: fence.table_id,
        expected: fence.version,
        actual: ver,
      });
    }
    Err(Error::SchemaFence {
      table_id: fence.table_id,
      expected: fence.version,
      // Both scalars order cluster changes; neither counts table versions, so
      // the diagnostic never reads as an accepted table proof.
      actual: max(self.applied_ver.get(), self.epoch_floor.get()),
    })
  }
}
