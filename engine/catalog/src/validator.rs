//! Lease-backed zero-RPC F1 schema validator.
//!
//! A compute node owns one [`crate::NodeLease`] and advances its applied schema
//! version from the CDC version fence instead of issuing a remote read per
//! commit. The check mirrors TiDB's `schema_checker.go`: a statement may commit
//! while its planned descriptor version is not newer than the locally applied
//! version. An expired lease invalidates the local proof, so the caller must
//! renew the node lease before it may skip the commit-time fence again.

use core::cell::{Cell, RefCell};

use anydb_base::{LeaseOwnerId, NodeId};
use ihash::HashMap;

use crate::{CatalogInvalidation, Error, Result, SchemaFence, lease::NodeLease, model::TableKey};

/// Maximum per-table fence proofs retained inside one core's validator.
const MAX_TABLE_PROOF_CNT: usize = 16_384;

/// One node's local, lease-backed schema version proof.
#[derive(Debug)]
pub struct SchemaValidator {
  node_id: NodeId,
  owner_id: LeaseOwnerId,
  applied_ver: Cell<u64>,
  lease_expire_ms: Cell<u64>,
  epoch_floor: Cell<u64>,
  node_lease_seen: Cell<bool>,
  table_ver: RefCell<HashMap<TableKey, u64>>,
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
      node_lease_seen: Cell::new(false),
      table_ver: RefCell::new(HashMap::default()),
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
      self.table_ver.borrow_mut().clear();
      return false;
    }
    self.lease_expire_ms.set(lease.expire_ts_ms);
    self.node_lease_seen.set(true);
    self.apply_ver(lease.applied_schema_ver);
    true
  }

  /// Marks the local lease expired without waiting for a timeout check.
  #[inline]
  pub fn expire_lease(&self) {
    self.lease_expire_ms.set(0);
    self.table_ver.borrow_mut().clear();
  }

  /// Records one commit-time verification of a single table descriptor version.
  ///
  /// Each table retains its own verified version without overwriting sibling
  /// tables or lowering the cluster invalidation floor for unaffected tables.
  pub fn record_table_verified(
    &self,
    owner_id: LeaseOwnerId,
    fence: &SchemaFence,
    now_ms: u64,
    expire_ts_ms: u64,
  ) -> bool {
    if owner_id != self.owner_id || expire_ts_ms <= now_ms {
      return false;
    }
    let next_expire = self.lease_expire_ms.get().max(expire_ts_ms);
    self.lease_expire_ms.set(next_expire);
    let key = TableKey::new(
      fence.tenant_id,
      fence.db_id,
      fence.schema_id,
      fence.table_id,
    );
    let mut table_ver = self.table_ver.borrow_mut();
    if table_ver.len() >= MAX_TABLE_PROOF_CNT && !table_ver.contains_key(&key) {
      table_ver.clear();
    }
    table_ver.insert(key, fence.version);
    true
  }

  /// Advances the applied version monotonically.
  #[inline]
  pub fn apply_ver(&self, ver: u64) {
    let next = self.applied_ver.get().max(ver);
    self.applied_ver.set(next);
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
        self.table_ver.borrow_mut().clear();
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
        self.table_ver.borrow_mut().remove(&TableKey {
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
        self.table_ver.borrow_mut().retain(|key, _| {
          key.tenant_id != tenant_id || key.db_id != db_id || key.schema_id != schema_id
        });
      }
      CatalogInvalidation::Database { tenant_id, db_id } => {
        self
          .epoch_floor
          .set(self.epoch_floor.get().saturating_add(1));
        self
          .table_ver
          .borrow_mut()
          .retain(|key, _| key.tenant_id != tenant_id || key.db_id != db_id);
      }
      CatalogInvalidation::Tenant { tenant_id } => {
        self
          .epoch_floor
          .set(self.epoch_floor.get().saturating_add(1));
        self
          .table_ver
          .borrow_mut()
          .retain(|key, _| key.tenant_id != tenant_id);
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
  /// `Ok(())` means the statement matches either a validated per-table proof or
  /// a live cluster-wide node lease at or above the invalidation floor.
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
    if let Some(&ver) = self.table_ver.borrow().get(&key) {
      if fence.version == ver {
        return Ok(());
      }
      return Err(Error::SchemaFence {
        table_id: fence.table_id,
        expected: fence.version,
        actual: ver,
      });
    }
    if !self.node_lease_seen.get() {
      return Err(Error::SchemaFence {
        table_id: fence.table_id,
        expected: fence.version,
        actual: self.epoch_floor.get(),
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
