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
//! A node-wide `applied_control_ts` is the control-plane CDC watermark, while a
//! table carries its own descriptor version. The two belong to different
//! counters, so a miss in the per-table proof cache always falls back to the
//! durable read.

use core::{cell::Cell, cmp::max, fmt};
use std::cell::RefCell;

use anydb_base::{BoundedLru, LeaseOwnerId, NodeId};
use ihash::{HashMap, HashSet};

use crate::{CatalogInvalidation, Error, Result, SchemaFence, lease::NodeLease, model::TableKey};

/// Maximum per-table fence proofs retained inside one core's validator.
///
/// The cache evicts its least recently used proof once it is full, so a
/// multi-org cluster with far more tables never drops every proof at once.
const MAX_TABLE_PROOF_CNT: usize = 16_384;

type DbScope = (u64, u64);
type SchemaScope = (u64, u64, u64);

/// Secondary `(org)`, `(org, db)`, and `(org, db, schema)` reverse indexes
/// keeping scoped proof invalidation `O(K)` in the affected keys instead of
/// scanning all `MAX_TABLE_PROOF_CNT` entries.
#[derive(Default)]
struct ProofIndex {
  org: HashMap<u64, HashSet<TableKey>>,
  db: HashMap<DbScope, HashSet<TableKey>>,
  schema: HashMap<SchemaScope, HashSet<TableKey>>,
}

impl ProofIndex {
  fn track(&mut self, key: TableKey) {
    self.org.entry(key.org_id).or_default().insert(key);
    self
      .db
      .entry((key.org_id, key.db_id))
      .or_default()
      .insert(key);
    self
      .schema
      .entry((key.org_id, key.db_id, key.schema_id))
      .or_default()
      .insert(key);
  }

  fn untrack(&mut self, key: TableKey) {
    if let Some(set) = self.org.get_mut(&key.org_id) {
      set.remove(&key);
      if set.is_empty() {
        self.org.remove(&key.org_id);
      }
    }
    if let Some(set) = self.db.get_mut(&(key.org_id, key.db_id)) {
      set.remove(&key);
      if set.is_empty() {
        self.db.remove(&(key.org_id, key.db_id));
      }
    }
    if let Some(set) = self.schema.get_mut(&(key.org_id, key.db_id, key.schema_id)) {
      set.remove(&key);
      if set.is_empty() {
        self.schema.remove(&(key.org_id, key.db_id, key.schema_id));
      }
    }
  }

  fn take_schema(&mut self, org_id: u64, db_id: u64, schema_id: u64) -> Vec<TableKey> {
    let Some(keys) = self.schema.remove(&(org_id, db_id, schema_id)) else {
      return Vec::new();
    };
    let out: Vec<TableKey> = keys.into_iter().collect();
    for &key in &out {
      self.untrack(key);
    }
    out
  }

  fn take_db(&mut self, org_id: u64, db_id: u64) -> Vec<TableKey> {
    let Some(keys) = self.db.remove(&(org_id, db_id)) else {
      return Vec::new();
    };
    let out: Vec<TableKey> = keys.into_iter().collect();
    for &key in &out {
      self.untrack(key);
    }
    out
  }

  fn take_org(&mut self, org_id: u64) -> Vec<TableKey> {
    let Some(keys) = self.org.remove(&org_id) else {
      return Vec::new();
    };
    let out: Vec<TableKey> = keys.into_iter().collect();
    for &key in &out {
      self.untrack(key);
    }
    out
  }

  fn clear(&mut self) {
    self.org.clear();
    self.db.clear();
    self.schema.clear();
  }
}

/// One node's local, lease-backed schema version proof.
pub struct SchemaValidator {
  node_id: NodeId,
  owner_id: LeaseOwnerId,
  applied_ver: Cell<u64>,
  lease_expire_ms: Cell<u64>,
  epoch_floor: Cell<u64>,
  table_ver: BoundedLru<TableKey, u64>,
  proof_idx: RefCell<ProofIndex>,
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
      proof_idx: RefCell::new(ProofIndex::default()),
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
      self.proof_idx.borrow_mut().clear();
      return false;
    }
    self.lease_expire_ms.set(lease.expire_ts_ms);
    self.apply_ver(lease.applied_control_ts);
    true
  }

  /// Marks the local lease expired without waiting for a timeout check.
  #[inline]
  pub fn expire_lease(&self) {
    self.lease_expire_ms.set(0);
    self.table_ver.clear();
    self.proof_idx.borrow_mut().clear();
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
    let key = TableKey::new(fence.org_id, fence.db_id, fence.schema_id, fence.table_id);
    let evicted = self.table_ver.insert(key, fence.version);
    let mut idx = self.proof_idx.borrow_mut();
    idx.track(key);
    if let Some((ev_key, _)) = evicted {
      idx.untrack(ev_key);
    }
    true
  }

  /// Number of per-table proofs currently cached in this validator.
  #[inline]
  #[must_use]
  pub fn proof_cnt(&self) -> usize {
    self.table_ver.len()
  }

  /// Returns `(org_buckets, db_buckets, schema_buckets)` in the secondary index.
  #[inline]
  #[must_use]
  pub fn index_bucket_counts(&self) -> (usize, usize, usize) {
    let idx = self.proof_idx.borrow();
    (idx.org.len(), idx.db.len(), idx.schema.len())
  }

  /// Returns `(org_entries, db_entries, schema_entries)` across all secondary buckets.
  #[inline]
  #[must_use]
  pub fn index_entry_counts(&self) -> (usize, usize, usize) {
    let idx = self.proof_idx.borrow();
    let org_n = idx.org.values().map(HashSet::len).sum();
    let db_n = idx.db.values().map(HashSet::len).sum();
    let schema_n = idx.schema.values().map(HashSet::len).sum();
    (org_n, db_n, schema_n)
  }

  fn remove_indexed_proofs(&self, keys: &[TableKey]) {
    for key in keys {
      let removed = self.table_ver.remove(key);
      debug_assert!(removed.is_some());
    }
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
        org_id,
        db_id,
        schema_id,
        table_id,
        new_epoch,
      } => {
        let next = self.epoch_floor.get().max(new_epoch);
        self.epoch_floor.set(next);
        let key = TableKey {
          org_id,
          db_id,
          schema_id,
          table_id,
        };
        if self.table_ver.remove(&key).is_some() {
          self.proof_idx.borrow_mut().untrack(key);
        }
      }
      CatalogInvalidation::Schema {
        org_id,
        db_id,
        schema_id,
      } => {
        self
          .epoch_floor
          .set(self.epoch_floor.get().saturating_add(1));
        let keys = self
          .proof_idx
          .borrow_mut()
          .take_schema(org_id, db_id, schema_id);
        self.remove_indexed_proofs(&keys);
      }
      CatalogInvalidation::Database { org_id, db_id } => {
        self
          .epoch_floor
          .set(self.epoch_floor.get().saturating_add(1));
        let keys = self.proof_idx.borrow_mut().take_db(org_id, db_id);
        self.remove_indexed_proofs(&keys);
      }
      CatalogInvalidation::Org { org_id } => {
        self
          .epoch_floor
          .set(self.epoch_floor.get().saturating_add(1));
        let keys = self.proof_idx.borrow_mut().take_org(org_id);
        self.remove_indexed_proofs(&keys);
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
    let key = TableKey::new(fence.org_id, fence.db_id, fence.schema_id, fence.table_id);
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
