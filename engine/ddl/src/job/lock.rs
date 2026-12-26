//! Durable per-table scheduler lock.
//!
//! A DDL job only excludes another job that touches the same
//! `(org, database, table)`. The lock row lives beside the job queue in the
//! `SYS_DDL_JOB` table and carries the holder nonce, a monotonic epoch and a
//! TSO expiry, so a crashed holder is taken over after the TTL without blocking
//! any unrelated table.

use std::cell::RefCell;

use anydb_base::{LeaseOwnerId, TimeoutBudget};
use anydb_catalog::CatalogMutation;
use anydb_spi_kv::KvStore;
use ihash::HashSet;

use super::{
  DdlQueue, JobFence, TableSlot,
  lease::{HeldLease, LeaseRecord, LeaseSpec, LivenessPolicy},
  table_lock_key,
};
use crate::error::{Error, Result};

/// Fixed byte length of one durable table lock (`owner_id(16B) + epoch(8B) + expire_ts_ms(8B)`).
const TABLE_LOCK_LEN: usize = 32;

/// Table-level lock codec and strict-liveness specification (`SYS_DDL_JOB`).
struct TableSpec;

impl<B: KvStore> LeaseSpec<B> for TableSpec {
  type Slot = TableSlot;
  const LIVENESS: LivenessPolicy = LivenessPolicy::StrictLive;

  fn key(slot: TableSlot) -> Vec<u8> {
    table_lock_key(slot.0, slot.1, slot.2)
  }

  fn busy_set(queue: &DdlQueue<B>) -> &RefCell<HashSet<TableSlot>> {
    &queue.table_busy
  }

  fn decode(raw: &[u8]) -> Result<LeaseRecord> {
    if raw.len() != TABLE_LOCK_LEN {
      return Err(Error::InvalidJob("invalid table lock length"));
    }
    let (owner_raw, tail) = raw
      .split_at_checked(16)
      .ok_or(Error::InvalidJob("invalid table lock owner"))?;
    let owner: [u8; 16] = owner_raw
      .try_into()
      .map_err(|_| Error::InvalidJob("invalid table lock owner"))?;
    let (chunks, rem) = tail.as_chunks::<8>();
    if !rem.is_empty() || chunks.len() != 2 {
      return Err(Error::InvalidJob("invalid table lock timestamps"));
    }
    Ok(LeaseRecord {
      owner_id: LeaseOwnerId::new(owner),
      epoch: u64::from_le_bytes(chunks[0]),
      expire_ts_ms: u64::from_le_bytes(chunks[1]),
    })
  }

  fn encode(record: LeaseRecord) -> Result<Vec<u8>> {
    let mut out = [0_u8; TABLE_LOCK_LEN];
    let (owner_dst, tail) = out.split_at_mut(16);
    owner_dst.copy_from_slice(&record.owner_id.get());
    let (chunks, _) = tail.as_chunks_mut::<8>();
    chunks[0] = record.epoch.to_le_bytes();
    chunks[1] = record.expire_ts_ms.to_le_bytes();
    Ok(out.to_vec())
  }
}

/// One table-scoped scheduler lease.
pub struct TableLease<'a, B: KvStore> {
  queue: &'a DdlQueue<B>,
  org_id: u64,
  db_id: u64,
  table_id: u64,
  shard: u16,
  lease_epoch: u64,
}

impl<'a, B: KvStore> TableLease<'a, B> {
  /// Borrowed lease descriptor passed to the shared queue lifecycle helpers.
  #[inline]
  const fn as_held(&self) -> HeldLease<'a, B, TableSlot> {
    HeldLease {
      queue: self.queue,
      slot: (self.org_id, self.db_id, self.table_id),
      epoch: self.lease_epoch,
    }
  }

  /// Locked org.
  #[inline]
  pub const fn org_id(&self) -> u64 {
    self.org_id
  }

  /// Locked database.
  #[inline]
  pub const fn db_id(&self) -> u64 {
    self.db_id
  }

  /// Locked logical table.
  #[inline]
  pub const fn table_id(&self) -> u64 {
    self.table_id
  }

  /// Queue shard that orders the jobs of this table.
  #[inline]
  pub const fn shard(&self) -> u16 {
    self.shard
  }

  /// Epoch this worker acquired from the durable table lock.
  #[inline]
  pub const fn lease_epoch(&self) -> u64 {
    self.lease_epoch
  }

  /// Re-reads the lock row and checks that this worker still holds a live lease.
  pub async fn validate(&self, budget: TimeoutBudget) -> Result<()> {
    self
      .queue
      .assert_lease_record::<TableSpec>(self.as_held(), budget)
      .await
  }

  /// Extends the lock when less than half of its TTL remains.
  pub async fn renew(&self, budget: TimeoutBudget) -> Result<()> {
    self
      .queue
      .renew_lease_record::<TableSpec>(self.as_held(), budget)
      .await
  }

  /// Builds the same-transaction fence of this lock inside `txn` at `ts`.
  pub(crate) async fn fence_mutation_li(
    &self,
    txn: &B::Txn,
    ts: u64,
    renew: bool,
    budget: TimeoutBudget,
  ) -> Result<Vec<CatalogMutation>> {
    self
      .queue
      .lease_fence_mutations::<TableSpec>(self.as_held(), txn, ts, renew, budget)
      .await
  }
}

impl<B: KvStore> JobFence<B> for TableLease<'_, B> {
  #[inline]
  fn shard(&self) -> u16 {
    self.shard
  }

  async fn fence_mutation_li<'a>(
    &'a self,
    txn: &'a B::Txn,
    ts: u64,
    renew: bool,
    budget: TimeoutBudget,
  ) -> Result<Vec<CatalogMutation>> {
    TableLease::fence_mutation_li(self, txn, ts, renew, budget).await
  }
}

impl<B: KvStore> Drop for TableLease<'_, B> {
  fn drop(&mut self) {
    self
      .queue
      .table_busy
      .borrow_mut()
      .remove(&(self.org_id, self.db_id, self.table_id));
  }
}

impl<B: KvStore> DdlQueue<B> {
  /// Leases one table through its durable scheduler lock.
  ///
  /// A live lock owned by another process is never stolen; an expired lock is
  /// fenced with the current TSO physical millisecond. Different tables and
  /// different orgs always acquire independently. A transport failure is
  /// surfaced instead of being reported as contention.
  pub async fn try_table_lease(
    &self,
    org_id: u64,
    db_id: u64,
    table_id: u64,
    budget: TimeoutBudget,
  ) -> Result<Option<TableLease<'_, B>>> {
    let slot = (org_id, db_id, table_id);
    Ok(
      self
        .try_acquire_lease::<TableSpec>(slot, budget)
        .await?
        .map(|lease_epoch| TableLease {
          queue: self,
          org_id,
          db_id,
          table_id,
          shard: self.shard_of(org_id),
          lease_epoch,
        }),
    )
  }

  /// Releases one table lock after its job reached a terminal state.
  pub async fn release_table(
    &self,
    lease: &TableLease<'_, B>,
    budget: TimeoutBudget,
  ) -> Result<()> {
    self
      .release_lease_record::<TableSpec>(lease.as_held(), budget)
      .await
  }
}
