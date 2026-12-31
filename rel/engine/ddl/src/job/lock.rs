//! Durable per-table scheduler lock.
//!
//! A DDL job only excludes another job that touches the same
//! `(org, database, table)`. The lock row lives beside the job queue in the
//! `SYS_DDL_JOB` table and carries the holder nonce, a monotonic epoch and a
//! TSO expiry, so a crashed holder is taken over after the TTL without blocking
//! any unrelated table.

use core::mem::offset_of;
use std::cell::RefCell;

use anydb_base::{LeaseOwnerId, TimeoutBudget, tso_physical_ms};
use anydb_catalog::{CatalogMutation, CatalogOp};
use anydb_spi_kv::{KvStore, WriteCond};
use ihash::HashSet;
use zerocopy::{
  FromBytes, Immutable, IntoBytes, KnownLayout, Unaligned, byteorder::little_endian::U64,
};

use super::{
  DdlQueue, JobFence, TableSlot,
  lease::{HeldLease, LeaseRecord, LeaseSpec, LivenessPolicy},
  table_lock_key,
};
use crate::error::{Error, Result};

/// Fixed little-endian `zerocopy` wire layout (`owner_id(16B) + epoch(8B) + expire_ts_ms(8B)`).
#[derive(Clone, Copy, FromBytes, IntoBytes, Immutable, KnownLayout, Unaligned)]
#[repr(C)]
struct WireTableLock {
  owner_id: [u8; 16],
  epoch: U64,
  expire_ts_ms: U64,
}

const TABLE_LOCK_WIRE_BYTES: usize = 32;
const _: () = assert!(size_of::<WireTableLock>() == TABLE_LOCK_WIRE_BYTES);
// The wire row is unpacked: every field is byte aligned and sits at the offset
// the historical manual little-endian slice codec produced.
const _: () = assert!(
  align_of::<WireTableLock>() == 1
    && offset_of!(WireTableLock, owner_id) == 0
    && offset_of!(WireTableLock, epoch) == 16
    && offset_of!(WireTableLock, expire_ts_ms) == 24
);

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
    let wire = WireTableLock::ref_from_bytes(raw)
      .map_err(|_| Error::InvalidJob("invalid table lock length"))?;
    Ok(LeaseRecord {
      owner_id: LeaseOwnerId::new(wire.owner_id),
      epoch: wire.epoch.get(),
      expire_ts_ms: wire.expire_ts_ms.get(),
    })
  }

  fn encode(record: LeaseRecord) -> Result<Vec<u8>> {
    let wire = WireTableLock {
      owner_id: record.owner_id.get(),
      epoch: U64::new(record.epoch),
      expire_ts_ms: U64::new(record.expire_ts_ms),
    };
    Ok(wire.as_bytes().to_vec())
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
  /// Fences an idle table in the transaction that read the scheduler row.
  pub(crate) fn idle_table_fence(
    slot: TableSlot,
    raw: Option<&[u8]>,
    start_ts: u64,
  ) -> Result<CatalogMutation> {
    let cond = if let Some(bytes) = raw {
      let lease = <TableSpec as LeaseSpec<B>>::decode(bytes)?;
      if lease.is_live(tso_physical_ms(start_ts)) {
        return Err(Error::LeaseLost);
      }
      WriteCond::IfPresent
    } else {
      // Even an absent key needs a tombstone in the write set. A concurrent
      // acquire or acquire-and-release must conflict with this snapshot.
      WriteCond::IfAbsent
    };
    Ok(CatalogMutation {
      key: table_lock_key(slot.0, slot.1, slot.2),
      op: CatalogOp::Delete,
      cond,
    })
  }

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
