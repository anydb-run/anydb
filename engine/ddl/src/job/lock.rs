//! Durable per-table scheduler lock.
//!
//! A DDL job only excludes another job that touches the same
//! `(org, database, table)`. The lock row lives beside the job queue in the
//! `SYS_DDL_JOB` table and carries the holder nonce, a monotonic epoch and a PD
//! TSO expiry, so a crashed holder is taken over after the TTL without blocking
//! any unrelated table.

use core::ptr::eq;
use std::time::Instant;

use anydb_base::{EnvelopeReader, EnvelopeWriter, LeaseOwnerId, TimeoutBudget, tso_physical_ms};
use anydb_catalog::is_cas_conflict;
use anydb_kv::{GetReq, KvClient, MutationEntry, ReadMode};
use anydb_kv_proto::kvrpcpb::Assertion;

use super::{DdlQueue, JobFence, commit_mutation_li_at, table_lock_key};
use crate::error::{Error, Result};

/// Locally marks one table busy for the lifetime of an acquisition attempt.
///
/// The marker is inserted before the durable lock round trip, so a future
/// cancelled inside that await must still clear it. Disarming the guard on a
/// successful acquisition hands the marker over to [`TableLease`].
struct TableBusyGuard<'a, B: KvClient> {
  queue: &'a DdlQueue<B>,
  slot: (u64, u64, u64),
  armed: bool,
}

impl<'a, B: KvClient> TableBusyGuard<'a, B> {
  /// Marks `slot` busy, or returns `None` when another local job owns it.
  fn acquire(queue: &'a DdlQueue<B>, slot: (u64, u64, u64)) -> Option<Self> {
    queue.table_busy.borrow_mut().insert(slot).then(|| Self {
      queue,
      slot,
      armed: true,
    })
  }

  /// Keeps the marker owned by the caller instead of clearing it on drop.
  fn disarm(mut self) {
    self.armed = false;
  }
}

impl<B: KvClient> Drop for TableBusyGuard<'_, B> {
  fn drop(&mut self) {
    if self.armed {
      self.queue.table_busy.borrow_mut().remove(&self.slot);
    }
  }
}

/// Envelope version of one durable table lock.
const TABLE_LOCK_VER: u8 = 2;

/// One durable per-table scheduler lock.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
struct TableLock {
  /// Holder nonce of this process incarnation.
  owner_id: LeaseOwnerId,
  /// Monotonic epoch bumped by every takeover.
  epoch: u64,
  /// PD TSO physical millisecond after which the lock is reclaimable.
  expire_ts_ms: u64,
}

impl TableLock {
  /// Encodes the lock row value.
  fn encode(&self) -> Result<Vec<u8>> {
    let mut out = EnvelopeWriter::new(TABLE_LOCK_VER, 0);
    {
      let core = out.core()?;
      core.u128(u128::from_be_bytes(self.owner_id.get()));
      core.u64(self.epoch);
      core.u64(self.expire_ts_ms);
    }
    Ok(out.finish()?)
  }

  /// Decodes the lock row value.
  fn decode(raw: &[u8]) -> Result<Self> {
    let mut envelope = EnvelopeReader::parse(raw)?;
    if envelope.version() != TABLE_LOCK_VER {
      return Err(Error::InvalidJob("unknown table lock version"));
    }
    let (owner, epoch, expire_ts_ms) = {
      let core = envelope.core();
      let owner = core.u128()?.to_be_bytes();
      (owner, core.u64()?, core.u64()?)
    };
    while envelope.next_tlv(&[])?.is_some() {}
    Ok(Self {
      owner_id: LeaseOwnerId::new(owner),
      epoch,
      expire_ts_ms,
    })
  }

  /// Whether the lock is still held at `now_ms`.
  #[inline]
  const fn is_live(&self, now_ms: u64) -> bool {
    self.expire_ts_ms > now_ms
  }
}

/// One table-scoped scheduler lease.
pub struct TableLease<'a, B: KvClient> {
  queue: &'a DdlQueue<B>,
  org_id: u64,
  db_id: u64,
  table_id: u64,
  shard: u16,
  lease_epoch: u64,
}

impl<B: KvClient> TableLease<'_, B> {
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

  /// Re-reads the lock row and checks that this worker still owns the table.
  pub async fn validate(&self, budget: TimeoutBudget) -> Result<()> {
    self.queue.assert_table_lock(self, budget).await
  }

  /// Extends the lock when less than half of its TTL remains.
  pub async fn renew(&self, budget: TimeoutBudget) -> Result<()> {
    self.queue.renew_table_lock(self, budget).await
  }

  /// Builds the same-transaction fence of this lock at `ts`.
  pub(crate) async fn fence_mutation_li(
    &self,
    ts: u64,
    renew: bool,
    budget: TimeoutBudget,
  ) -> Result<Vec<MutationEntry>> {
    self
      .queue
      .table_lock_fence_mutation_li(self, ts, renew, budget)
      .await
  }
}

impl<B: KvClient> JobFence<B> for TableLease<'_, B> {
  #[inline]
  fn shard(&self) -> u16 {
    self.shard
  }

  async fn fence_mutation_li(
    &self,
    ts: u64,
    renew: bool,
    budget: TimeoutBudget,
  ) -> Result<Vec<MutationEntry>> {
    TableLease::fence_mutation_li(self, ts, renew, budget).await
  }
}

impl<B: KvClient> Drop for TableLease<'_, B> {
  fn drop(&mut self) {
    self
      .queue
      .table_busy
      .borrow_mut()
      .remove(&(self.org_id, self.db_id, self.table_id));
  }
}

impl<B: KvClient> DdlQueue<B> {
  /// Leases one table through its durable scheduler lock.
  ///
  /// A live lock owned by another process is never stolen; an expired lock is
  /// fenced with the current PD TSO physical millisecond. Different tables and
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
    let Some(guard) = TableBusyGuard::acquire(self, slot) else {
      return Ok(None);
    };
    match self.acquire_table_lock(slot, budget).await? {
      Some(lease_epoch) => {
        guard.disarm();
        Ok(Some(TableLease {
          queue: self,
          org_id,
          db_id,
          table_id,
          shard: self.shard_of(org_id),
          lease_epoch,
        }))
      }
      None => Ok(None),
    }
  }

  /// Releases one table lock after its job reached a terminal state.
  pub async fn release_table(
    &self,
    lease: &TableLease<'_, B>,
    budget: TimeoutBudget,
  ) -> Result<()> {
    if !eq(lease.queue, self) {
      return Err(Error::LeaseLost);
    }
    let key = table_lock_key(lease.org_id, lease.db_id, lease.table_id);
    let ts = self.backend.tso().await?;
    let Some(current) = self.read_table_lock(&key, ts, budget).await? else {
      return Ok(());
    };
    if current.owner_id != self.owner_id || current.epoch != lease.lease_epoch {
      return Ok(());
    }
    match commit_mutation_li_at(
      &self.backend,
      vec![MutationEntry::delete(&key).with_assertion(Assertion::Exist)],
      ts,
      budget,
    )
    .await
    {
      Ok(_) => Ok(()),
      Err(Error::Kv(err)) if is_cas_conflict(&err) => Ok(()),
      Err(err) => Err(err),
    }
  }

  /// Installs or renews the durable lock and returns its epoch.
  async fn acquire_table_lock(
    &self,
    slot: (u64, u64, u64),
    budget: TimeoutBudget,
  ) -> Result<Option<u64>> {
    let key = table_lock_key(slot.0, slot.1, slot.2);
    let ts = self.backend.tso().await?;
    let now_ms = tso_physical_ms(ts);
    let current = self.read_table_lock(&key, ts, budget).await?;
    if let Some(lock) = current
      && lock.is_live(now_ms)
      && lock.owner_id != self.owner_id
    {
      return Ok(None);
    }
    let next = TableLock {
      owner_id: self.owner_id,
      epoch: current.map_or(1, |lock| lock.epoch.saturating_add(1)),
      expire_ts_ms: now_ms.saturating_add(self.lease_ttl_ms),
    };
    let assertion = if current.is_some() {
      Assertion::Exist
    } else {
      Assertion::NotExist
    };
    match commit_mutation_li_at(
      &self.backend,
      vec![MutationEntry::put(&key, &next.encode()?).with_assertion(assertion)],
      ts,
      budget,
    )
    .await
    {
      Ok(_) => Ok(Some(next.epoch)),
      Err(Error::Kv(err)) if is_cas_conflict(&err) => Ok(None),
      Err(err) => Err(err),
    }
  }

  /// Reads one durable table lock at `ts`.
  async fn read_table_lock(
    &self,
    key: &[u8],
    ts: u64,
    budget: TimeoutBudget,
  ) -> Result<Option<TableLock>> {
    let raw = self
      .backend
      .get(GetReq {
        key_li: vec![key.to_vec()],
        ts,
        mode: ReadMode::Leader,
        budget,
        now: Instant::now(),
        request_source: Some(crate::INTERNAL_DDL_SOURCE),
      })
      .await?
      .into_iter()
      .next()
      .flatten();
    raw.as_deref().map(TableLock::decode).transpose()
  }

  /// Builds the same-transaction fence of one held table lock at `ts`.
  async fn table_lock_fence_mutation_li(
    &self,
    lease: &TableLease<'_, B>,
    ts: u64,
    renew: bool,
    budget: TimeoutBudget,
  ) -> Result<Vec<MutationEntry>> {
    if !eq(lease.queue, self) {
      return Err(Error::LeaseLost);
    }
    let key = table_lock_key(lease.org_id, lease.db_id, lease.table_id);
    let now_ms = tso_physical_ms(ts);
    let Some(current) = self.read_table_lock(&key, ts, budget).await? else {
      return Err(Error::LeaseLost);
    };
    if !current.is_live(now_ms)
      || current.owner_id != self.owner_id
      || current.epoch != lease.lease_epoch
    {
      return Err(Error::LeaseLost);
    }
    if renew && current.expire_ts_ms.saturating_sub(now_ms) <= self.lease_ttl_ms / 2 {
      let next = TableLock {
        expire_ts_ms: now_ms.saturating_add(self.lease_ttl_ms),
        ..current
      };
      return Ok(vec![
        MutationEntry::put(&key, &next.encode()?).with_assertion(Assertion::Exist),
      ]);
    }
    Ok(vec![
      MutationEntry::lock(&key).with_assertion(Assertion::Exist),
    ])
  }

  /// Re-reads the durable lock and checks its owner.
  async fn assert_table_lock(
    &self,
    lease: &TableLease<'_, B>,
    budget: TimeoutBudget,
  ) -> Result<()> {
    if !eq(lease.queue, self) {
      return Err(Error::LeaseLost);
    }
    let key = table_lock_key(lease.org_id, lease.db_id, lease.table_id);
    let ts = self.backend.tso().await?;
    let now_ms = tso_physical_ms(ts);
    let Some(current) = self.read_table_lock(&key, ts, budget).await? else {
      return Err(Error::LeaseLost);
    };
    if !current.is_live(now_ms)
      || current.owner_id != self.owner_id
      || current.epoch != lease.lease_epoch
    {
      return Err(Error::LeaseLost);
    }
    Ok(())
  }

  /// Extends the table lock when less than half of its TTL remains.
  async fn renew_table_lock(&self, lease: &TableLease<'_, B>, budget: TimeoutBudget) -> Result<()> {
    if !eq(lease.queue, self) {
      return Err(Error::LeaseLost);
    }
    let key = table_lock_key(lease.org_id, lease.db_id, lease.table_id);
    let ts = self.backend.tso().await?;
    let now_ms = tso_physical_ms(ts);
    let Some(current) = self.read_table_lock(&key, ts, budget).await? else {
      return Err(Error::LeaseLost);
    };
    if !current.is_live(now_ms)
      || current.owner_id != self.owner_id
      || current.epoch != lease.lease_epoch
    {
      return Err(Error::LeaseLost);
    }
    if current.expire_ts_ms.saturating_sub(now_ms) > self.lease_ttl_ms / 2 {
      return Ok(());
    }
    let next = TableLock {
      expire_ts_ms: now_ms.saturating_add(self.lease_ttl_ms),
      ..current
    };
    match commit_mutation_li_at(
      &self.backend,
      vec![MutationEntry::put(&key, &next.encode()?).with_assertion(Assertion::Exist)],
      ts,
      budget,
    )
    .await
    {
      Ok(_) => Ok(()),
      Err(Error::Kv(err)) if is_cas_conflict(&err) => Err(Error::LeaseLost),
      Err(err) => Err(err),
    }
  }
}
