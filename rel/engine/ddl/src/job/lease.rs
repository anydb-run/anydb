//! Unified distributed lease lifecycle for shard-level and table-level locks.
//!
//! Both [`ShardLease`] and [`TableLease`] share one RAII local busy guard and
//! one set of transactional acquire, fence, validate, renew, and release
//! routines. The sole semantic difference—whether a held lease may finish or
//! renew past its TTL while no takeover has committed—is parameterized
//! explicitly via [`LivenessPolicy`].

use core::{hash::Hash, ptr::eq};
use std::cell::RefCell;

use anydb_base::{LeaseOwnerId, TimeoutBudget, hlc_to_tso_u64, tso_physical_ms};
use anydb_catalog::{CatalogMutation, DdlLease, ddl_shard_lease_key, is_cas_conflict};
use anydb_spi_kv::{KvStore, KvTxn, WriteCond};
use anydb_spi_type::DeadlineMs;
use ihash::HashSet;

use super::{DdlQueue, ShardLease};
use crate::error::{Error, Result, commit_ddl_txn_mutations};

/// Unified in-memory representation of a durable shard or table lease row.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(C)]
pub(super) struct LeaseRecord {
  pub(super) owner_id: LeaseOwnerId,
  pub(super) epoch: u64,
  pub(super) expire_ts_ms: u64,
}

impl LeaseRecord {
  /// Returns `true` while `expire_ts_ms` stays strictly ahead of `now_ms`.
  #[inline]
  pub(super) const fn is_live(self, now_ms: u64) -> bool {
    self.expire_ts_ms > now_ms
  }
}

/// Expiry validation boundary for an already held lease.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum LivenessPolicy {
  /// Rejects once `expire_ts_ms <= now_ms` even before a rival takes over
  /// (used by `TableLease`).
  StrictLive,
  /// Remains valid as long as `(owner_id, epoch)` is unchanged on the durable
  /// row so a slow batch can finish or renew until another worker commits a
  /// takeover (used by `ShardLease`).
  UntilTakeover,
}

/// Static key, codec, local busy-set, and liveness policy of one lease family.
pub(super) trait LeaseSpec<B: KvStore> {
  type Slot: Copy + Eq + Hash;
  const LIVENESS: LivenessPolicy;

  fn key(slot: Self::Slot) -> Vec<u8>;
  fn busy_set(queue: &DdlQueue<B>) -> &RefCell<HashSet<Self::Slot>>;
  fn decode(raw: &[u8]) -> Result<LeaseRecord>;
  fn encode(record: LeaseRecord) -> Result<Vec<u8>>;
}

/// Lightweight borrowed handle into one held [`ShardLease`] or [`TableLease`].
pub(super) struct HeldLease<'a, B: KvStore, Slot> {
  pub(super) queue: &'a DdlQueue<B>,
  pub(super) slot: Slot,
  pub(super) epoch: u64,
}

/// Locally marks one slot busy for the lifetime of an acquisition attempt.
///
/// The marker is inserted before the durable lease round trip, so a future
/// cancelled inside that await still clears it. Disarming the guard on
/// success hands ownership to [`ShardLease`] or [`TableLease`].
pub(super) struct BusyGuard<'a, B: KvStore, S: LeaseSpec<B>> {
  queue: &'a DdlQueue<B>,
  slot: S::Slot,
  armed: bool,
}

impl<'a, B: KvStore, S: LeaseSpec<B>> BusyGuard<'a, B, S> {
  /// Marks `slot` busy, or returns `None` when another local job owns it.
  fn acquire(queue: &'a DdlQueue<B>, slot: S::Slot) -> Option<Self> {
    S::busy_set(queue).borrow_mut().insert(slot).then(|| Self {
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

impl<B: KvStore, S: LeaseSpec<B>> Drop for BusyGuard<'_, B, S> {
  fn drop(&mut self) {
    if self.armed {
      S::busy_set(self.queue).borrow_mut().remove(&self.slot);
    }
  }
}

/// Shard-level lease specification (`SYS_DDL_LEASE`).
pub(super) struct ShardSpec;

impl<B: KvStore> LeaseSpec<B> for ShardSpec {
  type Slot = u16;
  const LIVENESS: LivenessPolicy = LivenessPolicy::UntilTakeover;

  fn key(slot: u16) -> Vec<u8> {
    ddl_shard_lease_key(slot)
  }

  fn busy_set(queue: &DdlQueue<B>) -> &RefCell<HashSet<u16>> {
    &queue.busy
  }

  fn decode(raw: &[u8]) -> Result<LeaseRecord> {
    let lease = DdlLease::decode(raw)?;
    Ok(LeaseRecord {
      owner_id: lease.owner_id,
      epoch: lease.lease_epoch,
      expire_ts_ms: lease.expire_ts_ms,
    })
  }

  fn encode(record: LeaseRecord) -> Result<Vec<u8>> {
    Ok(
      DdlLease {
        owner_id: record.owner_id,
        lease_epoch: record.epoch,
        expire_ts_ms: record.expire_ts_ms,
        job_id: 0,
      }
      .encode()
      .to_vec(),
    )
  }
}

impl<B: KvStore> DdlQueue<B> {
  /// Reads one durable lease record inside `txn`.
  async fn read_lease_record_in_txn<S: LeaseSpec<B>>(
    &self,
    txn: &B::Txn,
    key: &[u8],
    deadline: Option<DeadlineMs>,
  ) -> Result<Option<LeaseRecord>> {
    let raw = txn.get(key, deadline).await?;
    raw.as_deref().map(S::decode).transpose()
  }

  /// Validates ownership, epoch, and [`LivenessPolicy`] for one observed row.
  fn check_held_record<S: LeaseSpec<B>>(
    &self,
    current: Option<LeaseRecord>,
    expected_epoch: u64,
    now_ms: u64,
  ) -> Result<LeaseRecord> {
    let Some(rec) = current else {
      return Err(Error::LeaseLost);
    };
    if rec.owner_id != self.owner_id || rec.epoch != expected_epoch {
      return Err(Error::LeaseLost);
    }
    if S::LIVENESS == LivenessPolicy::StrictLive && !rec.is_live(now_ms) {
      return Err(Error::LeaseLost);
    }
    Ok(rec)
  }

  /// Opens a transaction at `budget`, returns `(txn, key, now_ms, observed)`
  /// and rolls `txn` back automatically on any error.
  async fn open_lease_txn<S: LeaseSpec<B>>(
    &self,
    slot: S::Slot,
    budget: TimeoutBudget,
  ) -> Result<(B::Txn, Vec<u8>, u64, Option<LeaseRecord>)> {
    let key = S::key(slot);
    let deadline = budget.effective_deadline_checked()?;
    let txn = self.backend.begin(deadline).await?;
    let res: Result<(u64, Option<LeaseRecord>)> = async {
      let now_ms = tso_physical_ms(hlc_to_tso_u64(txn.start_ts())?);
      let observed = self
        .read_lease_record_in_txn::<S>(&txn, &key, deadline)
        .await?;
      Ok((now_ms, observed))
    }
    .await;
    match res {
      Ok((now_ms, observed)) => Ok((txn, key, now_ms, observed)),
      Err(err) => {
        let _ = txn.rollback().await;
        Err(err)
      }
    }
  }

  /// Acquires or reclaims a durable lease slot under `BusyGuard` + CAS.
  ///
  /// Both shard and table leases reject stealing an unexpired lease owned by
  /// another process (`rec.is_live(now_ms) && rec.owner_id != self.owner_id`).
  pub(super) async fn try_acquire_lease<S: LeaseSpec<B>>(
    &self,
    slot: S::Slot,
    budget: TimeoutBudget,
  ) -> Result<Option<u64>> {
    let Some(guard) = BusyGuard::<B, S>::acquire(self, slot) else {
      return Ok(None);
    };
    let (txn, key, now_ms, observed) = self.open_lease_txn::<S>(slot, budget).await?;
    if let Some(rec) = observed
      && rec.is_live(now_ms)
      && rec.owner_id != self.owner_id
    {
      let _ = txn.rollback().await;
      return Ok(None);
    }
    let next = LeaseRecord {
      owner_id: self.owner_id,
      epoch: observed.map_or(1, |rec| rec.epoch.saturating_add(1)),
      expire_ts_ms: now_ms.saturating_add(self.lease_ttl_ms),
    };
    let cond = if observed.is_some() {
      WriteCond::IfPresent
    } else {
      WriteCond::IfAbsent
    };
    let encoded = match S::encode(next) {
      Ok(raw) => raw,
      Err(err) => {
        let _ = txn.rollback().await;
        return Err(err);
      }
    };
    match commit_ddl_txn_mutations(
      &self.backend,
      txn,
      vec![CatalogMutation::put(&key, &encoded).with_cond(cond)],
      budget,
    )
    .await
    {
      Ok(_) => {
        guard.disarm();
        Ok(Some(next.epoch))
      }
      Err(Error::Kv(err)) if is_cas_conflict(&err) => Ok(None),
      Err(err) => Err(err),
    }
  }

  /// Builds the same-transaction fence (and optional half-TTL renewal) inside `txn`.
  pub(super) async fn lease_fence_mutations<S: LeaseSpec<B>>(
    &self,
    held: HeldLease<'_, B, S::Slot>,
    txn: &B::Txn,
    ts: u64,
    renew: bool,
    budget: TimeoutBudget,
  ) -> Result<Vec<CatalogMutation>> {
    if !eq(held.queue, self) {
      return Err(Error::LeaseLost);
    }
    let key = S::key(held.slot);
    let deadline = budget.effective_deadline_checked()?;
    let now_ms = tso_physical_ms(ts);
    let observed = self
      .read_lease_record_in_txn::<S>(txn, &key, deadline)
      .await?;
    let current = self.check_held_record::<S>(observed, held.epoch, now_ms)?;
    if renew && current.expire_ts_ms.saturating_sub(now_ms) <= self.lease_ttl_ms / 2 {
      let next = LeaseRecord {
        expire_ts_ms: now_ms.saturating_add(self.lease_ttl_ms),
        ..current
      };
      return Ok(vec![
        CatalogMutation::put(&key, &S::encode(next)?).with_cond(WriteCond::IfPresent),
      ]);
    }
    Ok(vec![
      CatalogMutation::lock(&key).with_cond(WriteCond::IfPresent),
    ])
  }

  /// Re-reads the durable lease row and verifies ownership according to `S::LIVENESS`.
  pub(super) async fn assert_lease_record<S: LeaseSpec<B>>(
    &self,
    held: HeldLease<'_, B, S::Slot>,
    budget: TimeoutBudget,
  ) -> Result<()> {
    if !eq(held.queue, self) {
      return Err(Error::LeaseLost);
    }
    let (txn, _, now_ms, observed) = self.open_lease_txn::<S>(held.slot, budget).await?;
    let _ = txn.rollback().await;
    let _ = self.check_held_record::<S>(observed, held.epoch, now_ms)?;
    Ok(())
  }

  /// Extends the durable lease when less than half of its TTL remains.
  pub(super) async fn renew_lease_record<S: LeaseSpec<B>>(
    &self,
    held: HeldLease<'_, B, S::Slot>,
    budget: TimeoutBudget,
  ) -> Result<()> {
    if !eq(held.queue, self) {
      return Err(Error::LeaseLost);
    }
    let (txn, key, now_ms, observed) = self.open_lease_txn::<S>(held.slot, budget).await?;
    let current = match self.check_held_record::<S>(observed, held.epoch, now_ms) {
      Ok(rec) => rec,
      Err(err) => {
        let _ = txn.rollback().await;
        return Err(err);
      }
    };
    if current.expire_ts_ms.saturating_sub(now_ms) > self.lease_ttl_ms / 2 {
      let _ = txn.rollback().await;
      return Ok(());
    }
    let next = LeaseRecord {
      expire_ts_ms: now_ms.saturating_add(self.lease_ttl_ms),
      ..current
    };
    let encoded = match S::encode(next) {
      Ok(raw) => raw,
      Err(err) => {
        let _ = txn.rollback().await;
        return Err(err);
      }
    };
    match commit_ddl_txn_mutations(
      &self.backend,
      txn,
      vec![CatalogMutation::put(&key, &encoded).with_cond(WriteCond::IfPresent)],
      budget,
    )
    .await
    {
      Ok(_) => Ok(()),
      Err(Error::Kv(err)) if is_cas_conflict(&err) => Err(Error::LeaseLost),
      Err(err) => Err(err),
    }
  }

  /// Releases one durable lease row if still held at `held.epoch`.
  pub(super) async fn release_lease_record<S: LeaseSpec<B>>(
    &self,
    held: HeldLease<'_, B, S::Slot>,
    budget: TimeoutBudget,
  ) -> Result<()> {
    if !eq(held.queue, self) {
      return Err(Error::LeaseLost);
    }
    let (txn, key, _, observed) = self.open_lease_txn::<S>(held.slot, budget).await?;
    if !observed.is_some_and(|cur| cur.owner_id == self.owner_id && cur.epoch == held.epoch) {
      let _ = txn.rollback().await;
      return Ok(());
    }
    match commit_ddl_txn_mutations(
      &self.backend,
      txn,
      vec![CatalogMutation::delete(&key).with_cond(WriteCond::IfPresent)],
      budget,
    )
    .await
    {
      Ok(_) => Ok(()),
      Err(Error::Kv(err)) if is_cas_conflict(&err) => Ok(()),
      Err(err) => Err(err),
    }
  }

  /// Leases one shard through its durable `SYS_DDL_LEASE` row.
  ///
  /// A live lease owned by another process-unique owner is never stolen; an
  /// expired lease is fenced with the current TSO physical millisecond. A
  /// transport failure is surfaced instead of being mistaken for contention,
  /// so a caller cannot silently skip a shard whose state is unknown.
  pub async fn try_lease(
    &self,
    shard: u16,
    budget: TimeoutBudget,
  ) -> Result<Option<ShardLease<'_, B>>> {
    if shard >= self.shard_cnt {
      return Ok(None);
    }
    Ok(
      self
        .try_acquire_lease::<ShardSpec>(shard, budget)
        .await?
        .map(|lease_epoch| ShardLease {
          queue: self,
          shard,
          lease_epoch,
        }),
    )
  }

  /// Whether a shard is locally leased by this core.
  pub fn is_busy(&self, shard: u16) -> bool {
    self.busy.borrow().contains(&shard)
  }

  /// Releases one shard lease after its last job reached a terminal state.
  ///
  /// Without this hand-back the durable row stays live for the whole lease TTL,
  /// so every other compute node would be fenced out of the shard even though
  /// no job is running. A concurrent takeover only succeeds after the read
  /// timestamp, in which case the delete conflicts and the new owner wins.
  pub async fn release(&self, lease: &ShardLease<'_, B>, budget: TimeoutBudget) -> Result<()> {
    self
      .release_lease_record::<ShardSpec>(
        HeldLease {
          queue: lease.queue,
          slot: lease.shard,
          epoch: lease.lease_epoch,
        },
        budget,
      )
      .await
  }
}
