//! Distributed shard lease acquisition and lookup.

use core::ptr::eq;

use anydb_base::{TimeoutBudget, tso_physical_ms};
use anydb_catalog::{CatalogMutation, DdlLease, ddl_shard_lease_key, is_cas_conflict};
use anydb_spi_kv::{KvStore, KvTxn, WriteCond};
use anydb_spi_type::DeadlineMs;

use super::{DdlQueue, ShardLease};
use crate::error::{
  Error, Result, budget_deadline, commit_ddl_txn_mutations, hlc_to_tso_u64,
};

/// Locally marks one shard busy for the lifetime of an acquisition attempt.
///
/// The marker is inserted before the durable lease round trip, so a future
/// cancelled inside that await must still clear it. Disarming the guard on a
/// successful acquisition hands the marker over to [`ShardLease`], whose own
/// `Drop` clears it when the job leaves the shard.
struct BusyGuard<'a, B: KvStore> {
  queue: &'a DdlQueue<B>,
  shard: u16,
  armed: bool,
}

impl<'a, B: KvStore> BusyGuard<'a, B> {
  /// Marks `shard` busy, or returns `None` when another local job owns it.
  fn acquire(queue: &'a DdlQueue<B>, shard: u16) -> Option<Self> {
    queue.busy.borrow_mut().insert(shard).then(|| Self {
      queue,
      shard,
      armed: true,
    })
  }

  /// Keeps the marker owned by the caller instead of clearing it on drop.
  fn disarm(mut self) {
    self.armed = false;
  }
}

impl<B: KvStore> Drop for BusyGuard<'_, B> {
  fn drop(&mut self) {
    if self.armed {
      self.queue.busy.borrow_mut().remove(&self.shard);
    }
  }
}

impl<B: KvStore> DdlQueue<B> {
  /// Reads the durable lease row of one shard inside `txn`.
  pub(super) async fn read_lease_in_txn(
    &self,
    txn: &B::Txn,
    shard: u16,
    deadline: Option<DeadlineMs>,
  ) -> Result<Option<DdlLease>> {
    let key = ddl_shard_lease_key(shard);
    let raw = txn.get(&key, deadline).await?;
    Ok(raw.as_deref().map(DdlLease::decode).transpose()?)
  }

  /// Builds the same-transaction fence of one held shard lease inside `txn`.
  ///
  /// The caller must read every other key of the transaction through `txn`,
  /// then append these mutations to the same commit batch. A takeover that
  /// committed before `ts` is rejected here by the owner/epoch check, and one
  /// that commits between the read and the commit conflicts on the lease row,
  /// so a stolen shard can never publish a stale write. `renew` also extends
  /// an almost expired lease inside the commit instead of only locking it.
  pub(super) async fn lease_fence_mutation_li(
    &self,
    lease: &ShardLease<'_, B>,
    txn: &B::Txn,
    ts: u64,
    renew: bool,
    budget: TimeoutBudget,
  ) -> Result<Vec<CatalogMutation>> {
    if !eq(lease.queue, self) {
      return Err(Error::LeaseLost);
    }
    let deadline = budget_deadline(budget)?;
    let now_ms = tso_physical_ms(ts);
    let Some(current) = self.read_lease_in_txn(txn, lease.shard, deadline).await? else {
      return Err(Error::LeaseLost);
    };
    if current.owner_id != self.owner_id || current.lease_epoch != lease.lease_epoch {
      return Err(Error::LeaseLost);
    }
    let key = ddl_shard_lease_key(lease.shard);
    if renew && current.expire_ts_ms.saturating_sub(now_ms) <= self.lease_ttl_ms / 2 {
      let next = DdlLease {
        expire_ts_ms: now_ms.saturating_add(self.lease_ttl_ms),
        ..current
      };
      return Ok(vec![
        CatalogMutation::put(&key, &next.encode()).with_cond(WriteCond::IfPresent),
      ]);
    }
    Ok(vec![
      CatalogMutation::lock(&key).with_cond(WriteCond::IfPresent),
    ])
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
    let Some(guard) = BusyGuard::acquire(self, shard) else {
      return Ok(None);
    };
    match self.acquire_shard_lease(shard, budget).await? {
      Some(lease_epoch) => {
        guard.disarm();
        Ok(Some(ShardLease {
          queue: self,
          shard,
          lease_epoch,
        }))
      }
      None => Ok(None),
    }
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
    if !eq(lease.queue, self) {
      return Err(Error::LeaseLost);
    }
    let key = ddl_shard_lease_key(lease.shard);
    let deadline = budget_deadline(budget)?;
    let txn = self.backend.begin(deadline).await?;
    let current = match self.read_lease_in_txn(&txn, lease.shard, deadline).await {
      Ok(val) => val,
      Err(err) => {
        let _ = txn.rollback().await;
        return Err(err);
      }
    };
    let Some(current) = current else {
      let _ = txn.rollback().await;
      return Ok(());
    };
    if current.owner_id != self.owner_id || current.lease_epoch != lease.lease_epoch {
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

  /// Installs or renews the durable shard lease and returns its epoch.
  async fn acquire_shard_lease(&self, shard: u16, budget: TimeoutBudget) -> Result<Option<u64>> {
    let key = ddl_shard_lease_key(shard);
    let deadline = budget_deadline(budget)?;
    let txn = self.backend.begin(deadline).await?;
    let ts = match hlc_to_tso_u64(txn.start_ts()) {
      Ok(ts) => ts,
      Err(err) => {
        let _ = txn.rollback().await;
        return Err(err);
      }
    };
    let now_ms = tso_physical_ms(ts);
    let observed = match self.read_lease_in_txn(&txn, shard, deadline).await {
      Ok(val) => val,
      Err(err) => {
        let _ = txn.rollback().await;
        return Err(err);
      }
    };
    if let Some(lease) = observed
      && lease.is_live(now_ms)
      && lease.owner_id != self.owner_id
    {
      let _ = txn.rollback().await;
      return Ok(None);
    }
    let next = DdlLease {
      owner_id: self.owner_id,
      lease_epoch: observed.map_or(1, |lease| lease.lease_epoch.saturating_add(1)),
      expire_ts_ms: now_ms.saturating_add(self.lease_ttl_ms),
      job_id: 0,
    };
    let cond = if observed.is_some() {
      WriteCond::IfPresent
    } else {
      WriteCond::IfAbsent
    };
    match commit_ddl_txn_mutations(
      &self.backend,
      txn,
      vec![CatalogMutation::put(&key, &next.encode()).with_cond(cond)],
      budget,
    )
    .await
    {
      Ok(_) => Ok(Some(next.lease_epoch)),
      Err(Error::Kv(err)) if is_cas_conflict(&err) => Ok(None),
      Err(err) => Err(err),
    }
  }
}
