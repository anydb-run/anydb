//! Distributed shard lease acquisition and lookup.

use core::ptr::eq;
use std::time::Instant;

use anydb_base::{TimeoutBudget, tso_physical_ms};
use anydb_catalog::{DdlLease, is_cas_conflict};
use anydb_kv::{GetReq, KvClient, MutationEntry, ReadMode};
use anydb_kv_proto::kvrpcpb::Assertion;

use super::{DdlQueue, ShardLease, commit_mutation_li_at};
use crate::error::{Error, Result};

/// Locally marks one shard busy for the lifetime of an acquisition attempt.
///
/// The marker is inserted before the durable lease round trip, so a future
/// cancelled inside that await must still clear it. Disarming the guard on a
/// successful acquisition hands the marker over to [`ShardLease`], whose own
/// `Drop` clears it when the job leaves the shard.
struct BusyGuard<'a, B: KvClient> {
  queue: &'a DdlQueue<B>,
  shard: u16,
  armed: bool,
}

impl<'a, B: KvClient> BusyGuard<'a, B> {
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

impl<B: KvClient> Drop for BusyGuard<'_, B> {
  fn drop(&mut self) {
    if self.armed {
      self.queue.busy.borrow_mut().remove(&self.shard);
    }
  }
}

impl<B: KvClient> DdlQueue<B> {
  /// Reads the durable lease row of one shard at `ts`.
  pub(super) async fn read_lease(
    &self,
    shard: u16,
    ts: u64,
    budget: TimeoutBudget,
  ) -> Result<Option<DdlLease>> {
    let key = anydb_catalog::ddl_shard_lease_key(shard);
    let raw = self
      .backend
      .get(GetReq {
        key_li: vec![key],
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
    Ok(raw.as_deref().map(DdlLease::decode).transpose()?)
  }

  /// Builds the same-transaction fence of one held shard lease at `ts`.
  ///
  /// The caller must read every other key of the transaction at the same
  /// `ts`, then append these mutations to the same batch. A takeover that
  /// committed before `ts` is rejected here by the owner/epoch check, and one
  /// that commits between the read and the commit conflicts on the lease row,
  /// so a stolen shard can never publish a stale write. `renew` also extends
  /// an almost expired lease inside the commit instead of only locking it.
  pub(super) async fn lease_fence_mutation_li(
    &self,
    lease: &ShardLease<'_, B>,
    ts: u64,
    renew: bool,
    budget: TimeoutBudget,
  ) -> Result<Vec<MutationEntry>> {
    if !eq(lease.queue, self) {
      return Err(Error::LeaseLost);
    }
    let now_ms = tso_physical_ms(ts);
    let Some(current) = self.read_lease(lease.shard, ts, budget).await? else {
      return Err(Error::LeaseLost);
    };
    if current.owner_id != self.owner_id || current.lease_epoch != lease.lease_epoch {
      return Err(Error::LeaseLost);
    }
    let key = anydb_catalog::ddl_shard_lease_key(lease.shard);
    if renew && current.expire_ts_ms.saturating_sub(now_ms) <= self.lease_ttl_ms / 2 {
      let next = DdlLease {
        expire_ts_ms: now_ms.saturating_add(self.lease_ttl_ms),
        ..current
      };
      return Ok(vec![
        MutationEntry::put(&key, &next.encode()).with_assertion(Assertion::Exist),
      ]);
    }
    Ok(vec![
      MutationEntry::lock(&key).with_assertion(Assertion::Exist),
    ])
  }

  /// Leases one shard through its durable `SYS_DDL_LEASE` row.
  ///
  /// A live lease owned by another process-unique owner is never stolen; an
  /// expired lease is fenced with the current PD TSO physical millisecond. A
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
    let key = anydb_catalog::ddl_shard_lease_key(lease.shard);
    let ts = self.backend.tso().await?;
    let Some(current) = self.read_lease(lease.shard, ts, budget).await? else {
      return Ok(());
    };
    if current.owner_id != self.owner_id || current.lease_epoch != lease.lease_epoch {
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

  /// Installs or renews the durable shard lease and returns its epoch.
  async fn acquire_shard_lease(&self, shard: u16, budget: TimeoutBudget) -> Result<Option<u64>> {
    let key = anydb_catalog::ddl_shard_lease_key(shard);
    let ts = self.backend.tso().await?;
    let now_ms = tso_physical_ms(ts);
    let current = self
      .backend
      .get(GetReq {
        key_li: vec![key.clone()],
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
    let observed = current.as_deref().map(DdlLease::decode).transpose()?;
    if let Some(lease) = observed
      && lease.is_live(now_ms)
      && lease.owner_id != self.owner_id
    {
      return Ok(None);
    }
    let next = DdlLease {
      owner_id: self.owner_id,
      lease_epoch: observed.map_or(1, |lease| lease.lease_epoch.saturating_add(1)),
      expire_ts_ms: now_ms.saturating_add(self.lease_ttl_ms),
      job_id: 0,
    };
    let assertion = if current.is_some() {
      Assertion::Exist
    } else {
      Assertion::NotExist
    };
    match commit_mutation_li_at(
      &self.backend,
      vec![MutationEntry::put(&key, &next.encode()).with_assertion(assertion)],
      ts,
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
