mod advisory;
mod advisory_named;

pub(crate) use advisory::AdvisorySweepKey;

use super::*;
use crate::{ADVISORY_LOCK_LEN, GC_LEASE_LEN, NODE_LEASE_LEN, SUB_LEASE_LEN};

/// One fixed-width coordination lease record sharing the same read, CAS-write,
/// expiry and delete protocol; only the fields and epoch fence differ.
trait LeaseState: Copy {
  /// Encoded fixed-width wire value.
  type Raw: AsRef<[u8]>;

  /// Decodes one stored record.
  fn decode(raw: &[u8]) -> Result<Self>;
  /// Encodes the record into its fixed-width wire value.
  fn encode(&self) -> Self::Raw;
  /// Owner nonce stored in the record.
  fn owner_id(&self) -> LeaseOwnerId;
  /// Monotonic fence generation, or `None` for owner-only leases.
  fn lease_epoch(&self) -> Option<u64> {
    None
  }
  /// Next record for an acquire or takeover of `template`.
  fn acquire_next(current: Option<Self>, template: Self, now_ms: u64, ttl_ms: u64) -> Option<Self>;
  /// Next record for a renewal, or `None` when the caller lost the lease.
  fn renew_next(&self, template: Self, now_ms: u64, ttl_ms: u64) -> Option<Self>;
}

impl LeaseState for GcLease {
  type Raw = [u8; GC_LEASE_LEN];

  fn decode(raw: &[u8]) -> Result<Self> {
    GcLease::decode(raw)
  }

  fn encode(&self) -> Self::Raw {
    GcLease::encode(self)
  }

  fn owner_id(&self) -> LeaseOwnerId {
    self.owner_id
  }

  fn lease_epoch(&self) -> Option<u64> {
    Some(self.lease_epoch)
  }

  fn acquire_next(current: Option<Self>, template: Self, now_ms: u64, ttl_ms: u64) -> Option<Self> {
    let lease_epoch = match current {
      Some(lease) if lease.is_live(now_ms) && lease.owner_id != template.owner_id => {
        return None;
      }
      Some(lease) => lease
        .lease_epoch
        .max(template.lease_epoch)
        .saturating_add(1),
      None => template.lease_epoch.max(1),
    };
    Some(Self {
      owner_id: template.owner_id,
      lease_epoch,
      expire_ts_ms: now_ms.saturating_add(ttl_ms),
    })
  }

  fn renew_next(&self, template: Self, now_ms: u64, ttl_ms: u64) -> Option<Self> {
    if !self.is_live(now_ms)
      || self.owner_id != template.owner_id
      || self.lease_epoch != template.lease_epoch
    {
      return None;
    }
    Some(Self {
      expire_ts_ms: now_ms.saturating_add(ttl_ms),
      ..*self
    })
  }
}

impl LeaseState for NodeLease {
  type Raw = [u8; NODE_LEASE_LEN];

  fn decode(raw: &[u8]) -> Result<Self> {
    NodeLease::decode(raw)
  }

  fn encode(&self) -> Self::Raw {
    NodeLease::encode(self)
  }

  fn owner_id(&self) -> LeaseOwnerId {
    self.owner_id
  }

  fn acquire_next(current: Option<Self>, template: Self, now_ms: u64, ttl_ms: u64) -> Option<Self> {
    if let Some(lease) = current
      && lease.is_live(now_ms)
      && lease.owner_id != template.owner_id
    {
      return None;
    }
    Some(Self {
      node_id: template.node_id,
      owner_id: template.owner_id,
      expire_ts_ms: now_ms.saturating_add(ttl_ms),
      applied_control_ts: template.applied_control_ts,
      oldest_active_start_ts: template.oldest_active_start_ts,
    })
  }

  fn renew_next(&self, template: Self, now_ms: u64, ttl_ms: u64) -> Option<Self> {
    if !self.is_live(now_ms) || self.owner_id != template.owner_id {
      return None;
    }
    Some(Self {
      expire_ts_ms: now_ms.saturating_add(ttl_ms),
      applied_control_ts: self.applied_control_ts.max(template.applied_control_ts),
      oldest_active_start_ts: template.oldest_active_start_ts,
      ..*self
    })
  }
}

impl LeaseState for AdvisoryLock {
  type Raw = [u8; ADVISORY_LOCK_LEN];

  fn decode(raw: &[u8]) -> Result<Self> {
    AdvisoryLock::decode(raw)
  }

  fn encode(&self) -> Self::Raw {
    AdvisoryLock::encode(self)
  }

  fn owner_id(&self) -> LeaseOwnerId {
    self.owner_id
  }

  fn acquire_next(current: Option<Self>, template: Self, now_ms: u64, ttl_ms: u64) -> Option<Self> {
    if let Some(lock) = current
      && lock.is_live(now_ms)
      && lock.owner_id != template.owner_id
    {
      return None;
    }
    Some(Self {
      owner_id: template.owner_id,
      owner_kind: template.owner_kind,
      expire_ts_ms: now_ms.saturating_add(ttl_ms),
      kind: template.kind,
      lock_id: template.lock_id,
    })
  }

  fn renew_next(&self, template: Self, now_ms: u64, ttl_ms: u64) -> Option<Self> {
    if !self.is_live(now_ms) || self.owner_id != template.owner_id {
      return None;
    }
    Some(Self {
      expire_ts_ms: now_ms.saturating_add(ttl_ms),
      ..*self
    })
  }
}

impl LeaseState for SubLease {
  type Raw = [u8; SUB_LEASE_LEN];

  fn decode(raw: &[u8]) -> Result<Self> {
    SubLease::decode(raw)
  }

  fn encode(&self) -> Self::Raw {
    SubLease::encode(self)
  }

  fn owner_id(&self) -> LeaseOwnerId {
    self.owner_id
  }

  fn acquire_next(current: Option<Self>, template: Self, now_ms: u64, ttl_ms: u64) -> Option<Self> {
    if let Some(lease) = current
      && lease.is_live(now_ms)
      && lease.owner_id != template.owner_id
    {
      return None;
    }
    Some(Self {
      owner_id: template.owner_id,
      expire_ts_ms: now_ms.saturating_add(ttl_ms),
      slot_id: template.slot_id,
    })
  }

  fn renew_next(&self, template: Self, now_ms: u64, ttl_ms: u64) -> Option<Self> {
    if !self.is_live(now_ms) || self.owner_id != template.owner_id {
      return None;
    }
    Some(Self {
      expire_ts_ms: now_ms.saturating_add(ttl_ms),
      ..*self
    })
  }
}

struct SsiSafePointReq<'a> {
  lease_key: &'a [u8],
  key: &'a [u8],
  owner_id: LeaseOwnerId,
  lease_epoch: u64,
  safe_ts: u64,
}

impl<B: KvStore> Catalog<B> {
  /// Writes one raw value within `txn` using the precondition implied by `observed`.
  async fn cas_put_observed(
    &self,
    txn: B::Txn,
    key: &[u8],
    observed: Option<&[u8]>,
    next: &[u8],
    budget: TimeoutBudget,
  ) -> Result<bool> {
    let cond = if observed.is_some() {
      WriteCond::IfPresent
    } else {
      WriteCond::IfAbsent
    };
    let mutation_li = vec![CatalogMutation::put(key, next).with_cond(cond)];
    match self.commit_txn(txn, mutation_li, budget).await {
      Ok(_) => Ok(true),
      Err(Error::Kv(err)) if is_cas_conflict(&err) => Ok(false),
      Err(err) => Err(err),
    }
  }

  /// Deletes one raw value within `txn` only when it still exists.
  async fn cas_delete_observed(
    &self,
    txn: B::Txn,
    key: &[u8],
    budget: TimeoutBudget,
  ) -> Result<bool> {
    let mutation_li = vec![CatalogMutation::delete(key).with_cond(WriteCond::IfPresent)];
    match self.commit_txn(txn, mutation_li, budget).await {
      Ok(_) => Ok(true),
      Err(Error::Kv(err)) if is_cas_conflict(&err) => Ok(false),
      Err(err) => Err(err),
    }
  }

  /// Loads one fixed-width coordination lease at the latest committed state.
  async fn lease_get<T: LeaseState>(&self, key: &[u8], budget: TimeoutBudget) -> Result<Option<T>> {
    let raw = self.get_raw(key, budget).await?;
    raw.as_deref().map(T::decode).transpose()
  }

  /// Acquires or takes over one lease with one CAS write.
  async fn lease_acquire<T: LeaseState>(
    &self,
    key: &[u8],
    template: T,
    ttl_ms: u64,
    budget: TimeoutBudget,
  ) -> Result<Option<T>> {
    check_ttl(ttl_ms)?;
    let deadline = budget.effective_deadline_checked()?;
    let txn = self.begin_txn(budget).await?;
    let now_ms = txn.start_ts().physical_ms;
    let current_raw = match txn.get(key, deadline).await {
      Ok(raw) => raw,
      Err(err) => {
        let _ = txn.rollback().await;
        return Err(err.into());
      }
    };
    let current = match current_raw.as_deref().map(T::decode).transpose() {
      Ok(cur) => cur,
      Err(err) => {
        let _ = txn.rollback().await;
        return Err(err);
      }
    };
    let Some(next) = T::acquire_next(current, template, now_ms, ttl_ms) else {
      let _ = txn.rollback().await;
      return Ok(None);
    };
    let next_raw = next.encode();
    if !self
      .cas_put_observed(txn, key, current_raw.as_deref(), next_raw.as_ref(), budget)
      .await?
    {
      return Ok(None);
    }
    Ok(Some(next))
  }

  /// Renews one live lease owned by the caller with one CAS write.
  async fn lease_renew<T: LeaseState>(
    &self,
    key: &[u8],
    template: T,
    ttl_ms: u64,
    budget: TimeoutBudget,
  ) -> Result<Option<T>> {
    check_ttl(ttl_ms)?;
    let deadline = budget.effective_deadline_checked()?;
    let txn = self.begin_txn(budget).await?;
    let now_ms = txn.start_ts().physical_ms;
    let current_raw = match txn.get(key, deadline).await {
      Ok(raw) => raw,
      Err(err) => {
        let _ = txn.rollback().await;
        return Err(err.into());
      }
    };
    let current = match current_raw.as_deref().map(T::decode).transpose() {
      Ok(Some(cur)) => cur,
      Ok(None) => {
        let _ = txn.rollback().await;
        return Ok(None);
      }
      Err(err) => {
        let _ = txn.rollback().await;
        return Err(err);
      }
    };
    let Some(next) = current.renew_next(template, now_ms, ttl_ms) else {
      let _ = txn.rollback().await;
      return Ok(None);
    };
    let next_raw = next.encode();
    if !self
      .cas_put_observed(txn, key, current_raw.as_deref(), next_raw.as_ref(), budget)
      .await?
    {
      return Ok(None);
    }
    Ok(Some(next))
  }

  /// Releases one lease matching `owner_id` and optional epoch fence.
  async fn lease_release<T: LeaseState>(
    &self,
    key: &[u8],
    owner_id: LeaseOwnerId,
    lease_epoch: Option<u64>,
    budget: TimeoutBudget,
  ) -> Result<bool> {
    let deadline = budget.effective_deadline_checked()?;
    let txn = self.begin_txn(budget).await?;
    let current_raw = match txn.get(key, deadline).await {
      Ok(raw) => raw,
      Err(err) => {
        let _ = txn.rollback().await;
        return Err(err.into());
      }
    };
    let current = match current_raw.as_deref().map(T::decode).transpose() {
      Ok(Some(cur)) => cur,
      Ok(None) => {
        let _ = txn.rollback().await;
        return Ok(false);
      }
      Err(err) => {
        let _ = txn.rollback().await;
        return Err(err);
      }
    };
    if current.owner_id() != owner_id
      || lease_epoch.is_some_and(|epoch| current.lease_epoch() != Some(epoch))
    {
      let _ = txn.rollback().await;
      return Ok(false);
    }
    self.cas_delete_observed(txn, key, budget).await
  }

  /// Loads one per-keyspace GC coordinator lease.
  pub async fn get_gc_lease(
    &self,
    keyspace_id: u32,
    budget: TimeoutBudget,
  ) -> Result<Option<GcLease>> {
    self.lease_get(&gc_lease_key(keyspace_id), budget).await
  }

  /// Acquires or takes over one GC lease using the TSO physical clock.
  ///
  /// A live lease owned by another process-unique nonce is never stolen; an
  /// expired lease is taken over with a strictly higher generation.
  pub async fn acquire_gc_lease(
    &self,
    keyspace_id: u32,
    owner_id: LeaseOwnerId,
    lease_epoch: u64,
    ttl_ms: u64,
    budget: TimeoutBudget,
  ) -> Result<Option<GcLease>> {
    self
      .lease_acquire(
        &gc_lease_key(keyspace_id),
        GcLease {
          owner_id,
          lease_epoch,
          expire_ts_ms: 0,
        },
        ttl_ms,
        budget,
      )
      .await
  }

  /// Renews one live GC lease owned by `owner_id`.
  pub async fn renew_gc_lease(
    &self,
    keyspace_id: u32,
    owner_id: LeaseOwnerId,
    lease_epoch: u64,
    ttl_ms: u64,
    budget: TimeoutBudget,
  ) -> Result<Option<GcLease>> {
    self
      .lease_renew(
        &gc_lease_key(keyspace_id),
        GcLease {
          owner_id,
          lease_epoch,
          expire_ts_ms: 0,
        },
        ttl_ms,
        budget,
      )
      .await
  }

  /// Releases one GC lease owned by `owner_id`.
  pub async fn release_gc_lease(
    &self,
    keyspace_id: u32,
    owner_id: LeaseOwnerId,
    lease_epoch: u64,
    budget: TimeoutBudget,
  ) -> Result<bool> {
    self
      .lease_release::<GcLease>(
        &gc_lease_key(keyspace_id),
        owner_id,
        Some(lease_epoch),
        budget,
      )
      .await
  }

  /// Reads the durable SSI GC safe point of one keyspace, or zero when no GC
  /// round has published a proven deletion boundary yet.
  pub async fn get_ssi_safe_point(&self, keyspace_id: u32, budget: TimeoutBudget) -> Result<u64> {
    let raw = self
      .get_raw(&GcLease::ssi_safe_point_key(keyspace_id), budget)
      .await?;
    raw
      .as_deref()
      .map(GcLease::decode_counter)
      .transpose()
      .map(|value| value.unwrap_or(0))
  }

  /// Publishes one monotonic SSI GC safe point fenced by the live GC lease.
  ///
  /// Returns the committed safe point when the caller still owns the live
  /// lease generation, or `None` when the fence or the CAS lost.
  pub async fn publish_ssi_safe_point(
    &self,
    keyspace_id: u32,
    owner_id: LeaseOwnerId,
    lease_epoch: u64,
    safe_ts: u64,
    budget: TimeoutBudget,
  ) -> Result<Option<u64>> {
    if safe_ts == 0 {
      return Ok(None);
    }
    let lease_key = gc_lease_key(keyspace_id);
    let key = GcLease::ssi_safe_point_key(keyspace_id);
    let deadline = budget.effective_deadline_checked()?;
    // Hold a shared lock in a guard transaction so the lease cannot change
    // while the working transaction reads and commits on one snapshot.
    let mut guard_txn = self.begin_txn(budget).await?;
    if let Err(err) = guard_txn
      .lock_keys(
        &[&lease_key],
        LockMode::Shared,
        LockWaitPolicy::NoWait,
        deadline,
      )
      .await
    {
      let _ = guard_txn.rollback().await;
      if is_cas_conflict(&err) {
        return Ok(None);
      }
      return Err(err.into());
    }
    let res = self
      .publish_ssi_safe_point_locked(
        SsiSafePointReq {
          lease_key: &lease_key,
          key: &key,
          owner_id,
          lease_epoch,
          safe_ts,
        },
        budget,
      )
      .await;
    let _ = guard_txn.rollback().await;
    res
  }

  /// Publishes one SSI safe point while the caller holds a shared lease lock.
  async fn publish_ssi_safe_point_locked(
    &self,
    req: SsiSafePointReq<'_>,
    budget: TimeoutBudget,
  ) -> Result<Option<u64>> {
    let deadline = budget.effective_deadline_checked()?;
    let txn = self.begin_txn(budget).await?;
    let now_ms = txn.start_ts().physical_ms;
    let lease_valid = match txn
      .get(req.lease_key, deadline)
      .await
      .map_err(Error::from)
      .and_then(|raw| raw.as_deref().map(GcLease::decode).transpose())
    {
      Ok(Some(lease)) => {
        lease.is_live(now_ms)
          && lease.owner_id == req.owner_id
          && lease.lease_epoch == req.lease_epoch
      }
      Ok(None) => false,
      Err(err) => {
        let _ = txn.rollback().await;
        return Err(err);
      }
    };
    if !lease_valid {
      let _ = txn.rollback().await;
      return Ok(None);
    }
    let (current_raw, current) = match txn.get(req.key, deadline).await {
      Ok(raw) => match raw.as_deref().map(GcLease::decode_counter).transpose() {
        Ok(val) => (raw, val.unwrap_or(0)),
        Err(err) => {
          let _ = txn.rollback().await;
          return Err(err);
        }
      },
      Err(err) => {
        let _ = txn.rollback().await;
        return Err(err.into());
      }
    };
    if req.safe_ts <= current {
      let _ = txn.rollback().await;
      return Ok(Some(current));
    }
    let encoded = GcLease::encode_counter(req.safe_ts);
    Ok(
      self
        .cas_put_observed(txn, req.key, current_raw.as_deref(), &encoded, budget)
        .await?
        .then_some(req.safe_ts),
    )
  }

  /// Advances and returns the incarnation generation of one compute node.
  pub async fn bump_node_generation(&self, node_id: u64, budget: TimeoutBudget) -> Result<u64> {
    let key = GcLease::node_generation_key(node_id);
    for _ in 0..UPDATE_CONFLICT_RETRY_MAX {
      let deadline = budget.effective_deadline_checked()?;
      let txn = self.begin_txn(budget).await?;
      let raw = match txn.get(&key, deadline).await {
        Ok(raw) => raw,
        Err(err) => {
          let _ = txn.rollback().await;
          return Err(err.into());
        }
      };
      let current = match raw.as_deref().map(GcLease::decode_counter).transpose() {
        Ok(val) => val.unwrap_or(0),
        Err(err) => {
          let _ = txn.rollback().await;
          return Err(err);
        }
      };
      let next = current.saturating_add(1);
      let encoded = GcLease::encode_counter(next);
      if self
        .cas_put_observed(txn, &key, raw.as_deref(), &encoded, budget)
        .await?
      {
        return Ok(next);
      }
    }
    Err(KvErr::Conflict.into())
  }

  /// Reads the incarnation generation of one compute node at `ts`.
  pub async fn get_node_generation_at(
    &self,
    node_id: u64,
    ts: u64,
    budget: TimeoutBudget,
  ) -> Result<u64> {
    let raw = self
      .get_at(&GcLease::node_generation_key(node_id), ts, budget)
      .await?;
    raw
      .as_deref()
      .map(GcLease::decode_counter)
      .transpose()
      .map(|value| value.unwrap_or(0))
  }

  /// Loads one compute node lease.
  pub async fn get_node_lease(
    &self,
    node_id: u64,
    budget: TimeoutBudget,
  ) -> Result<Option<NodeLease>> {
    self.lease_get(&node_lease_key(node_id), budget).await
  }

  /// Lists every live-or-stale compute node lease at the latest committed state.
  pub async fn list_node_lease_li(&self, budget: TimeoutBudget) -> Result<Vec<NodeLease>> {
    self.list_node_lease_li_opt(None, budget).await
  }

  /// Lists every live-or-stale compute node lease at an existing snapshot.
  pub async fn list_node_lease_li_at(
    &self,
    ts: u64,
    budget: TimeoutBudget,
  ) -> Result<Vec<NodeLease>> {
    self.list_node_lease_li_opt(Some(ts), budget).await
  }

  async fn list_node_lease_li_opt(
    &self,
    ts: Option<u64>,
    budget: TimeoutBudget,
  ) -> Result<Vec<NodeLease>> {
    let begin = node_lease_prefix();
    let end = prefix_end(&begin).ok_or(Error::CorruptKey)?;
    let mut lease_li = Vec::new();
    let mut cursor = begin;
    loop {
      let (pair_li, next) = self
        .scan_page_opt(cursor, end.clone(), ts, CATALOG_SCAN_PAGE_ROW_MAX, budget)
        .await?;
      for (_, raw) in pair_li {
        lease_li.push(NodeLease::decode(&raw)?);
      }
      let Some(next) = next else {
        break;
      };
      cursor = next;
      if let Some(kind) = budget.expired_kind_now() {
        return Err(timeout_err(kind));
      }
      hio_exec::maybe_yield().await;
    }
    Ok(lease_li)
  }

  /// Acquires or takes over one compute node heartbeat.
  pub async fn acquire_node_lease(
    &self,
    template: NodeLease,
    ttl_ms: u64,
    budget: TimeoutBudget,
  ) -> Result<Option<NodeLease>> {
    self
      .lease_acquire(
        &node_lease_key(template.node_id.get()),
        template,
        ttl_ms,
        budget,
      )
      .await
  }

  /// Renews one compute node heartbeat owned by `owner_id`.
  pub async fn renew_node_lease(
    &self,
    template: NodeLease,
    ttl_ms: u64,
    budget: TimeoutBudget,
  ) -> Result<Option<NodeLease>> {
    self
      .lease_renew(
        &node_lease_key(template.node_id.get()),
        template,
        ttl_ms,
        budget,
      )
      .await
  }

  /// Atomically acquires, takes over an expired row, or renews one compute
  /// node heartbeat in one TSO, one snapshot read, and one CAS write.
  ///
  /// A live lease owned by a different `owner_id` is rejected with `Ok(None)`.
  /// Same-owner updates preserve monotonic `applied_control_ts` even after the
  /// previous lease row expired.
  pub async fn upsert_node_lease(
    &self,
    template: NodeLease,
    ttl_ms: u64,
    budget: TimeoutBudget,
  ) -> Result<Option<NodeLease>> {
    check_ttl(ttl_ms)?;
    let deadline = budget.effective_deadline_checked()?;
    let key = node_lease_key(template.node_id.get());
    let txn = self.begin_txn(budget).await?;
    let now_ms = txn.start_ts().physical_ms;
    let current_raw = match txn.get(&key, deadline).await {
      Ok(raw) => raw,
      Err(err) => {
        let _ = txn.rollback().await;
        return Err(err.into());
      }
    };
    let current = match current_raw.as_deref().map(NodeLease::decode).transpose() {
      Ok(cur) => cur,
      Err(err) => {
        let _ = txn.rollback().await;
        return Err(err);
      }
    };
    let next = match current {
      Some(lease) if lease.is_live(now_ms) && lease.owner_id != template.owner_id => {
        let _ = txn.rollback().await;
        return Ok(None);
      }
      Some(lease) if lease.owner_id == template.owner_id => NodeLease {
        node_id: template.node_id,
        owner_id: template.owner_id,
        expire_ts_ms: now_ms.saturating_add(ttl_ms),
        applied_control_ts: lease.applied_control_ts.max(template.applied_control_ts),
        oldest_active_start_ts: template.oldest_active_start_ts,
      },
      _ => NodeLease {
        node_id: template.node_id,
        owner_id: template.owner_id,
        expire_ts_ms: now_ms.saturating_add(ttl_ms),
        applied_control_ts: template.applied_control_ts,
        oldest_active_start_ts: template.oldest_active_start_ts,
      },
    };
    let next_raw = next.encode();
    if !self
      .cas_put_observed(txn, &key, current_raw.as_deref(), &next_raw, budget)
      .await?
    {
      return Ok(None);
    }
    Ok(Some(next))
  }

  /// Releases one compute node heartbeat owned by `owner_id`.
  pub async fn release_node_lease(
    &self,
    node_id: u64,
    owner_id: LeaseOwnerId,
    budget: TimeoutBudget,
  ) -> Result<bool> {
    self
      .lease_release::<NodeLease>(&node_lease_key(node_id), owner_id, None, budget)
      .await
  }
}
