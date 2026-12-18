//! Distributed coordination leases.

use anydb_base::{NodeId, next_key};

use super::*;

impl<B: KvClient> Catalog<B> {
  /// Writes one raw value with the assertion implied by `observed`.
  ///
  /// The caller already read `observed` at `start_ts`, so the commit performs
  /// exactly one write and never repeats the snapshot read.
  async fn cas_put_observed(
    &self,
    start_ts: u64,
    key: &[u8],
    observed: Option<&[u8]>,
    next: &[u8],
    budget: TimeoutBudget,
  ) -> Result<bool> {
    let assertion = if observed.is_some() {
      Assertion::Exist
    } else {
      Assertion::NotExist
    };
    let mutation_li = vec![MutationEntry::put(key, next).with_assertion(assertion)];
    match self.mutate_at(start_ts, mutation_li, key, budget).await {
      Ok(_) => Ok(true),
      Err(Error::Kv(err)) if is_cas_conflict(&err) => Ok(false),
      Err(err) => Err(err),
    }
  }

  /// Deletes one raw value at `start_ts` only when it still exists.
  ///
  /// Every caller already matched the decoded value against its own identity,
  /// so the `Exist` assertion alone fences a concurrent update or takeover.
  async fn cas_delete_observed(
    &self,
    start_ts: u64,
    key: &[u8],
    budget: TimeoutBudget,
  ) -> Result<bool> {
    let mutation_li = vec![MutationEntry::delete(key).with_assertion(Assertion::Exist)];
    match self.mutate_at(start_ts, mutation_li, key, budget).await {
      Ok(_) => Ok(true),
      Err(Error::Kv(err)) if is_cas_conflict(&err) => Ok(false),
      Err(err) => Err(err),
    }
  }

  /// Loads one per-keyspace GC coordinator lease.
  pub async fn get_gc_lease(
    &self,
    keyspace_id: u32,
    budget: TimeoutBudget,
  ) -> Result<Option<GcLease>> {
    let raw = self.get_raw(&gc_lease_key(keyspace_id), budget).await?;
    raw.map(|raw| GcLease::decode(&raw)).transpose()
  }

  /// Acquires or takes over one GC lease using the PD TSO physical clock.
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
    check_ttl(ttl_ms)?;
    let start_ts = self.backend.tso().await?;
    let now_ms = tso_physical_ms(start_ts);
    let key = gc_lease_key(keyspace_id);
    let current_raw = self.get_at(&key, start_ts, budget).await?;
    let current = current_raw.as_deref().map(GcLease::decode).transpose()?;
    let next_epoch = match current {
      Some(lease) if lease.is_live(now_ms) && lease.owner_id != owner_id => return Ok(None),
      Some(lease) => lease.lease_epoch.max(lease_epoch).saturating_add(1),
      None => lease_epoch.max(1),
    };
    let next = GcLease {
      owner_id,
      lease_epoch: next_epoch,
      expire_ts_ms: now_ms.saturating_add(ttl_ms),
    };
    if !self
      .cas_put_observed(
        start_ts,
        &key,
        current_raw.as_deref(),
        &next.encode(),
        budget,
      )
      .await?
    {
      return Ok(None);
    }
    Ok(Some(next))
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
    check_ttl(ttl_ms)?;
    let start_ts = self.backend.tso().await?;
    let now_ms = tso_physical_ms(start_ts);
    let key = gc_lease_key(keyspace_id);
    let current_raw = self.get_at(&key, start_ts, budget).await?;
    let Some(current) = current_raw.as_deref().map(GcLease::decode).transpose()? else {
      return Ok(None);
    };
    if !current.is_live(now_ms)
      || current.owner_id != owner_id
      || current.lease_epoch != lease_epoch
    {
      return Ok(None);
    }
    let next = GcLease {
      expire_ts_ms: now_ms.saturating_add(ttl_ms),
      ..current
    };
    if !self
      .cas_put_observed(
        start_ts,
        &key,
        current_raw.as_deref(),
        &next.encode(),
        budget,
      )
      .await?
    {
      return Ok(None);
    }
    Ok(Some(next))
  }

  /// Releases one GC lease owned by `owner_id`.
  pub async fn release_gc_lease(
    &self,
    keyspace_id: u32,
    owner_id: LeaseOwnerId,
    lease_epoch: u64,
    budget: TimeoutBudget,
  ) -> Result<bool> {
    let start_ts = self.backend.tso().await?;
    let key = gc_lease_key(keyspace_id);
    let current_raw = self.get_at(&key, start_ts, budget).await?;
    let Some(current) = current_raw.as_deref().map(GcLease::decode).transpose()? else {
      return Ok(false);
    };
    if current.owner_id != owner_id || current.lease_epoch != lease_epoch {
      return Ok(false);
    }
    self.cas_delete_observed(start_ts, &key, budget).await
  }

  /// Loads one compute node lease.
  pub async fn get_node_lease(
    &self,
    node_id: u64,
    budget: TimeoutBudget,
  ) -> Result<Option<NodeLease>> {
    let raw = self.get_raw(&node_lease_key(node_id), budget).await?;
    raw.map(|raw| NodeLease::decode(&raw)).transpose()
  }

  /// Lists every live-or-stale compute node lease.
  pub async fn list_node_lease_li(&self, budget: TimeoutBudget) -> Result<Vec<NodeLease>> {
    let begin = node_lease_prefix();
    let end = strinc(&begin).ok_or(Error::CorruptKey)?;
    let pair_li = self.scan_raw(begin, end, budget).await?;
    let mut lease_li = Vec::with_capacity(pair_li.len());
    for (_, raw) in pair_li {
      lease_li.push(NodeLease::decode(&raw)?);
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
    check_ttl(ttl_ms)?;
    let node_id = template.node_id.get();
    let owner_id = template.owner_id;
    let applied_schema_ver = template.applied_schema_ver;
    let oldest_active_start_ts = template.oldest_active_start_ts;
    let start_ts = self.backend.tso().await?;
    let now_ms = tso_physical_ms(start_ts);
    let key = node_lease_key(node_id);
    let current_raw = self.get_at(&key, start_ts, budget).await?;
    let current = current_raw.as_deref().map(NodeLease::decode).transpose()?;
    if let Some(lease) = current
      && lease.is_live(now_ms)
      && lease.owner_id != owner_id
    {
      return Ok(None);
    }
    let next = NodeLease {
      node_id: NodeId::new(node_id).ok_or(Error::CorruptValue)?,
      owner_id,
      expire_ts_ms: now_ms.saturating_add(ttl_ms),
      applied_schema_ver,
      oldest_active_start_ts,
    };
    if !self
      .cas_put_observed(
        start_ts,
        &key,
        current_raw.as_deref(),
        &next.encode(),
        budget,
      )
      .await?
    {
      return Ok(None);
    }
    Ok(Some(next))
  }

  /// Renews one compute node heartbeat owned by `owner_id`.
  pub async fn renew_node_lease(
    &self,
    template: NodeLease,
    ttl_ms: u64,
    budget: TimeoutBudget,
  ) -> Result<Option<NodeLease>> {
    check_ttl(ttl_ms)?;
    let node_id = template.node_id.get();
    let owner_id = template.owner_id;
    let applied_schema_ver = template.applied_schema_ver;
    let oldest_active_start_ts = template.oldest_active_start_ts;
    let start_ts = self.backend.tso().await?;
    let now_ms = tso_physical_ms(start_ts);
    let key = node_lease_key(node_id);
    let current_raw = self.get_at(&key, start_ts, budget).await?;
    let Some(current) = current_raw.as_deref().map(NodeLease::decode).transpose()? else {
      return Ok(None);
    };
    if !current.is_live(now_ms) || current.owner_id != owner_id {
      return Ok(None);
    }
    let next = NodeLease {
      expire_ts_ms: now_ms.saturating_add(ttl_ms),
      applied_schema_ver,
      oldest_active_start_ts,
      ..current
    };
    if !self
      .cas_put_observed(
        start_ts,
        &key,
        current_raw.as_deref(),
        &next.encode(),
        budget,
      )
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
    let start_ts = self.backend.tso().await?;
    let key = node_lease_key(node_id);
    let current_raw = self.get_at(&key, start_ts, budget).await?;
    let Some(current) = current_raw.as_deref().map(NodeLease::decode).transpose()? else {
      return Ok(false);
    };
    if current.owner_id != owner_id {
      return Ok(false);
    }
    self.cas_delete_observed(start_ts, &key, budget).await
  }

  /// Loads one online DDL shard lease.
  pub async fn get_ddl_shard_lease(
    &self,
    shard: u16,
    budget: TimeoutBudget,
  ) -> Result<Option<DdlLease>> {
    let raw = self.get_raw(&ddl_shard_lease_key(shard), budget).await?;
    raw.map(|raw| DdlLease::decode(&raw)).transpose()
  }

  /// Acquires or takes over one online DDL shard lease.
  pub async fn acquire_ddl_shard_lease(
    &self,
    shard: u16,
    template: DdlLease,
    ttl_ms: u64,
    budget: TimeoutBudget,
  ) -> Result<Option<DdlLease>> {
    check_ttl(ttl_ms)?;
    let owner_id = template.owner_id;
    let job_id = template.job_id;
    let start_ts = self.backend.tso().await?;
    let now_ms = tso_physical_ms(start_ts);
    let key = ddl_shard_lease_key(shard);
    let current_raw = self.get_at(&key, start_ts, budget).await?;
    let current = current_raw.as_deref().map(DdlLease::decode).transpose()?;
    let next_epoch = match current {
      Some(lease) if lease.is_live(now_ms) && lease.owner_id != owner_id => return Ok(None),
      Some(lease) => lease
        .lease_epoch
        .max(template.lease_epoch)
        .saturating_add(1),
      None => template.lease_epoch.max(1),
    };
    let next = DdlLease {
      owner_id,
      lease_epoch: next_epoch,
      expire_ts_ms: now_ms.saturating_add(ttl_ms),
      job_id,
    };
    if !self
      .cas_put_observed(
        start_ts,
        &key,
        current_raw.as_deref(),
        &next.encode(),
        budget,
      )
      .await?
    {
      return Ok(None);
    }
    Ok(Some(next))
  }

  /// Renews one online DDL shard lease held by `template`.
  pub async fn renew_ddl_shard_lease(
    &self,
    shard: u16,
    template: DdlLease,
    ttl_ms: u64,
    budget: TimeoutBudget,
  ) -> Result<Option<DdlLease>> {
    check_ttl(ttl_ms)?;
    let start_ts = self.backend.tso().await?;
    let now_ms = tso_physical_ms(start_ts);
    let key = ddl_shard_lease_key(shard);
    let current_raw = self.get_at(&key, start_ts, budget).await?;
    let Some(current) = current_raw.as_deref().map(DdlLease::decode).transpose()? else {
      return Ok(None);
    };
    if !current.is_live(now_ms)
      || current.owner_id != template.owner_id
      || current.lease_epoch != template.lease_epoch
    {
      return Ok(None);
    }
    let next = DdlLease {
      expire_ts_ms: now_ms.saturating_add(ttl_ms),
      job_id: template.job_id,
      ..current
    };
    if !self
      .cas_put_observed(
        start_ts,
        &key,
        current_raw.as_deref(),
        &next.encode(),
        budget,
      )
      .await?
    {
      return Ok(None);
    }
    Ok(Some(next))
  }

  /// Releases one online DDL shard lease held by `owner_id` at `lease_epoch`.
  pub async fn release_ddl_shard_lease(
    &self,
    shard: u16,
    owner_id: LeaseOwnerId,
    lease_epoch: u64,
    budget: TimeoutBudget,
  ) -> Result<bool> {
    let start_ts = self.backend.tso().await?;
    let key = ddl_shard_lease_key(shard);
    let current_raw = self.get_at(&key, start_ts, budget).await?;
    let Some(current) = current_raw.as_deref().map(DdlLease::decode).transpose()? else {
      return Ok(false);
    };
    if current.owner_id != owner_id || current.lease_epoch != lease_epoch {
      return Ok(false);
    }
    self.cas_delete_observed(start_ts, &key, budget).await
  }

  /// Loads one advisory lock lease.
  pub async fn get_advisory_lock(
    &self,
    org_id: u64,
    db_id: u64,
    id: AdvisoryLockId,
    budget: TimeoutBudget,
  ) -> Result<Option<AdvisoryLock>> {
    let raw = self
      .get_raw(&advisory_lock_key(org_id, db_id, id), budget)
      .await?;
    raw.map(|raw| AdvisoryLock::decode(&raw)).transpose()
  }

  /// Lists every advisory lock of one database.
  pub async fn list_advisory_lock_li(
    &self,
    org_id: u64,
    db_id: u64,
    budget: TimeoutBudget,
  ) -> Result<Vec<AdvisoryLock>> {
    let begin = advisory_lock_prefix(org_id, db_id);
    let end = strinc(&begin).ok_or(Error::CorruptKey)?;
    let pair_li = self.scan_raw(begin, end, budget).await?;
    let mut lock_li = Vec::with_capacity(pair_li.len());
    for (key, raw) in pair_li {
      // Table-lock rows share the advisory table prefix for wakeups.
      if parse_advisory_lock_key(&key).is_none() {
        continue;
      }
      lock_li.push(AdvisoryLock::decode(&raw)?);
    }
    Ok(lock_li)
  }

  /// Acquires or takes over one advisory lock lease.
  pub async fn acquire_advisory_lock(
    &self,
    org_id: u64,
    db_id: u64,
    template: AdvisoryLock,
    ttl_ms: u64,
    budget: TimeoutBudget,
  ) -> Result<Option<AdvisoryLock>> {
    check_ttl(ttl_ms)?;
    let id = template.id();
    let owner_id = template.owner_id;
    let start_ts = self.backend.tso().await?;
    let now_ms = tso_physical_ms(start_ts);
    let key = advisory_lock_key(org_id, db_id, id);
    let current_raw = self.get_at(&key, start_ts, budget).await?;
    let current = current_raw
      .as_deref()
      .map(AdvisoryLock::decode)
      .transpose()?;
    if let Some(lock) = current
      && lock.is_live(now_ms)
      && lock.owner_id != owner_id
    {
      return Ok(None);
    }
    let next = AdvisoryLock {
      owner_id,
      expire_ts_ms: now_ms.saturating_add(ttl_ms),
      kind: id.kind,
      lock_id: id.value,
    };
    if !self
      .cas_put_observed(
        start_ts,
        &key,
        current_raw.as_deref(),
        &next.encode(),
        budget,
      )
      .await?
    {
      return Ok(None);
    }
    Ok(Some(next))
  }

  /// Renews one advisory lock lease owned by `owner_id`.
  pub async fn renew_advisory_lock(
    &self,
    org_id: u64,
    db_id: u64,
    template: AdvisoryLock,
    ttl_ms: u64,
    budget: TimeoutBudget,
  ) -> Result<Option<AdvisoryLock>> {
    check_ttl(ttl_ms)?;
    let id = template.id();
    let owner_id = template.owner_id;
    let start_ts = self.backend.tso().await?;
    let now_ms = tso_physical_ms(start_ts);
    let key = advisory_lock_key(org_id, db_id, id);
    let current_raw = self.get_at(&key, start_ts, budget).await?;
    let Some(current) = current_raw
      .as_deref()
      .map(AdvisoryLock::decode)
      .transpose()?
    else {
      return Ok(None);
    };
    if !current.is_live(now_ms) || current.owner_id != owner_id {
      return Ok(None);
    }
    let next = AdvisoryLock {
      expire_ts_ms: now_ms.saturating_add(ttl_ms),
      ..current
    };
    if !self
      .cas_put_observed(
        start_ts,
        &key,
        current_raw.as_deref(),
        &next.encode(),
        budget,
      )
      .await?
    {
      return Ok(None);
    }
    Ok(Some(next))
  }

  /// Releases one advisory lock lease owned by `owner_id`.
  pub async fn release_advisory_lock(
    &self,
    org_id: u64,
    db_id: u64,
    id: AdvisoryLockId,
    owner_id: LeaseOwnerId,
    budget: TimeoutBudget,
  ) -> Result<bool> {
    let start_ts = self.backend.tso().await?;
    let key = advisory_lock_key(org_id, db_id, id);
    let current_raw = self.get_at(&key, start_ts, budget).await?;
    let Some(current) = current_raw
      .as_deref()
      .map(AdvisoryLock::decode)
      .transpose()?
    else {
      return Ok(false);
    };
    if current.owner_id != owner_id {
      return Ok(false);
    }
    self.cas_delete_observed(start_ts, &key, budget).await
  }

  /// Lists at most `limit` advisory locks after `cursor`.
  ///
  /// The cleanup sweep uses one bounded page per call instead of materializing
  /// the whole cluster table. The returned cursor is the successor of the last
  /// key, so a caller resumes exactly after it; `None` means the table ended.
  pub async fn list_advisory_lock_page_li(
    &self,
    cursor: Option<&[u8]>,
    limit: u32,
    budget: TimeoutBudget,
  ) -> Result<(
    Vec<(u64, u64, AdvisoryLockId, AdvisoryLock)>,
    Option<Vec<u8>>,
  )> {
    let limit = limit.max(1);
    let begin = cursor.map_or_else(advisory_lock_table_prefix, <[u8]>::to_vec);
    let end = strinc(&advisory_lock_table_prefix()).ok_or(Error::CorruptKey)?;
    let ts = self.backend.tso().await?;
    let pair_li = self.scan_page_at(begin, end, ts, limit, budget).await?;
    let done = pair_li.len() < limit as usize;
    let mut lock_li = Vec::with_capacity(pair_li.len());
    for (key, raw) in &pair_li {
      // Table-lock rows share the advisory table prefix for wakeups.
      let Some((org_id, db_id, id)) = parse_advisory_lock_key(key) else {
        continue;
      };
      lock_li.push((org_id, db_id, id, AdvisoryLock::decode(raw)?));
    }
    let next = if done {
      None
    } else {
      pair_li.last().map(|(key, _)| next_key(key))
    };
    Ok((lock_li, next))
  }

  /// Deletes one advisory lock only while it still belongs to `owner_id`.
  ///
  /// The reclaim path reads a stale holder, then commits with this compare-and-
  /// delete. A peer that took the lock over in the meantime owns a different
  /// `owner_id`, so the delete observes a changed row and fails instead of
  /// erasing a live lease.
  pub async fn delete_advisory_lock_if_owner(
    &self,
    org_id: u64,
    db_id: u64,
    id: AdvisoryLockId,
    owner_id: LeaseOwnerId,
    budget: TimeoutBudget,
  ) -> Result<bool> {
    let start_ts = self.backend.tso().await?;
    let key = advisory_lock_key(org_id, db_id, id);
    let current_raw = self.get_at(&key, start_ts, budget).await?;
    let Some(current) = current_raw
      .as_deref()
      .map(AdvisoryLock::decode)
      .transpose()?
    else {
      return Ok(false);
    };
    if current.owner_id != owner_id {
      return Ok(false);
    }
    self.cas_delete_observed(start_ts, &key, budget).await
  }

  /// Deletes one advisory lock regardless of its owner.
  ///
  /// This is a last-resort cleanup; the reclaim paths use
  /// [`Self::delete_advisory_lock_if_owner`] so a concurrent takeover is never
  /// erased.
  pub async fn delete_advisory_lock(
    &self,
    org_id: u64,
    db_id: u64,
    id: AdvisoryLockId,
    budget: TimeoutBudget,
  ) -> Result<()> {
    self
      .delete_raw_li(&[advisory_lock_key(org_id, db_id, id)], budget)
      .await
  }

  /// Loads one inbound subscription lease.
  pub async fn get_sub_lease(
    &self,
    org_id: u64,
    db_id: u64,
    slot_id: u64,
    budget: TimeoutBudget,
  ) -> Result<Option<SubLease>> {
    let raw = self
      .get_raw(&sub_lease_key(org_id, db_id, slot_id), budget)
      .await?;
    raw.map(|raw| SubLease::decode(&raw)).transpose()
  }

  /// Acquires or takes over one inbound subscription lease.
  pub async fn acquire_sub_lease(
    &self,
    org_id: u64,
    db_id: u64,
    template: SubLease,
    ttl_ms: u64,
    budget: TimeoutBudget,
  ) -> Result<Option<SubLease>> {
    check_ttl(ttl_ms)?;
    let slot_id = template.slot_id;
    let owner_id = template.owner_id;
    let start_ts = self.backend.tso().await?;
    let now_ms = tso_physical_ms(start_ts);
    let key = sub_lease_key(org_id, db_id, slot_id);
    let current_raw = self.get_at(&key, start_ts, budget).await?;
    let current = current_raw.as_deref().map(SubLease::decode).transpose()?;
    if let Some(lease) = current
      && lease.is_live(now_ms)
      && lease.owner_id != owner_id
    {
      return Ok(None);
    }
    let next = SubLease {
      owner_id,
      expire_ts_ms: now_ms.saturating_add(ttl_ms),
      slot_id,
    };
    if !self
      .cas_put_observed(
        start_ts,
        &key,
        current_raw.as_deref(),
        &next.encode(),
        budget,
      )
      .await?
    {
      return Ok(None);
    }
    Ok(Some(next))
  }

  /// Renews one inbound subscription lease owned by `owner_id`.
  pub async fn renew_sub_lease(
    &self,
    org_id: u64,
    db_id: u64,
    template: SubLease,
    ttl_ms: u64,
    budget: TimeoutBudget,
  ) -> Result<Option<SubLease>> {
    check_ttl(ttl_ms)?;
    let slot_id = template.slot_id;
    let owner_id = template.owner_id;
    let start_ts = self.backend.tso().await?;
    let now_ms = tso_physical_ms(start_ts);
    let key = sub_lease_key(org_id, db_id, slot_id);
    let current_raw = self.get_at(&key, start_ts, budget).await?;
    let Some(current) = current_raw.as_deref().map(SubLease::decode).transpose()? else {
      return Ok(None);
    };
    if !current.is_live(now_ms) || current.owner_id != owner_id {
      return Ok(None);
    }
    let next = SubLease {
      expire_ts_ms: now_ms.saturating_add(ttl_ms),
      ..current
    };
    if !self
      .cas_put_observed(
        start_ts,
        &key,
        current_raw.as_deref(),
        &next.encode(),
        budget,
      )
      .await?
    {
      return Ok(None);
    }
    Ok(Some(next))
  }

  /// Releases one inbound subscription lease owned by `owner_id`.
  pub async fn release_sub_lease(
    &self,
    org_id: u64,
    db_id: u64,
    slot_id: u64,
    owner_id: LeaseOwnerId,
    budget: TimeoutBudget,
  ) -> Result<bool> {
    let start_ts = self.backend.tso().await?;
    let key = sub_lease_key(org_id, db_id, slot_id);
    let current_raw = self.get_at(&key, start_ts, budget).await?;
    let Some(current) = current_raw.as_deref().map(SubLease::decode).transpose()? else {
      return Ok(false);
    };
    if current.owner_id != owner_id {
      return Ok(false);
    }
    self.cas_delete_observed(start_ts, &key, budget).await
  }
}
