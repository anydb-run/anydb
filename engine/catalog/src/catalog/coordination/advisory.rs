//! Advisory lock and subscription lease coordination APIs.

use super::super::*;

impl<B: KvClient> Catalog<B> {
  /// Loads one advisory lock lease.
  pub async fn get_advisory_lock(
    &self,
    org_id: u64,
    db_id: u64,
    id: AdvisoryLockId,
    budget: TimeoutBudget,
  ) -> Result<Option<AdvisoryLock>> {
    self
      .lease_get(&advisory_lock_key(org_id, db_id, id), budget)
      .await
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
    self
      .lease_acquire(
        &advisory_lock_key(org_id, db_id, template.id()),
        template,
        ttl_ms,
        budget,
      )
      .await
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
    self
      .lease_renew(
        &advisory_lock_key(org_id, db_id, template.id()),
        template,
        ttl_ms,
        budget,
      )
      .await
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
    self
      .lease_release::<AdvisoryLock>(
        &advisory_lock_key(org_id, db_id, id),
        owner_id,
        None,
        budget,
      )
      .await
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
    let (pair_li, next) = self.scan_page_at(begin, end, ts, limit, budget).await?;
    let mut lock_li = Vec::with_capacity(pair_li.len());
    for (key, raw) in &pair_li {
      // Table-lock rows share the advisory table prefix for wakeups.
      let Some((org_id, db_id, id)) = parse_advisory_lock_key(key) else {
        continue;
      };
      lock_li.push((org_id, db_id, id, AdvisoryLock::decode(raw)?));
    }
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
    self
      .lease_release::<AdvisoryLock>(
        &advisory_lock_key(org_id, db_id, id),
        owner_id,
        None,
        budget,
      )
      .await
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
    self
      .lease_get(&sub_lease_key(org_id, db_id, slot_id), budget)
      .await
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
    self
      .lease_acquire(
        &sub_lease_key(org_id, db_id, template.slot_id),
        template,
        ttl_ms,
        budget,
      )
      .await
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
    self
      .lease_renew(
        &sub_lease_key(org_id, db_id, template.slot_id),
        template,
        ttl_ms,
        budget,
      )
      .await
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
    self
      .lease_release::<SubLease>(
        &sub_lease_key(org_id, db_id, slot_id),
        owner_id,
        None,
        budget,
      )
      .await
  }
}
