//! Advisory lock and subscription lease coordination APIs.
//!
//! Advisory locks use one durable holder row per `(owner, shared/exclusive)`
//! plus a per-key guard row inside `SYS_ADVISORY_LOCK`. The guard row is
//! incremented in the same transaction as every holder transition, so shared
//! acquisitions coexist while an exclusive acquisition never races a shared
//! one across cores or nodes.

use anydb_tuple::{ID_LEN, PREFIX_LEN};

use super::super::*;
use crate::{AdvisoryKind, SYS_ADVISORY_LOCK};

/// Row tag of one durable advisory holder inside `SYS_ADVISORY_LOCK`.
pub(super) const ADVISORY_HOLDER_TAG: u8 = 0x82;
/// Width of one `LeaseOwnerId` embedded in an advisory holder key.
pub(super) const ADVISORY_OWNER_LEN: usize = 16;

/// One active advisory lock entry in a paginated snapshot.
pub type AdvisoryLockPageEntry = (u64, u64, AdvisoryLockId, AdvisoryLock);

/// One page of advisory lock entries paired with an optional resume cursor.
pub type AdvisoryLockPage = (Vec<AdvisoryLockPageEntry>, Option<Vec<u8>>);

/// Target of a swept advisory holder row across both numeric and named key spaces.
pub(crate) enum AdvisorySweepKey {
  Numeric(AdvisoryLockId),
  Named(String),
}

/// One page of mixed numeric and named advisory holder rows for expiry sweep.
pub(crate) type AdvisorySweepPage = (
  Vec<(u64, u64, AdvisorySweepKey, AdvisoryLock)>,
  Option<Vec<u8>>,
);

fn advisory_lock_prefix(org_id: u64, db_id: u64, tag: u8, id: AdvisoryLockId) -> Vec<u8> {
  let mut out = crate::table_prefix_with(SYS_ADVISORY_LOCK, ID_LEN * 3 + 1);
  out.extend_from_slice(&org_id.to_be_bytes());
  out.extend_from_slice(&db_id.to_be_bytes());
  out.push(tag);
  out.push(id.kind.as_u8());
  out.extend_from_slice(&id.value.to_be_bytes());
  out
}

fn advisory_holder_prefix(org_id: u64, db_id: u64, id: AdvisoryLockId) -> Vec<u8> {
  advisory_lock_prefix(org_id, db_id, ADVISORY_HOLDER_TAG, id)
}

fn advisory_holder_key(
  org_id: u64,
  db_id: u64,
  id: AdvisoryLockId,
  owner: LeaseOwnerId,
  shared: bool,
) -> Vec<u8> {
  let mut out = advisory_holder_prefix(org_id, db_id, id);
  out.extend_from_slice(owner.as_bytes());
  out.push(u8::from(shared));
  out
}

fn advisory_guard_key(org_id: u64, db_id: u64, id: AdvisoryLockId) -> Vec<u8> {
  crate::advisory_lock_key(org_id, db_id, id)
}

type AdvisoryHolderRow = (u64, u64, AdvisoryLockId, LeaseOwnerId, bool);

/// Decision of one advisory transaction attempt.
pub(super) enum AdvisoryStep<T> {
  /// Return `value` without writing.
  Return(T),
  /// Commit `mutation_li` and return `value`.
  Commit(Vec<CatalogMutation>, T),
}

/// Returns the next monotonic guard counter and its CAS write condition.
fn advisory_guard_next(guard_raw: Option<&[u8]>) -> Result<(u64, WriteCond)> {
  let cond = if guard_raw.is_some() {
    WriteCond::IfPresent
  } else {
    WriteCond::IfAbsent
  };
  let next = match guard_raw {
    Some(raw) => GcLease::decode_counter(raw)?.saturating_add(1),
    None => 1,
  };
  Ok((next, cond))
}

/// Builds the CAS bump of the per-lock guard counter row.
pub(super) fn advisory_guard_put(
  guard_key: &[u8],
  guard_raw: Option<&[u8]>,
) -> Result<CatalogMutation> {
  let (next, cond) = advisory_guard_next(guard_raw)?;
  Ok(CatalogMutation::put(guard_key, &next.to_be_bytes()).with_cond(cond))
}

/// Builds the guard row mutation of a holder release.
///
/// A remaining holder bumps the monotonic counter; otherwise the guard row is
/// deleted when it still exists.
pub(super) fn advisory_guard_release(
  guard_key: &[u8],
  guard_raw: Option<&[u8]>,
  other_exists: bool,
) -> Result<Option<CatalogMutation>> {
  if other_exists {
    return Ok(Some(advisory_guard_put(guard_key, guard_raw)?));
  }
  Ok(
    guard_raw
      .is_some()
      .then(|| CatalogMutation::delete(guard_key).with_cond(WriteCond::IfPresent)),
  )
}

/// Parses one durable advisory holder key into its complete identity.
fn parse_advisory_holder_key(key: &[u8]) -> Option<AdvisoryHolderRow> {
  if crate::table_id_of(key) != Some(SYS_ADVISORY_LOCK)
    || key.len() != PREFIX_LEN + ID_LEN * 3 + 2 + ADVISORY_OWNER_LEN + 1
  {
    return None;
  }
  let tail = key.get(PREFIX_LEN..)?;
  let org_id = u64::from_be_bytes(tail.get(..ID_LEN)?.try_into().ok()?);
  let db_id = u64::from_be_bytes(tail.get(ID_LEN..ID_LEN * 2)?.try_into().ok()?);
  if *tail.get(ID_LEN * 2)? != ADVISORY_HOLDER_TAG {
    return None;
  }
  let kind = match AdvisoryKind::from_repr(*tail.get(ID_LEN * 2 + 1)?)? {
    kind @ (AdvisoryKind::Big | AdvisoryKind::Pair) => kind,
    AdvisoryKind::Named => return None,
  };
  let value = u64::from_be_bytes(tail.get(ID_LEN * 2 + 2..ID_LEN * 3 + 2)?.try_into().ok()?);
  let owner_off = ID_LEN * 3 + 2;
  let owner_raw: [u8; ADVISORY_OWNER_LEN] = tail
    .get(owner_off..owner_off + ADVISORY_OWNER_LEN)?
    .try_into()
    .ok()?;
  let shared = match *tail.get(owner_off + ADVISORY_OWNER_LEN)? {
    0 => false,
    1 => true,
    _ => return None,
  };
  Some((
    org_id,
    db_id,
    AdvisoryLockId::new(kind, value),
    LeaseOwnerId::new(owner_raw),
    shared,
  ))
}

impl<B: KvStore> Catalog<B> {
  /// Loads one advisory lock lease, rejecting any corrupt holder row in the prefix.
  pub async fn get_advisory_lock(
    &self,
    org_id: u64,
    db_id: u64,
    id: AdvisoryLockId,
    budget: TimeoutBudget,
  ) -> Result<Option<AdvisoryLock>> {
    let begin = advisory_holder_prefix(org_id, db_id, id);
    let end = prefix_end(&begin).ok_or(Error::CorruptKey)?;
    let pair_li = self.scan_raw(begin, end, budget).await?;
    let mut first = None;
    for (key, raw) in pair_li {
      let (key_org, key_db, key_id, ..) =
        parse_advisory_holder_key(&key).ok_or(Error::CorruptKey)?;
      if key_org != org_id || key_db != db_id || key_id != id {
        return Err(Error::CorruptKey);
      }
      let lock = AdvisoryLock::decode(&raw)?;
      if first.is_none() {
        first = Some(lock);
      }
    }
    Ok(first)
  }

  /// Lists every holder row of one lock together with its mode and owner.
  pub async fn list_advisory_holder_li(
    &self,
    org_id: u64,
    db_id: u64,
    id: AdvisoryLockId,
    budget: TimeoutBudget,
  ) -> Result<Vec<(LeaseOwnerId, bool, AdvisoryLock)>> {
    let begin = advisory_holder_prefix(org_id, db_id, id);
    let end = prefix_end(&begin).ok_or(Error::CorruptKey)?;
    let pair_li = self.scan_raw(begin, end, budget).await?;
    let mut out = Vec::with_capacity(pair_li.len());
    for (key, raw) in pair_li {
      let (key_org, key_db, key_id, owner, shared) =
        parse_advisory_holder_key(&key).ok_or(Error::CorruptKey)?;
      if key_org != org_id || key_db != db_id || key_id != id {
        return Err(Error::CorruptKey);
      }
      out.push((owner, shared, AdvisoryLock::decode(&raw)?));
    }
    Ok(out)
  }

  /// Settles one advisory transaction attempt.
  ///
  /// Every attempt either commits its mutation batch or explicitly rolls back,
  /// so an early return or a failed read never pins a snapshot or lock guard.
  pub(super) async fn settle_advisory_attempt<T>(
    &self,
    txn: B::Txn,
    step: Result<AdvisoryStep<T>>,
    budget: TimeoutBudget,
  ) -> Result<Option<T>> {
    let step = match step {
      Ok(step) => step,
      Err(err) => {
        let _ = txn.rollback().await;
        return Err(err);
      }
    };
    let (mutation_li, value) = match step {
      AdvisoryStep::Return(value) => {
        let _ = txn.rollback().await;
        return Ok(Some(value));
      }
      AdvisoryStep::Commit(mutation_li, value) => (mutation_li, value),
    };
    match self.commit_txn(txn, mutation_li, budget).await {
      Ok(_) => Ok(Some(value)),
      Err(Error::Kv(err)) if is_cas_conflict(&err) => Ok(None),
      Err(err) => Err(err),
    }
  }

  /// Acquires or refreshes one durable holder row for `template.owner_id`.
  ///
  /// Shared holders coexist with other shared holders; an exclusive holder
  /// conflicts with every live row owned by another owner. The per-lock guard
  /// mutation serializes concurrent transitions of the same key.
  pub async fn acquire_advisory_holder(
    &self,
    scope: (u64, u64),
    template: AdvisoryLock,
    shared: bool,
    ttl_ms: u64,
    budget: TimeoutBudget,
  ) -> Result<Option<AdvisoryLock>> {
    let (org_id, db_id) = scope;
    check_ttl(ttl_ms)?;
    let id = template.id();
    let guard_key = advisory_guard_key(org_id, db_id, id);
    let begin = advisory_holder_prefix(org_id, db_id, id);
    let end = prefix_end(&begin).ok_or(Error::CorruptKey)?;
    let holder_key = advisory_holder_key(org_id, db_id, id, template.owner_id, shared);
    for _ in 0..UPDATE_CONFLICT_RETRY_MAX {
      let deadline = budget.effective_deadline_checked()?;
      let txn = self.begin_txn(budget).await?;
      let step: Result<AdvisoryStep<_>> = async {
        let now_ms = txn.start_ts().physical_ms;
        let guard_raw = txn.get(&guard_key, deadline).await?;
        let pair_li = scan_txn_pairs(&txn, &begin, &end, budget).await?;
        let mut conflict = false;
        let mut expired_key_li = Vec::new();
        let mut self_existing = false;
        for (key, raw) in pair_li {
          let (key_org, key_db, key_id, owner, row_shared) =
            parse_advisory_holder_key(&key).ok_or(Error::CorruptKey)?;
          if key_org != org_id || key_db != db_id || key_id != id {
            return Err(Error::CorruptKey);
          }
          let lock = AdvisoryLock::decode(&raw)?;
          if lock.owner_id != owner || lock.id() != id {
            return Err(Error::CorruptKey);
          }
          if !lock.is_live(now_ms) {
            if owner == template.owner_id && row_shared == shared {
              self_existing = true;
            } else {
              expired_key_li.push(key);
            }
            continue;
          }
          if owner == template.owner_id {
            if row_shared == shared {
              self_existing = true;
            }
            continue;
          }
          if !shared || !row_shared {
            conflict = true;
            break;
          }
        }
        if conflict {
          return Ok(AdvisoryStep::Return(None));
        }
        let next = AdvisoryLock {
          owner_id: template.owner_id,
          owner_kind: template.owner_kind,
          expire_ts_ms: now_ms.saturating_add(ttl_ms),
          kind: id.kind,
          lock_id: id.value,
        };
        let mut mutation_li = vec![advisory_guard_put(&guard_key, guard_raw.as_deref())?];
        for key in expired_key_li {
          mutation_li.push(CatalogMutation::delete(&key));
        }
        mutation_li.push(CatalogMutation::put(&holder_key, &next.encode()).with_cond(
          if self_existing {
            WriteCond::IfPresent
          } else {
            WriteCond::IfAbsent
          },
        ));
        Ok(AdvisoryStep::Commit(mutation_li, Some(next)))
      }
      .await;
      if let Some(value) = self.settle_advisory_attempt(txn, step, budget).await? {
        return Ok(value);
      }
    }
    Ok(None)
  }

  /// Renews one mode row owned by `template.owner_id`.
  pub async fn renew_advisory_holder(
    &self,
    scope: (u64, u64),
    template: AdvisoryLock,
    shared: bool,
    ttl_ms: u64,
    budget: TimeoutBudget,
  ) -> Result<Option<AdvisoryLock>> {
    let (org_id, db_id) = scope;
    check_ttl(ttl_ms)?;
    let id = template.id();
    let guard_key = advisory_guard_key(org_id, db_id, id);
    let holder_key = advisory_holder_key(org_id, db_id, id, template.owner_id, shared);
    for _ in 0..UPDATE_CONFLICT_RETRY_MAX {
      let deadline = budget.effective_deadline_checked()?;
      let txn = self.begin_txn(budget).await?;
      let step: Result<AdvisoryStep<_>> = async {
        let now_ms = txn.start_ts().physical_ms;
        let Some(raw) = txn.get(&holder_key, deadline).await? else {
          return Ok(AdvisoryStep::Return(None));
        };
        let current = AdvisoryLock::decode(&raw)?;
        if !current.is_live(now_ms) || current.owner_id != template.owner_id {
          return Ok(AdvisoryStep::Return(None));
        }
        let next = AdvisoryLock {
          expire_ts_ms: now_ms.saturating_add(ttl_ms),
          ..current
        };
        let guard_raw = txn.get(&guard_key, deadline).await?;
        let mutation_li = vec![
          advisory_guard_put(&guard_key, guard_raw.as_deref())?,
          CatalogMutation::put(&holder_key, &next.encode()).with_cond(WriteCond::IfPresent),
        ];
        Ok(AdvisoryStep::Commit(mutation_li, Some(next)))
      }
      .await;
      if let Some(value) = self.settle_advisory_attempt(txn, step, budget).await? {
        return Ok(value);
      }
    }
    Ok(None)
  }

  /// Deletes one specific shared/exclusive holder row owned by `owner_id`.
  pub async fn release_advisory_holder(
    &self,
    key: (u64, u64, AdvisoryLockId),
    owner_id: LeaseOwnerId,
    shared: bool,
    budget: TimeoutBudget,
  ) -> Result<bool> {
    let (org_id, db_id, id) = key;
    let guard_key = advisory_guard_key(org_id, db_id, id);
    let holder_key = advisory_holder_key(org_id, db_id, id, owner_id, shared);
    let begin = advisory_holder_prefix(org_id, db_id, id);
    let end = prefix_end(&begin).ok_or(Error::CorruptKey)?;
    for _ in 0..UPDATE_CONFLICT_RETRY_MAX {
      let deadline = budget.effective_deadline_checked()?;
      let txn = self.begin_txn(budget).await?;
      let step: Result<AdvisoryStep<_>> = async {
        let pair_li = scan_txn_pairs(&txn, &begin, &end, budget).await?;
        let mut found = false;
        let mut other_exists = false;
        for (row_key, raw) in pair_li {
          let (key_org, key_db, key_id, owner, row_shared) =
            parse_advisory_holder_key(&row_key).ok_or(Error::CorruptKey)?;
          if key_org != org_id || key_db != db_id || key_id != id {
            return Err(Error::CorruptKey);
          }
          if owner == owner_id && row_shared == shared {
            let current = AdvisoryLock::decode(&raw)?;
            if current.owner_id != owner_id {
              return Err(Error::CorruptKey);
            }
            found = true;
          } else {
            other_exists = true;
          }
        }
        if !found {
          return Ok(AdvisoryStep::Return(false));
        }
        let guard_raw = txn.get(&guard_key, deadline).await?;
        let mut mutation_li = Vec::with_capacity(2);
        if let Some(mutation) =
          advisory_guard_release(&guard_key, guard_raw.as_deref(), other_exists)?
        {
          mutation_li.push(mutation);
        }
        mutation_li.push(CatalogMutation::delete(&holder_key).with_cond(WriteCond::IfPresent));
        Ok(AdvisoryStep::Commit(mutation_li, true))
      }
      .await;
      if let Some(value) = self.settle_advisory_attempt(txn, step, budget).await? {
        return Ok(value);
      }
    }
    Ok(false)
  }

  /// Acquires or takes over one exclusive advisory lock lease.
  pub async fn acquire_advisory_lock(
    &self,
    org_id: u64,
    db_id: u64,
    template: AdvisoryLock,
    ttl_ms: u64,
    budget: TimeoutBudget,
  ) -> Result<Option<AdvisoryLock>> {
    self
      .acquire_advisory_holder((org_id, db_id), template, false, ttl_ms, budget)
      .await
  }

  /// Renews one exclusive advisory lock lease owned by `owner_id`.
  pub async fn renew_advisory_lock(
    &self,
    org_id: u64,
    db_id: u64,
    template: AdvisoryLock,
    ttl_ms: u64,
    budget: TimeoutBudget,
  ) -> Result<Option<AdvisoryLock>> {
    self
      .renew_advisory_holder((org_id, db_id), template, false, ttl_ms, budget)
      .await
  }

  /// Releases every holder row of one owner for one advisory lock.
  pub async fn release_advisory_lock(
    &self,
    org_id: u64,
    db_id: u64,
    id: AdvisoryLockId,
    owner_id: LeaseOwnerId,
    budget: TimeoutBudget,
  ) -> Result<bool> {
    self
      .delete_advisory_lock_if_owner(org_id, db_id, id, owner_id, budget)
      .await
  }

  /// Lists at most `limit` advisory holder rows after `cursor`.
  pub async fn list_advisory_lock_page_li(
    &self,
    cursor: Option<&[u8]>,
    limit: u32,
    budget: TimeoutBudget,
  ) -> Result<AdvisoryLockPage> {
    let limit = limit.max(1);
    let begin = cursor.map_or_else(advisory_lock_table_prefix, <[u8]>::to_vec);
    let end = prefix_end(&advisory_lock_table_prefix()).ok_or(Error::CorruptKey)?;
    // Probe one latest row without a transaction so an empty table never
    // allocates a store timestamp or registers a reader on every shard.
    let deadline = budget.effective_deadline_checked()?;
    let probe_range = KeyRange::forward(begin.clone(), end.clone(), 1);
    let probe = self.backend.scan(&probe_range, None, deadline).await?;
    if probe.is_empty() {
      return Ok((Vec::new(), None));
    }
    let ts = self.store_ts_u64(budget).await?;
    let (pair_li, next) = self.scan_page_at(begin, end, ts, limit, budget).await?;
    let mut lock_li = Vec::with_capacity(pair_li.len());
    for (key, raw) in &pair_li {
      let Some((org_id, db_id, id, ..)) = parse_advisory_holder_key(key) else {
        continue;
      };
      lock_li.push((org_id, db_id, id, AdvisoryLock::decode(raw)?));
    }
    Ok((lock_li, next))
  }

  /// Lists at most `limit` numeric or named advisory holder rows after `cursor`.
  pub(crate) async fn list_advisory_any_lock_page_li(
    &self,
    cursor: Option<&[u8]>,
    limit: u32,
    budget: TimeoutBudget,
  ) -> Result<AdvisorySweepPage> {
    let limit = limit.max(1);
    let begin = cursor.map_or_else(advisory_lock_table_prefix, <[u8]>::to_vec);
    let end = prefix_end(&advisory_lock_table_prefix()).ok_or(Error::CorruptKey)?;
    let deadline = budget.effective_deadline_checked()?;
    let probe_range = KeyRange::forward(begin.clone(), end.clone(), 1);
    let probe = self.backend.scan(&probe_range, None, deadline).await?;
    if probe.is_empty() {
      return Ok((Vec::new(), None));
    }
    let ts = self.store_ts_u64(budget).await?;
    let (pair_li, next) = self.scan_page_at(begin, end, ts, limit, budget).await?;
    let mut lock_li = Vec::with_capacity(pair_li.len());
    for (key, raw) in &pair_li {
      if let Some((org_id, db_id, id, ..)) = parse_advisory_holder_key(key) {
        lock_li.push((
          org_id,
          db_id,
          AdvisorySweepKey::Numeric(id),
          AdvisoryLock::decode(raw)?,
        ));
      } else if let Some((org_id, db_id, name, ..)) =
        super::advisory_named::parse_advisory_named_holder_key(key)
      {
        lock_li.push((
          org_id,
          db_id,
          AdvisorySweepKey::Named(name.to_owned()),
          AdvisoryLock::decode(raw)?,
        ));
      }
    }
    Ok((lock_li, next))
  }

  /// Deletes every holder row of one owner for one advisory lock.
  pub async fn delete_advisory_lock_if_owner(
    &self,
    org_id: u64,
    db_id: u64,
    id: AdvisoryLockId,
    owner_id: LeaseOwnerId,
    budget: TimeoutBudget,
  ) -> Result<bool> {
    let guard_key = advisory_guard_key(org_id, db_id, id);
    let begin = advisory_holder_prefix(org_id, db_id, id);
    let end = prefix_end(&begin).ok_or(Error::CorruptKey)?;
    for _ in 0..UPDATE_CONFLICT_RETRY_MAX {
      let deadline = budget.effective_deadline_checked()?;
      let txn = self.begin_txn(budget).await?;
      let step: Result<AdvisoryStep<_>> = async {
        let pair_li = scan_txn_pairs(&txn, &begin, &end, budget).await?;
        let mut key_li = Vec::new();
        let mut other_exists = false;
        for (key, raw) in pair_li {
          let (key_org, key_db, key_id, owner, _) =
            parse_advisory_holder_key(&key).ok_or(Error::CorruptKey)?;
          if key_org != org_id || key_db != db_id || key_id != id {
            return Err(Error::CorruptKey);
          }
          if owner != owner_id {
            other_exists = true;
            continue;
          }
          let lock = AdvisoryLock::decode(&raw)?;
          if lock.owner_id != owner {
            return Err(Error::CorruptKey);
          }
          key_li.push(key);
        }
        if key_li.is_empty() {
          return Ok(AdvisoryStep::Return(false));
        }
        let guard_raw = txn.get(&guard_key, deadline).await?;
        let mut mutation_li = Vec::with_capacity(key_li.len() + 1);
        if let Some(mutation) =
          advisory_guard_release(&guard_key, guard_raw.as_deref(), other_exists)?
        {
          mutation_li.push(mutation);
        }
        for key in &key_li {
          mutation_li.push(CatalogMutation::delete(key));
        }
        Ok(AdvisoryStep::Commit(mutation_li, true))
      }
      .await;
      if let Some(value) = self.settle_advisory_attempt(txn, step, budget).await? {
        return Ok(value);
      }
    }
    Ok(false)
  }

  /// Deletes every holder and guard row of one advisory lock.
  pub async fn delete_advisory_lock(
    &self,
    org_id: u64,
    db_id: u64,
    id: AdvisoryLockId,
    budget: TimeoutBudget,
  ) -> Result<()> {
    let guard_key = advisory_guard_key(org_id, db_id, id);
    let begin = advisory_holder_prefix(org_id, db_id, id);
    let end = prefix_end(&begin).ok_or(Error::CorruptKey)?;
    for _ in 0..UPDATE_CONFLICT_RETRY_MAX {
      let deadline = budget.effective_deadline_checked()?;
      let txn = self.begin_txn(budget).await?;
      let step: Result<AdvisoryStep<_>> = async {
        let pair_li = scan_txn_pairs(&txn, &begin, &end, budget).await?;
        let mut mutation_li = Vec::with_capacity(pair_li.len() + 1);
        for (key, _) in pair_li {
          if parse_advisory_holder_key(&key).is_none() {
            return Err(Error::CorruptKey);
          }
          mutation_li.push(CatalogMutation::delete(&key));
        }
        if txn.get(&guard_key, deadline).await?.is_some() {
          mutation_li.push(CatalogMutation::delete(&guard_key));
        }
        if mutation_li.is_empty() {
          return Ok(AdvisoryStep::Return(()));
        }
        Ok(AdvisoryStep::Commit(mutation_li, ()))
      }
      .await;
      if self
        .settle_advisory_attempt(txn, step, budget)
        .await?
        .is_some()
      {
        return Ok(());
      }
    }
    Err(KvErr::Conflict.into())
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
