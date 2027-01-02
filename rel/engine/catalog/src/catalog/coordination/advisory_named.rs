//! Bijective exact-name advisory lock coordination under [`AdvisoryKind::Named`].

use core::str;

use anydb_tuple::{ID_LEN, PREFIX_LEN};

use super::{
  super::*,
  advisory::{
    ADVISORY_HOLDER_TAG, ADVISORY_OWNER_LEN, AdvisoryStep, advisory_guard_put,
    advisory_guard_release,
  },
};
use crate::{AdvisoryKind, SYS_ADVISORY_LOCK};

fn advisory_named_holder_prefix(org_id: u64, db_id: u64, name: &str) -> Result<Vec<u8>> {
  if name.is_empty() {
    return Err(Error::CorruptKey);
  }
  let name_len = u16::try_from(name.len()).map_err(|_| Error::CorruptKey)?;
  let mut out = crate::table_prefix_with(SYS_ADVISORY_LOCK, ID_LEN * 2 + 4 + name.len());
  out.extend_from_slice(&org_id.to_be_bytes());
  out.extend_from_slice(&db_id.to_be_bytes());
  out.push(ADVISORY_HOLDER_TAG);
  out.push(AdvisoryKind::Named.as_u8());
  out.extend_from_slice(&name_len.to_be_bytes());
  out.extend_from_slice(name.as_bytes());
  Ok(out)
}

fn advisory_named_holder_key(
  org_id: u64,
  db_id: u64,
  name: &str,
  owner: LeaseOwnerId,
  shared: bool,
) -> Result<Vec<u8>> {
  let mut out = advisory_named_holder_prefix(org_id, db_id, name)?;
  out.reserve(ADVISORY_OWNER_LEN + 1);
  out.extend_from_slice(owner.as_bytes());
  out.push(u8::from(shared));
  Ok(out)
}

type NamedHolderRow<'a> = (u64, u64, &'a str, LeaseOwnerId, bool);

pub(super) fn parse_advisory_named_holder_key(key: &[u8]) -> Option<NamedHolderRow<'_>> {
  if crate::table_id_of(key) != Some(SYS_ADVISORY_LOCK) {
    return None;
  }
  let tail = key.get(PREFIX_LEN..)?;
  let min_len = ID_LEN * 2 + 4 + ADVISORY_OWNER_LEN + 1;
  if tail.len() < min_len {
    return None;
  }
  let &[b0, b1, b2, b3, b4, b5, b6, b7] = tail.get(..ID_LEN)? else {
    return None;
  };
  let org_id = u64::from_be_bytes([b0, b1, b2, b3, b4, b5, b6, b7]);
  let &[d0, d1, d2, d3, d4, d5, d6, d7] = tail.get(ID_LEN..ID_LEN * 2)? else {
    return None;
  };
  let db_id = u64::from_be_bytes([d0, d1, d2, d3, d4, d5, d6, d7]);
  if *tail.get(ID_LEN * 2)? != ADVISORY_HOLDER_TAG
    || *tail.get(ID_LEN * 2 + 1)? != AdvisoryKind::Named.as_u8()
  {
    return None;
  }
  let &[n0, n1] = tail.get(ID_LEN * 2 + 2..ID_LEN * 2 + 4)? else {
    return None;
  };
  let name_len = usize::from(u16::from_be_bytes([n0, n1]));
  if name_len == 0 {
    return None;
  }
  let name_start = ID_LEN * 2 + 4;
  let name_end = name_start.checked_add(name_len)?;
  if tail.len() != name_end + ADVISORY_OWNER_LEN + 1 {
    return None;
  }
  let Ok(name) = str::from_utf8(tail.get(name_start..name_end)?) else {
    return None;
  };
  let Ok(owner_raw) =
    <[u8; ADVISORY_OWNER_LEN]>::try_from(tail.get(name_end..name_end + ADVISORY_OWNER_LEN)?)
  else {
    return None;
  };
  let shared = match *tail.get(name_end + ADVISORY_OWNER_LEN)? {
    0 => false,
    1 => true,
    _ => return None,
  };
  Some((org_id, db_id, name, LeaseOwnerId::new(owner_raw), shared))
}

impl<B: KvStore> Catalog<B> {
  /// Acquires or refreshes one durable named advisory holder row for `template.owner_id`.
  pub async fn acquire_advisory_named_holder(
    &self,
    scope: (u64, u64),
    name: &str,
    template: AdvisoryLock,
    lease: (bool, u64),
    budget: TimeoutBudget,
  ) -> Result<Option<AdvisoryLock>> {
    let (org_id, db_id) = scope;
    let (shared, ttl_ms) = lease;
    check_ttl(ttl_ms)?;
    let guard_key = crate::advisory_named_lock_key(org_id, db_id, name);
    let begin = advisory_named_holder_prefix(org_id, db_id, name)?;
    let end = prefix_end(&begin).ok_or(Error::CorruptKey)?;
    let holder_key = advisory_named_holder_key(org_id, db_id, name, template.owner_id, shared)?;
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
          let (key_org, key_db, key_name, owner, row_shared) =
            parse_advisory_named_holder_key(&key).ok_or(Error::CorruptKey)?;
          if key_org != org_id || key_db != db_id || key_name != name {
            return Err(Error::CorruptKey);
          }
          let lock = AdvisoryLock::decode(&raw)?;
          if lock.owner_id != owner || lock.kind != AdvisoryKind::Named || lock.lock_id != 0 {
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
          kind: AdvisoryKind::Named,
          lock_id: 0,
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

  /// Renews one mode row of a named advisory lock owned by `template.owner_id`.
  pub async fn renew_advisory_named_holder(
    &self,
    scope: (u64, u64),
    name: &str,
    template: AdvisoryLock,
    lease: (bool, u64),
    budget: TimeoutBudget,
  ) -> Result<Option<AdvisoryLock>> {
    let (org_id, db_id) = scope;
    let (shared, ttl_ms) = lease;
    check_ttl(ttl_ms)?;
    let guard_key = crate::advisory_named_lock_key(org_id, db_id, name);
    let holder_key = advisory_named_holder_key(org_id, db_id, name, template.owner_id, shared)?;
    for _ in 0..UPDATE_CONFLICT_RETRY_MAX {
      let deadline = budget.effective_deadline_checked()?;
      let txn = self.begin_txn(budget).await?;
      let step: Result<AdvisoryStep<_>> = async {
        let now_ms = txn.start_ts().physical_ms;
        let Some(raw) = txn.get(&holder_key, deadline).await? else {
          return Ok(AdvisoryStep::Return(None));
        };
        let current = AdvisoryLock::decode(&raw)?;
        if !current.is_live(now_ms)
          || current.owner_id != template.owner_id
          || current.kind != AdvisoryKind::Named
        {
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

  /// Lists every holder row of one named advisory lock.
  pub async fn list_advisory_named_holder_li(
    &self,
    org_id: u64,
    db_id: u64,
    name: &str,
    budget: TimeoutBudget,
  ) -> Result<Vec<(LeaseOwnerId, bool, AdvisoryLock)>> {
    let begin = advisory_named_holder_prefix(org_id, db_id, name)?;
    let end = prefix_end(&begin).ok_or(Error::CorruptKey)?;
    let pair_li = self.scan_raw(begin, end, budget).await?;
    let mut out = Vec::with_capacity(pair_li.len());
    for (key, raw) in pair_li {
      let (key_org, key_db, key_name, owner, shared) =
        parse_advisory_named_holder_key(&key).ok_or(Error::CorruptKey)?;
      if key_org != org_id || key_db != db_id || key_name != name {
        return Err(Error::CorruptKey);
      }
      out.push((owner, shared, AdvisoryLock::decode(&raw)?));
    }
    Ok(out)
  }

  /// Deletes every holder row of one owner for one named advisory lock.
  pub async fn delete_advisory_named_lock_if_owner(
    &self,
    org_id: u64,
    db_id: u64,
    name: &str,
    owner_id: LeaseOwnerId,
    budget: TimeoutBudget,
  ) -> Result<bool> {
    let guard_key = crate::advisory_named_lock_key(org_id, db_id, name);
    let begin = advisory_named_holder_prefix(org_id, db_id, name)?;
    let end = prefix_end(&begin).ok_or(Error::CorruptKey)?;
    for _ in 0..UPDATE_CONFLICT_RETRY_MAX {
      let deadline = budget.effective_deadline_checked()?;
      let txn = self.begin_txn(budget).await?;
      let step: Result<AdvisoryStep<_>> = async {
        let pair_li = scan_txn_pairs(&txn, &begin, &end, budget).await?;
        let mut key_li = Vec::new();
        let mut other_exists = false;
        for (key, raw) in pair_li {
          let (key_org, key_db, key_name, owner, _) =
            parse_advisory_named_holder_key(&key).ok_or(Error::CorruptKey)?;
          if key_org != org_id || key_db != db_id || key_name != name {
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

  /// Releases one specific shared/exclusive named advisory holder row owned by `owner_id`.
  pub async fn release_advisory_named_holder(
    &self,
    scope: (u64, u64),
    name: &str,
    owner_id: LeaseOwnerId,
    shared: bool,
    budget: TimeoutBudget,
  ) -> Result<bool> {
    let (org_id, db_id) = scope;
    let guard_key = crate::advisory_named_lock_key(org_id, db_id, name);
    let holder_key = advisory_named_holder_key(org_id, db_id, name, owner_id, shared)?;
    let begin = advisory_named_holder_prefix(org_id, db_id, name)?;
    let end = prefix_end(&begin).ok_or(Error::CorruptKey)?;
    for _ in 0..UPDATE_CONFLICT_RETRY_MAX {
      let deadline = budget.effective_deadline_checked()?;
      let txn = self.begin_txn(budget).await?;
      let step: Result<AdvisoryStep<_>> = async {
        let pair_li = scan_txn_pairs(&txn, &begin, &end, budget).await?;
        let mut found = false;
        let mut other_exists = false;
        for (row_key, raw) in pair_li {
          let (key_org, key_db, key_name, owner, row_shared) =
            parse_advisory_named_holder_key(&row_key).ok_or(Error::CorruptKey)?;
          if key_org != org_id || key_db != db_id || key_name != name {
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
}
