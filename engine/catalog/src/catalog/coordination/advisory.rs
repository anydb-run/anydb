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
const ADVISORY_HOLDER_TAG: u8 = 0x82;
/// Width of one `LeaseOwnerId` embedded in an advisory holder key.
const ADVISORY_OWNER_LEN: usize = 16;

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

fn advisory_holder_db_prefix(org_id: u64, db_id: u64) -> Vec<u8> {
  let mut out = crate::table_prefix_with(SYS_ADVISORY_LOCK, ID_LEN * 2 + 1);
  out.extend_from_slice(&org_id.to_be_bytes());
  out.extend_from_slice(&db_id.to_be_bytes());
  out.push(ADVISORY_HOLDER_TAG);
  out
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
  let kind = AdvisoryKind::from_repr(*tail.get(ID_LEN * 2 + 1)?)?;
  let value = u64::from_be_bytes(tail.get(ID_LEN * 2 + 2..ID_LEN * 3 + 2)?.try_into().ok()?);
  let owner_off = ID_LEN * 3 + 2;
  let owner_raw: [u8; ADVISORY_OWNER_LEN] = tail
    .get(owner_off..owner_off + ADVISORY_OWNER_LEN)?
    .try_into()
    .ok()?;
  let shared = *tail.get(owner_off + ADVISORY_OWNER_LEN)? != 0;
  Some((
    org_id,
    db_id,
    AdvisoryLockId::new(kind, value),
    LeaseOwnerId::new(owner_raw),
    shared,
  ))
}

impl<B: KvClient> Catalog<B> {
  /// Loads one advisory lock lease.
  pub async fn get_advisory_lock(
    &self,
    org_id: u64,
    db_id: u64,
    id: AdvisoryLockId,
    budget: TimeoutBudget,
  ) -> Result<Option<AdvisoryLock>> {
    let begin = advisory_holder_prefix(org_id, db_id, id);
    let end = strinc(&begin).ok_or(Error::CorruptKey)?;
    let pair_li = self.scan_raw(begin, end, budget).await?;
    for (key, raw) in pair_li {
      let Some((key_org, key_db, key_id, ..)) = parse_advisory_holder_key(&key) else {
        continue;
      };
      if key_org != org_id || key_db != db_id || key_id != id {
        continue;
      }
      return Ok(Some(AdvisoryLock::decode(&raw)?));
    }
    Ok(None)
  }

  /// Lists every advisory holder row of one database.
  pub async fn list_advisory_lock_li(
    &self,
    org_id: u64,
    db_id: u64,
    budget: TimeoutBudget,
  ) -> Result<Vec<AdvisoryLock>> {
    let begin = advisory_holder_db_prefix(org_id, db_id);
    let end = strinc(&begin).ok_or(Error::CorruptKey)?;
    let pair_li = self.scan_raw(begin, end, budget).await?;
    let mut lock_li = Vec::with_capacity(pair_li.len());
    for (key, raw) in pair_li {
      let Some((key_org, key_db, ..)) = parse_advisory_holder_key(&key) else {
        continue;
      };
      if key_org != org_id || key_db != db_id {
        continue;
      }
      lock_li.push(AdvisoryLock::decode(&raw)?);
    }
    Ok(lock_li)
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
    let end = strinc(&begin).ok_or(Error::CorruptKey)?;
    let pair_li = self.scan_raw(begin, end, budget).await?;
    let mut out = Vec::with_capacity(pair_li.len());
    for (key, raw) in pair_li {
      let Some((key_org, key_db, key_id, owner, shared)) = parse_advisory_holder_key(&key) else {
        continue;
      };
      if key_org != org_id || key_db != db_id || key_id != id {
        continue;
      }
      out.push((owner, shared, AdvisoryLock::decode(&raw)?));
    }
    Ok(out)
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
    let end = strinc(&begin).ok_or(Error::CorruptKey)?;
    let holder_key = advisory_holder_key(org_id, db_id, id, template.owner_id, shared);
    for _ in 0..UPDATE_CONFLICT_RETRY_MAX {
      let start_ts = self.backend.tso().await?;
      let now_ms = tso_physical_ms(start_ts);
      let guard_raw = self.get_at(&guard_key, start_ts, budget).await?;
      let guard_next = guard_raw
        .as_deref()
        .map(GcLease::decode_counter)
        .transpose()?
        .unwrap_or(0)
        .saturating_add(1);
      let pair_li = self.scan_at(&begin, &end, start_ts, budget).await?;
      let mut conflict = false;
      let mut expired_key_li = Vec::new();
      let mut self_existing = false;
      for (key, raw) in pair_li {
        let Some((key_org, key_db, key_id, owner, row_shared)) = parse_advisory_holder_key(&key)
        else {
          continue;
        };
        if key_org != org_id || key_db != db_id || key_id != id {
          continue;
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
        return Ok(None);
      }
      let next = AdvisoryLock {
        owner_id: template.owner_id,
        owner_kind: template.owner_kind,
        expire_ts_ms: now_ms.saturating_add(ttl_ms),
        kind: id.kind,
        lock_id: id.value,
      };
      let mut mutation_li = vec![
        MutationEntry::put(&guard_key, &guard_next.to_be_bytes()).with_assertion(
          if guard_raw.is_some() {
            Assertion::Exist
          } else {
            Assertion::NotExist
          },
        ),
      ];
      for key in expired_key_li {
        mutation_li.push(MutationEntry::delete(&key));
      }
      mutation_li.push(
        MutationEntry::put(&holder_key, &next.encode()).with_assertion(if self_existing {
          Assertion::Exist
        } else {
          Assertion::NotExist
        }),
      );
      match self
        .mutate_at(start_ts, mutation_li, &guard_key, budget)
        .await
      {
        Ok(_) => return Ok(Some(next)),
        Err(Error::Kv(err)) if is_cas_conflict(&err) => {}
        Err(err) => return Err(err),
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
      let start_ts = self.backend.tso().await?;
      let now_ms = tso_physical_ms(start_ts);
      let raw = self.get_at(&holder_key, start_ts, budget).await?;
      let Some(raw) = raw else {
        return Ok(None);
      };
      let current = AdvisoryLock::decode(&raw)?;
      if !current.is_live(now_ms) || current.owner_id != template.owner_id {
        return Ok(None);
      }
      let next = AdvisoryLock {
        expire_ts_ms: now_ms.saturating_add(ttl_ms),
        ..current
      };
      let guard_raw = self.get_at(&guard_key, start_ts, budget).await?;
      let guard_next = guard_raw
        .as_deref()
        .map(GcLease::decode_counter)
        .transpose()?
        .unwrap_or(0)
        .saturating_add(1);
      let mutation_li = vec![
        MutationEntry::put(&guard_key, &guard_next.to_be_bytes()).with_assertion(
          if guard_raw.is_some() {
            Assertion::Exist
          } else {
            Assertion::NotExist
          },
        ),
        MutationEntry::put(&holder_key, &next.encode()).with_assertion(Assertion::Exist),
      ];
      match self
        .mutate_at(start_ts, mutation_li, &guard_key, budget)
        .await
      {
        Ok(_) => return Ok(Some(next)),
        Err(Error::Kv(err)) if is_cas_conflict(&err) => {}
        Err(err) => return Err(err),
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
    let end = strinc(&begin).ok_or(Error::CorruptKey)?;
    for _ in 0..UPDATE_CONFLICT_RETRY_MAX {
      let start_ts = self.backend.tso().await?;
      let pair_li = self.scan_at(&begin, &end, start_ts, budget).await?;
      let mut found = false;
      let mut other_exists = false;
      for (row_key, raw) in pair_li {
        let Some((key_org, key_db, key_id, owner, row_shared)) =
          parse_advisory_holder_key(&row_key)
        else {
          continue;
        };
        if key_org != org_id || key_db != db_id || key_id != id {
          continue;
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
        return Ok(false);
      }
      let guard_raw = self.get_at(&guard_key, start_ts, budget).await?;
      let mut mutation_li = Vec::with_capacity(2);
      if other_exists {
        let guard_next = guard_raw
          .as_deref()
          .map(GcLease::decode_counter)
          .transpose()?
          .unwrap_or(0)
          .saturating_add(1);
        mutation_li.push(
          MutationEntry::put(&guard_key, &guard_next.to_be_bytes()).with_assertion(
            if guard_raw.is_some() {
              Assertion::Exist
            } else {
              Assertion::NotExist
            },
          ),
        );
      } else if guard_raw.is_some() {
        mutation_li.push(MutationEntry::delete(&guard_key).with_assertion(Assertion::Exist));
      }
      mutation_li.push(MutationEntry::delete(&holder_key).with_assertion(Assertion::Exist));
      let primary = if other_exists || guard_raw.is_some() {
        &guard_key
      } else {
        &holder_key
      };
      match self.mutate_at(start_ts, mutation_li, primary, budget).await {
        Ok(_) => return Ok(true),
        Err(Error::Kv(err)) if is_cas_conflict(&err) => {}
        Err(err) => return Err(err),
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
      let Some((org_id, db_id, id, ..)) = parse_advisory_holder_key(key) else {
        continue;
      };
      lock_li.push((org_id, db_id, id, AdvisoryLock::decode(raw)?));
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
    let end = strinc(&begin).ok_or(Error::CorruptKey)?;
    for _ in 0..UPDATE_CONFLICT_RETRY_MAX {
      let start_ts = self.backend.tso().await?;
      let pair_li = self.scan_at(&begin, &end, start_ts, budget).await?;
      let mut key_li = Vec::new();
      let mut other_exists = false;
      for (key, raw) in pair_li {
        let Some((key_org, key_db, key_id, owner, _)) = parse_advisory_holder_key(&key) else {
          continue;
        };
        if key_org != org_id || key_db != db_id || key_id != id {
          continue;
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
        return Ok(false);
      }
      let guard_raw = self.get_at(&guard_key, start_ts, budget).await?;
      let mut mutation_li = Vec::with_capacity(key_li.len() + 1);
      if other_exists {
        let guard_next = guard_raw
          .as_deref()
          .map(GcLease::decode_counter)
          .transpose()?
          .unwrap_or(0)
          .saturating_add(1);
        mutation_li.push(
          MutationEntry::put(&guard_key, &guard_next.to_be_bytes()).with_assertion(
            if guard_raw.is_some() {
              Assertion::Exist
            } else {
              Assertion::NotExist
            },
          ),
        );
      } else if guard_raw.is_some() {
        mutation_li.push(MutationEntry::delete(&guard_key).with_assertion(Assertion::Exist));
      }
      for key in &key_li {
        mutation_li.push(MutationEntry::delete(key));
      }
      let primary = if other_exists || guard_raw.is_some() {
        &guard_key
      } else {
        &key_li[0]
      };
      match self.mutate_at(start_ts, mutation_li, primary, budget).await {
        Ok(_) => return Ok(true),
        Err(Error::Kv(err)) if is_cas_conflict(&err) => {}
        Err(err) => return Err(err),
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
    let end = strinc(&begin).ok_or(Error::CorruptKey)?;
    for _ in 0..UPDATE_CONFLICT_RETRY_MAX {
      let start_ts = self.backend.tso().await?;
      let pair_li = self.scan_at(&begin, &end, start_ts, budget).await?;
      let mut mutation_li = Vec::with_capacity(pair_li.len() + 1);
      let mut primary = None;
      for (key, _) in pair_li {
        if parse_advisory_holder_key(&key).is_some() {
          if primary.is_none() {
            primary = Some(key.clone());
          }
          mutation_li.push(MutationEntry::delete(&key));
        }
      }
      if self.get_at(&guard_key, start_ts, budget).await?.is_some() {
        if primary.is_none() {
          primary = Some(guard_key.clone());
        }
        mutation_li.push(MutationEntry::delete(&guard_key));
      }
      let Some(primary) = primary else {
        return Ok(());
      };
      match self
        .mutate_at(start_ts, mutation_li, &primary, budget)
        .await
      {
        Ok(_) => return Ok(()),
        Err(Error::Kv(err)) if is_cas_conflict(&err) => {}
        Err(err) => return Err(err),
      }
    }
    Err(KvError::Conflict.into())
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
