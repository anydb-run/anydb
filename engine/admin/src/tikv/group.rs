//! CPU group definition, org authorization, and user selection on TiKV.

use core::{num::NonZeroU32, slice::from_ref};
use std::collections::BTreeSet;

use anydb_base::{OrgId, TimeoutBudget, UserId, cpu::ORG_WEIGHT_DEFAULT};
use anydb_catalog::table_prefix_with;
use anydb_kv::KvClient;
use anydb_org::{Error as OrgError, OrgMetaRow, UserRecord, org_key, user_key};
use anydb_tuple::PREFIX_LEN;

use super::TiKvAdminPlane;
use crate::{
  error::{Error, Result},
  key::{
    GroupUserKey, SYS_ADMIN_GROUP_ORG, SYS_ADMIN_GROUP_USER, group_key, group_org_all_prefix,
    group_org_key, group_org_prefix, group_prefix, group_user_all_prefix, group_user_key,
    group_user_org_prefix, group_user_prefix, org_weight_key, parse_group_key, parse_group_org_key,
    parse_group_user_key, prefix_range, scan_range_from,
  },
  model::{AdminIdentity, CpuGroup, OrgCpuGroup, Page, UserCpuGroup},
  rule::{DEFAULT_GROUP, DEFAULT_GROUP_LI},
  spi::GroupAdminSpi,
};

/// Tail tag separating reverse `(org, group, user)` rows from primary
/// `(org, user, group)` rows in `SYS_ADMIN_GROUP_USER`.
const GROUP_USER_REVERSE_TAG: u8 = 0xFF;
const GROUP_USER_REVERSE_ORG_LEN: usize = 8 + 1 + 4;
const GROUP_USER_REVERSE_LEN: usize = PREFIX_LEN + GROUP_USER_REVERSE_ORG_LEN + 8;

fn group_user_reverse_prefix(org_id: u64, group_id: u32) -> Vec<u8> {
  let mut out = table_prefix_with(SYS_ADMIN_GROUP_USER, GROUP_USER_REVERSE_ORG_LEN + 8);
  out.extend_from_slice(&org_id.to_be_bytes());
  out.push(GROUP_USER_REVERSE_TAG);
  out.extend_from_slice(&group_id.to_be_bytes());
  out
}

fn group_user_reverse_key(org_id: u64, group_id: u32, user_id: u64) -> Vec<u8> {
  let mut out = group_user_reverse_prefix(org_id, group_id);
  out.extend_from_slice(&user_id.to_be_bytes());
  out
}

fn parse_group_user_reverse_key(key: &[u8]) -> Option<(u64, u32, u64)> {
  if key.len() != GROUP_USER_REVERSE_LEN || key[PREFIX_LEN + 8] != GROUP_USER_REVERSE_TAG {
    return None;
  }
  let org_buf: [u8; 8] = key[PREFIX_LEN..PREFIX_LEN + 8].try_into().ok()?;
  let grp_buf: [u8; 4] = key[PREFIX_LEN + 9..PREFIX_LEN + 13].try_into().ok()?;
  let uid_buf: [u8; 8] = key[PREFIX_LEN + 13..].try_into().ok()?;
  Some((
    u64::from_be_bytes(org_buf),
    u32::from_be_bytes(grp_buf),
    u64::from_be_bytes(uid_buf),
  ))
}

fn parse_primary_group_user_key(key: &[u8]) -> Result<Option<GroupUserKey>> {
  match parse_group_user_key(key) {
    Some(row) => Ok(Some(row)),
    None if parse_group_user_reverse_key(key).is_some() => Ok(None),
    None => Err(Error::Corrupt),
  }
}

/// Tail tag separating reverse `(group, org)` grant rows from primary
/// `(org, group)` rows in `SYS_ADMIN_GROUP_ORG`.
const GROUP_ORG_REVERSE_TAG: u8 = 0xFF;
const GROUP_ORG_REVERSE_LEN: usize = PREFIX_LEN + 1 + 4 + 8;

fn group_org_reverse_prefix(group_id: u32) -> Vec<u8> {
  let mut out = table_prefix_with(SYS_ADMIN_GROUP_ORG, 1 + 4 + 8);
  out.push(GROUP_ORG_REVERSE_TAG);
  out.extend_from_slice(&group_id.to_be_bytes());
  out
}

fn group_org_reverse_key(org_id: u64, group_id: u32) -> Vec<u8> {
  let mut out = group_org_reverse_prefix(group_id);
  out.extend_from_slice(&org_id.to_be_bytes());
  out
}

fn parse_group_org_reverse_key(key: &[u8]) -> Option<(u32, u64)> {
  if key.len() != GROUP_ORG_REVERSE_LEN || key[PREFIX_LEN] != GROUP_ORG_REVERSE_TAG {
    return None;
  }
  let grp_buf: [u8; 4] = key[PREFIX_LEN + 1..PREFIX_LEN + 5].try_into().ok()?;
  let org_buf: [u8; 8] = key[PREFIX_LEN + 5..].try_into().ok()?;
  Some((u32::from_be_bytes(grp_buf), u64::from_be_bytes(org_buf)))
}

fn parse_primary_group_org_key(key: &[u8]) -> Result<Option<(u64, u32)>> {
  match parse_group_org_key(key) {
    Some(row) => Ok(Some(row)),
    None if parse_group_org_reverse_key(key).is_some() => Ok(None),
    None => Err(Error::Corrupt),
  }
}

fn decode_cpu_ms(raw: &[u8]) -> Result<u32> {
  let buf: [u8; 4] = raw.try_into().map_err(|_| Error::Corrupt)?;
  Ok(u32::from_be_bytes(buf))
}

fn decode_active_org(org_id: OrgId, raw: Option<&[u8]>) -> Result<()> {
  let raw = raw.ok_or(OrgError::UnknownOrg)?;
  let meta = OrgMetaRow::decode(raw)?.meta;
  if meta.org_id != org_id {
    return Err(Error::Corrupt);
  }
  if meta.suspended {
    return Err(Error::Forbidden("organization is suspended"));
  }
  Ok(())
}

fn decode_active_user(
  org_id: OrgId,
  user_id: UserId,
  require_enabled: bool,
  raw: Option<&[u8]>,
) -> Result<()> {
  let raw = raw.ok_or(Error::InvalidInput("unknown user"))?;
  let record = UserRecord::decode(raw)?;
  if record.org_id != org_id || record.user_id != user_id {
    return Err(Error::Corrupt);
  }
  if require_enabled && record.disabled {
    return Err(Error::Forbidden("user is disabled"));
  }
  Ok(())
}

impl<B: KvClient + Clone + 'static> GroupAdminSpi for TiKvAdminPlane<B> {
  async fn init_default_groups(
    &self,
    identity: &AdminIdentity,
    budget: TimeoutBudget,
  ) -> Result<()> {
    identity.require_platform()?;
    let mut txn = self.begin_optimistic(budget).await?;
    let key_li: Vec<Vec<u8>> = DEFAULT_GROUP_LI
      .iter()
      .map(|&(group_id, _)| group_key(group_id))
      .collect();
    let existing_li = txn.batch_get(&key_li).await?;
    let mut write_cnt = 0_usize;
    for ((&(_group_id, cpu_ms), key), existing) in
      DEFAULT_GROUP_LI.iter().zip(key_li.iter()).zip(existing_li)
    {
      if existing.is_none() {
        txn.put(key, &cpu_ms.to_be_bytes())?;
        write_cnt += 1;
      }
    }
    if write_cnt == 0 {
      txn.rollback().await?;
      return Ok(());
    }
    txn.commit().await?;
    Ok(())
  }

  async fn set_group(
    &self,
    identity: &AdminIdentity,
    group_id: u32,
    cpu_ms: u32,
    budget: TimeoutBudget,
  ) -> Result<()> {
    identity.require_platform()?;
    if group_id == 0 {
      return Err(Error::GroupNotFound);
    }
    if cpu_ms == 0 {
      return Err(Error::InvalidBudget);
    }
    let mut txn = self.begin_optimistic(budget).await?;
    let key = group_key(group_id);
    let encoded = cpu_ms.to_be_bytes();
    let existing = txn.get(&key).await?;
    if existing.as_deref() == Some(encoded.as_slice()) {
      txn.rollback().await?;
      return Ok(());
    }
    txn.put(&key, &encoded)?;
    txn.commit().await?;
    Ok(())
  }

  async fn delete_group(
    &self,
    identity: &AdminIdentity,
    group_id: u32,
    budget: TimeoutBudget,
  ) -> Result<bool> {
    identity.require_platform()?;
    if group_id == 0 {
      return Err(Error::GroupNotFound);
    }
    if group_id == DEFAULT_GROUP {
      return Err(Error::Conflict("default cpu group cannot be deleted"));
    }
    let mut txn = self.begin_pessimistic(budget).await?;
    let key = group_key(group_id);
    // Exclusive lock serializes with concurrent `grant_org_group` shared locks.
    txn.ensure_primary(&key);
    let val_li = txn.lock_and_fetch_li(from_ref(&key), false, false).await?;
    if val_li[0].is_none() {
      txn.rollback().await?;
      return Ok(false);
    }
    // Any grant that held the shared lock has committed before this exclusive
    // lock is granted, so a fresh timestamp observes every live grant while
    // blocking new grants until deletion finishes.
    let scan_ts = match self.control.tso().await {
      Ok(ts) => ts,
      Err(err) => {
        txn.rollback().await?;
        return Err(err.into());
      }
    };
    let pair_li = match self
      .scan_range_at(
        prefix_range(group_org_reverse_prefix(group_id)),
        u32::MAX,
        scan_ts,
        budget,
      )
      .await
    {
      Ok(pair_li) => pair_li,
      Err(err) => {
        txn.rollback().await?;
        return Err(err);
      }
    };
    let pair_cnt = pair_li.len();
    let primary_key_li = match pair_li.into_iter().try_fold(
      Vec::with_capacity(pair_cnt),
      |mut key_li, (key, _)| -> Result<Vec<Vec<u8>>> {
        let (row_group, row_org) = parse_group_org_reverse_key(&key).ok_or(Error::Corrupt)?;
        if row_group != group_id {
          return Err(Error::Corrupt);
        }
        key_li.push(group_org_key(row_org, row_group));
        Ok(key_li)
      },
    ) {
      Ok(key_li) => key_li,
      Err(err) => {
        txn.rollback().await?;
        return Err(err);
      }
    };
    let primary_val_li = if primary_key_li.is_empty() {
      Vec::new()
    } else {
      match self.batch_get_at(primary_key_li, scan_ts, budget).await {
        Ok(val_li) => val_li,
        Err(err) => {
          txn.rollback().await?;
          return Err(err);
        }
      }
    };
    let in_use = primary_val_li.iter().any(Option::is_some);
    if in_use {
      txn.rollback().await?;
      return Err(Error::Conflict(
        "cpu group is still granted to organizations",
      ));
    }
    txn.delete(&key)?;
    txn.commit().await?;
    Ok(true)
  }

  async fn get_group(&self, group_id: u32, budget: TimeoutBudget) -> Result<Option<CpuGroup>> {
    if group_id == 0 {
      return Err(Error::GroupNotFound);
    }
    let Some(raw) = self.get_one(group_key(group_id), budget).await? else {
      return Ok(None);
    };
    let cpu_ms = decode_cpu_ms(&raw)?;
    Ok(Some(CpuGroup { group_id, cpu_ms }))
  }

  async fn list_group_page(
    &self,
    after: Option<u32>,
    limit: usize,
    budget: TimeoutBudget,
  ) -> Result<Page<CpuGroup>> {
    let limit = Self::page_limit(limit);
    let prefix = group_prefix();
    let suffix = after.map(u32::to_be_bytes);
    let range = scan_range_from(&prefix, suffix.as_ref().map(<[u8; 4]>::as_slice));
    let fetch_limit = u32::try_from(limit + 1).unwrap_or(u32::MAX);
    let mut pair_li = self.scan_range(range, fetch_limit, budget).await?;
    let has_more = pair_li.len() > limit;
    pair_li.truncate(limit);
    let mut item_li = Vec::with_capacity(pair_li.len());
    for (key, raw) in pair_li {
      let group_id = parse_group_key(&key).ok_or(Error::Corrupt)?;
      let cpu_ms = decode_cpu_ms(&raw)?;
      item_li.push(CpuGroup { group_id, cpu_ms });
    }
    let next = if has_more {
      item_li
        .last()
        .map(|last| last.group_id.to_be_bytes().to_vec())
    } else {
      None
    };
    Ok(Page { item_li, next })
  }

  async fn grant_org_group(
    &self,
    identity: &AdminIdentity,
    org_id: OrgId,
    group_id: u32,
    budget: TimeoutBudget,
  ) -> Result<bool> {
    identity.require_platform()?;
    if org_id.get() == 0 {
      return Err(OrgError::UnknownOrg.into());
    }
    if group_id == 0 {
      return Err(Error::GroupNotFound);
    }
    let mut txn = self.begin_pessimistic(budget).await?;
    let def_key = group_key(group_id);
    let org_meta_key = org_key(org_id);
    let grant_key = group_org_key(org_id.get(), group_id);
    let reverse_key = group_org_reverse_key(org_id.get(), group_id);
    txn.ensure_primary(&def_key);
    // Shared locks on the group definition and org metadata serialize against
    // concurrent group deletion and organization suspension.
    let val_li = txn
      .lock_and_fetch_li(&[def_key, org_meta_key], false, true)
      .await?;
    if val_li[0].is_none() {
      txn.rollback().await?;
      return Err(Error::GroupNotFound);
    }
    if let Err(err) = decode_active_org(org_id, val_li[1].as_deref()) {
      txn.rollback().await?;
      return Err(err);
    }
    let existing = txn
      .lock_and_fetch_li(&[grant_key.clone(), reverse_key.clone()], false, false)
      .await?;
    if existing[0].is_some() {
      txn.rollback().await?;
      return Ok(false);
    }
    txn.put(&grant_key, &[1])?;
    txn.put(&reverse_key, &[1])?;
    txn.commit().await?;
    Ok(true)
  }

  async fn revoke_org_group(
    &self,
    identity: &AdminIdentity,
    org_id: OrgId,
    group_id: u32,
    budget: TimeoutBudget,
  ) -> Result<bool> {
    identity.require_platform()?;
    if org_id.get() == 0 {
      return Err(OrgError::UnknownOrg.into());
    }
    if group_id == 0 {
      return Err(Error::GroupNotFound);
    }
    let mut txn = self.begin_pessimistic(budget).await?;
    let grant_key = group_org_key(org_id.get(), group_id);
    let reverse_key = group_org_reverse_key(org_id.get(), group_id);
    txn.ensure_primary(&grant_key);
    // Exclusive lock serializes against `add_user_group`'s shared lock and
    // returns the latest committed value rather than the txn start snapshot.
    let val_li = txn
      .lock_and_fetch_li(&[grant_key.clone(), reverse_key.clone()], false, false)
      .await?;
    if val_li[0].is_none() {
      txn.rollback().await?;
      return Ok(false);
    }
    if val_li[1].is_some() {
      txn.delete(&reverse_key)?;
    }
    // A fresh timestamp after the exclusive grant lock observes every
    // selection committed by an earlier `add_user_group`, while blocking new
    // additions until this transaction commits.
    let scan_ts = match self.control.tso().await {
      Ok(ts) => ts,
      Err(err) => {
        txn.rollback().await?;
        return Err(err.into());
      }
    };
    let pair_li = match self
      .scan_range_at(
        prefix_range(group_user_reverse_prefix(org_id.get(), group_id)),
        u32::MAX,
        scan_ts,
        budget,
      )
      .await
    {
      Ok(pair_li) => pair_li,
      Err(err) => {
        txn.rollback().await?;
        return Err(err);
      }
    };
    let capacity = pair_li.len() * 2;
    let select_key_li = match pair_li.into_iter().try_fold(
      Vec::with_capacity(capacity),
      |mut key_li, (key, _)| -> Result<Vec<Vec<u8>>> {
        let (row_org, row_group, row_user) =
          parse_group_user_reverse_key(&key).ok_or(Error::Corrupt)?;
        if row_org != org_id.get() || row_group != group_id {
          return Err(Error::Corrupt);
        }
        key_li.push(group_user_key(row_org, row_user, row_group));
        key_li.push(key);
        Ok(key_li)
      },
    ) {
      Ok(key_li) => key_li,
      Err(err) => {
        txn.rollback().await?;
        return Err(err);
      }
    };
    let existing_li = match txn.lock_and_fetch_li(&select_key_li, false, false).await {
      Ok(existing_li) => existing_li,
      Err(err) => {
        txn.rollback().await?;
        return Err(err.into());
      }
    };
    for (key, existing) in select_key_li.iter().zip(existing_li) {
      if existing.is_some() {
        txn.delete(key)?;
      }
    }
    txn.delete(&grant_key)?;
    txn.commit().await?;
    Ok(true)
  }

  async fn list_org_group(
    &self,
    identity: &AdminIdentity,
    org_id: Option<OrgId>,
    budget: TimeoutBudget,
  ) -> Result<Vec<OrgCpuGroup>> {
    identity.require_viewer()?;
    let prefix = if identity.is_platform_admin() {
      match org_id {
        Some(target) => group_org_prefix(target.get()),
        None => group_org_all_prefix(),
      }
    } else {
      let target = identity.resolve_org(org_id)?;
      group_org_prefix(target.get())
    };
    let pair_li = self
      .scan_range(prefix_range(prefix), u32::MAX, budget)
      .await?;
    let mut row_li = Vec::with_capacity(pair_li.len());
    for (key, _) in pair_li {
      let Some((row_org, group_id)) = parse_primary_group_org_key(&key)? else {
        continue;
      };
      row_li.push(OrgCpuGroup {
        org_id: row_org,
        group_id,
      });
    }
    Ok(row_li)
  }

  async fn add_user_group(
    &self,
    identity: &AdminIdentity,
    org_id: Option<OrgId>,
    user_id: UserId,
    group_id: u32,
    budget: TimeoutBudget,
  ) -> Result<bool> {
    identity.require_org_admin()?;
    if group_id == 0 {
      return Err(Error::GroupNotFound);
    }
    if user_id.get() == 0 {
      return Err(Error::InvalidInput("user id must be positive"));
    }
    let target = identity.resolve_org(org_id)?;
    let grant_key = group_org_key(target.get(), group_id);
    let mut txn = self.begin_pessimistic(budget).await?;
    txn.ensure_primary(&grant_key);
    // Validate the organization and user inside the transaction against the
    // latest committed rows, holding shared locks that block concurrent
    // suspension, disabling and deletion until commit.
    let val_li = txn
      .lock_and_fetch_li(&[org_key(target), user_key(target, user_id)], false, true)
      .await?;
    let active = decode_active_org(target, val_li[0].as_deref())
      .and_then(|()| decode_active_user(target, user_id, true, val_li[1].as_deref()));
    if let Err(err) = active {
      txn.rollback().await?;
      return Err(err);
    }
    // Shared lock allows concurrent user additions while blocking concurrent revocation.
    let grant_val = txn
      .lock_and_fetch_li(from_ref(&grant_key), false, true)
      .await?;
    if grant_val[0].is_none() {
      txn.rollback().await?;
      return Err(Error::GroupNotGranted);
    }
    let select_key = group_user_key(target.get(), user_id.get(), group_id);
    let reverse_key = group_user_reverse_key(target.get(), group_id, user_id.get());
    let select_val = txn
      .lock_and_fetch_li(&[select_key.clone(), reverse_key.clone()], false, false)
      .await?;
    if select_val[0].is_some() {
      txn.rollback().await?;
      return Ok(false);
    }
    txn.put(&select_key, &[1])?;
    txn.put(&reverse_key, &[1])?;
    txn.commit().await?;
    Ok(true)
  }

  async fn remove_user_group(
    &self,
    identity: &AdminIdentity,
    org_id: Option<OrgId>,
    user_id: UserId,
    group_id: u32,
    budget: TimeoutBudget,
  ) -> Result<bool> {
    identity.require_org_admin()?;
    if group_id == 0 {
      return Err(Error::GroupNotFound);
    }
    let target = identity.resolve_org(org_id)?;
    let primary_key = group_user_key(target.get(), user_id.get(), group_id);
    let reverse_key = group_user_reverse_key(target.get(), group_id, user_id.get());
    let mut txn = self.begin_pessimistic(budget).await?;
    txn.ensure_primary(&primary_key);
    let existing = txn
      .lock_and_fetch_li(&[primary_key.clone(), reverse_key.clone()], false, false)
      .await?;
    if existing[0].is_none() {
      txn.rollback().await?;
      return Ok(false);
    }
    if existing[1].is_some() {
      txn.delete(&reverse_key)?;
    }
    txn.delete(&primary_key)?;
    txn.commit().await?;
    Ok(true)
  }

  async fn list_user_group(
    &self,
    identity: &AdminIdentity,
    org_id: Option<OrgId>,
    user_id: Option<UserId>,
    budget: TimeoutBudget,
  ) -> Result<Vec<UserCpuGroup>> {
    identity.require_viewer()?;
    let prefix = match (identity.is_platform_admin(), org_id, user_id) {
      (true, None, None) => group_user_all_prefix(),
      (true, None, Some(uid)) => match self.org.org_of_user(uid, budget).await? {
        Some(owner) => group_user_prefix(owner.get(), uid.get()),
        None => return Ok(Vec::new()),
      },
      _ => {
        let target = identity.resolve_org(org_id)?;
        match user_id {
          Some(uid) => group_user_prefix(target.get(), uid.get()),
          None => group_user_org_prefix(target.get()),
        }
      }
    };
    let pair_li = self
      .scan_range(prefix_range(prefix), u32::MAX, budget)
      .await?;
    let mut row_li = Vec::with_capacity(pair_li.len());
    for (key, _) in pair_li {
      let Some((row_org, row_user, group_id)) = parse_primary_group_user_key(&key)? else {
        continue;
      };
      if let Some(uid) = user_id
        && row_user != uid.get()
      {
        continue;
      }
      row_li.push(UserCpuGroup {
        org_id: row_org,
        user_id: row_user,
        group_id,
      });
    }
    Ok(row_li)
  }

  async fn effective_cpu_ms(
    &self,
    owner: Option<(OrgId, UserId)>,
    budget: TimeoutBudget,
  ) -> Result<u32> {
    Self::check_budget(budget)?;
    let ts = self.control.tso().await?;
    let group_id_li = self.effective_group_li(owner, ts, budget).await?;
    let key_li: Vec<Vec<u8>> = group_id_li
      .iter()
      .map(|&group_id| group_key(group_id))
      .collect();
    let val_li = self.batch_get_at(key_li, ts, budget).await?;
    decode_effective_cpu_ms(val_li)
  }

  async fn set_org_weight(
    &self,
    identity: &AdminIdentity,
    org_id: OrgId,
    weight: u32,
    budget: TimeoutBudget,
  ) -> Result<()> {
    identity.require_platform()?;
    if org_id.get() == 0 {
      return Err(OrgError::UnknownOrg.into());
    }
    let weight = NonZeroU32::new(weight).ok_or(Error::InvalidInput(
      "organization scheduling weight must be positive",
    ))?;
    if self.org.get_org(org_id, budget).await?.is_none() {
      return Err(OrgError::UnknownOrg.into());
    }
    let key = org_weight_key(org_id.get());
    let encoded = weight.get().to_be_bytes();
    let mut txn = self.begin_optimistic(budget).await?;
    let existing = txn.get(&key).await?;
    if existing.as_deref() == Some(encoded.as_slice()) {
      txn.rollback().await?;
      return Ok(());
    }
    txn.put(&key, &encoded)?;
    txn.commit().await?;
    Ok(())
  }

  async fn effective_org_weight(&self, org_id: OrgId, budget: TimeoutBudget) -> Result<NonZeroU32> {
    Self::check_budget(budget)?;
    if org_id.get() == 0 {
      return Err(OrgError::UnknownOrg.into());
    }
    let ts = self.control.tso().await?;
    let Some(raw) = self
      .get_at(org_weight_key(org_id.get()), ts, budget)
      .await?
    else {
      return Ok(ORG_WEIGHT_DEFAULT);
    };
    NonZeroU32::new(decode_cpu_ms(&raw)?).ok_or(Error::Corrupt)
  }
}

impl<B: KvClient + Clone + 'static> TiKvAdminPlane<B> {
  /// Resolves one user's effective CPU limit and organization scheduling weight
  /// from one PD TSO snapshot and one batched key read.
  ///
  /// # Errors
  ///
  /// Forwards budget, TSO, scan, read or corrupt record failures.
  pub async fn effective_policy(
    &self,
    owner: Option<(OrgId, UserId)>,
    org_id: OrgId,
    budget: TimeoutBudget,
  ) -> Result<(NonZeroU32, NonZeroU32)> {
    Self::check_budget(budget)?;
    if org_id.get() == 0 {
      return Err(OrgError::UnknownOrg.into());
    }
    let ts = self.control.tso().await?;
    let group_id_li = self.effective_group_li(owner, ts, budget).await?;
    let mut key_li: Vec<Vec<u8>> = group_id_li
      .iter()
      .map(|&group_id| group_key(group_id))
      .collect();
    key_li.push(org_weight_key(org_id.get()));
    let mut val_li = self.batch_get_at(key_li, ts, budget).await?;
    let weight_raw = val_li.pop().flatten();
    let max_ms = decode_effective_cpu_ms(val_li)?;
    let limit = NonZeroU32::new(max_ms).ok_or(Error::GroupNotFound)?;
    let weight = match weight_raw {
      None => ORG_WEIGHT_DEFAULT,
      Some(raw) => NonZeroU32::new(decode_cpu_ms(&raw)?).ok_or(Error::Corrupt)?,
    };
    Ok((limit, weight))
  }

  async fn effective_group_li(
    &self,
    owner: Option<(OrgId, UserId)>,
    ts: u64,
    budget: TimeoutBudget,
  ) -> Result<Vec<u32>> {
    let Some((org_id, user_id)) = owner else {
      return Ok(vec![DEFAULT_GROUP]);
    };
    let grant_pair_li = self
      .scan_range_at(
        prefix_range(group_org_prefix(org_id.get())),
        u32::MAX,
        ts,
        budget,
      )
      .await?;
    let user_pair_li = self
      .scan_range_at(
        prefix_range(group_user_prefix(org_id.get(), user_id.get())),
        u32::MAX,
        ts,
        budget,
      )
      .await?;
    let mut grant_set = BTreeSet::new();
    for (key, _) in grant_pair_li {
      let Some((_, group_id)) = parse_primary_group_org_key(&key)? else {
        continue;
      };
      grant_set.insert(group_id);
    }
    let mut matched_li = Vec::new();
    for (key, _) in user_pair_li {
      let Some((_, _, group_id)) = parse_primary_group_user_key(&key)? else {
        continue;
      };
      if grant_set.contains(&group_id) {
        matched_li.push(group_id);
      }
    }
    if matched_li.is_empty() {
      Ok(vec![DEFAULT_GROUP])
    } else {
      Ok(matched_li)
    }
  }
}

fn decode_effective_cpu_ms(val_li: Vec<Option<Vec<u8>>>) -> Result<u32> {
  let mut max_ms = 0_u32;
  for raw_opt in val_li {
    let raw = raw_opt.ok_or(Error::GroupNotFound)?;
    let ms = decode_cpu_ms(&raw)?;
    if ms == 0 {
      return Err(Error::InvalidBudget);
    }
    max_ms = max_ms.max(ms);
  }
  if max_ms == 0 {
    return Err(Error::GroupNotFound);
  }
  Ok(max_ms)
}
