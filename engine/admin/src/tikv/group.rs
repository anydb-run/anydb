//! CPU group definition, org authorization, and user selection on TiKV.

use core::{num::NonZeroU32, slice::from_ref};
use std::collections::BTreeSet;

use anydb_base::{OrgId, TimeoutBudget, UserId, cpu::ORG_WEIGHT_DEFAULT};
use anydb_kv::KvClient;
use anydb_org::Error as OrgError;

use super::TiKvAdminPlane;
use crate::{
  error::{Error, Result},
  key::{
    group_key, group_org_all_prefix, group_org_key, group_org_prefix, group_prefix,
    group_user_all_prefix, group_user_key, group_user_org_prefix, group_user_prefix,
    org_weight_key, parse_group_key, parse_group_org_key, parse_group_user_key, prefix_range,
    scan_range_from,
  },
  model::{AdminIdentity, CpuGroup, OrgCpuGroup, Page, UserCpuGroup},
  rule::{DEFAULT_GROUP, DEFAULT_GROUP_LI},
  spi::GroupAdminSpi,
};

fn decode_cpu_ms(raw: &[u8]) -> Result<u32> {
  let buf: [u8; 4] = raw.try_into().map_err(|_| Error::Corrupt)?;
  Ok(u32::from_be_bytes(buf))
}

impl<B: KvClient + Clone + 'static> TiKvAdminPlane<B> {
  async fn ensure_active_org_user(
    &self,
    org_id: OrgId,
    user_id: UserId,
    require_enabled: bool,
    budget: TimeoutBudget,
  ) -> Result<()> {
    if user_id.get() == 0 {
      return Err(Error::InvalidInput("user id must be positive"));
    }
    let meta = self
      .org
      .get_org(org_id, budget)
      .await?
      .ok_or(OrgError::UnknownOrg)?;
    if meta.suspended {
      return Err(Error::Forbidden("organization is suspended"));
    }
    let record = self
      .org
      .get_user(org_id, user_id, budget)
      .await?
      .ok_or(Error::InvalidInput("unknown user"))?;
    if require_enabled && record.disabled {
      return Err(Error::Forbidden("user is disabled"));
    }
    Ok(())
  }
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
  ) -> Result<bool> {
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
      return Ok(false);
    }
    txn.put(&key, &encoded)?;
    txn.commit().await?;
    Ok(existing.is_none())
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
    let mut txn = self.begin_optimistic(budget).await?;
    let key = group_key(group_id);
    let Some(_) = txn.get(&key).await? else {
      txn.rollback().await?;
      return Ok(false);
    };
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
    if txn.get(&def_key).await?.is_none() {
      txn.rollback().await?;
      return Err(Error::GroupNotFound);
    }
    let grant_key = group_org_key(org_id.get(), group_id);
    if txn.get(&grant_key).await?.is_some() {
      txn.rollback().await?;
      return Ok(false);
    }
    txn.put(&grant_key, &[1])?;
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
    txn.ensure_primary(&grant_key);
    // Exclusive lock serializes against `add_user_group`'s shared lock.
    txn.lock(from_ref(&grant_key), false).await?;
    if txn.get(&grant_key).await?.is_none() {
      txn.rollback().await?;
      return Ok(false);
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
    let prefix = if identity.platform {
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
      let (row_org, group_id) = parse_group_org_key(&key).ok_or(Error::Corrupt)?;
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
    let target = identity.resolve_org(org_id)?;
    self
      .ensure_active_org_user(target, user_id, true, budget)
      .await?;

    let mut txn = self.begin_pessimistic(budget).await?;
    let grant_key = group_org_key(target.get(), group_id);
    txn.ensure_primary(&grant_key);
    // Shared lock allows concurrent user additions while blocking concurrent revocation.
    txn.lock_shared(from_ref(&grant_key), false).await?;
    if txn.get(&grant_key).await?.is_none() {
      txn.rollback().await?;
      return Err(Error::GroupNotGranted);
    }
    let user_key = group_user_key(target.get(), user_id.get(), group_id);
    if txn.get(&user_key).await?.is_some() {
      txn.rollback().await?;
      return Ok(false);
    }
    txn.put(&user_key, &[1])?;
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
    self
      .ensure_active_org_user(target, user_id, false, budget)
      .await?;

    let mut txn = self.begin_optimistic(budget).await?;
    let user_key = group_user_key(target.get(), user_id.get(), group_id);
    if txn.get(&user_key).await?.is_none() {
      txn.rollback().await?;
      return Ok(false);
    }
    txn.delete(&user_key)?;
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
    let prefix = if identity.platform && org_id.is_none() && user_id.is_none() {
      group_user_all_prefix()
    } else {
      let target = identity.resolve_org(org_id)?;
      match user_id {
        Some(uid) => group_user_prefix(target.get(), uid.get()),
        None => group_user_org_prefix(target.get()),
      }
    };
    let pair_li = self
      .scan_range(prefix_range(prefix), u32::MAX, budget)
      .await?;
    let mut row_li = Vec::with_capacity(pair_li.len());
    for (key, _) in pair_li {
      let (row_org, row_user, group_id) = parse_group_user_key(&key).ok_or(Error::Corrupt)?;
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
    let group_id_li: Vec<u32> = match owner {
      None => vec![DEFAULT_GROUP],
      Some((org_id, user_id)) => {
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
          let (_, group_id) = parse_group_org_key(&key).ok_or(Error::Corrupt)?;
          grant_set.insert(group_id);
        }
        let mut matched_li = Vec::new();
        for (key, _) in user_pair_li {
          let (_, _, group_id) = parse_group_user_key(&key).ok_or(Error::Corrupt)?;
          if grant_set.contains(&group_id) {
            matched_li.push(group_id);
          }
        }
        if matched_li.is_empty() {
          vec![DEFAULT_GROUP]
        } else {
          matched_li
        }
      }
    };
    let key_li: Vec<Vec<u8>> = group_id_li
      .iter()
      .map(|&group_id| group_key(group_id))
      .collect();
    let val_li = self.batch_get_at(key_li, ts, budget).await?;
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

  async fn set_org_weight(
    &self,
    identity: &AdminIdentity,
    org_id: OrgId,
    weight: u32,
    budget: TimeoutBudget,
  ) -> Result<bool> {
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
      return Ok(false);
    }
    txn.put(&key, &encoded)?;
    txn.commit().await?;
    Ok(existing.is_none())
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
