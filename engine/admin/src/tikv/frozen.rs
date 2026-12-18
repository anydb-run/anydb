//! Frozen management account markers on TiKV.

use anydb_base::{OrgId, TimeoutBudget};
use anydb_kv::KvClient;

use super::TiKvAdminPlane;
use crate::{
  error::{Error, Result},
  key::{frozen_key, frozen_prefix, parse_frozen_key, scan_range_from},
  model::{AccountFrozen, AdminIdentity, Page},
  spi::FrozenAdminSpi,
};

fn decode_org_id(raw: &[u8]) -> Result<u64> {
  let buf: [u8; 8] = raw.try_into().map_err(|_| Error::Corrupt)?;
  let org_id = u64::from_be_bytes(buf);
  if org_id == 0 {
    return Err(Error::Corrupt);
  }
  Ok(org_id)
}

impl<B: KvClient + Clone + 'static> FrozenAdminSpi for TiKvAdminPlane<B> {
  async fn freeze_account(
    &self,
    identity: &AdminIdentity,
    login: &str,
    org_id: OrgId,
    budget: TimeoutBudget,
  ) -> Result<bool> {
    identity.require_platform()?;
    if login.is_empty() || login.len() > 512 {
      return Err(Error::InvalidInput("invalid login identifier"));
    }
    if org_id.get() == 0 {
      return Err(Error::InvalidInput("organization id must be positive"));
    }
    let mut txn = self.begin_optimistic(budget).await?;
    let key = frozen_key(login);
    let encoded = org_id.get().to_be_bytes();
    let existing = txn.get(&key).await?;
    if existing.as_deref() == Some(encoded.as_slice()) {
      txn.rollback().await?;
      return Ok(false);
    }
    txn.put(&key, &encoded)?;
    txn.commit().await?;
    Ok(true)
  }

  async fn unfreeze_account(
    &self,
    identity: &AdminIdentity,
    login: &str,
    budget: TimeoutBudget,
  ) -> Result<bool> {
    identity.require_platform()?;
    if login.is_empty() || login.len() > 512 {
      return Err(Error::InvalidInput("invalid login identifier"));
    }
    let mut txn = self.begin_optimistic(budget).await?;
    let key = frozen_key(login);
    if txn.get(&key).await?.is_none() {
      txn.rollback().await?;
      return Ok(false);
    }
    txn.delete(&key)?;
    txn.commit().await?;
    Ok(true)
  }

  async fn get_frozen_org(
    &self,
    identity: &AdminIdentity,
    login: &str,
    budget: TimeoutBudget,
  ) -> Result<Option<u64>> {
    identity.require_viewer()?;
    if login.is_empty() || login.len() > 512 {
      return Err(Error::InvalidInput("invalid login identifier"));
    }
    let Some(raw) = self.get_one(frozen_key(login), budget).await? else {
      return Ok(None);
    };
    let org_id = decode_org_id(&raw)?;
    if !identity.platform && org_id != identity.org_id.get() {
      return Err(Error::Forbidden("cross-organization access denied"));
    }
    Ok(Some(org_id))
  }

  async fn list_frozen_page(
    &self,
    identity: &AdminIdentity,
    after: Option<&str>,
    limit: usize,
    budget: TimeoutBudget,
  ) -> Result<Page<AccountFrozen>> {
    identity.require_viewer()?;
    let limit = Self::page_limit(limit);
    let prefix = frozen_prefix();
    let mut cursor = after.map(|s| s.as_bytes().to_vec());
    let mut item_li = Vec::with_capacity(limit + 1);
    let chunk_limit = u32::try_from(limit + 1).unwrap_or(u32::MAX);

    loop {
      let range = scan_range_from(&prefix, cursor.as_deref());
      let pair_li = self.scan_range(range, chunk_limit, budget).await?;
      if pair_li.is_empty() {
        break;
      }
      let exhausted = pair_li.len() < chunk_limit as usize;
      let mut last_suffix = None;
      for (key, raw) in pair_li {
        let login = parse_frozen_key(&key).ok_or(Error::Corrupt)?;
        last_suffix = Some(login.as_bytes().to_vec());
        let org_id = decode_org_id(&raw)?;
        if !identity.platform && org_id != identity.org_id.get() {
          continue;
        }
        item_li.push(AccountFrozen {
          login: login.to_owned(),
          org_id,
        });
        if item_li.len() > limit {
          break;
        }
      }
      if item_li.len() > limit || exhausted {
        break;
      }
      cursor = last_suffix;
    }

    let has_more = item_li.len() > limit;
    item_li.truncate(limit);
    let next = if has_more {
      item_li.last().map(|last| last.login.as_bytes().to_vec())
    } else {
      None
    };
    Ok(Page { item_li, next })
  }
}
