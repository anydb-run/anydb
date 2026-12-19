//! Frozen management account markers on TiKV.

use anydb_base::{OrgId, TimeoutBudget};
use anydb_kv::KvClient;

use super::TiKvAdminPlane;
use crate::{
  error::{Error, Result},
  key::{
    frozen_key, frozen_org_prefix, frozen_prefix, parse_frozen_key, scan_range_from,
  },
  model::{AccountFrozen, AdminIdentity, Page},
  spi::FrozenAdminSpi,
};

/// Marker byte stored for each frozen account row.
const FROZEN_MARKER: &[u8] = &[1];
/// Longest accepted management login identifier.
const MAX_LOGIN_LEN: usize = 512;

fn check_login(login: &str) -> Result<()> {
  if login.is_empty() || login.len() > MAX_LOGIN_LEN {
    return Err(Error::InvalidInput("invalid login identifier"));
  }
  Ok(())
}

impl<B: KvClient + Clone + 'static> TiKvAdminPlane<B> {
  /// Whether `login` is frozen inside `org_id`.
  ///
  /// The login authentication path calls this before completing a handshake,
  /// so a frozen account is rejected immediately and only becomes usable again
  /// after its marker is removed.
  pub async fn is_account_frozen(
    &self,
    org_id: OrgId,
    login: &str,
    budget: TimeoutBudget,
  ) -> Result<bool> {
    if org_id.get() == 0 || check_login(login).is_err() {
      return Ok(false);
    }
    Ok(
      self
        .get_one(frozen_key(org_id.get(), login), budget)
        .await?
        .is_some(),
    )
  }

  /// Collects every `(key, org_id)` marker of `login` from one snapshot.
  async fn frozen_marker_li(
    &self,
    login: &str,
    budget: TimeoutBudget,
  ) -> Result<Vec<(Vec<u8>, u64)>> {
    let ts = self.control.tso().await?;
    let pair_li = self
      .scan_range_at(scan_range_from(&frozen_prefix(), None), u32::MAX, ts, budget)
      .await?;
    let mut marker_li = Vec::new();
    for (key, _) in pair_li {
      let org_id = {
        let part = parse_frozen_key(&key).ok_or(Error::Corrupt)?;
        (part.login == login).then_some(part.org_id)
      };
      if let Some(org_id) = org_id {
        marker_li.push((key, org_id));
      }
    }
    Ok(marker_li)
  }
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
    check_login(login)?;
    if org_id.get() == 0 {
      return Err(Error::InvalidInput("organization id must be positive"));
    }
    let mut txn = self.begin_optimistic(budget).await?;
    let key = frozen_key(org_id.get(), login);
    let existing = txn.get(&key).await?;
    if existing.as_deref() == Some(FROZEN_MARKER) {
      txn.rollback().await?;
      return Ok(false);
    }
    txn.put(&key, FROZEN_MARKER)?;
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
    check_login(login)?;
    // The platform operator removes the login from every organization that
    // still holds a marker, using one read snapshot to locate the exact keys.
    let marker_li = self.frozen_marker_li(login, budget).await?;
    if marker_li.is_empty() {
      return Ok(false);
    }
    let mut txn = self.begin_optimistic(budget).await?;
    for (key, _) in &marker_li {
      txn.delete(key)?;
    }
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
    check_login(login)?;
    if !identity.is_platform_admin() {
      let org_id = identity.org_id;
      let found = self
        .get_one(frozen_key(org_id.get(), login), budget)
        .await?
        .is_some();
      return Ok(found.then_some(org_id.get()));
    }
    Ok(
      self
        .frozen_marker_li(login, budget)
        .await?
        .first()
        .map(|(_, org_id)| *org_id),
    )
  }

  async fn list_frozen_page(
    &self,
    identity: &AdminIdentity,
    after: Option<&[u8]>,
    limit: usize,
    budget: TimeoutBudget,
  ) -> Result<Page<AccountFrozen>> {
    identity.require_viewer()?;
    let limit = Self::page_limit(limit);
    let prefix = if identity.is_platform_admin() {
      frozen_prefix()
    } else {
      frozen_org_prefix(identity.org_id.get())
    };
    let mut cursor = after.map(<[u8]>::to_vec);
    let mut item_li = Vec::with_capacity(limit + 1);
    let mut cursor_li: Vec<Vec<u8>> = Vec::with_capacity(limit + 1);
    let chunk_limit = u32::try_from(limit + 1).unwrap_or(u32::MAX);
    // One snapshot timestamp serves every chunk of this page.
    let ts = self.control.tso().await?;

    loop {
      let range = scan_range_from(&prefix, cursor.as_deref());
      let pair_li = self.scan_range_at(range, chunk_limit, ts, budget).await?;
      if pair_li.is_empty() {
        break;
      }
      let exhausted = pair_li.len() < chunk_limit as usize;
      let mut last_suffix = None;
      for (key, _) in pair_li {
        let suffix = key[prefix.len()..].to_vec();
        last_suffix = Some(suffix.clone());
        let part = parse_frozen_key(&key).ok_or(Error::Corrupt)?;
        cursor_li.push(suffix);
        item_li.push(AccountFrozen {
          login: part.login.to_owned(),
          org_id: part.org_id,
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
    cursor_li.truncate(limit);
    let next = if has_more { cursor_li.pop() } else { None };
    Ok(Page { item_li, next })
  }
}
