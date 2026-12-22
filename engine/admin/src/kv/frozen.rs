//! Frozen management account markers in KV storage.

use core::cell::Cell;

use anydb_base::{OrgId, TimeoutBudget};
use anydb_kv_spi::{KvStore, KvTxn};

use super::KvAdminPlane;
use crate::{
  error::{Error, Result},
  key::{frozen_key, frozen_org_prefix, frozen_prefix, parse_frozen_key, scan_range_from},
  model::{AccountFrozen, AdminIdentity, Page},
  spi::FrozenAdminSpi,
};

/// Marker byte stored for each frozen account row.
const FROZEN_MARKER: &[u8] = &[1];
/// Longest accepted management login identifier.
const MAX_LOGIN_LEN: usize = 512;

thread_local! {
  /// Monotonic per-core generation bumped whenever a frozen account marker changes locally.
  static FROZEN_GEN: Cell<u64> = const { Cell::new(0) };
}

fn check_login(login: &str) -> Result<()> {
  if login.is_empty() || login.len() > MAX_LOGIN_LEN {
    return Err(Error::InvalidInput("invalid login identifier"));
  }
  Ok(())
}

impl<B: KvStore + Clone + 'static> KvAdminPlane<B> {
  /// Current per-core invalidation generation for frozen account markers.
  #[inline]
  pub fn frozen_gen() -> u64 {
    FROZEN_GEN.with(Cell::get)
  }

  /// Advances the per-core frozen-marker generation so cached login probes revalidate.
  #[inline]
  pub fn invalidate_frozen_local() {
    FROZEN_GEN.with(|cell| cell.set(cell.get().saturating_add(1)));
  }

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
}

impl<B: KvStore + Clone + 'static> FrozenAdminSpi for KvAdminPlane<B> {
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
    let deadline = Self::budget_deadline(budget)?;
    let mut txn = self.begin_txn(budget).await?;
    let key = frozen_key(org_id.get(), login);
    let existing = txn
      .get(&key, deadline)
      .await
      .map_err(|err| Self::map_kv_err(err, budget))?;
    if existing.as_deref() == Some(FROZEN_MARKER) {
      txn
        .rollback()
        .await
        .map_err(|err| Self::map_kv_err(err, budget))?;
      return Ok(false);
    }
    txn
      .put(key, FROZEN_MARKER.to_vec())
      .map_err(|err| Self::map_kv_err(err, budget))?;
    txn
      .commit(deadline)
      .await
      .map_err(|err| Self::map_kv_err(err, budget))?;
    Self::invalidate_frozen_local();
    Ok(true)
  }

  async fn unfreeze_account(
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
    let deadline = Self::budget_deadline(budget)?;
    let key = frozen_key(org_id.get(), login);
    let mut txn = self.begin_txn(budget).await?;
    if txn
      .get(&key, deadline)
      .await
      .map_err(|err| Self::map_kv_err(err, budget))?
      .is_none()
    {
      txn
        .rollback()
        .await
        .map_err(|err| Self::map_kv_err(err, budget))?;
      return Ok(false);
    }
    txn
      .delete(key)
      .map_err(|err| Self::map_kv_err(err, budget))?;
    txn
      .commit(deadline)
      .await
      .map_err(|err| Self::map_kv_err(err, budget))?;
    Self::invalidate_frozen_local();
    Ok(true)
  }

  async fn get_frozen_org(
    &self,
    identity: &AdminIdentity,
    login: &str,
    org_id: OrgId,
    budget: TimeoutBudget,
  ) -> Result<Option<u64>> {
    identity.require_viewer()?;
    check_login(login)?;
    if org_id.get() == 0 {
      return Err(Error::InvalidInput("organization id must be positive"));
    }
    let org_id = identity.resolve_org(Some(org_id))?;
    let found = self
      .get_one(frozen_key(org_id.get(), login), budget)
      .await?
      .is_some();
    Ok(found.then_some(org_id.get()))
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
    let ts = self.snapshot_ts(budget).await?;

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
