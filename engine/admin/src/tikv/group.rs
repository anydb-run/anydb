//! CPU group definition, org authorization, and user selection on TiKV.

use core::{
  cell::RefCell,
  future::{Future, poll_fn},
  num::NonZeroU32,
  pin::pin,
  slice::from_ref,
  task::Poll,
};
use std::time::{Duration, Instant};

use anydb_base::{
  OrgId, TimeoutBudget, UserId,
  cpu::{GroupCache, ORG_WEIGHT_DEFAULT},
};
use anydb_kv::KvClient;
use anydb_org::{Error as OrgError, OrgMetaRow, UserRecord, org_key, user_key};
use ihash::{HashMap, HashSet};

use super::TiKvAdminPlane;
use crate::{
  error::{Error, Result},
  key::{
    group_key, group_org_all_prefix, group_org_key, group_org_prefix, group_org_reverse_key,
    group_org_reverse_prefix, group_prefix, group_user_all_prefix, group_user_key,
    group_user_org_prefix, group_user_prefix, group_user_reverse_key, group_user_reverse_prefix,
    org_weight_key, parse_group_key, parse_group_org_key, parse_group_org_reverse_key,
    parse_group_user_key, parse_group_user_reverse_key, prefix_range, scan_range_from,
  },
  model::{AdminIdentity, CpuGroup, OrgCpuGroup, Page, UserCpuGroup},
  rule::{DEFAULT_GROUP, DEFAULT_GROUP_LI},
  spi::GroupAdminSpi,
};

/// Batch size for reverse-index probes during `delete_group`.
const DELETE_PROBE_BATCH: u32 = 64;
/// Batch size for paged user-selection deletion during `revoke_org_group`.
const REVOKE_BATCH_ROWS: u32 = 64;
/// Bounded TTL of the per-core `SYS_ADMIN_GROUP` definition cache.
const GROUP_DEF_TTL: Duration = Duration::from_secs(60);

struct GroupDefCache {
  cluster_id: u64,
  keyspace_id: u32,
  loaded_at: Option<Instant>,
  defs: Option<HashMap<u32, u32>>,
}

impl GroupDefCache {
  const fn empty() -> Self {
    Self { cluster_id: 0, keyspace_id: 0, loaded_at: None, defs: None }
  }

  fn is_fresh(&self, cluster_id: u64, keyspace_id: u32) -> bool {
    self.cluster_id == cluster_id
      && self.keyspace_id == keyspace_id
      && self.defs.is_some()
      && self.loaded_at.is_some_and(|at| at.elapsed() < GROUP_DEF_TTL)
  }

  fn clear(&mut self) {
    self.loaded_at = None;
    self.defs = None;
  }
}

thread_local! {
  static GROUP_DEF_CACHE: RefCell<GroupDefCache> = const { RefCell::new(GroupDefCache::empty()) };
}

/// Polls two futures concurrently on the current task without spawning.
async fn join2<A, B, FA: Future<Output = A>, FB: Future<Output = B>>(fa: FA, fb: FB) -> (A, B) {
  let (mut fa, mut fb, mut oa, mut ob) = (pin!(fa), pin!(fb), None, None);
  poll_fn(|cx| {
    if oa.is_none()
      && let Poll::Ready(v) = fa.as_mut().poll(cx)
    {
      oa = Some(v);
    }
    if ob.is_none()
      && let Poll::Ready(v) = fb.as_mut().poll(cx)
    {
      ob = Some(v);
    }
    match (oa.take(), ob.take()) {
      (Some(a), Some(b)) => Poll::Ready((a, b)),
      (a, b) => {
        oa = a;
        ob = b;
        Poll::Pending
      }
    }
  })
  .await
}

fn decode_nz_cpu_ms(raw: &[u8]) -> Result<u32> {
  let ms = decode_cpu_ms(raw)?;
  if ms == 0 { Err(Error::InvalidBudget) } else { Ok(ms) }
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
      Self::invalidate_group_defs_local();
      return Ok(());
    }
    txn.commit().await?;
    Self::invalidate_group_defs_local();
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
    Self::invalidate_group_def_local(group_id);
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
    let in_use: Result<bool> = async {
      let scan_ts = self.control.tso().await?;
      let prefix = group_org_reverse_prefix(group_id);
      let mut cursor: Option<Vec<u8>> = None;
      loop {
        Self::check_budget(budget)?;
        let pair_li = self
          .scan_range_at(
            scan_range_from(&prefix, cursor.as_deref()),
            DELETE_PROBE_BATCH,
            scan_ts,
            budget,
          )
          .await?;
        if pair_li.is_empty() {
          return Ok(false);
        }
        let exhausted = pair_li.len() < DELETE_PROBE_BATCH as usize;
        cursor = pair_li
          .last()
          .and_then(|(k, _)| k.get(prefix.len()..).map(<[u8]>::to_vec));
        let mut primary_key_li = Vec::with_capacity(pair_li.len());
        for (rev_key, _) in pair_li {
          let (row_group, row_org) = parse_group_org_reverse_key(&rev_key).ok_or(Error::Corrupt)?;
          if row_group != group_id {
            return Err(Error::Corrupt);
          }
          primary_key_li.push(group_org_key(row_org, row_group));
        }
        let primary_val_li = self.batch_get_at(primary_key_li, scan_ts, budget).await?;
        if primary_val_li.iter().any(Option::is_some) {
          return Ok(true);
        }
        if exhausted {
          return Ok(false);
        }
      }
    }
    .await;
    match in_use {
      Ok(false) => {}
      Ok(true) => {
        txn.rollback().await?;
        return Err(Error::Conflict(
          "cpu group is still granted to organizations",
        ));
      }
      Err(err) => {
        txn.rollback().await?;
        return Err(err);
      }
    }
    txn.delete(&key)?;
    txn.commit().await?;
    Self::invalidate_group_def_local(group_id);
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

  async fn list_group_page(&self, after: Option<u32>, limit: usize, budget: TimeoutBudget) -> Result<Page<CpuGroup>> {
    let limit = Self::page_limit(limit);
    let prefix = group_prefix();
    let suffix = after.map(u32::to_be_bytes);
    let range = scan_range_from(&prefix, suffix.as_ref().map(<[u8; 4]>::as_slice));
    let mut pair_li = self.scan_range(range, u32::try_from(limit + 1).unwrap_or(u32::MAX), budget).await?;
    let has_more = pair_li.len() > limit;
    pair_li.truncate(limit);
    let mut item_li = Vec::with_capacity(pair_li.len());
    for (key, raw) in pair_li {
      item_li.push(CpuGroup { group_id: parse_group_key(&key).ok_or(Error::Corrupt)?, cpu_ms: decode_cpu_ms(&raw)? });
    }
    let next = has_more.then(|| item_li.last().map(|last| last.group_id.to_be_bytes().to_vec())).flatten();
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
    GroupCache::invalidate_org_local(org_id);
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
    let val_li = txn
      .lock_and_fetch_li(&[grant_key.clone(), reverse_key.clone()], false, false)
      .await?;
    if val_li[0].is_none() {
      txn.rollback().await?;
      return Ok(false);
    }
    // Delete the grant row first so concurrent `add_user_group` calls are
    // blocked before user selection rows are reclaimed in bounded batches.
    if val_li[1].is_some() {
      txn.delete(&reverse_key)?;
    }
    txn.delete(&grant_key)?;
    txn.commit().await?;
    GroupCache::invalidate_org_local(org_id);

    let scan_ts = self.control.tso().await?;
    let rev_prefix = group_user_reverse_prefix(org_id.get(), group_id);
    let mut cursor: Option<Vec<u8>> = None;
    loop {
      Self::check_budget(budget)?;
      let pair_li = self
        .scan_range_at(
          scan_range_from(&rev_prefix, cursor.as_deref()),
          REVOKE_BATCH_ROWS,
          scan_ts,
          budget,
        )
        .await?;
      if pair_li.is_empty() {
        break;
      }
      let exhausted = pair_li.len() < REVOKE_BATCH_ROWS as usize;
      cursor = pair_li
        .last()
        .and_then(|(k, _)| k.get(rev_prefix.len()..).map(<[u8]>::to_vec));
      let mut select_key_li = Vec::with_capacity(pair_li.len() * 2);
      for (key, _) in pair_li {
        let (row_org, row_group, row_user) =
          parse_group_user_reverse_key(&key).ok_or(Error::Corrupt)?;
        if row_org != org_id.get() || row_group != group_id {
          return Err(Error::Corrupt);
        }
        select_key_li.push(group_user_key(row_org, row_user, row_group));
        select_key_li.push(key);
      }
      if let Some(primary) = select_key_li.first() {
        let mut batch_txn = self.begin_pessimistic(budget).await?;
        batch_txn.ensure_primary(primary);
        let existing_li = batch_txn
          .lock_and_fetch_li(&select_key_li, false, false)
          .await?;
        let mut deleted = false;
        for (key, existing) in select_key_li.iter().zip(existing_li) {
          if existing.is_some() {
            batch_txn.delete(key)?;
            deleted = true;
          }
        }
        if deleted {
          batch_txn.commit().await?;
        } else {
          batch_txn.rollback().await?;
        }
      }
      if exhausted {
        break;
      }
    }
    GroupCache::invalidate_org_local(org_id);
    Ok(true)
  }

  async fn list_org_group(&self, identity: &AdminIdentity, org_id: Option<OrgId>, budget: TimeoutBudget) -> Result<Vec<OrgCpuGroup>> {
    identity.require_viewer()?;
    let prefix = if identity.is_platform_admin() {
      org_id.map_or_else(group_org_all_prefix, |target| group_org_prefix(target.get()))
    } else {
      group_org_prefix(identity.resolve_org(org_id)?.get())
    };
    let pair_li = self.scan_range(prefix_range(prefix), u32::MAX, budget).await?;
    let mut row_li = Vec::with_capacity(pair_li.len());
    for (key, _) in pair_li {
      let (row_org, group_id) = parse_group_org_key(&key).ok_or(Error::Corrupt)?;
      row_li.push(OrgCpuGroup { org_id: row_org, group_id });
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
    let val_li = txn
      .lock_and_fetch_li(&[org_key(target), user_key(target, user_id)], false, true)
      .await?;
    let active = decode_active_org(target, val_li[0].as_deref())
      .and_then(|()| decode_active_user(target, user_id, true, val_li[1].as_deref()));
    if let Err(err) = active {
      txn.rollback().await?;
      return Err(err);
    }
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
    GroupCache::invalidate_user_local(target, user_id);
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
    GroupCache::invalidate_user_local(target, user_id);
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
        user_id.map_or_else(|| group_user_org_prefix(target.get()), |uid| group_user_prefix(target.get(), uid.get()))
      }
    };
    let pair_li = self.scan_range(prefix_range(prefix), u32::MAX, budget).await?;
    let mut row_li = Vec::with_capacity(pair_li.len());
    for (key, _) in pair_li {
      let (row_org, row_user, group_id) = parse_group_user_key(&key).ok_or(Error::Corrupt)?;
      if user_id.is_none_or(|uid| row_user == uid.get()) {
        row_li.push(UserCpuGroup { org_id: row_org, user_id: row_user, group_id });
      }
    }
    Ok(row_li)
  }

  async fn effective_cpu_ms(&self, owner: Option<(OrgId, UserId)>, budget: TimeoutBudget) -> Result<u32> {
    Self::check_budget(budget)?;
    let ts = self.control.tso().await?;
    let group_id_li = self.effective_group_li(owner, ts, budget).await?;
    self.resolve_max_cpu_ms(&group_id_li, ts, budget).await
  }

  async fn set_org_weight(&self, identity: &AdminIdentity, org_id: OrgId, weight: u32, budget: TimeoutBudget) -> Result<()> {
    identity.require_platform()?;
    if org_id.get() == 0 { return Err(OrgError::UnknownOrg.into()); }
    let weight = NonZeroU32::new(weight).ok_or(Error::InvalidInput("organization scheduling weight must be positive"))?;
    if self.org.get_org(org_id, budget).await?.is_none() { return Err(OrgError::UnknownOrg.into()); }
    let (key, encoded) = (org_weight_key(org_id.get()), weight.get().to_be_bytes());
    let mut txn = self.begin_optimistic(budget).await?;
    if txn.get(&key).await?.as_deref() == Some(encoded.as_slice()) {
      txn.rollback().await?;
      return Ok(());
    }
    txn.put(&key, &encoded)?;
    txn.commit().await?;
    GroupCache::invalidate_org_local(org_id);
    Ok(())
  }

  async fn effective_org_weight(&self, org_id: OrgId, budget: TimeoutBudget) -> Result<NonZeroU32> {
    Self::check_budget(budget)?;
    if org_id.get() == 0 { return Err(OrgError::UnknownOrg.into()); }
    let ts = self.control.tso().await?;
    let Some(raw) = self.get_at(org_weight_key(org_id.get()), ts, budget).await? else { return Ok(ORG_WEIGHT_DEFAULT); };
    NonZeroU32::new(decode_cpu_ms(&raw)?).ok_or(Error::Corrupt)
  }
}

impl<B: KvClient + Clone + 'static> TiKvAdminPlane<B> {
  /// Clears the per-core `SYS_ADMIN_GROUP` definition cache and all local group policy caches.
  pub fn invalidate_group_defs_local() {
    GROUP_DEF_CACHE.with(|cache| cache.borrow_mut().clear());
    GroupCache::invalidate_all_local();
  }

  /// Invalidates one group definition and all local group policy caches.
  pub fn invalidate_group_def_local(group_id: u32) {
    GROUP_DEF_CACHE.with(|cache| {
      let mut cache = cache.borrow_mut();
      if let Some(defs) = cache.defs.as_mut() {
        defs.remove(&group_id);
      }
      cache.loaded_at = None;
    });
    GroupCache::invalidate_all_local();
  }

  /// Resolves one user's effective CPU limit and organization scheduling weight
  /// using the per-core `SYS_ADMIN_GROUP` cache and concurrent org/user scans.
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
    let (group_id_li, weight_raw) = join2(
      self.effective_group_li(owner, ts, budget),
      self.get_at(org_weight_key(org_id.get()), ts, budget),
    )
    .await;
    let max_ms = self.resolve_max_cpu_ms(&group_id_li?, ts, budget).await?;
    let limit = NonZeroU32::new(max_ms).ok_or(Error::GroupNotFound)?;
    let weight = match weight_raw? {
      None => ORG_WEIGHT_DEFAULT,
      Some(raw) => NonZeroU32::new(decode_cpu_ms(&raw)?).ok_or(Error::Corrupt)?,
    };
    Ok((limit, weight))
  }

  async fn resolve_max_cpu_ms(
    &self,
    group_id_li: &[u32],
    ts: u64,
    budget: TimeoutBudget,
  ) -> Result<u32> {
    let (cluster_id, keyspace_id) = (self.control.cluster_id(), self.control.keyspace().id().get());
    let fresh = GROUP_DEF_CACHE.with(|c| c.borrow().is_fresh(cluster_id, keyspace_id));
    if !fresh {
      let pair_li = self.scan_range_at(prefix_range(group_prefix()), u32::MAX, ts, budget).await?;
      let mut defs = HashMap::default();
      for (key, raw) in pair_li {
        let group_id = parse_group_key(&key).ok_or(Error::Corrupt)?;
        defs.insert(group_id, decode_nz_cpu_ms(&raw)?);
      }
      GROUP_DEF_CACHE.with(|c| {
        let mut c = c.borrow_mut();
        *c = GroupDefCache { cluster_id, keyspace_id, loaded_at: Some(Instant::now()), defs: Some(defs) };
      });
    }
    let (mut max_ms, mut missing_li) = (0_u32, Vec::new());
    GROUP_DEF_CACHE.with(|c| {
      let c = c.borrow();
      for &gid in group_id_li {
        match c.defs.as_ref().and_then(|d| d.get(&gid)).copied() {
          Some(ms) => max_ms = max_ms.max(ms),
          None => missing_li.push(gid),
        }
      }
    });
    if !missing_li.is_empty() {
      let key_li = missing_li.iter().map(|&id| group_key(id)).collect();
      let val_li = self.batch_get_at(key_li, ts, budget).await?;
      for (gid, raw_opt) in missing_li.into_iter().zip(val_li) {
        let ms = decode_nz_cpu_ms(&raw_opt.ok_or(Error::GroupNotFound)?)?;
        max_ms = max_ms.max(ms);
        GROUP_DEF_CACHE.with(|c| {
          let mut c = c.borrow_mut();
          if c.cluster_id == cluster_id && c.keyspace_id == keyspace_id && let Some(d) = c.defs.as_mut() {
            d.insert(gid, ms);
          }
        });
      }
    }
    if max_ms == 0 { Err(Error::GroupNotFound) } else { Ok(max_ms) }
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
    let (grant_res, user_res) = join2(
      self.scan_range_at(prefix_range(group_org_prefix(org_id.get())), u32::MAX, ts, budget),
      self.scan_range_at(prefix_range(group_user_prefix(org_id.get(), user_id.get())), u32::MAX, ts, budget),
    )
    .await;
    let mut grant_set = HashSet::default();
    for (key, _) in grant_res? {
      let (_, gid) = parse_group_org_key(&key).ok_or(Error::Corrupt)?;
      grant_set.insert(gid);
    }
    let mut matched_li = Vec::new();
    for (key, _) in user_res? {
      let (_, _, gid) = parse_group_user_key(&key).ok_or(Error::Corrupt)?;
      if grant_set.contains(&gid) {
        matched_li.push(gid);
      }
    }
    Ok(if matched_li.is_empty() { vec![DEFAULT_GROUP] } else { matched_li })
  }
}
