//! Database resource point reads and visibility-filtered listings.

use core::slice::from_ref;
use std::time::Instant;

use anydb_base::{
  DatabaseId, OrgId, PrefixRange, TimeoutBudget, UserId, next_key, tso_physical_ms,
};
use anydb_kv::{GetReq, ReadMode, ScanReq};

use super::{
  super::{OrgMetaRecorder, REQUEST_SOURCE, TiKvOrgStore, provision::parse_install_locator},
  DB_RESOURCE_PAGE_MAX,
};
use crate::{
  DbResource, Error, OrgMeta, OrgRole, Result,
  error::check_budget,
  key::{
    db_install_key, db_org_index_key, db_resource_key, db_resource_prefix, decode_u64_be,
    org_role_key, parse_db_resource_key, user_key,
  },
  model::{DbResourceEntry, DbResourcePage, DbResourceState, DbResourceVisibility, UserRecord},
};

impl<B: anydb_kv::KvClient + Clone + 'static, R: OrgMetaRecorder> TiKvOrgStore<B, R> {
  /// Reads one batch of keys at the same snapshot timestamp.
  pub(in crate::tikv) async fn get_many(
    &self,
    key_li: &[Vec<u8>],
    ts: u64,
    budget: TimeoutBudget,
  ) -> Result<Vec<Option<Vec<u8>>>> {
    if key_li.is_empty() {
      return Ok(Vec::new());
    }
    let req = GetReq {
      key_li: key_li.to_vec(),
      ts,
      mode: ReadMode::Leader,
      budget,
      now: Instant::now(),
      request_source: Some(REQUEST_SOURCE.into()),
    };
    let value_li = self.backend.get(req).await?;
    if value_li.len() != key_li.len() {
      return Err(Error::CorruptValue);
    }
    Ok(value_li)
  }

  /// Resolves the owning organization of `db_id` in O(1).
  pub async fn org_of_db(&self, db_id: DatabaseId, budget: TimeoutBudget) -> Result<Option<OrgId>> {
    check_budget(&budget)?;
    if db_id.get() == 0 {
      return Ok(None);
    }
    let ts = self.backend.tso().await?;
    let Some(raw) = self.get_one(&db_org_index_key(db_id), ts, budget).await? else {
      return Ok(None);
    };
    Ok(Some(OrgId::new(decode_u64_be(&raw)?)))
  }

  /// Looks up one database resource entry with derived visibility state in O(1).
  pub async fn get_db_resource_entry(
    &self,
    org_id: OrgId,
    db_id: DatabaseId,
    budget: TimeoutBudget,
  ) -> Result<Option<DbResourceEntry>> {
    Ok(
      self
        .get_db_resource_entry_li(org_id, from_ref(&db_id), budget)
        .await?
        .into_iter()
        .next(),
    )
  }

  /// Looks up one batch of database resource entries with derived visibility
  /// state at a single snapshot timestamp.
  pub async fn get_db_resource_entry_li(
    &self,
    org_id: OrgId,
    db_id_li: &[DatabaseId],
    budget: TimeoutBudget,
  ) -> Result<Vec<DbResourceEntry>> {
    check_budget(&budget)?;
    if db_id_li.is_empty() {
      return Ok(Vec::new());
    }
    let ts = self.backend.tso().await?;
    let Some(meta) = self.org_at(org_id, ts, budget).await? else {
      return Ok(Vec::new());
    };
    let key_li: Vec<Vec<u8>> = db_id_li
      .iter()
      .map(|&db_id| db_resource_key(org_id, db_id))
      .collect();
    let raw_li = self.get_many(&key_li, ts, budget).await?;
    let mut resource_li = Vec::with_capacity(db_id_li.len());
    for (&db_id, raw) in db_id_li.iter().zip(raw_li) {
      let Some(raw) = raw else {
        continue;
      };
      let resource = DbResource::decode(&raw)?;
      if resource.org_id != org_id || resource.db_id != db_id {
        return Err(Error::CorruptValue);
      }
      resource_li.push(resource);
    }
    if resource_li.is_empty() {
      return Ok(Vec::new());
    }
    let state_li = self
      .db_resource_state_li(&meta, &resource_li, ts, budget)
      .await?;
    Ok(
      resource_li
        .into_iter()
        .zip(state_li)
        .map(|(resource, state)| DbResourceEntry { resource, state })
        .collect(),
    )
  }

  /// Resolves the dedicated default user of each resource in one snapshot.
  ///
  /// Every resource's install locator supplies the candidate user id, then one
  /// batched user read confirms that the user still owns the database. Both
  /// batches are point reads proportional to the supplied page, never a full
  /// org user scan.
  pub async fn default_user_li(
    &self,
    entry_li: &[DbResourceEntry],
    budget: TimeoutBudget,
  ) -> Result<Vec<Option<UserId>>> {
    check_budget(&budget)?;
    let mut out = vec![None; entry_li.len()];
    if entry_li.is_empty() {
      return Ok(out);
    }
    let ts = self.backend.tso().await?;
    let mut install_idx_li = Vec::with_capacity(entry_li.len());
    let mut install_key_li = Vec::with_capacity(entry_li.len());
    for (idx, entry) in entry_li.iter().enumerate() {
      install_idx_li.push(idx);
      install_key_li.push(db_install_key(
        entry.resource.org_id,
        entry.resource.generation,
      ));
    }
    let install_raw_li = self.get_many(&install_key_li, ts, budget).await?;
    let mut user_li = Vec::with_capacity(entry_li.len());
    let mut user_key_li = Vec::with_capacity(entry_li.len());
    for (idx, install_raw) in install_idx_li.into_iter().zip(install_raw_li) {
      let Some(install_raw) = install_raw else {
        continue;
      };
      let locator = parse_install_locator(&install_raw)?;
      let resource = &entry_li[idx].resource;
      if locator.db_id != resource.db_id {
        return Err(Error::CorruptValue);
      }
      if !locator.ready {
        continue;
      }
      user_key_li.push(user_key(resource.org_id, locator.user_id));
      user_li.push((idx, locator.user_id));
    }
    let user_raw_li = self.get_many(&user_key_li, ts, budget).await?;
    for ((idx, user_id), user_raw) in user_li.into_iter().zip(user_raw_li) {
      let Some(user_raw) = user_raw else {
        continue;
      };
      let resource = &entry_li[idx].resource;
      let user = UserRecord::decode(&user_raw)?;
      if user.org_id != resource.org_id || user.user_id != user_id {
        return Err(Error::CorruptValue);
      }
      if user.dedicated_db_id == Some(resource.db_id) {
        out[idx] = Some(user_id);
      }
    }
    Ok(out)
  }

  /// Looks up one resource record directly by organization and database id.
  ///
  /// Internal reclaim and usage publication use this lookup; callers that need
  /// ordinary visibility must filter on the derived state instead.
  pub async fn get_db_resource(
    &self,
    org_id: OrgId,
    db_id: DatabaseId,
    budget: TimeoutBudget,
  ) -> Result<Option<DbResource>> {
    check_budget(&budget)?;
    let ts = self.backend.tso().await?;
    let Some(raw) = self
      .get_one(&db_resource_key(org_id, db_id), ts, budget)
      .await?
    else {
      return Ok(None);
    };
    let resource = DbResource::decode(&raw)?;
    if resource.org_id != org_id || resource.db_id != db_id {
      return Err(Error::CorruptValue);
    }
    Ok(Some(resource))
  }

  /// Lists database resources of one org ordered by database id.
  ///
  /// `Published` hides unpublished, retiring, suspended and revoked resources
  /// from ordinary users. `All` keeps every record and exposes the derived state
  /// so callers can distinguish an unpublished database from a temporarily
  /// unavailable one.
  pub async fn list_db_resource_li(
    &self,
    org_id: OrgId,
    after: Option<DatabaseId>,
    limit: u32,
    visibility: DbResourceVisibility,
    budget: TimeoutBudget,
  ) -> Result<DbResourcePage> {
    check_budget(&budget)?;
    let ts = self.backend.tso().await?;
    let Some(meta) = self.org_at(org_id, ts, budget).await? else {
      return Err(Error::UnknownOrg);
    };
    let limit = limit.clamp(1, DB_RESOURCE_PAGE_MAX) as usize;
    let prefix = db_resource_prefix(org_id);
    let mut begin = match after {
      Some(id) => next_key(&db_resource_key(org_id, id)),
      None => prefix.clone(),
    };
    let end = PrefixRange::new(&prefix)
      .end()
      .map(<[u8]>::to_vec)
      .unwrap_or_default();
    if begin >= end {
      return Ok(DbResourcePage::default());
    }
    let mut entry_li: Vec<DbResourceEntry> = Vec::with_capacity(limit);
    loop {
      check_budget(&budget)?;
      if begin >= end {
        break;
      }
      let pair_li = self
        .backend
        .scan(ScanReq {
          begin: begin.clone(),
          end: end.clone(),
          limit: u32::try_from(limit + 1).unwrap_or(u32::MAX),
          ts,
          mode: ReadMode::Leader,
          busy_threshold_ms: 0,
          not_fill_cache: true,
          request_source: REQUEST_SOURCE.into(),
          budget,
          now: Instant::now(),
        })
        .await?;
      let Some(last_key) = pair_li.last().map(|(key, _)| key.clone()) else {
        break;
      };
      let exhausted = pair_li.len() < limit + 1;
      let mut resource_li = Vec::with_capacity(pair_li.len());
      for (key, raw) in &pair_li {
        let Some((key_org, db_id)) = parse_db_resource_key(key) else {
          return Err(Error::CorruptKey);
        };
        if key_org != org_id {
          return Err(Error::CorruptKey);
        }
        let resource = DbResource::decode(raw)?;
        if resource.org_id != org_id || resource.db_id != db_id {
          return Err(Error::CorruptValue);
        }
        resource_li.push(resource);
      }
      let state_li = self
        .db_resource_state_li(&meta, &resource_li, ts, budget)
        .await?;
      for (resource, state) in resource_li.into_iter().zip(state_li) {
        if visibility == DbResourceVisibility::Published && state != DbResourceState::Published {
          continue;
        }
        if entry_li.len() == limit {
          // One more readable row exists after a full page, so the cursor is
          // the last entry actually returned.
          let next_after = entry_li.last().map(|entry| entry.resource.db_id);
          return Ok(DbResourcePage {
            entry_li,
            next_after,
          });
        }
        entry_li.push(DbResourceEntry { resource, state });
      }
      if exhausted {
        break;
      }
      begin = next_key(&last_key);
    }
    Ok(DbResourcePage {
      entry_li,
      next_after: None,
    })
  }

  /// Derives the visibility state of a batch of resources at one snapshot.
  async fn db_resource_state_li(
    &self,
    meta: &OrgMeta,
    resource_li: &[DbResource],
    ts: u64,
    budget: TimeoutBudget,
  ) -> Result<Vec<DbResourceState>> {
    let mut state_li = vec![DbResourceState::Unpublished; resource_li.len()];
    let mut install_idx_li = Vec::with_capacity(resource_li.len());
    let mut install_key_li = Vec::with_capacity(resource_li.len());
    for (idx, resource) in resource_li.iter().enumerate() {
      if resource.is_retired() {
        state_li[idx] = DbResourceState::Retired;
        continue;
      }
      install_idx_li.push(idx);
      install_key_li.push(db_install_key(resource.org_id, resource.generation));
    }
    let install_raw_li = self.get_many(&install_key_li, ts, budget).await?;
    let mut live_li = Vec::with_capacity(install_idx_li.len());
    let mut role_key_li = Vec::with_capacity(install_idx_li.len());
    for (idx, install_raw) in install_idx_li.into_iter().zip(install_raw_li) {
      let Some(install_raw) = install_raw else {
        continue;
      };
      let locator = parse_install_locator(&install_raw)?;
      let resource = &resource_li[idx];
      if locator.db_id != resource.db_id {
        return Err(Error::CorruptValue);
      }
      if !locator.ready {
        continue;
      }
      if meta.suspended || !meta.enabled_engine_set.contains(resource.engine) {
        state_li[idx] = DbResourceState::Unavailable;
        continue;
      }
      role_key_li.push(org_role_key(
        resource.org_id,
        resource.engine,
        locator.role_id,
      ));
      live_li.push((idx, locator));
    }
    let role_raw_li = self.get_many(&role_key_li, ts, budget).await?;
    let now_us = tso_physical_ms(ts).saturating_mul(1_000);
    let mut user_li = Vec::with_capacity(live_li.len());
    let mut user_key_li = Vec::with_capacity(live_li.len());
    for ((idx, locator), role_raw) in live_li.into_iter().zip(role_raw_li) {
      let resource = &resource_li[idx];
      let Some(role_raw) = role_raw else {
        state_li[idx] = DbResourceState::Unavailable;
        continue;
      };
      let role = OrgRole::decode(&role_raw)?;
      if role.org_id != resource.org_id
        || role.engine != resource.engine
        || role.role_id != locator.role_id
        || role.allowed_db_id != Some(resource.db_id)
      {
        return Err(Error::CorruptValue);
      }
      let live = role.can_login
        && role.conn_limit != 0
        && role.valid_until_us.is_none_or(|until| until > now_us);
      if !live {
        state_li[idx] = DbResourceState::Unavailable;
        continue;
      }
      match role.user_id {
        Some(user_id) => {
          user_key_li.push(user_key(resource.org_id, user_id));
          user_li.push((idx, user_id));
        }
        None => state_li[idx] = DbResourceState::Published,
      }
    }
    let user_raw_li = self.get_many(&user_key_li, ts, budget).await?;
    for ((idx, user_id), user_raw) in user_li.into_iter().zip(user_raw_li) {
      let resource = &resource_li[idx];
      let Some(user_raw) = user_raw else {
        state_li[idx] = DbResourceState::Unavailable;
        continue;
      };
      let user = UserRecord::decode(&user_raw)?;
      if user.org_id != resource.org_id || user.user_id != user_id {
        return Err(Error::CorruptValue);
      }
      state_li[idx] = if user.disabled {
        DbResourceState::Unavailable
      } else {
        DbResourceState::Published
      };
    }
    Ok(state_li)
  }
}
