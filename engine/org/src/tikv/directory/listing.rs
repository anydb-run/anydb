//! Database resource point reads and visibility-filtered listings.

use std::time::Instant;

use anydb_base::{DatabaseId, OrgId, PrefixRange, TimeoutBudget, next_key, tso_physical_ms};
use anydb_kv::{ReadMode, ScanReq};

use super::{
  super::{REQUEST_SOURCE, TiKvOrgStore, provision::parse_install_locator},
  DB_RESOURCE_PAGE_MAX,
};
use crate::{
  DbResource, Error, OrgMeta, OrgRole, Result,
  error::check_budget,
  key::{
    db_install_key, db_org_index_key, db_resource_key, db_resource_prefix, decode_u64_be,
    org_role_key, parse_db_resource_key,
  },
  model::{DbResourceEntry, DbResourcePage, DbResourceState, DbResourceVisibility},
};

impl<B: anydb_kv::KvClient + Clone + 'static> TiKvOrgStore<B> {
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
    check_budget(&budget)?;
    let ts = self.backend.tso().await?;
    let Some(meta) = self.org_at(org_id, ts, budget).await? else {
      return Ok(None);
    };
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
    let state = self.db_resource_state(&meta, &resource, ts, budget).await?;
    Ok(Some(DbResourceEntry { resource, state }))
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
    let begin = match after {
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
    let pair_li = self
      .backend
      .scan(ScanReq {
        begin,
        end,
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
    let fetched_full = pair_li.len() == limit + 1;
    let mut entry_li = Vec::with_capacity(limit);
    let mut next_after = None;
    let mut last_id = None;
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
      let state = self.db_resource_state(&meta, &resource, ts, budget).await?;
      last_id = Some(db_id);
      if visibility == DbResourceVisibility::Published && state != DbResourceState::Published {
        continue;
      }
      entry_li.push(DbResourceEntry { resource, state });
      if entry_li.len() == limit {
        break;
      }
    }
    if fetched_full || pair_li.len() > entry_li.len() {
      next_after = last_id;
    }
    Ok(DbResourcePage {
      entry_li,
      next_after,
    })
  }

  async fn db_resource_state(
    &self,
    meta: &OrgMeta,
    resource: &DbResource,
    ts: u64,
    budget: TimeoutBudget,
  ) -> Result<DbResourceState> {
    if resource.is_retired() {
      return Ok(DbResourceState::Retired);
    }
    let Some(install_raw) = self
      .get_one(
        &db_install_key(resource.org_id, resource.generation),
        ts,
        budget,
      )
      .await?
    else {
      return Ok(DbResourceState::Unpublished);
    };
    let locator = parse_install_locator(&install_raw)?;
    if locator.db_id != resource.db_id {
      return Err(Error::CorruptValue);
    }
    if !locator.ready {
      return Ok(DbResourceState::Unpublished);
    }
    if meta.suspended || !meta.enabled_engine_set.contains(resource.engine) {
      return Ok(DbResourceState::Unavailable);
    }
    let Some(role_raw) = self
      .get_one(
        &org_role_key(resource.org_id, resource.engine, locator.role_id),
        ts,
        budget,
      )
      .await?
    else {
      return Ok(DbResourceState::Unavailable);
    };
    let role = OrgRole::decode(&role_raw)?;
    if role.org_id != resource.org_id
      || role.engine != resource.engine
      || role.role_id != locator.role_id
      || role.allowed_db_id != Some(resource.db_id)
    {
      return Err(Error::CorruptValue);
    }
    let now_us = tso_physical_ms(ts).saturating_mul(1_000);
    let live = role.can_login
      && role.conn_limit != 0
      && role.valid_until_us.is_none_or(|until| until > now_us);
    Ok(if live {
      DbResourceState::Published
    } else {
      DbResourceState::Unavailable
    })
  }
}
