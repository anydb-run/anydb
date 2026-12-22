//! Database resource point reads and visibility-filtered listings.

use core::slice::from_ref;

use anydb_base::{DatabaseId, OrgId, PrefixRange, TimeoutBudget, UserId, tso_physical_ms};
use anydb_spi_kv::{KeyRange, KvStore, KvTxn};
use ordkey::next_key;

use super::{
  super::{OrgMetaRecorder, OrgStore, hlc_to_tso_u64, provision::parse_install_locator},
  DB_RESOURCE_PAGE_MAX,
};
use crate::{
  DbResource, Error, OrgMeta, OrgRole, Result,
  error::{budget_deadline, check_budget, map_kv_err},
  key::{
    db_install_key, db_org_index_key, db_resource_key, db_resource_prefix, decode_u64_be,
    org_role_key, parse_db_resource_key, user_key,
  },
  model::{DbResourceEntry, DbResourcePage, DbResourceState, DbResourceVisibility, UserRecord},
};

impl<B: KvStore, R: OrgMetaRecorder> OrgStore<B, R> {
  /// Resolves the owning organization of `db_id` in O(1).
  pub async fn org_of_db(&self, db_id: DatabaseId, budget: TimeoutBudget) -> Result<Option<OrgId>> {
    check_budget(&budget)?;
    if db_id.get() == 0 {
      return Ok(None);
    }
    let Some(raw) = self.get_one(&db_org_index_key(db_id), budget).await? else {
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
    let txn = self.begin_txn(budget).await?;
    let res = async {
      let Some(meta) = self.org_txn(&txn, org_id, budget).await? else {
        return Ok(Vec::new());
      };
      let key_li: Vec<Vec<u8>> = db_id_li
        .iter()
        .map(|&db_id| db_resource_key(org_id, db_id))
        .collect();
      let key_refs: Vec<&[u8]> = key_li.iter().map(Vec::as_slice).collect();
      let raw_li = self.get_many_txn(&txn, &key_refs, budget).await?;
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
        .db_resource_state_txn(&txn, &meta, &resource_li, budget)
        .await?;
      Ok(
        resource_li
          .into_iter()
          .zip(state_li)
          .map(|(resource, state)| DbResourceEntry { resource, state })
          .collect(),
      )
    }
    .await;
    let _ = txn.rollback().await;
    res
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
    let txn = self.begin_txn(budget).await?;
    let res = async {
      let mut install_idx_li = Vec::with_capacity(entry_li.len());
      let mut install_key_li = Vec::with_capacity(entry_li.len());
      for (idx, entry) in entry_li.iter().enumerate() {
        install_idx_li.push(idx);
        install_key_li.push(db_install_key(
          entry.resource.org_id,
          entry.resource.generation,
        ));
      }
      let install_key_refs: Vec<&[u8]> = install_key_li.iter().map(Vec::as_slice).collect();
      let install_raw_li = self.get_many_txn(&txn, &install_key_refs, budget).await?;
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
      if user_key_li.is_empty() {
        return Ok(out);
      }
      let user_key_refs: Vec<&[u8]> = user_key_li.iter().map(Vec::as_slice).collect();
      let user_raw_li = self.get_many_txn(&txn, &user_key_refs, budget).await?;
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
    .await;
    let _ = txn.rollback().await;
    res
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
    let Some(raw) = self
      .get_one(&db_resource_key(org_id, db_id), budget)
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
    let txn = self.begin_txn(budget).await?;
    let res = async {
      let Some(meta) = self.org_txn(&txn, org_id, budget).await? else {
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
        if begin >= end {
          break;
        }
        let deadline = budget_deadline(budget)?;
        let range = KeyRange::forward(
          begin.clone(),
          end.clone(),
          limit.saturating_add(1),
        );
        let pair_li = txn
          .scan(&range, deadline)
          .await
          .map_err(|err| map_kv_err(err, budget))?;
        let Some(last_key) = pair_li.last().map(|pair| pair.key.clone()) else {
          break;
        };
        let exhausted = pair_li.len() < limit + 1;
        let mut resource_li = Vec::with_capacity(pair_li.len());
        for pair in &pair_li {
          let Some((key_org, db_id)) = parse_db_resource_key(&pair.key) else {
            return Err(Error::CorruptKey);
          };
          if key_org != org_id {
            return Err(Error::CorruptKey);
          }
          let resource = DbResource::decode(&pair.val)?;
          if resource.org_id != org_id || resource.db_id != db_id {
            return Err(Error::CorruptValue);
          }
          resource_li.push(resource);
        }
        let state_li = self
          .db_resource_state_txn(&txn, &meta, &resource_li, budget)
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
    .await;
    let _ = txn.rollback().await;
    res
  }

  /// Derives the visibility state of a batch of resources at one snapshot.
  async fn db_resource_state_txn(
    &self,
    txn: &B::Txn,
    meta: &OrgMeta,
    resource_li: &[DbResource],
    budget: TimeoutBudget,
  ) -> Result<Vec<DbResourceState>> {
    let ts = hlc_to_tso_u64(txn.start_ts())?;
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
    if install_key_li.is_empty() {
      return Ok(state_li);
    }
    let install_key_refs: Vec<&[u8]> = install_key_li.iter().map(Vec::as_slice).collect();
    let install_raw_li = self.get_many_txn(txn, &install_key_refs, budget).await?;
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
    if role_key_li.is_empty() {
      return Ok(state_li);
    }
    let role_key_refs: Vec<&[u8]> = role_key_li.iter().map(Vec::as_slice).collect();
    let role_raw_li = self.get_many_txn(txn, &role_key_refs, budget).await?;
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
    if user_key_li.is_empty() {
      return Ok(state_li);
    }
    let user_key_refs: Vec<&[u8]> = user_key_li.iter().map(Vec::as_slice).collect();
    let user_raw_li = self.get_many_txn(txn, &user_key_refs, budget).await?;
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
