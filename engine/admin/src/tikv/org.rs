//! Organization, database and user directory operations on TiKV.

use core::slice::from_ref;

use anydb_base::{DatabaseId, OrgId, TimeoutBudget, UserId};
use anydb_kv::KvClient;
use anydb_org::{
  DbEngine, DbReceipt, DbRequest, DbResourceVisibility, Error as OrgError, OrgMeta, OrgRole,
  UserRecord,
};
use ihash::HashMap;

use super::TiKvAdminPlane;
use crate::{
  error::{Error, Result},
  key::{frozen_key, frozen_org_prefix, frozen_prefix, parse_frozen_key, scan_range_from},
  model::{
    AccountFrozen, AdminIdentity, DbGrantView, DbView, MutationCommit, OrgView, Page, UserView,
  },
  spi::{DbCreateReq, OrgAdminSpi, UserAdminSpi, UserBindReq, UserRotateReq},
};

fn role_map(role_li: &[OrgRole]) -> HashMap<u64, Vec<&OrgRole>> {
  let mut map: HashMap<u64, Vec<&OrgRole>> = HashMap::default();
  for role in role_li {
    if let Some(user_id) = role.user_id {
      map.entry(user_id.get()).or_default().push(role);
    }
  }
  map
}

fn user_view_with_roles(
  user: &UserRecord,
  role_li: &[&OrgRole],
  meta: Option<&OrgMeta>,
  now_us: u64,
) -> UserView {
  let enabled = !user.disabled && role_li.iter().any(|role| role.can_login);
  let effective = !user.disabled
    && role_li.iter().any(|role| {
      let org_ok =
        meta.is_none_or(|m| !m.suspended && m.enabled_engine_set.contains(role.engine));
      org_ok
        && role.can_login
        && role.conn_limit != 0
        && role.valid_until_us.is_none_or(|until| until > now_us)
    });
  UserView {
    user_id: user.user_id.get(),
    org_id: user.org_id.get(),
    name: user.name.to_string(),
    enabled,
    effective,
  }
}

impl<B: KvClient + Clone + 'static> TiKvAdminPlane<B> {
  /// Scans frozen account rows narrowed by org and login predicates.
  ///
  /// An `(org, login)` pair is a single point read; an org predicate scans
  /// only that org's frozen prefix. The caller supplies the row cap so an
  /// unbounded scan cannot materialize unlimited history.
  pub async fn scan_frozen_filtered(
    &self,
    identity: &AdminIdentity,
    org_filter: Option<u64>,
    login_filter: Option<&str>,
    cap: usize,
    budget: TimeoutBudget,
  ) -> Result<Vec<AccountFrozen>> {
    identity.require_viewer()?;
    if cap == 0 {
      return Ok(Vec::new());
    }
    if !identity.is_platform_admin()
      && org_filter.is_some_and(|org_id| org_id != identity.org_id.get())
    {
      return Ok(Vec::new());
    }
    if let (Some(org_id), Some(login)) = (org_filter, login_filter)
      && self.get_one(frozen_key(org_id, login), budget).await?.is_some()
    {
      return Ok(vec![AccountFrozen {
        login: login.to_owned(),
        org_id,
      }]);
    }
    if org_filter.is_some() && login_filter.is_some() {
      return Ok(Vec::new());
    }
    let prefix = if identity.is_platform_admin() {
      match org_filter {
        Some(org_id) => frozen_org_prefix(org_id),
        None => frozen_prefix(),
      }
    } else {
      frozen_org_prefix(identity.org_id.get())
    };
    const FROZEN_SCAN_CHUNK: usize = 256;
    let ts = self.control.tso().await?;
    let mut cursor: Option<Vec<u8>> = None;
    let mut out = Vec::new();
    loop {
      let remaining = cap.saturating_sub(out.len());
      if remaining == 0 {
        break;
      }
      let chunk = u32::try_from(remaining.min(FROZEN_SCAN_CHUNK)).unwrap_or(u32::MAX);
      let range = scan_range_from(&prefix, cursor.as_deref());
      let pair_li = self.scan_range_at(range, chunk, ts, budget).await?;
      if pair_li.is_empty() {
        break;
      }
      let exhausted = pair_li.len() < chunk as usize;
      let mut last_suffix = None;
      for (key, _) in pair_li {
        let suffix = key[prefix.len()..].to_vec();
        last_suffix = Some(suffix);
        let part = parse_frozen_key(&key).ok_or(Error::Corrupt)?;
        if login_filter.is_some_and(|login| part.login != login) {
          continue;
        }
        out.push(AccountFrozen {
          login: part.login.to_owned(),
          org_id: part.org_id,
        });
        if out.len() >= cap {
          return Ok(out);
        }
      }
      if exhausted {
        break;
      }
      cursor = last_suffix;
    }
    Ok(out)
  }

  async fn resolve_db_request_org(
    &self,
    identity: &AdminIdentity,
    source: u64,
    binding: u64,
    budget: TimeoutBudget,
  ) -> Result<Option<OrgId>> {
    let bound = self.org.lookup_bound_org(source, binding, budget).await?;
    if identity.is_platform_admin() {
      return Ok(bound);
    }
    match bound {
      Some(org_id) if org_id == identity.org_id => Ok(Some(org_id)),
      Some(_) => Err(Error::Forbidden("cross-organization access denied")),
      None => Ok(None),
    }
  }

  async fn org_view_from_id(
    &self,
    org_id: OrgId,
    budget: TimeoutBudget,
  ) -> Result<Option<OrgView>> {
    let Some(meta) = self.org.get_org(org_id, budget).await? else {
      return Ok(None);
    };
    let binding = self.org.lookup_org_binding(org_id, budget).await?;
    Ok(Some(OrgView {
      org_id: meta.org_id.get(),
      source: binding.map(|(source, _)| source),
      binding: binding.map(|(_, binding)| binding),
      name: meta.name.to_string(),
      suspended: meta.suspended,
    }))
  }

}

impl<B: KvClient + Clone + 'static> OrgAdminSpi for TiKvAdminPlane<B> {
  async fn org_ensure(
    &self,
    identity: &AdminIdentity,
    source: u64,
    binding: u64,
    budget: TimeoutBudget,
  ) -> Result<OrgId> {
    identity.require_platform()?;
    Ok(self.org.ensure_bound_org(source, binding, budget).await?)
  }

  async fn org_set_suspended(
    &self,
    identity: &AdminIdentity,
    source: u64,
    binding: u64,
    suspended: bool,
    budget: TimeoutBudget,
  ) -> Result<MutationCommit> {
    identity.require_platform()?;
    let (org_id, commit_ts) = self
      .org
      .set_org_suspended(source, binding, suspended, budget)
      .await?;
    Ok(MutationCommit {
      org_id,
      commit_ts: Some(commit_ts),
    })
  }

  async fn org_get(
    &self,
    identity: &AdminIdentity,
    source: u64,
    binding: u64,
    budget: TimeoutBudget,
  ) -> Result<Option<OrgId>> {
    identity.require_platform()?;
    Ok(self.org.lookup_bound_org(source, binding, budget).await?)
  }

  async fn org_view(
    &self,
    identity: &AdminIdentity,
    org_id: OrgId,
    budget: TimeoutBudget,
  ) -> Result<Option<OrgView>> {
    identity.require_viewer()?;
    let target = identity.resolve_org(Some(org_id))?;
    self.org_view_from_id(target, budget).await
  }

  async fn org_list_page(
    &self,
    identity: &AdminIdentity,
    after: Option<u64>,
    limit: usize,
    budget: TimeoutBudget,
  ) -> Result<Page<OrgView>> {
    identity.require_viewer()?;
    let limit = Self::page_limit(limit);
    if !identity.is_platform_admin() {
      if after.is_some_and(|cursor| identity.org_id.get() <= cursor) {
        return Ok(Page::default());
      }
      let item_li = self
        .org_view_from_id(identity.org_id, budget)
        .await?
        .into_iter()
        .collect();
      return Ok(Page {
        item_li,
        next: None,
      });
    }
    let (entry_li, next_id) = self
      .org
      .org_page(
        after.map(OrgId::new),
        u32::try_from(limit).unwrap_or(u32::MAX),
        budget,
      )
      .await?;
    let item_li = entry_li
      .into_iter()
      .map(|(meta, binding)| OrgView {
        org_id: meta.org_id.get(),
        source: binding.map(|(source, _)| source),
        binding: binding.map(|(_, binding)| binding),
        name: meta.name.to_string(),
        suspended: meta.suspended,
      })
      .collect();
    let next = next_id.map(|id| id.get().to_be_bytes().to_vec());
    Ok(Page { item_li, next })
  }

  async fn db_create<E: DbEngine>(
    &self,
    req: DbCreateReq<'_, E>,
  ) -> Result<DbReceipt> {
    let DbCreateReq {
      identity,
      req,
      engine,
      name,
      verifier,
      budget,
    } = req;
    identity.require_org_admin()?;
    if !identity.is_platform_admin()
      && self
        .resolve_db_request_org(identity, req.source, req.binding, budget)
        .await?
        .is_none()
    {
      return Err(OrgError::UnknownOrg.into());
    }
    Ok(
      self
        .org
        .create_db(req, engine, name, verifier, budget)
        .await?,
    )
  }

  async fn db_get(
    &self,
    identity: &AdminIdentity,
    req: DbRequest,
    budget: TimeoutBudget,
  ) -> Result<Option<DbReceipt>> {
    identity.require_viewer()?;
    if !identity.is_platform_admin()
      && self
        .resolve_db_request_org(identity, req.source, req.binding, budget)
        .await?
        .is_none()
    {
      return Ok(None);
    }
    Ok(self.org.lookup_db(req, budget).await?)
  }

  async fn db_view(
    &self,
    identity: &AdminIdentity,
    db_id: DatabaseId,
    budget: TimeoutBudget,
  ) -> Result<Option<DbView>> {
    identity.require_viewer()?;
    let Some(owner) = self.org.org_of_db(db_id, budget).await? else {
      return Ok(None);
    };
    let target = identity.resolve_org(Some(owner))?;
    let Some(entry) = self
      .org
      .get_db_resource_entry(target, db_id, budget)
      .await?
    else {
      return Ok(None);
    };
    let default_user = self
      .org
      .default_user_li(from_ref(&entry), budget)
      .await?
      .into_iter()
      .next()
      .flatten()
      .map(|user_id| user_id.get());
    Ok(Some(DbView::from_entry(&entry, default_user)))
  }

  async fn db_list_page(
    &self,
    identity: &AdminIdentity,
    org_id: Option<OrgId>,
    after: Option<u64>,
    limit: usize,
    budget: TimeoutBudget,
  ) -> Result<Page<DbView>> {
    identity.require_viewer()?;
    let target = identity.resolve_org(org_id)?;
    let limit = Self::page_limit(limit);
    let limit_u32 = u32::try_from(limit).unwrap_or(u32::MAX);
    let after_id = after.and_then(|raw| {
      if raw == 0 {
        None
      } else {
        Some(DatabaseId::new(raw))
      }
    });
    let page = self
      .org
      .list_db_resource_li(
        target,
        after_id,
        limit_u32,
        DbResourceVisibility::All,
        budget,
      )
      .await?;
    let default_li = self.org.default_user_li(&page.entry_li, budget).await?;
    let item_li = page
      .entry_li
      .iter()
      .zip(default_li)
      .map(|(entry, default_user)| {
        DbView::from_entry(entry, default_user.map(|user_id| user_id.get()))
      })
      .collect();
    let next = page.next_after.map(|id| id.get().to_be_bytes().to_vec());
    Ok(Page { item_li, next })
  }

  async fn db_user_page(
    &self,
    identity: &AdminIdentity,
    db_id: DatabaseId,
    after: Option<u64>,
    limit: usize,
    budget: TimeoutBudget,
  ) -> Result<Page<UserView>> {
    identity.require_viewer()?;
    let Some(owner) = self.org.org_of_db(db_id, budget).await? else {
      return Ok(Page::default());
    };
    let target = identity.resolve_org(Some(owner))?;
    let limit = Self::page_limit(limit);
    let mut grant_uid_li = self.org.list_db_grant_li(target, db_id, budget).await?;
    if let Some(cursor) = after {
      grant_uid_li.retain(|uid| uid.get() > cursor);
    }
    let has_more = grant_uid_li.len() > limit;
    grant_uid_li.truncate(limit);
    if grant_uid_li.is_empty() {
      return Ok(Page::default());
    }
    let user_li = self.org.list_user_li(target, budget).await?;
    let role_li = self.org.list_role_li(target, budget).await?;
    let meta = self.org.get_org(target, budget).await?;
    let now_us = self.org.tso_us().await?;
    let user_map: HashMap<UserId, _> = user_li
      .into_iter()
      .map(|record| (record.user_id, record))
      .collect();
    let role_map = role_map(&role_li);
    let empty_role_li: Vec<&OrgRole> = Vec::new();
    let mut item_li = Vec::with_capacity(grant_uid_li.len());
    for uid in grant_uid_li {
      if let Some(record) = user_map.get(&uid) {
        let roles = role_map
          .get(&record.user_id.get())
          .map_or(empty_role_li.as_slice(), Vec::as_slice);
        item_li.push(user_view_with_roles(record, roles, meta.as_ref(), now_us));
      }
    }
    let next = if has_more {
      item_li
        .last()
        .map(|last| last.user_id.to_be_bytes().to_vec())
    } else {
      None
    };
    Ok(Page { item_li, next })
  }

  async fn user_db_page(
    &self,
    identity: &AdminIdentity,
    user_id: UserId,
    after: Option<u64>,
    limit: usize,
    budget: TimeoutBudget,
  ) -> Result<Page<DbView>> {
    identity.require_viewer()?;
    let Some(owner) = self.org.org_of_user(user_id, budget).await? else {
      return Ok(Page::default());
    };
    let target = identity.resolve_org(Some(owner))?;
    let limit = Self::page_limit(limit);
    let mut db_id_li = self.org.list_user_grant_li(target, user_id, budget).await?;
    if let Some(cursor) = after {
      db_id_li.retain(|db_id| db_id.get() > cursor);
    }
    let has_more = db_id_li.len() > limit;
    db_id_li.truncate(limit);
    if db_id_li.is_empty() {
      return Ok(Page::default());
    }
    let mut entry_li = Vec::with_capacity(db_id_li.len());
    for db_id in db_id_li {
      if let Some(entry) = self
        .org
        .get_db_resource_entry(target, db_id, budget)
        .await?
      {
        entry_li.push(entry);
      }
    }
    let default_li = self.org.default_user_li(&entry_li, budget).await?;
    let item_li: Vec<DbView> = entry_li
      .iter()
      .zip(default_li)
      .map(|(entry, default_user)| {
        DbView::from_entry(entry, default_user.map(|user_id| user_id.get()))
      })
      .collect();
    let next = if has_more {
      item_li.last().map(|last| last.db_id.to_be_bytes().to_vec())
    } else {
      None
    };
    Ok(Page { item_li, next })
  }
}

impl<B: KvClient + Clone + 'static> UserAdminSpi for TiKvAdminPlane<B> {
  async fn user_create(
    &self,
    identity: &AdminIdentity,
    org_id: Option<OrgId>,
    name: &str,
    dedicated_db: Option<DatabaseId>,
    budget: TimeoutBudget,
  ) -> Result<(UserId, MutationCommit)> {
    identity.require_org_admin()?;
    let target = identity.resolve_org(org_id)?;
    let (record, commit_ts) = self
      .org
      .create_user(target, name, dedicated_db, budget)
      .await?;
    Ok((
      record.user_id,
      MutationCommit {
        org_id: target,
        commit_ts,
      },
    ))
  }

  async fn user_bind(
    &self,
    req: UserBindReq<'_>,
  ) -> Result<MutationCommit> {
    let UserBindReq {
      identity,
      org_id,
      user_id,
      engine,
      role_id,
      budget,
    } = req;
    identity.require_org_admin()?;
    let target = identity.resolve_org(org_id)?;
    let commit_ts = self
      .org
      .bind_login(target, user_id, engine, role_id, budget)
      .await?;
    Ok(MutationCommit {
      org_id: target,
      commit_ts,
    })
  }

  async fn user_rotate<E: DbEngine>(
    &self,
    req: UserRotateReq<'_, E>,
  ) -> Result<MutationCommit> {
    let UserRotateReq {
      identity,
      org_id,
      engine,
      role_id,
      verifier,
      budget,
    } = req;
    identity.require_org_admin()?;
    let target = identity.resolve_org(org_id)?;
    let credential = engine.credential(verifier)?;
    let commit_ts = self
      .org
      .rotate_credential(target, engine.kind(), role_id, credential, budget)
      .await?;
    Ok(MutationCommit {
      org_id: target,
      commit_ts,
    })
  }

  async fn user_set_disabled(
    &self,
    identity: &AdminIdentity,
    org_id: Option<OrgId>,
    user_id: UserId,
    disabled: bool,
    budget: TimeoutBudget,
  ) -> Result<MutationCommit> {
    identity.require_org_admin()?;
    let target = identity.resolve_org(org_id)?;
    let commit_ts = self
      .org
      .set_user_disabled(target, user_id, disabled, budget)
      .await?;
    Ok(MutationCommit {
      org_id: target,
      commit_ts,
    })
  }

  async fn user_view(
    &self,
    identity: &AdminIdentity,
    user_id: UserId,
    budget: TimeoutBudget,
  ) -> Result<Option<UserView>> {
    identity.require_viewer()?;
    let Some(owner) = self.org.org_of_user(user_id, budget).await? else {
      return Ok(None);
    };
    let target = identity.resolve_org(Some(owner))?;
    let Some(record) = self.org.get_user(target, user_id, budget).await? else {
      return Ok(None);
    };
    let role_li = self.org.list_role_li(target, budget).await?;
    let meta = self.org.get_org(target, budget).await?;
    let now_us = self.org.tso_us().await?;
    Ok(Some(UserView::from_record(
      &record,
      &role_li,
      meta.as_ref(),
      now_us,
    )))
  }

  async fn user_list_page(
    &self,
    identity: &AdminIdentity,
    org_id: Option<OrgId>,
    after: Option<u64>,
    limit: usize,
    budget: TimeoutBudget,
  ) -> Result<Page<UserView>> {
    identity.require_viewer()?;
    let target = identity.resolve_org(org_id)?;
    let limit = Self::page_limit(limit);
    let (meta, user_li, role_li, next_id) = self
      .org
      .user_page_with_role(
        target,
        after.map(UserId::new),
        u32::try_from(limit).unwrap_or(u32::MAX),
        budget,
      )
      .await?;
    if user_li.is_empty() {
      return Ok(Page::default());
    }
    let now_us = self.org.tso_us().await?;
    let role_map = role_map(&role_li);
    let empty_role_li: Vec<&OrgRole> = Vec::new();
    let item_li: Vec<UserView> = user_li
      .iter()
      .map(|record| {
        let roles = role_map
          .get(&record.user_id.get())
          .map_or(empty_role_li.as_slice(), Vec::as_slice);
        user_view_with_roles(record, roles, meta.as_ref(), now_us)
      })
      .collect();
    let next = next_id.map(|user_id| user_id.get().to_be_bytes().to_vec());
    Ok(Page { item_li, next })
  }

  async fn db_grant(
    &self,
    identity: &AdminIdentity,
    org_id: Option<OrgId>,
    db_id: DatabaseId,
    user_id: UserId,
    budget: TimeoutBudget,
  ) -> Result<MutationCommit> {
    identity.require_org_admin()?;
    let target = identity.resolve_org(org_id)?;
    let commit_ts = self.org.grant_db(target, db_id, user_id, budget).await?;
    Ok(MutationCommit {
      org_id: target,
      commit_ts,
    })
  }

  async fn db_revoke(
    &self,
    identity: &AdminIdentity,
    org_id: Option<OrgId>,
    db_id: DatabaseId,
    user_id: UserId,
    budget: TimeoutBudget,
  ) -> Result<MutationCommit> {
    identity.require_org_admin()?;
    let target = identity.resolve_org(org_id)?;
    let commit_ts = self.org.revoke_db(target, db_id, user_id, budget).await?;
    Ok(MutationCommit {
      org_id: target,
      commit_ts,
    })
  }

  async fn db_grant_list(
    &self,
    identity: &AdminIdentity,
    org_id: Option<OrgId>,
    budget: TimeoutBudget,
  ) -> Result<Vec<DbGrantView>> {
    identity.require_viewer()?;
    let target = identity.resolve_org(org_id)?;
    let grant_li = self.org.list_grant_li(target, budget).await?;
    Ok(
      grant_li
        .into_iter()
        .map(|grant| DbGrantView {
          org_id: grant.org_id.get(),
          db_id: grant.db_id.get(),
          user_id: grant.user_id.get(),
        })
        .collect(),
    )
  }
}
