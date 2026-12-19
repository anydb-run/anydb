//! Organization, database and user directory operations on TiKV.

use anydb_base::{DatabaseId, EngineKind, OrgId, RoleId, TimeoutBudget, UserId};
use anydb_kv::KvClient;
use anydb_org::{DbEngine, DbReceipt, DbRequest, DbResourceVisibility, Error as OrgError};
use ihash::{HashMap, HashMapExt as _};

use super::TiKvAdminPlane;
use crate::{
  error::{Error, Result},
  model::{AdminIdentity, DbGrantView, DbView, MutationCommit, OrgView, Page, UserView},
  spi::{OrgAdminSpi, UserAdminSpi},
};

impl<B: KvClient + Clone + 'static> TiKvAdminPlane<B> {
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

  async fn default_user_map(
    &self,
    org_id: OrgId,
    budget: TimeoutBudget,
  ) -> Result<HashMap<u64, u64>> {
    let user_li = self.org.list_user_li(org_id, budget).await?;
    let mut map = HashMap::new();
    for user in user_li {
      if let Some(db_id) = user.dedicated_db_id {
        map.insert(db_id.get(), user.user_id.get());
      }
    }
    Ok(map)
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
    let mut meta_li = self.org.list_org_li(budget).await?;
    if let Some(cursor) = after {
      meta_li.retain(|meta| meta.org_id.get() > cursor);
    }
    meta_li.sort_unstable_by_key(|meta| meta.org_id);
    let has_more = meta_li.len() > limit;
    meta_li.truncate(limit);
    let mut item_li = Vec::with_capacity(meta_li.len());
    for meta in meta_li {
      let binding = self.org.lookup_org_binding(meta.org_id, budget).await?;
      item_li.push(OrgView {
        org_id: meta.org_id.get(),
        source: binding.map(|(source, _)| source),
        binding: binding.map(|(_, binding)| binding),
        name: meta.name.to_string(),
        suspended: meta.suspended,
      });
    }
    let next = if has_more {
      item_li
        .last()
        .map(|last| last.org_id.to_be_bytes().to_vec())
    } else {
      None
    };
    Ok(Page { item_li, next })
  }

  async fn db_create<E: DbEngine>(
    &self,
    identity: &AdminIdentity,
    req: DbRequest,
    engine: &E,
    name: &str,
    verifier: &[u8],
    budget: TimeoutBudget,
  ) -> Result<DbReceipt> {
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
    let user_li = self.org.list_user_li(target, budget).await?;
    let default_user = user_li
      .iter()
      .find(|user| user.dedicated_db_id == Some(db_id))
      .map(|user| user.user_id.get());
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
    let default_map = if page.entry_li.is_empty() {
      HashMap::new()
    } else {
      self.default_user_map(target, budget).await?
    };
    let item_li = page
      .entry_li
      .iter()
      .map(|entry| {
        let default_user = default_map.get(&entry.resource.db_id.get()).copied();
        DbView::from_entry(entry, default_user)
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
    let mut item_li = Vec::with_capacity(grant_uid_li.len());
    for uid in grant_uid_li {
      if let Some(record) = user_map.get(&uid) {
        item_li.push(UserView::from_record(
          record,
          &role_li,
          meta.as_ref(),
          now_us,
        ));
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
    let default_map = self.default_user_map(target, budget).await?;
    let mut item_li = Vec::with_capacity(db_id_li.len());
    for db_id in db_id_li {
      if let Some(entry) = self
        .org
        .get_db_resource_entry(target, db_id, budget)
        .await?
      {
        let default_user = default_map.get(&entry.resource.db_id.get()).copied();
        item_li.push(DbView::from_entry(&entry, default_user));
      }
    }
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
    identity: &AdminIdentity,
    org_id: Option<OrgId>,
    user_id: UserId,
    engine: EngineKind,
    role_id: RoleId,
    budget: TimeoutBudget,
  ) -> Result<MutationCommit> {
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
    identity: &AdminIdentity,
    org_id: Option<OrgId>,
    engine: &E,
    role_id: RoleId,
    verifier: &[u8],
    budget: TimeoutBudget,
  ) -> Result<MutationCommit> {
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
    let mut user_li = self.org.list_user_li(target, budget).await?;
    if let Some(cursor) = after {
      user_li.retain(|record| record.user_id.get() > cursor);
    }
    user_li.sort_unstable_by_key(|record| record.user_id);
    let has_more = user_li.len() > limit;
    user_li.truncate(limit);
    if user_li.is_empty() {
      return Ok(Page::default());
    }
    let role_li = self.org.list_role_li(target, budget).await?;
    let meta = self.org.get_org(target, budget).await?;
    let now_us = self.org.tso_us().await?;
    let item_li: Vec<UserView> = user_li
      .iter()
      .map(|record| UserView::from_record(record, &role_li, meta.as_ref(), now_us))
      .collect();
    let next = if has_more {
      item_li
        .last()
        .map(|last| last.user_id.to_be_bytes().to_vec())
    } else {
      None
    };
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
