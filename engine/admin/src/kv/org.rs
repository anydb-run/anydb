//! R03 tenant directory operations (`TenantRow`, `GlobalNameRow`, purge helpers).

use anydb_base::{DatabaseId, MetaUsageDelta, OrgId, TimeoutBudget, UserId, now_ms};
use anydb_rel_sys::{
  CREDENTIAL_SCHEMA, GLOBAL_NAME_SCHEMA, GRANT_SCHEMA, GlobalNameRow, GlobalNameRowKey,
  PRINCIPAL_PG_SCHEMA, PRINCIPAL_SCHEMA, RESOURCE_SCHEMA, TENANT_SCHEMA, TenantRow, TenantRowKey,
};
use anydb_spi_kv::{KeyRange as KvKeyRange, KvStore};
use anydb_spi_rel::{RelRow, RelStaticTable, RelTable, RelTxn, ShardKey};
use anydb_store::KvRelTable;
use ordkey::next_key;

use super::KvAdminPlane;
use crate::{
  error::{Error, Result},
  key::{
    ALLOC_TENANT, GLOBAL_NAME_PRINCIPAL_ORG, GLOBAL_NAME_RESOURCE_ORG, GLOBAL_NAME_SOURCE_BINDING,
    decode_rel_row, rel_row_key, schema_to_table_meta,
  },
  model::{
    AdminIdentity, DbEngine, DbReceipt, DbRequest, DbView, MutationCommit, OrgView, Page, UserView,
  },
  spi::{DbCreateReq, OrgAdminSpi},
};

const GLOBAL_NAME_TENANT_DIR: u8 = 12;

fn source_binding_key(source: u64, binding: u64) -> String {
  format!("{source}:{binding}")
}

fn parse_source_binding(raw: Option<&str>) -> (Option<u64>, Option<u64>) {
  let Some(text) = raw else {
    return (None, None);
  };
  let Some((s, b)) = text.split_once(':') else {
    return (None, None);
  };
  match (s.parse::<u64>(), b.parse::<u64>()) {
    (Ok(src), Ok(bind)) if src > 0 && bind > 0 => (Some(src), Some(bind)),
    _ => (None, None),
  }
}

fn tenant_dir_name(tenant_id: u64) -> String {
  format!("{tenant_id:020}")
}

impl<B: KvStore + Clone + 'static> KvAdminPlane<B> {
  pub(crate) async fn resolve_org_by_binding(
    &self,
    source: u64,
    binding: u64,
    budget: TimeoutBudget,
  ) -> Result<Option<u64>> {
    if source == 0 || binding == 0 {
      return Ok(None);
    }
    let name = source_binding_key(source, binding);
    let key = rel_row_key(
      &GLOBAL_NAME_SCHEMA,
      &GlobalNameRowKey {
        kind: GLOBAL_NAME_SOURCE_BINDING,
        engine_id: 0,
        name,
      },
    )?;
    let Some(raw) = self.get_one(key.into_vec(), budget).await? else {
      return Ok(None);
    };
    let row: GlobalNameRow = decode_rel_row(&raw)?;
    Ok((row.tenant_id > 0).then_some(row.tenant_id))
  }

  pub(crate) async fn lookup_tenant_row(
    &self,
    org_id: u64,
    budget: TimeoutBudget,
  ) -> Result<Option<TenantRow>> {
    if org_id == 0 {
      return Ok(None);
    }
    let key = rel_row_key(&TENANT_SCHEMA, &TenantRowKey { tenant_id: org_id })?;
    let Some(raw) = self.get_one(key.into_vec(), budget).await? else {
      return Ok(None);
    };
    let mut row: TenantRow = decode_rel_row(&raw)?;
    row.tenant_id = org_id;
    Ok(Some(row))
  }

  pub(crate) async fn resolve_db_owner(
    &self,
    db_id: u64,
    budget: TimeoutBudget,
  ) -> Result<Option<u64>> {
    if db_id == 0 {
      return Ok(None);
    }
    let key = rel_row_key(
      &GLOBAL_NAME_SCHEMA,
      &GlobalNameRowKey {
        kind: GLOBAL_NAME_RESOURCE_ORG,
        engine_id: 0,
        name: format!("{db_id:020}"),
      },
    )?;
    let Some(raw) = self.get_one(key.into_vec(), budget).await? else {
      return Ok(None);
    };
    let row: GlobalNameRow = decode_rel_row(&raw)?;
    Ok((row.tenant_id > 0).then_some(row.tenant_id))
  }

  pub(crate) async fn resolve_principal_owner(
    &self,
    principal_id: u64,
    budget: TimeoutBudget,
  ) -> Result<Option<u64>> {
    if principal_id == 0 {
      return Ok(None);
    }
    let key = rel_row_key(
      &GLOBAL_NAME_SCHEMA,
      &GlobalNameRowKey {
        kind: GLOBAL_NAME_PRINCIPAL_ORG,
        engine_id: 0,
        name: format!("{principal_id:020}"),
      },
    )?;
    let Some(raw) = self.get_one(key.into_vec(), budget).await? else {
      return Ok(None);
    };
    let row: GlobalNameRow = decode_rel_row(&raw)?;
    Ok((row.tenant_id > 0).then_some(row.tenant_id))
  }

  /// Removes tenant-scoped principal, grant, credential, and resource rows (retaining `usage_pub`).
  pub async fn purge_org_admin_rows(&self, org_id: OrgId, budget: TimeoutBudget) -> Result<()> {
    let raw_id = org_id.get();
    if raw_id == 0 {
      return Err(Error::InvalidInput("organization id must be positive"));
    }
    let shard = ShardKey::from_u64(raw_id);
    for schema in [
      &PRINCIPAL_SCHEMA,
      &PRINCIPAL_PG_SCHEMA,
      &CREDENTIAL_SCHEMA,
      &RESOURCE_SCHEMA,
      &GRANT_SCHEMA,
    ] {
      self
        .purge_table_shard(schema, shard.clone(), budget)
        .await?;
    }
    Ok(())
  }
}

impl<B: KvStore + Clone + 'static> OrgAdminSpi for KvAdminPlane<B> {
  async fn org_ensure(
    &self,
    identity: &AdminIdentity,
    source: u64,
    binding: u64,
    budget: TimeoutBudget,
  ) -> Result<OrgId> {
    identity.require_platform()?;
    if source == 0 || binding == 0 {
      return Err(Error::InvalidInput("source and binding must be positive"));
    }
    let bname = source_binding_key(source, binding);
    let bkey = GlobalNameRowKey {
      kind: GLOBAL_NAME_SOURCE_BINDING,
      engine_id: 0,
      name: bname.clone(),
    };
    let mut txn = self
      .begin_rel(self.platform_org.0.get(), GlobalNameRow::TABLE, budget)
      .await?;
    if let Some(existing) = GlobalNameRow::get(&txn, &bkey)
      .await
      .map_err(|err| Self::map_rel_err(err, budget))?
    {
      txn
        .rollback()
        .await
        .map_err(|err| Self::map_rel_err(err, budget))?;
      return Ok(OrgId::new(existing.tenant_id));
    }

    let tenant_id = Self::alloc_id(&mut txn, ALLOC_TENANT, budget).await?;
    let now = now_ms();
    let tenant_row = TenantRow {
      tenant_id,
      parent_id: self.platform_org.0.get(),
      depth: 1,
      ancestor_path: vec![self.platform_org.0.get()],
      name: format!("org_{tenant_id}"),
      route_slug: Some(bname.clone()),
      suspended: false,
      require_tls: false,
      quota_exceeded: false,
      engine_mask: u64::MAX,
      timeout_ceiling: u64::MAX,
      child_limit: 1024,
      resource_limit: 1024,
      epoch: 1,
      has_local_rule_mask: 0,
      has_subtree_sys_rule: false,
      created_ms: now,
      updated_ms: now,
    };
    let binding_row = GlobalNameRow {
      kind: GLOBAL_NAME_SOURCE_BINDING,
      engine_id: 0,
      name: bname,
      tenant_id,
      subject_id: tenant_id,
    };
    let dir_row = GlobalNameRow {
      kind: GLOBAL_NAME_TENANT_DIR,
      engine_id: 0,
      name: tenant_dir_name(tenant_id),
      tenant_id,
      subject_id: tenant_id,
    };
    TenantRow::put(&mut txn, &tenant_row)
      .await
      .map_err(|err| Self::map_rel_err(err, budget))?;
    GlobalNameRow::put(&mut txn, &binding_row)
      .await
      .map_err(|err| Self::map_rel_err(err, budget))?;
    GlobalNameRow::put(&mut txn, &dir_row)
      .await
      .map_err(|err| Self::map_rel_err(err, budget))?;
    txn
      .commit()
      .await
      .map_err(|err| Self::map_rel_err(err, budget))?;

    let org_id = OrgId::new(tenant_id);
    self.meter_meta(
      org_id,
      DatabaseId::new(0),
      MetaUsageDelta::new(128, 1, 0, 1),
    );
    Ok(org_id)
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
    let Some(tenant_id) = self.resolve_org_by_binding(source, binding, budget).await? else {
      return Err(Error::UnknownOrg);
    };
    let mut txn = self.begin_rel(tenant_id, TenantRow::TABLE, budget).await?;
    let Some(mut row) = TenantRow::get(&txn, &TenantRowKey { tenant_id })
      .await
      .map_err(|err| Self::map_rel_err(err, budget))?
    else {
      txn
        .rollback()
        .await
        .map_err(|err| Self::map_rel_err(err, budget))?;
      return Err(Error::UnknownOrg);
    };
    if row.suspended == suspended {
      txn
        .rollback()
        .await
        .map_err(|err| Self::map_rel_err(err, budget))?;
      return Ok(MutationCommit {
        org_id: OrgId::new(tenant_id),
        commit_ts: None,
      });
    }
    row.suspended = suspended;
    row.epoch = row.epoch.saturating_add(1);
    row.updated_ms = now_ms();
    TenantRow::put(&mut txn, &row)
      .await
      .map_err(|err| Self::map_rel_err(err, budget))?;
    let res = txn
      .commit()
      .await
      .map_err(|err| Self::map_rel_err(err, budget))?;
    Ok(MutationCommit {
      org_id: OrgId::new(tenant_id),
      commit_ts: Self::commit_tso(&res),
    })
  }

  async fn org_get(
    &self,
    identity: &AdminIdentity,
    source: u64,
    binding: u64,
    budget: TimeoutBudget,
  ) -> Result<Option<OrgId>> {
    identity.require_viewer()?;
    let Some(org_id) = self.resolve_org_by_binding(source, binding, budget).await? else {
      return Ok(None);
    };
    if identity.is_platform_admin() || org_id == identity.org_id().get() {
      Ok(Some(OrgId::new(org_id)))
    } else {
      Err(Error::Forbidden("cross-organization access denied"))
    }
  }

  async fn org_view(
    &self,
    identity: &AdminIdentity,
    org_id: OrgId,
    budget: TimeoutBudget,
  ) -> Result<Option<OrgView>> {
    identity.require_viewer()?;
    let target = identity.resolve_org(Some(org_id))?;
    let Some(row) = self.lookup_tenant_row(target.get(), budget).await? else {
      return Ok(None);
    };
    let (source, binding) = parse_source_binding(row.route_slug.as_deref());
    Ok(Some(OrgView {
      org_id: row.tenant_id,
      source,
      binding,
      name: row.name,
      suspended: row.suspended,
    }))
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
      if after.is_some_and(|cursor| cursor >= identity.org_id().get()) {
        return Ok(Page::default());
      }
      let item_li = self
        .org_view(identity, identity.org_id(), budget)
        .await?
        .into_iter()
        .collect();
      return Ok(Page {
        item_li,
        next: None,
      });
    }

    let tbl = KvRelTable::new(schema_to_table_meta(&GLOBAL_NAME_SCHEMA));
    let full = tbl
      .row_range(&ShardKey::empty())
      .map_err(|_| Error::Corrupt)?;
    let start_key = rel_row_key(
      &GLOBAL_NAME_SCHEMA,
      &GlobalNameRowKey {
        kind: GLOBAL_NAME_TENANT_DIR,
        engine_id: 0,
        name: after.map_or_else(String::new, tenant_dir_name),
      },
    )?
    .into_vec();
    let begin = if after.is_some() {
      next_key(&start_key)
    } else {
      start_key
    };
    let end_key = rel_row_key(
      &GLOBAL_NAME_SCHEMA,
      &GlobalNameRowKey {
        kind: GLOBAL_NAME_TENANT_DIR + 1,
        engine_id: 0,
        name: String::new(),
      },
    )?
    .into_vec();
    let end = if full.end.is_empty() {
      end_key
    } else {
      end_key.min(full.end)
    };
    let deadline = budget.effective_deadline_checked()?;
    let ts = self.snapshot_ts(budget).await?;
    let pair_li = self
      .control
      .scan(
        &KvKeyRange::forward(begin, end, limit + 1),
        Some(ts),
        deadline,
      )
      .await
      .map_err(|err| Self::map_kv_err(err, budget))?;
    let has_more = pair_li.len() > limit;
    let mut id_li = Vec::with_capacity(limit);
    let mut key_li = Vec::with_capacity(limit);
    for pair in pair_li.into_iter().take(limit) {
      let row: GlobalNameRow = decode_rel_row(&pair.val)?;
      id_li.push(row.tenant_id);
      key_li.push(
        rel_row_key(
          &TENANT_SCHEMA,
          &TenantRowKey {
            tenant_id: row.tenant_id,
          },
        )?
        .into_vec(),
      );
    }
    let val_li = self.batch_get_at(key_li, ts, budget).await?;
    let mut item_li = Vec::with_capacity(id_li.len());
    for (tid, val) in id_li.iter().copied().zip(val_li) {
      let Some(raw) = val else {
        continue;
      };
      let mut row: TenantRow = decode_rel_row(&raw)?;
      row.tenant_id = tid;
      let (source, binding) = parse_source_binding(row.route_slug.as_deref());
      item_li.push(OrgView {
        org_id: tid,
        source,
        binding,
        name: row.name,
        suspended: row.suspended,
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

  async fn db_create<E: DbEngine>(&self, req: DbCreateReq<'_, E>) -> Result<DbReceipt> {
    self.db_create_impl(req).await
  }

  async fn db_get(
    &self,
    identity: &AdminIdentity,
    req: DbRequest,
    budget: TimeoutBudget,
  ) -> Result<Option<DbReceipt>> {
    self.db_get_impl(identity, req, budget).await
  }

  async fn db_view(
    &self,
    identity: &AdminIdentity,
    db_id: DatabaseId,
    budget: TimeoutBudget,
  ) -> Result<Option<DbView>> {
    self.db_view_impl(identity, db_id, budget).await
  }

  async fn db_list_page(
    &self,
    identity: &AdminIdentity,
    org_id: Option<OrgId>,
    after: Option<u64>,
    limit: usize,
    budget: TimeoutBudget,
  ) -> Result<Page<DbView>> {
    self
      .db_list_page_impl(identity, org_id, after, limit, budget)
      .await
  }

  async fn db_user_page(
    &self,
    identity: &AdminIdentity,
    db_id: DatabaseId,
    after: Option<u64>,
    limit: usize,
    budget: TimeoutBudget,
  ) -> Result<Page<UserView>> {
    self
      .db_user_page_impl(identity, db_id, after, limit, budget)
      .await
  }

  async fn user_db_page(
    &self,
    identity: &AdminIdentity,
    user_id: UserId,
    after: Option<u64>,
    limit: usize,
    budget: TimeoutBudget,
  ) -> Result<Page<DbView>> {
    self
      .user_db_page_impl(identity, user_id, after, limit, budget)
      .await
  }
}
