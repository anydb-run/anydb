//! R03 database resource and cross-table admission operations (`ResourceRow`, `GrantRow`).

use anydb_base::{DatabaseId, MetaUsageDelta, OrgId, TimeoutBudget, UserId, now_ms};
use anydb_rel_sys::{
  CREDENTIAL_SCHEMA, CredentialRow, GLOBAL_NAME_SCHEMA, GRANT_SCHEMA, GlobalNameRow,
  GlobalNameRowKey, GrantRow, GrantRowKey, PRINCIPAL_PG_SCHEMA, PRINCIPAL_SCHEMA, PrincipalPgRow,
  PrincipalRow, RESOURCE_SCHEMA, ResourceRow, ResourceRowKey,
};
use anydb_spi_kv::{KeyRange as KvKeyRange, KvStore};
use anydb_spi_rel::{RelKey, RelRow, RelStaticTable, RelTable, RelTxn, ShardKey};
use anydb_spi_type::{Datum, EngineId, IndexId};
use anydb_store::KvRelTable;
use ordkey::next_key;

use super::KvAdminPlane;
use crate::{
  error::{Error, Result},
  key::{
    ALLOC_CREDENTIAL, ALLOC_PRINCIPAL, ALLOC_RESOURCE, GLOBAL_NAME_DB_REQ,
    GLOBAL_NAME_PRINCIPAL_ORG, GLOBAL_NAME_RESOURCE_ORG, PRINCIPAL_USER, decode_rel_row,
    rel_row_key, schema_to_table_meta,
  },
  model::{AdminIdentity, DbEngine, DbReceipt, DbRequest, DbResourceState, DbView, Page, UserView},
  spi::DbCreateReq,
};

const IDX_GRANT_TENANT_PRINCIPAL: IndexId = IndexId::new(1);

fn db_req_name(tenant_id: u64, source: u64, binding: u64) -> String {
  format!("{tenant_id}:{source}:{binding}")
}

fn default_user_from_resource(row: &ResourceRow) -> Option<u64> {
  if row.config.len() < 8 {
    return None;
  }
  let raw: [u8; 8] = row.config.get(..8)?.try_into().ok()?;
  let uid = u64::from_be_bytes(raw);
  (uid > 0).then_some(uid)
}

impl<B: KvStore + Clone + 'static> KvAdminPlane<B> {
  async fn read_receipt_for_resource(
    &self,
    tenant_id: u64,
    resource_id: u64,
    budget: TimeoutBudget,
  ) -> Result<Option<DbReceipt>> {
    let tbl = KvRelTable::new(schema_to_table_meta(&RESOURCE_SCHEMA));
    let shard = ShardKey::from_u64(tenant_id);
    let rkey = tbl
      .row_key(
        &shard,
        &ResourceRowKey {
          tenant_id,
          resource_id,
        }
        .to_handle(),
      )
      .map_err(|_| Error::Corrupt)?;
    let Some(raw) = self.get_one(rkey.into_vec(), budget).await? else {
      return Ok(None);
    };
    let row: ResourceRow = decode_rel_row(&raw)?;
    let user_id = default_user_from_resource(&row).unwrap_or(0);
    let cred_id = if row.config.len() >= 16 {
      let raw_cred: [u8; 8] = row.config[8..16].try_into().map_err(|_| Error::Corrupt)?;
      u64::from_be_bytes(raw_cred)
    } else {
      0
    };
    let namespace = row.namespace.parse::<u64>().unwrap_or(0);
    Ok(Some(DbReceipt {
      org_id: OrgId::new(tenant_id),
      db_id: DatabaseId::new(resource_id),
      user_id: UserId::new(user_id),
      credential_id: cred_id,
      engine: EngineId::new(row.engine_id),
      namespace,
      name: row.name,
    }))
  }

  pub(super) async fn db_create_impl<E: DbEngine>(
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
    if req.source == 0 || req.binding == 0 || req.namespace == 0 || name.is_empty() {
      return Err(Error::InvalidInput("incomplete database creation request"));
    }
    let Some(bound_org) = self
      .resolve_org_by_binding(req.source, req.binding, budget)
      .await?
    else {
      return Err(Error::UnknownOrg);
    };
    if let Some(requested_org) = req.org_id
      && requested_org.get() != bound_org
    {
      return Err(Error::Forbidden("organization binding mismatch"));
    }
    let org_id = identity.resolve_org(Some(OrgId::new(bound_org)))?;
    let engine_id = engine.engine_id();

    let req_gkey = GlobalNameRowKey {
      kind: GLOBAL_NAME_DB_REQ,
      engine_id: engine_id.get(),
      name: db_req_name(org_id.get(), req.source, req.binding),
    };
    let req_kv_key = rel_row_key(&GLOBAL_NAME_SCHEMA, &req_gkey)?.into_vec();
    if let Some(raw) = self.get_one(req_kv_key, budget).await? {
      let existing: GlobalNameRow = decode_rel_row(&raw)?;
      if let Some(receipt) = self
        .read_receipt_for_resource(org_id.get(), existing.subject_id, budget)
        .await?
      {
        return Ok(receipt);
      }
    }

    let (cred_kind, verifier_bytes) = engine.credential(verifier)?;
    let mut txn = self
      .begin_rel(org_id.get(), ResourceRow::TABLE, budget)
      .await?;
    if let Some(existing) = GlobalNameRow::get(&txn, &req_gkey)
      .await
      .map_err(|err| Self::map_rel_err(err, budget))?
    {
      let rid = existing.subject_id;
      txn
        .rollback()
        .await
        .map_err(|err| Self::map_rel_err(err, budget))?;
      return self
        .read_receipt_for_resource(org_id.get(), rid, budget)
        .await?
        .ok_or(Error::Corrupt);
    }

    let resource_id = Self::alloc_id(&mut txn, ALLOC_RESOURCE, budget).await?;
    let user_id = Self::alloc_id(&mut txn, ALLOC_PRINCIPAL, budget).await?;
    let credential_id = Self::alloc_id(&mut txn, ALLOC_CREDENTIAL, budget).await?;
    let now = now_ms();

    let mut cfg = Vec::with_capacity(16);
    cfg.extend_from_slice(&user_id.to_be_bytes());
    cfg.extend_from_slice(&credential_id.to_be_bytes());

    let res_row = ResourceRow {
      resource_id,
      tenant_id: org_id.get(),
      namespace: req.namespace.to_string(),
      engine_id: engine_id.get(),
      name: name.to_owned(),
      incarnation: 1,
      state: DbResourceState::Published.to_tag(),
      tier: 0,
      config: cfg,
      created_ms: now,
      retired_ms: None,
    };
    let principal_name = format!("{name}_owner_{user_id}");
    let principal_row = PrincipalRow {
      principal_id: user_id,
      tenant_id: org_id.get(),
      name: principal_name.clone(),
      kind: PRINCIPAL_USER,
      disabled: false,
      frozen: false,
      created_ms: now,
      updated_ms: now,
    };
    let pg_row = PrincipalPgRow {
      principal_id: user_id,
      tenant_id: org_id.get(),
      pg_oid: u32::try_from(user_id).unwrap_or(u32::MAX),
      can_login: true,
      superuser: false,
      can_create_db: false,
      can_create_role: false,
      bypass_rls: false,
      can_replicate: false,
      conn_limit: -1,
      valid_until_us: None,
    };
    let cred_row = CredentialRow {
      credential_id,
      tenant_id: org_id.get(),
      principal_id: user_id,
      engine_id: engine_id.get(),
      kind: cred_kind,
      cred_key: principal_name,
      verifier: verifier_bytes,
      created_ms: now,
      expires_ms: None,
      last_used_ms: None,
      disabled: false,
    };
    let g_req = GlobalNameRow {
      kind: GLOBAL_NAME_DB_REQ,
      engine_id: engine_id.get(),
      name: db_req_name(org_id.get(), req.source, req.binding),
      tenant_id: org_id.get(),
      subject_id: resource_id,
    };
    let g_res_org = GlobalNameRow {
      kind: GLOBAL_NAME_RESOURCE_ORG,
      engine_id: 0,
      name: format!("{resource_id:020}"),
      tenant_id: org_id.get(),
      subject_id: resource_id,
    };
    let g_pri_org = GlobalNameRow {
      kind: GLOBAL_NAME_PRINCIPAL_ORG,
      engine_id: 0,
      name: format!("{user_id:020}"),
      tenant_id: org_id.get(),
      subject_id: user_id,
    };

    ResourceRow::put(&mut txn, &res_row)
      .await
      .map_err(|err| Self::map_rel_err(err, budget))?;
    PrincipalRow::put(&mut txn, &principal_row)
      .await
      .map_err(|err| Self::map_rel_err(err, budget))?;
    PrincipalPgRow::put(&mut txn, &pg_row)
      .await
      .map_err(|err| Self::map_rel_err(err, budget))?;
    CredentialRow::put(&mut txn, &cred_row)
      .await
      .map_err(|err| Self::map_rel_err(err, budget))?;
    GlobalNameRow::put(&mut txn, &g_req)
      .await
      .map_err(|err| Self::map_rel_err(err, budget))?;
    GlobalNameRow::put(&mut txn, &g_res_org)
      .await
      .map_err(|err| Self::map_rel_err(err, budget))?;
    GlobalNameRow::put(&mut txn, &g_pri_org)
      .await
      .map_err(|err| Self::map_rel_err(err, budget))?;
    txn
      .commit()
      .await
      .map_err(|err| Self::map_rel_err(err, budget))?;

    let _ = (
      PRINCIPAL_SCHEMA.table_id,
      PRINCIPAL_PG_SCHEMA.table_id,
      CREDENTIAL_SCHEMA.table_id,
    );
    let receipt = DbReceipt {
      org_id,
      db_id: DatabaseId::new(resource_id),
      user_id: UserId::new(user_id),
      credential_id,
      engine: engine_id,
      namespace: req.namespace,
      name: name.to_owned(),
    };
    engine.install(&receipt, budget).await?;
    self.meter_meta(
      org_id,
      DatabaseId::new(resource_id),
      MetaUsageDelta::new(256, 1, 1, 3),
    );
    Ok(receipt)
  }

  pub(super) async fn db_get_impl(
    &self,
    identity: &AdminIdentity,
    req: DbRequest,
    budget: TimeoutBudget,
  ) -> Result<Option<DbReceipt>> {
    identity.require_viewer()?;
    let Some(bound_org) = self
      .resolve_org_by_binding(req.source, req.binding, budget)
      .await?
    else {
      return Ok(None);
    };
    if !identity.is_platform_admin() && bound_org != identity.org_id().get() {
      return Ok(None);
    }
    let key = rel_row_key(
      &GLOBAL_NAME_SCHEMA,
      &GlobalNameRowKey {
        kind: GLOBAL_NAME_DB_REQ,
        engine_id: req.engine.get(),
        name: db_req_name(bound_org, req.source, req.binding),
      },
    )?;
    let Some(raw) = self.get_one(key.into_vec(), budget).await? else {
      return Ok(None);
    };
    let row: GlobalNameRow = decode_rel_row(&raw)?;
    self
      .read_receipt_for_resource(bound_org, row.subject_id, budget)
      .await
  }

  pub(super) async fn db_view_impl(
    &self,
    identity: &AdminIdentity,
    db_id: DatabaseId,
    budget: TimeoutBudget,
  ) -> Result<Option<DbView>> {
    identity.require_viewer()?;
    let Some(owner) = self.resolve_db_owner(db_id.get(), budget).await? else {
      return Ok(None);
    };
    let target = identity.resolve_org(Some(OrgId::new(owner)))?;
    let tbl = KvRelTable::new(schema_to_table_meta(&RESOURCE_SCHEMA));
    let key = tbl
      .row_key(
        &ShardKey::from_u64(target.get()),
        &ResourceRowKey {
          tenant_id: target.get(),
          resource_id: db_id.get(),
        }
        .to_handle(),
      )
      .map_err(|_| Error::Corrupt)?;
    let Some(raw) = self.get_one(key.into_vec(), budget).await? else {
      return Ok(None);
    };
    let mut row: ResourceRow = decode_rel_row(&raw)?;
    row.tenant_id = target.get();
    let default_user = default_user_from_resource(&row);
    Ok(Some(DbView::from_row(&row, default_user)))
  }

  pub(super) async fn db_list_page_impl(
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
    let tbl = KvRelTable::new(schema_to_table_meta(&RESOURCE_SCHEMA));
    let shard = ShardKey::from_u64(target.get());
    let full = tbl.row_range(&shard).map_err(|_| Error::Corrupt)?;
    let begin = match after {
      Some(last) => next_key(
        tbl
          .row_key(
            &shard,
            &ResourceRowKey {
              tenant_id: target.get(),
              resource_id: last,
            }
            .to_handle(),
          )
          .map_err(|_| Error::Corrupt)?
          .as_slice(),
      )
      .max(full.start),
      None => full.start,
    };
    let deadline = budget.effective_deadline_checked()?;
    let ts = self.snapshot_ts(budget).await?;
    let pair_li = self
      .control
      .scan(
        &KvKeyRange::forward(begin, full.end, limit + 1),
        Some(ts),
        deadline,
      )
      .await
      .map_err(|err| Self::map_kv_err(err, budget))?;
    let has_more = pair_li.len() > limit;
    let mut item_li = Vec::with_capacity(limit);
    for pair in pair_li.into_iter().take(limit) {
      let mut row: ResourceRow = decode_rel_row(&pair.val)?;
      row.tenant_id = target.get();
      let default_user = default_user_from_resource(&row);
      item_li.push(DbView::from_row(&row, default_user));
    }
    let next = if has_more {
      item_li.last().map(|last| last.db_id.to_be_bytes().to_vec())
    } else {
      None
    };
    Ok(Page { item_li, next })
  }

  pub(super) async fn db_user_page_impl(
    &self,
    identity: &AdminIdentity,
    db_id: DatabaseId,
    after: Option<u64>,
    limit: usize,
    budget: TimeoutBudget,
  ) -> Result<Page<UserView>> {
    identity.require_viewer()?;
    let Some(owner) = self.resolve_db_owner(db_id.get(), budget).await? else {
      return Ok(Page::default());
    };
    let target = identity.resolve_org(Some(OrgId::new(owner)))?;
    let limit = Self::page_limit(limit);
    let tbl = KvRelTable::new(schema_to_table_meta(&GRANT_SCHEMA));
    let shard = ShardKey::from_u64(target.get());
    let first_handle = GrantRowKey {
      tenant_id: target.get(),
      resource_id: db_id.get(),
      principal_id: after.map_or(0, |uid| uid.saturating_add(1)),
    }
    .to_handle();
    let end_handle = GrantRowKey {
      tenant_id: target.get(),
      resource_id: db_id.get().saturating_add(1),
      principal_id: 0,
    }
    .to_handle();
    let begin = tbl
      .row_key(&shard, &first_handle)
      .map_err(|_| Error::Corrupt)?
      .into_vec();
    let end = tbl
      .row_key(&shard, &end_handle)
      .map_err(|_| Error::Corrupt)?
      .into_vec();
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
    let uid_li: Vec<u64> = pair_li
      .into_iter()
      .take(limit)
      .filter_map(|pair| {
        let g: GrantRow = decode_rel_row(&pair.val).ok()?;
        Some(g.principal_id)
      })
      .collect();
    let item_li = self.load_user_views(target, &uid_li, ts, budget).await?;
    let next = if has_more {
      item_li.last().map(|u| u.user_id.to_be_bytes().to_vec())
    } else {
      None
    };
    Ok(Page { item_li, next })
  }

  pub(super) async fn user_db_page_impl(
    &self,
    identity: &AdminIdentity,
    user_id: UserId,
    after: Option<u64>,
    limit: usize,
    budget: TimeoutBudget,
  ) -> Result<Page<DbView>> {
    identity.require_viewer()?;
    let Some(owner) = self.resolve_principal_owner(user_id.get(), budget).await? else {
      return Ok(Page::default());
    };
    let target = identity.resolve_org(Some(OrgId::new(owner)))?;
    let limit = Self::page_limit(limit);
    let tbl = KvRelTable::new(schema_to_table_meta(&GRANT_SCHEMA));
    let shard = ShardKey::from_u64(target.get());
    let idx_prefix = tbl
      .index_key(
        &shard,
        IDX_GRANT_TENANT_PRINCIPAL,
        &[Datum::Uint8(target.get()), Datum::Uint8(user_id.get())],
      )
      .map_err(|_| Error::Corrupt)?
      .into_vec();
    let begin = idx_prefix.clone();
    let mut end = idx_prefix;
    end.push(0xff);
    let deadline = budget.effective_deadline_checked()?;
    let ts = self.snapshot_ts(budget).await?;
    let pair_li = self
      .control
      .scan(&KvKeyRange::forward(begin, end, 4096), Some(ts), deadline)
      .await
      .map_err(|err| Self::map_kv_err(err, budget))?;
    let mut db_ids = Vec::new();
    for pair in pair_li {
      if let Ok(pk) = GrantRowKey::decode(&pair.val)
        && after.is_none_or(|a| pk.resource_id > a)
      {
        db_ids.push(pk.resource_id);
      }
    }
    db_ids.sort_unstable();
    db_ids.dedup();
    let has_more = db_ids.len() > limit;
    db_ids.truncate(limit);
    let rtbl = KvRelTable::new(schema_to_table_meta(&RESOURCE_SCHEMA));
    let mut keys = Vec::with_capacity(db_ids.len());
    for &rid in &db_ids {
      keys.push(
        rtbl
          .row_key(
            &shard,
            &ResourceRowKey {
              tenant_id: target.get(),
              resource_id: rid,
            }
            .to_handle(),
          )
          .map_err(|_| Error::Corrupt)?
          .into_vec(),
      );
    }
    let val_li = self.batch_get_at(keys, ts, budget).await?;
    let mut item_li = Vec::with_capacity(db_ids.len());
    for (rid, val) in db_ids.into_iter().zip(val_li) {
      let Some(raw) = val else {
        continue;
      };
      let mut row: ResourceRow = decode_rel_row(&raw)?;
      row.resource_id = rid;
      row.tenant_id = target.get();
      let default_user = default_user_from_resource(&row);
      item_li.push(DbView::from_row(&row, default_user));
    }
    let next = if has_more {
      item_li.last().map(|d| d.db_id.to_be_bytes().to_vec())
    } else {
      None
    };
    Ok(Page { item_li, next })
  }
}
