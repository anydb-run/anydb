//! ACL and object-owner cloning helpers for `CREATE DATABASE ... TEMPLATE ...`.

use anydb_base::{DatabaseId, OrgId, TableId};
use anydb_spi_kv::KvStore;
use ihash::HashMap;

use super::prelude::*;
use crate::engine::{
  DefaultAclKey, DefaultAclPayload, ObjAclKind, ObjAclTarget, ObjOwnerPayload, PgRoleRecord,
  TableAclUpdate, normalize_db_name,
};

/// Identifier remapping tables collected while cloning one template database.
pub(super) struct CloneIdMap<'a> {
  pub table: &'a HashMap<TableId, TableId>,
  pub enum_oid: &'a HashMap<u32, u32>,
  pub seq_oid: &'a HashMap<u32, u32>,
  pub view_id: &'a HashMap<u32, u32>,
}

/// Copies database strictness, table ACLs, object ACLs, object owners, and
/// default privileges from `src_db_id` to `dst_db_id`.
pub(super) async fn clone_acl_state<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static>(
  engine: &EngineCtx<B, P>,
  org_id: OrgId,
  src_db_id: DatabaseId,
  dst_db_id: DatabaseId,
  id_map: CloneIdMap<'_>,
  budget: TimeoutBudget,
) -> PgResult<()> {
  let is_strict = engine
    .catalog
    .acl
    .borrow()
    .is_db_acl_strict(org_id, src_db_id);
  if is_strict {
    catalog_store::persist_db_acl_strict(&engine.catalog.kv, org_id, dst_db_id, budget)
      .await
      .map_err(engine_diag)?;
    engine
      .catalog
      .acl
      .borrow_mut()
      .mark_db_strict(org_id, dst_db_id);
  }
  clone_table_acl_li(engine, org_id, src_db_id, dst_db_id, id_map.table, budget).await?;
  clone_obj_acl_li(engine, org_id, src_db_id, dst_db_id, &id_map, budget).await?;
  clone_obj_owner_li(engine, org_id, src_db_id, dst_db_id, &id_map, budget).await?;
  clone_default_acl_li(engine, org_id, src_db_id, dst_db_id, budget).await
}

async fn clone_table_acl_li<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static>(
  engine: &EngineCtx<B, P>,
  org_id: OrgId,
  src_db_id: DatabaseId,
  dst_db_id: DatabaseId,
  table_map: &HashMap<TableId, TableId>,
  budget: TimeoutBudget,
) -> PgResult<()> {
  for (&old_id, &new_id) in table_map {
    let grant_li = engine
      .catalog
      .acl
      .borrow()
      .table_acl_grant_li(org_id, src_db_id, old_id);
    if !grant_li.is_empty() {
      // The cloned table owns one fresh ACL record, so every copied grantee
      // commits through a single replacing write preserving grantor and grant option.
      catalog_store::persist_table_acl(
        &engine.catalog.kv,
        org_id,
        dst_db_id,
        new_id,
        TableAclUpdate::Full(grant_li.clone()),
        budget,
      )
      .await
      .map_err(engine_diag)?;
      engine
        .catalog
        .acl
        .borrow_mut()
        .set_table_acl(org_id, dst_db_id, new_id, &grant_li);
    }
    let col_id_li = engine
      .catalog
      .acl
      .borrow()
      .table_col_acl_ids(org_id, src_db_id, old_id);
    for col_id in col_id_li {
      let col_grants = engine
        .catalog
        .acl
        .borrow()
        .col_acl_grant_li(org_id, src_db_id, old_id, col_id);
      if col_grants.is_empty() {
        continue;
      }
      catalog_store::persist_acl_batch(
        &engine.catalog.kv,
        None,
        vec![catalog_store::AclWriteSpec {
          target: catalog_store::AclWriteTarget::Column {
            org_id,
            db_id: dst_db_id,
            table_id: new_id,
            col_id,
          },
          update: TableAclUpdate::Full(col_grants.clone()),
        }],
        budget,
      )
      .await
      .map_err(engine_diag)?;
      engine
        .catalog
        .acl
        .borrow_mut()
        .set_col_acl(org_id, dst_db_id, new_id, col_id, &col_grants);
    }
  }
  Ok(())
}

async fn clone_obj_acl_li<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static>(
  engine: &EngineCtx<B, P>,
  org_id: OrgId,
  src_db_id: DatabaseId,
  dst_db_id: DatabaseId,
  id_map: &CloneIdMap<'_>,
  budget: TimeoutBudget,
) -> PgResult<()> {
  let item_li = engine.catalog.acl.borrow().db_obj_acl_li(org_id, src_db_id);
  for item in item_li {
    let Some(dst_obj_id) = remap_obj_id(item.kind, item.obj_id, id_map) else {
      continue;
    };
    let keep_empty = matches!(item.kind, ObjAclKind::Schema | ObjAclKind::Type);
    let target = ObjAclTarget {
      org_id,
      db_id: dst_db_id,
      kind: item.kind,
      obj_id: dst_obj_id,
    };
    catalog_store::persist_obj_acl(
      &engine.catalog.kv,
      target,
      TableAclUpdate::Full(item.grant_li.clone()),
      keep_empty,
      budget,
    )
    .await
    .map_err(engine_diag)?;
    engine
      .catalog
      .acl
      .borrow_mut()
      .set_obj_acl(target, &item.grant_li, keep_empty);
  }
  Ok(())
}

async fn clone_obj_owner_li<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static>(
  engine: &EngineCtx<B, P>,
  org_id: OrgId,
  src_db_id: DatabaseId,
  dst_db_id: DatabaseId,
  id_map: &CloneIdMap<'_>,
  budget: TimeoutBudget,
) -> PgResult<()> {
  let owner_li = engine
    .catalog
    .acl
    .borrow()
    .db_obj_owner_li(org_id, src_db_id);
  for item in owner_li {
    let Some(dst_obj_id) = remap_obj_id(item.kind, item.obj_id, id_map) else {
      continue;
    };
    let payload = ObjOwnerPayload {
      kind: item.kind,
      obj_id: dst_obj_id,
      owner_role_id: item.owner_role_id,
    };
    catalog_store::persist_obj_owner(&engine.catalog.kv, org_id, dst_db_id, &payload, budget)
      .await
      .map_err(engine_diag)?;
    engine.catalog.acl.borrow_mut().set_obj_owner(
      org_id,
      dst_db_id,
      item.kind,
      dst_obj_id,
      item.owner_role_id,
    );
  }
  Ok(())
}

async fn clone_default_acl_li<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static>(
  engine: &EngineCtx<B, P>,
  org_id: OrgId,
  src_db_id: DatabaseId,
  dst_db_id: DatabaseId,
  budget: TimeoutBudget,
) -> PgResult<()> {
  let def_entry_li = engine
    .catalog
    .acl
    .borrow()
    .default_acl_entry_li(org_id, src_db_id);
  for entry in def_entry_li {
    let key = DefaultAclKey {
      org_id,
      db_id: dst_db_id,
      owner_id: entry.owner_id,
      schema_id: entry.schema_id,
      obj_kind: entry.obj_kind,
      grantee_id: entry.grantee_id,
    };
    let prev = engine.catalog.acl.borrow().default_priv_bits(key);
    let payload = DefaultAclPayload {
      bits: prev | entry.bits,
      ..entry
    };
    catalog_store::persist_default_acl(&engine.catalog.kv, org_id, dst_db_id, &payload, budget)
      .await
      .map_err(engine_diag)?;
    engine
      .catalog
      .acl
      .borrow_mut()
      .grant_default_priv(key, entry.bits);
  }
  Ok(())
}

fn remap_obj_id(kind: ObjAclKind, src_obj_id: u64, id_map: &CloneIdMap<'_>) -> Option<u64> {
  match kind {
    ObjAclKind::Database => None,
    ObjAclKind::Schema => Some(src_obj_id),
    ObjAclKind::View => u32::try_from(src_obj_id)
      .ok()
      .and_then(|id| id_map.view_id.get(&id).copied())
      .map(u64::from),
    ObjAclKind::Sequence => u32::try_from(src_obj_id)
      .ok()
      .and_then(|id| id_map.seq_oid.get(&id).copied())
      .map(u64::from),
    ObjAclKind::Type => u32::try_from(src_obj_id)
      .ok()
      .and_then(|id| id_map.enum_oid.get(&id).copied())
      .map(u64::from),
  }
}

/// Resolves one database by name via at most two catalog point lookups.
pub(super) async fn resolve_database_id<
  B: KvStore + Clone + 'static,
  P: TenantPlaneSpi + 'static,
>(
  engine: &EngineCtx<B, P>,
  org_id: OrgId,
  name: &str,
  budget: TimeoutBudget,
) -> PgResult<Option<DatabaseId>> {
  let normalized = normalize_db_name(name);
  if let Some(meta) = engine
    .catalog
    .kv
    .get_database_by_name(org_id, normalized, budget)
    .await
    .map_err(|err| engine_diag(err.into()))?
  {
    engine
      .catalog
      .dir
      .borrow_mut()
      .insert_database_meta(org_id, meta.clone());
    return Ok(Some(meta.db_id));
  }
  let mut dir = engine.catalog.dir.borrow_mut();
  if let Some(stale_id) = dir.database(org_id, normalized) {
    dir.evict_db(org_id, stale_id);
  }
  Ok(None)
}

/// Resolves a role record by name inside `org_id`.
pub(super) async fn resolve_role_by_name<
  B: KvStore + Clone + 'static,
  P: TenantPlaneSpi + 'static,
>(
  engine: &EngineCtx<B, P>,
  org_id: OrgId,
  name: &str,
  budget: TimeoutBudget,
) -> PgResult<PgRoleRecord> {
  engine
    .get_role_by_name(org_id, name, budget)
    .await
    .map_err(engine_diag)?
    .ok_or_else(|| {
      PgDiag::new(
        SQLSTATE_UNDEFINED_OBJECT,
        format!("role \"{name}\" does not exist"),
      )
      .into()
    })
}
