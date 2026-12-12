//! Function `EXECUTE` privilege storage and checks.
//!
//! PostgreSQL grants `EXECUTE` to `PUBLIC` for every new function and lets an
//! owner revoke it. The grant list is persisted in the reserved ACL namespace
//! of the database, keyed by the routine signature, so a revoke survives a
//! core restart and a database clone can copy it like any other object ACL.

use anydb_base::{DatabaseId, EngineKind, RoleId, TableId, TenantId, TimeoutBudget};
use anydb_engine_spi::SessionIdentity;
use anydb_kv::KvClient;
use anydb_pg_err::SQLSTATE_INSUFFICIENT_PRIVILEGE;
use anydb_pg_proto::{PgResult, pg_error};
use anydb_plan::resolve_role_member;

use crate::{
  auth::role_member_pair_li,
  catalog_store,
  engine::{EngineCtx, PUBLIC_ROLE_ID, TableAclDelta, TableAclGrant, TableAclUpdate, seed_id},
  sql::exec_bridge::store_diag,
};

/// Bit granted by `EXECUTE` on a routine ACL record.
pub(crate) const PRIV_EXECUTE: u16 = 1;

/// Reserved grantee of a routine ACL record that currently grants nothing.
///
/// A record with no grantee is deleted by the shared ACL writer, which would
/// restore the implicit `PUBLIC` default after a reload. The marker keeps the
/// record alive so an explicit all-revoked state stays observable.
const EMPTY_ACL_MARKER: RoleId = RoleId::new(u64::MAX);

/// Synthetic table identifier holding one routine's ACL record.
pub(crate) fn acl_table_id(sig_text: &str) -> TableId {
  TableId::new(u64::MAX - seed_id("routine_acl", sig_text))
}

fn default_grant_li() -> Vec<TableAclGrant> {
  vec![
    TableAclGrant {
      role_id: PUBLIC_ROLE_ID,
      bits: PRIV_EXECUTE,
    },
    TableAclGrant {
      role_id: EMPTY_ACL_MARKER,
      bits: PRIV_EXECUTE,
    },
  ]
}

/// Whether an ACL record already exists for `sig_text`.
fn acl_record_exists<B: KvClient>(
  engine: &EngineCtx<B>,
  tenant_id: TenantId,
  db_id: DatabaseId,
  sig_text: &str,
) -> bool {
  !engine
    .acl
    .borrow()
    .table_acl_entry_li(tenant_id, db_id, acl_table_id(sig_text))
    .is_empty()
}

/// Mirrors one persisted routine ACL record into the local ACL cache.
fn sync_local<B: KvClient>(
  engine: &EngineCtx<B>,
  tenant_id: TenantId,
  db_id: DatabaseId,
  acl_id: TableId,
  merged_li: &[TableAclGrant],
) {
  let mut acl = engine.acl.borrow_mut();
  for (role_id, _) in acl.table_acl_entry_li(tenant_id, db_id, acl_id) {
    if merged_li.iter().all(|grant| grant.role_id != role_id) {
      acl.revoke_table_priv(tenant_id, db_id, acl_id, role_id, u16::MAX);
    }
  }
  for grant in merged_li {
    let local = acl.table_priv_bits(tenant_id, db_id, acl_id, grant.role_id);
    let missing = grant.bits & !local;
    let stale = local & !grant.bits;
    if missing != 0 {
      acl.grant_table_priv(tenant_id, db_id, acl_id, grant.role_id, missing);
    }
    if stale != 0 {
      acl.revoke_table_priv(tenant_id, db_id, acl_id, grant.role_id, stale);
    }
  }
}

/// Persists the default `PUBLIC` grant of a newly created routine.
///
/// A `fresh` creation always rewrites the default, so an ACL record orphaned
/// by `DROP SCHEMA ... CASCADE` can never be inherited by a recreated
/// signature. `CREATE OR REPLACE`, `ALTER ... OWNER TO` and a live row known
/// from another node keep the stored grants.
pub(crate) async fn ensure_default_acl<B: KvClient>(
  engine: &EngineCtx<B>,
  tenant_id: TenantId,
  db_id: DatabaseId,
  sig_text: &str,
  fresh: bool,
  budget: TimeoutBudget,
) -> PgResult<()> {
  if !fresh && acl_record_exists(engine, tenant_id, db_id, sig_text) {
    return Ok(());
  }
  let acl_id = acl_table_id(sig_text);
  let merged_li = catalog_store::persist_table_acl(
    &engine.catalog,
    tenant_id,
    db_id,
    acl_id,
    TableAclUpdate::Full(default_grant_li()),
    budget,
  )
  .await
  .map_err(store_diag)?;
  sync_local(engine, tenant_id, db_id, acl_id, &merged_li);
  Ok(())
}

/// Copies the ACL of one routine signature into another database.
pub(crate) async fn copy_acl<B: KvClient>(
  engine: &EngineCtx<B>,
  tenant_id: TenantId,
  src_db_id: DatabaseId,
  dst_db_id: DatabaseId,
  sig_text: &str,
  budget: TimeoutBudget,
) -> PgResult<()> {
  let acl_id = acl_table_id(sig_text);
  let src_entry_li = engine
    .acl
    .borrow()
    .table_acl_entry_li(tenant_id, src_db_id, acl_id);
  let grant_li = if src_entry_li.is_empty() {
    default_grant_li()
  } else {
    let mut grant_li: Vec<TableAclGrant> = src_entry_li
      .into_iter()
      .filter(|(role_id, bits)| *role_id != EMPTY_ACL_MARKER && bits & PRIV_EXECUTE != 0)
      .map(|(role_id, bits)| TableAclGrant { role_id, bits })
      .collect();
    grant_li.push(TableAclGrant {
      role_id: EMPTY_ACL_MARKER,
      bits: PRIV_EXECUTE,
    });
    grant_li
  };
  let merged_li = catalog_store::persist_table_acl(
    &engine.catalog,
    tenant_id,
    dst_db_id,
    acl_id,
    TableAclUpdate::Full(grant_li),
    budget,
  )
  .await
  .map_err(store_diag)?;
  sync_local(engine, tenant_id, dst_db_id, acl_id, &merged_li);
  Ok(())
}

/// Applies one `GRANT`/`REVOKE EXECUTE` delta to a routine ACL record.
pub(crate) async fn apply_execute_delta<B: KvClient>(
  engine: &EngineCtx<B>,
  tenant_id: TenantId,
  db_id: DatabaseId,
  sig_text: &str,
  delta_li: Vec<TableAclDelta>,
  budget: TimeoutBudget,
) -> PgResult<()> {
  ensure_default_acl(engine, tenant_id, db_id, sig_text, false, budget).await?;
  let acl_id = acl_table_id(sig_text);
  let merged_li = catalog_store::persist_table_acl(
    &engine.catalog,
    tenant_id,
    db_id,
    acl_id,
    TableAclUpdate::DeltaList(delta_li),
    budget,
  )
  .await
  .map_err(store_diag)?;
  sync_local(engine, tenant_id, db_id, acl_id, &merged_li);
  Ok(())
}

/// Removes the ACL record of one dropped routine.
pub(crate) async fn drop_acl<B: KvClient>(
  engine: &EngineCtx<B>,
  tenant_id: TenantId,
  db_id: DatabaseId,
  sig_text: &str,
  budget: TimeoutBudget,
) -> PgResult<()> {
  let acl_id = acl_table_id(sig_text);
  catalog_store::delete_table_acl_li(&engine.catalog, tenant_id, db_id, acl_id, budget)
    .await
    .map_err(store_diag)?;
  engine
    .acl
    .borrow_mut()
    .drop_table_acl(tenant_id, db_id, acl_id);
  Ok(())
}

/// Roles holding `EXECUTE` on `sig_text`, defaulting to `PUBLIC`.
///
/// An absent record is the implicit PostgreSQL default. A present record with
/// only the empty marker grants nothing.
pub(crate) fn execute_grantee_li<B: KvClient>(
  engine: &EngineCtx<B>,
  tenant_id: TenantId,
  db_id: DatabaseId,
  sig_text: &str,
) -> Vec<RoleId> {
  let entry_li = engine
    .acl
    .borrow()
    .table_acl_entry_li(tenant_id, db_id, acl_table_id(sig_text));
  if entry_li.is_empty() {
    return vec![PUBLIC_ROLE_ID];
  }
  entry_li
    .into_iter()
    .filter(|(role_id, bits)| *role_id != EMPTY_ACL_MARKER && bits & PRIV_EXECUTE != 0)
    .map(|(role_id, _)| role_id)
    .collect()
}

/// Whether `auth` holds `EXECUTE` on `sig_text` directly or through a role.
pub(crate) fn caller_has_execute<B: KvClient>(
  engine: &EngineCtx<B>,
  auth: &SessionIdentity,
  sig_text: &str,
) -> bool {
  if auth.is_superuser {
    return true;
  }
  let mut granted_li = execute_grantee_li(engine, auth.tenant_id, auth.db_id, sig_text);
  if let Some(owner) = engine
    .tier2
    .routine_owner_of(auth.tenant_id, auth.db_id, sig_text)
    && !granted_li.contains(&owner)
  {
    granted_li.push(owner);
  }
  if granted_li
    .iter()
    .any(|role_id| *role_id == PUBLIC_ROLE_ID || *role_id == auth.role_id)
  {
    return true;
  }
  let Some(snapshot) = engine.cached_tenant_snapshot(auth.tenant_id) else {
    return false;
  };
  let pair_li = role_member_pair_li(&snapshot);
  granted_li.iter().any(|role_id| {
    snapshot
      .role_li
      .iter()
      .find(|role| role.engine == EngineKind::Pg && role.role_id == *role_id)
      .is_some_and(|role| {
        resolve_role_member(&pair_li, auth.role_name.as_str(), role.name.as_str())
      })
  })
}

/// Rejects a call when the caller holds no `EXECUTE` privilege.
///
/// A `SECURITY DEFINER` routine is checked before its owner identity is
/// assumed, so the owner's privileges never authorize the caller's call.
pub(crate) fn check_execute<B: KvClient>(
  engine: &EngineCtx<B>,
  auth: &SessionIdentity,
  sig_text: &str,
) -> PgResult<()> {
  if caller_has_execute(engine, auth, sig_text) {
    return Ok(());
  }
  let name = sig_text.split_once('(').map_or(sig_text, |(head, _)| head);
  Err(pg_error(
    SQLSTATE_INSUFFICIENT_PRIVILEGE,
    format!("permission denied for function {name}"),
  ))
}
