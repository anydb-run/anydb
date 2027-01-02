//! Native PostgreSQL predefined administrative roles.

use anydb_base::{DatabaseId, OrgId, RoleId, now_ms};
use anydb_pg_parser::GrantStmt;
use anydb_rel_sys::{GrantRow, insert_grant, validate_grant_row};
use anydb_spi_kv::KvStore;
use anydb_spi_rel::{RelRow, RelStaticTable, RelTxn};
use anydb_spi_tenant::{
  AllocCategory, CAP_CLUSTER_ADMIN, CAP_TENANT_ADMIN, CapMask, TenantPlaneSpi,
};
use anydb_spi_type::TenantId;

use super::{context::DdlCtx, db_clone::resolve_role_by_name, prelude::*};
use crate::engine::{PgRoleRecord, seed_id};

/// Fixed reserved OIDs below `FIRST_USER_OID` for predefined roles (`GV6_09`).
const TENANT_ADMIN_PG_OID: u32 = 6_301;
const CLUSTER_ADMIN_PG_OID: u32 = 6_302;

/// NOLOGIN role name carrying the tenant administrator capability.
pub(crate) const TENANT_ADMIN_ROLE: &str = "anydb_tenant_admin";
/// NOLOGIN role name carrying the root-only cluster administrator capability.
pub(crate) const CLUSTER_ADMIN_ROLE: &str = "anydb_cluster_admin";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum PredefinedRole {
  TenantAdmin,
  ClusterAdmin,
}

fn role_kind(name: &str) -> Option<PredefinedRole> {
  if name.eq_ignore_ascii_case(TENANT_ADMIN_ROLE) {
    Some(PredefinedRole::TenantAdmin)
  } else if name.eq_ignore_ascii_case(CLUSTER_ADMIN_ROLE) {
    Some(PredefinedRole::ClusterAdmin)
  } else {
    None
  }
}

/// Returns whether any granted name is one of the predefined administrative roles.
pub(super) fn contains_predefined(role_name_li: &[String]) -> bool {
  role_name_li.iter().any(|name| role_kind(name).is_some())
}

/// Rejects `CREATE ROLE`, `ALTER ROLE` and `DROP ROLE` targeting a predefined role.
pub(super) fn reject_role_ddl(name: &str, action: &str) -> PgResult<()> {
  if role_kind(name).is_some() {
    return Err(pg_error(
      SQLSTATE_INSUFFICIENT_PRIVILEGE,
      format!("permission denied to {action} predefined role \"{name}\""),
    ));
  }
  Ok(())
}

/// Appends the two predefined NOLOGIN roles to the displayed role catalog of `org_id`.
pub(crate) fn append_synthetic_roles(role_li: &mut Vec<PgRoleRecord>, org_id: OrgId) {
  for name in [TENANT_ADMIN_ROLE, CLUSTER_ADMIN_ROLE] {
    if role_li
      .iter()
      .any(|role| role.name.eq_ignore_ascii_case(name))
    {
      continue;
    }
    let seed = format!("{}:{name}", org_id.get());
    let pg_oid = if name == TENANT_ADMIN_ROLE {
      TENANT_ADMIN_PG_OID
    } else {
      CLUSTER_ADMIN_PG_OID
    };
    role_li.push(PgRoleRecord {
      role_id: RoleId::new(seed_id("predefined_role", &seed)),
      org_id,
      pg_oid,
      name: name.to_owned(),
      superuser: false,
      inherit: true,
      cap_mask: CapMask::EMPTY,
      allowed_db_id: None,
      can_login: false,
      can_create_db: false,
      can_create_role: false,
      bypass_rls: false,
      can_replicate: false,
      conn_limit: -1,
      valid_until_us: None,
      timeout_ceiling: TimeoutCeiling::default(),
      disabled: false,
      frozen: false,
      scram_verifier: None,
      created_ms: 0,
      updated_ms: 0,
    });
  }
}

fn bit_for(kind: PredefinedRole) -> u64 {
  match kind {
    PredefinedRole::TenantAdmin => CAP_TENANT_ADMIN,
    PredefinedRole::ClusterAdmin => CAP_CLUSTER_ADMIN,
  }
}

async fn caller_cap_mask<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static>(
  engine: &EngineCtx<B, P>,
  org_id: OrgId,
  auth: &SessionIdentity,
  budget: TimeoutBudget,
) -> PgResult<u64> {
  let role = engine
    .get_role(org_id, RoleId::new(auth.principal_id.get()), budget)
    .await
    .map_err(engine_diag)?;
  Ok(role.map_or(0, |role| role.cap_mask.raw()))
}

fn require_grant_permission(
  kind: PredefinedRole,
  auth: &SessionIdentity,
  cap_mask: u64,
  action: &str,
) -> PgResult<()> {
  let allowed = match kind {
    PredefinedRole::TenantAdmin => {
      auth.is_superuser || auth.is_system || (cap_mask & CAP_TENANT_ADMIN) != 0
    }
    PredefinedRole::ClusterAdmin => {
      auth.tenant_id.is_root()
        && (auth.is_superuser || auth.is_system || (cap_mask & CAP_CLUSTER_ADMIN) != 0)
    }
  };
  if allowed {
    Ok(())
  } else {
    Err(pg_error(
      SQLSTATE_INSUFFICIENT_PRIVILEGE,
      format!("permission denied to {action} predefined role"),
    ))
  }
}

/// Batched capability grant or revoke targeting one tenant.
struct PredefinedGrantBatch<'a> {
  org_id: OrgId,
  member_li: &'a [RoleId],
  bit: u64,
  revoke: bool,
}

async fn apply_capability_grant_batch<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static>(
  engine: &EngineCtx<B, P>,
  auth: &SessionIdentity,
  batch: PredefinedGrantBatch<'_>,
  budget: TimeoutBudget,
) -> PgResult<()> {
  let PredefinedGrantBatch {
    org_id,
    member_li,
    bit,
    revoke,
  } = batch;
  if member_li.is_empty() {
    return Ok(());
  }
  let tenant_id = TenantId::new(org_id.get()).ok_or_else(|| {
    pg_error(
      SQLSTATE_INVALID_PARAMETER_VALUE,
      "tenant id must not be zero",
    )
  })?;
  let now = now_ms();
  let caller_id = RoleId::new(auth.principal_id.get());
  let mut txn = engine
    .rel_catalog()
    .begin(
      tenant_id,
      DatabaseId::new(0),
      SchemaId::new(0),
      GrantRow::TABLE,
    )
    .await
    .map_err(|err| engine_diag(err.into()))?;
  for member_id in member_li {
    let existing = GrantRow::lookup(&txn, tenant_id.get(), None, member_id.get())
      .await
      .map_err(|err| engine_diag(err.into()))?;
    match existing {
      Some(mut row) => {
        row.cap_mask = if revoke {
          row.cap_mask & !bit
        } else {
          // A re-grant revives an expired grant by clearing its expiry.
          row.expires_ms = None;
          row.cap_mask | bit
        };
        if revoke && row.cap_mask == 0 {
          GrantRow::remove(&mut txn, &row.key())
            .await
            .map_err(|err| engine_diag(err.into()))?;
        } else {
          validate_grant_row(&row, true).map_err(|err| engine_diag(err.into()))?;
          GrantRow::put(&mut txn, &row)
            .await
            .map_err(|err| engine_diag(err.into()))?;
        }
      }
      None if !revoke => {
        let grant_id = engine
          .catalog
          .sys_id
          .next_global_id(AllocCategory::Grant.code(), now, budget)
          .await
          .map_err(|err| engine_diag(err.into()))?;
        let row = GrantRow {
          grant_id,
          tenant_id: tenant_id.get(),
          resource_id: None,
          principal_id: member_id.get(),
          cap_mask: bit,
          grantor_id: Some(caller_id.get()),
          created_ms: now,
          expires_ms: None,
        };
        validate_grant_row(&row, true).map_err(|err| engine_diag(err.into()))?;
        insert_grant(&mut txn, &row)
          .await
          .map_err(|err| engine_diag(err.into()))?;
      }
      None => {}
    }
  }
  txn.commit().await.map_err(|err| engine_diag(err.into()))?;
  Ok(())
}

/// Executes `GRANT/REVOKE anydb_tenant_admin|anydb_cluster_admin TO/FROM <role>`.
pub(super) async fn exec_grant_predefined<
  B: KvStore + Clone + 'static,
  P: TenantPlaneSpi + 'static,
>(
  ctx: &DdlCtx<'_, '_, B, P>,
  grant: &GrantStmt,
  role_li: &[String],
  granted_li: &[String],
  tag: &'static str,
) -> PgResult<&'static str> {
  let DdlCtx {
    engine,
    auth,
    budget,
    ..
  } = *ctx;
  let Some(granted_name) = granted_li.first() else {
    return Err(pg_error(
      SQLSTATE_INVALID_PARAMETER_VALUE,
      "predefined role grant requires a role name",
    ));
  };
  if granted_li.len() != 1 {
    return Err(pg_error(
      SQLSTATE_FEATURE_NOT_SUPPORTED,
      "predefined role grants support exactly one role per statement",
    ));
  }
  let Some(kind) = role_kind(granted_name) else {
    return Err(pg_error(
      SQLSTATE_INSUFFICIENT_PRIVILEGE,
      format!("unrecognized predefined role \"{granted_name}\""),
    ));
  };
  let org_id = OrgId::new(auth.tenant_id.get());
  let cap_mask = caller_cap_mask(engine, org_id, auth, budget).await?;
  let action = if grant.revoke { "revoke" } else { "grant" };
  require_grant_permission(kind, auth, cap_mask, action)?;
  let bit = bit_for(kind);
  // Resolve every member and enforce the target check before the single write transaction.
  let mut member_li = Vec::with_capacity(role_li.len());
  for member_name in role_li {
    if member_name.eq_ignore_ascii_case("public") {
      continue;
    }
    let member = resolve_role_by_name(engine, org_id, member_name, budget).await?;
    // Built-in system callers keep the same privilege semantics as the permission gate above.
    if member.superuser && !(auth.is_superuser || auth.is_system) {
      return Err(pg_error(
        SQLSTATE_INSUFFICIENT_PRIVILEGE,
        format!("permission denied to {action} predefined role for superuser \"{member_name}\""),
      ));
    }
    member_li.push(member.role_id);
  }
  let batch = PredefinedGrantBatch {
    org_id,
    member_li: &member_li,
    bit,
    revoke: grant.revoke,
  };
  apply_capability_grant_batch(engine, auth, batch, budget).await?;
  engine.invalidate_sys_org_cache(org_id);
  engine
    .catalog
    .acl
    .borrow_mut()
    .invalidate_role_closure(org_id);
  engine.forward_org_invalidation(org_id);
  Ok(tag)
}
