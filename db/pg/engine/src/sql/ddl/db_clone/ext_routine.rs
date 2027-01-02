//! Template extensions and routines cloned into the destination database.

use anydb_base::DatabaseId;
use anydb_spi_kv::KvStore;

use super::super::{
  context::PluginDdl,
  extension::install_builtin_scope,
  prelude::*,
  routine::{PersistRoutineReq, persist_routine_obj},
};
use crate::tier2::copy_acl;

pub(super) async fn clone_extension_li<
  B: KvStore + Clone + 'static,
  P: TenantPlaneSpi + 'static,
>(
  engine: &EngineCtx<B, P>,
  dst_auth: &SessionIdentity,
  org_id: OrgId,
  src_db_id: DatabaseId,
  budget: TimeoutBudget,
) -> PgResult<()> {
  let installed_li = {
    let reg = engine.plugin.reg.borrow();
    engine
      .plugin
      .host
      .installed_extension_li(&reg, org_id, src_db_id)
  };
  for ext in installed_li {
    if !engine
      .plugin
      .host
      .is_ext_installed(org_id, src_db_id, &ext.name)
    {
      continue;
    }
    let has_builtin = engine.plugin.reg.borrow().has_builtin(&ext.name);
    if !has_builtin {
      continue;
    }
    let pext = PersistedExtension {
      name: ext.name.clone(),
      schema: ext.schema.clone(),
      version: ext.version.clone(),
      relocatable: ext.relocatable,
      comment: ext.comment.clone(),
      from_native_abi: false,
    };
    install_builtin_scope(
      PluginDdl {
        engine,
        auth: dst_auth,
        txn: None,
        budget,
      },
      None,
      &ext.name,
      InstallExtOpt {
        schema: Some(pext.schema.as_str()),
        version: Some(pext.version.as_str()),
        if_not_exists: true,
        cascade: true,
      },
      &pext,
    )
    .await?;
  }
  Ok(())
}

pub(super) async fn clone_routine_li<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static>(
  engine: &EngineCtx<B, P>,
  dst_auth: &SessionIdentity,
  org_id: OrgId,
  src_db_id: DatabaseId,
  dst_db_id: DatabaseId,
  budget: TimeoutBudget,
) -> PgResult<()> {
  let mut pending = Vec::new();
  for (sig_key, func) in engine.tier2.pl_function_entry_li(org_id, src_db_id) {
    let schema_name = sig_key.schema;
    let sig_text = engine
      .tier2
      .register_function_sig_in(org_id, dst_db_id, &func.source, &schema_name, true)
      .map_err(|err| pg_error(SQLSTATE_INVALID_OBJECT_DEFINITION, err))?;
    let owner = routine_owner(engine, org_id, src_db_id, &sig_text)?;
    pending.push((schema_name, sig_text, func.source, owner));
  }
  for routine in engine.tier2.sql_function_li(org_id, src_db_id) {
    let schema_name = routine.schema.clone();
    let src = routine.src.clone();
    let owner = routine_owner(engine, org_id, src_db_id, &routine.sig_text())?;
    let sig_text = engine
      .tier2
      .register_sql_function_sig(org_id, dst_db_id, routine, true)
      .map_err(|err| pg_error(SQLSTATE_INVALID_OBJECT_DEFINITION, err))?;
    pending.push((schema_name, sig_text, src, owner));
  }
  for (schema_name, sig, src, owner) in pending {
    persist_routine_obj(
      engine,
      dst_auth,
      PersistRoutineReq {
        schema_name: &schema_name,
        sig_text: &sig,
        src: &src,
        owner_role_id: owner,
      },
      budget,
    )
    .await?;
    copy_acl(engine, org_id, src_db_id, dst_db_id, &sig, budget).await?;
  }
  Ok(())
}

// PostgreSQL cloning preserves object ownership; substituting the cloning
// role would escalate or silently downgrade every definer routine.
fn routine_owner<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static>(
  engine: &EngineCtx<B, P>,
  org_id: OrgId,
  src_db_id: DatabaseId,
  sig_text: &str,
) -> PgResult<RoleId> {
  engine
    .tier2
    .routine_owner_of(org_id, src_db_id, sig_text)
    .ok_or_else(|| {
      pg_error(
        "55000",
        format!("function \"{sig_text}\" has no recorded owner role"),
      )
    })
}
