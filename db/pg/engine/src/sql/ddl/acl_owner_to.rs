//! `OWNER TO` validation and ownership-transfer handlers for schemas, tables,
//! views, sequences, and routines.

use core::mem::take;

use anydb_base::{SchemaId, TableId};
use anydb_kv::KvClient;

use super::{
  acl_object::effective_obj_owner,
  acl_owner::{find_kw_pos, parse_owner_to_role, resolve_owner_target},
  prelude::*,
  routine::{parse_drop_func_sig, persist_routine_obj},
};
use crate::{
  engine::{ObjAclKind, ObjOwnerPayload},
  tier2::require_routine_owner,
};

/// Transfers schema ownership on `ALTER SCHEMA <name> OWNER TO <role>`.
pub(super) async fn exec_alter_schema_owner<B: KvClient>(
  engine: &EngineCtx<B>,
  auth: &SessionIdentity,
  schema_name: &str,
  sql: &str,
  budget: TimeoutBudget,
) -> PgResult<()> {
  let Some(new_owner_name) = parse_owner_to_role(sql) else {
    return Ok(());
  };
  let new_owner = resolve_owner_target(engine, auth, &new_owner_name, budget).await?;
  let mut schema = engine
    .catalog
    .dir
    .borrow()
    .schema(auth.tenant_id, auth.db_id, schema_name)
    .cloned()
    .ok_or_else(|| PgDiag::new("3F000", format!("schema \"{schema_name}\" does not exist")))?;
  if !auth.is_superuser && schema.owner_role_id != auth.role_id {
    return Err(pg_error(
      SQLSTATE_INSUFFICIENT_PRIVILEGE,
      format!("must be owner of schema {schema_name}"),
    ));
  }
  schema.owner_role_id = new_owner;
  catalog_store::persist_schema_row(&engine.catalog.kv, auth.tenant_id, &schema, budget)
    .await
    .map_err(store_diag)?;
  engine
    .catalog
    .dir
    .borrow_mut()
    .insert_schema(auth.tenant_id, schema);
  Ok(())
}

/// Transfers table ownership on `ALTER TABLE <name> OWNER TO <role>`.
pub(super) async fn exec_alter_table_owner<B: KvClient>(
  engine: &EngineCtx<B>,
  auth: &SessionIdentity,
  schema_id: SchemaId,
  table_name: &str,
  action_text: &str,
  budget: TimeoutBudget,
) -> PgResult<bool> {
  let Some(new_owner_name) = parse_owner_to_role(action_text) else {
    return Ok(false);
  };
  let new_owner = resolve_owner_target(engine, auth, &new_owner_name, budget).await?;
  let Some(mut embed) = engine
    .catalog
    .dir
    .borrow()
    .table_in(auth.tenant_id, auth.db_id, schema_id, table_name)
    .cloned()
  else {
    return Err(pg_error(
      SQLSTATE_UNDEFINED_TABLE,
      format!("relation \"{table_name}\" does not exist"),
    ));
  };
  if !auth.is_superuser && embed.meta.owner != auth.role_id {
    return Err(pg_error(
      SQLSTATE_INSUFFICIENT_PRIVILEGE,
      format!("must be owner of table {table_name}"),
    ));
  }
  embed.meta.owner = new_owner;
  embed.meta.table_version = embed.meta.table_version.saturating_add(1);
  let part_entry =
    engine
      .tier2
      .part_snapshot_for_table(auth.tenant_id, auth.db_id, embed.meta.table_id.get());
  engine
    .persist_table_meta_with_part(
      auth.tenant_id,
      auth.db_id,
      &embed.meta,
      part_entry.as_ref(),
      budget,
    )
    .await
    .map_err(store_diag)?;
  if let Some(slot) =
    engine
      .catalog
      .dir
      .borrow_mut()
      .table_mut_in(auth.tenant_id, auth.db_id, schema_id, table_name)
  {
    slot.meta = embed.meta;
  }
  Ok(true)
}

/// Non-table object descriptor for `ALTER ... OWNER TO ...`.
pub(super) struct AlterObjOwnerTarget<'a> {
  pub kind: ObjAclKind,
  pub obj_id: u64,
  pub schema_id: SchemaId,
  pub name: &'a str,
  pub backing_table: Option<TableId>,
}

/// Transfers ownership of one view, sequence, or enum type and persists its
/// `ObjOwnerPayload` (plus backing table when `backing_table` is present).
pub(super) async fn exec_alter_obj_owner<B: KvClient>(
  engine: &EngineCtx<B>,
  auth: &SessionIdentity,
  target: AlterObjOwnerTarget<'_>,
  action_sql: &str,
  budget: TimeoutBudget,
) -> PgResult<()> {
  let Some(new_owner_name) = parse_owner_to_role(action_sql) else {
    return Ok(());
  };
  let new_owner = resolve_owner_target(engine, auth, &new_owner_name, budget).await?;
  if let Some(table_id) = target.backing_table {
    transfer_backing_table_owner(engine, auth, table_id, new_owner, budget).await?;
  } else {
    let current_owner = effective_obj_owner(
      engine,
      auth.tenant_id,
      auth.db_id,
      target.kind,
      target.obj_id,
      target.schema_id,
    )
    .ok_or_else(|| {
      PgDiag::new(
        "3F000",
        format!("schema of object \"{}\" does not exist", target.name),
      )
    })?;
    require_object_owner(auth, current_owner, target.name)?;
  }
  persist_non_table_owner(engine, auth, target.kind, target.obj_id, new_owner, budget).await
}

pub(super) async fn persist_non_table_owner<B: KvClient>(
  engine: &EngineCtx<B>,
  auth: &SessionIdentity,
  kind: ObjAclKind,
  obj_id: u64,
  new_owner: RoleId,
  budget: TimeoutBudget,
) -> PgResult<()> {
  let payload = ObjOwnerPayload {
    kind,
    obj_id,
    owner_role_id: new_owner,
  };
  catalog_store::persist_obj_owner(
    &engine.catalog.kv,
    auth.tenant_id,
    auth.db_id,
    &payload,
    budget,
  )
  .await
  .map_err(store_diag)?;
  engine.catalog.acl.borrow_mut().set_obj_owner(
    auth.tenant_id,
    auth.db_id,
    kind,
    obj_id,
    new_owner,
  );
  engine.bump_catalog_epoch(auth.tenant_id, auth.db_id, None);
  Ok(())
}

/// Removes persisted and cached ACL and owner rows for one dropped non-table object.
pub(super) async fn purge_obj_acl_and_owner<B: KvClient>(
  engine: &EngineCtx<B>,
  auth: &SessionIdentity,
  kind: ObjAclKind,
  obj_id: u64,
  budget: TimeoutBudget,
) {
  let _ = catalog_store::delete_obj_acl(
    &engine.catalog.kv,
    auth.tenant_id,
    auth.db_id,
    kind,
    obj_id,
    budget,
  )
  .await;
  let _ = catalog_store::delete_obj_owner(
    &engine.catalog.kv,
    auth.tenant_id,
    auth.db_id,
    kind,
    obj_id,
    budget,
  )
  .await;
  let mut acl = engine.catalog.acl.borrow_mut();
  acl.drop_obj_acl(auth.tenant_id, auth.db_id, kind, obj_id);
  acl.drop_obj_owner(auth.tenant_id, auth.db_id, kind, obj_id);
}

async fn transfer_backing_table_owner<B: KvClient>(
  engine: &EngineCtx<B>,
  auth: &SessionIdentity,
  table_id: TableId,
  new_owner: RoleId,
  budget: TimeoutBudget,
) -> PgResult<()> {
  let target = engine
    .catalog
    .dir
    .borrow()
    .table_by_id(auth.tenant_id, auth.db_id, table_id)
    .map(|entry| {
      (
        entry.meta.schema_id,
        entry.meta.name.as_str().to_owned(),
        entry.meta.owner,
      )
    })
    .ok_or_else(|| {
      PgDiag::new(
        SQLSTATE_UNDEFINED_OBJECT,
        "backing relation of the materialized view does not exist",
      )
    })?;
  let (schema_id, table_name, current_owner) = target;
  require_object_owner(auth, current_owner, &table_name)?;
  let mut embed = engine
    .catalog
    .dir
    .borrow()
    .table_in(auth.tenant_id, auth.db_id, schema_id, &table_name)
    .cloned()
    .ok_or_else(|| {
      PgDiag::new(
        SQLSTATE_UNDEFINED_OBJECT,
        format!("relation \"{table_name}\" does not exist"),
      )
    })?;
  embed.meta.owner = new_owner;
  engine
    .persist_table_meta_with_part(auth.tenant_id, auth.db_id, &embed.meta, None, budget)
    .await
    .map_err(store_diag)?;
  if let Some(slot) =
    engine
      .catalog
      .dir
      .borrow_mut()
      .table_mut_in(auth.tenant_id, auth.db_id, schema_id, &table_name)
  {
    slot.meta = embed.meta;
  }
  Ok(())
}

/// Transfers ownership of one routine (`ALTER FUNCTION/PROCEDURE/AGGREGATE ... OWNER TO`).
pub(super) async fn exec_alter_routine_owner<B: KvClient>(
  engine: &EngineCtx<B>,
  auth: &SessionIdentity,
  sql: &str,
  search_li: &[String],
  budget: TimeoutBudget,
) -> PgResult<()> {
  let Some(new_owner_name) = parse_owner_to_role(sql) else {
    return Ok(());
  };
  let new_owner = resolve_owner_target(engine, auth, &new_owner_name, budget).await?;
  let target = parse_routine_owner_target(sql)
    .ok_or_else(|| PgDiag::new(SQLSTATE_SYNTAX_ERROR, "OWNER TO target is malformed"))?;
  exec_routine_owner(engine, auth, new_owner, &target, search_li, budget).await
}

/// Transfers ownership of exactly one routine overload.
///
/// The caller must name the argument list, so a transfer never widens to every
/// overload of the same name. The permission check reads the persisted creator
/// rather than the schema owner, and the new owner is written back to
/// `SYS_META_EXT` before the in-memory owner registry.
async fn exec_routine_owner<B: KvClient>(
  engine: &EngineCtx<B>,
  auth: &SessionIdentity,
  new_owner: RoleId,
  target: &OwnerTarget,
  search_li: &[String],
  budget: TimeoutBudget,
) -> PgResult<()> {
  let arg_text = target.arg_text.as_deref().ok_or_else(|| {
    PgDiag::new(
      SQLSTATE_SYNTAX_ERROR,
      format!("argument list is required for \"{}\"", target.name),
    )
  })?;
  let arg_sig = parse_drop_func_sig(engine, auth, search_li, arg_text)?.ok_or_else(|| {
    PgDiag::new(
      SQLSTATE_SYNTAX_ERROR,
      format!("invalid routine signature \"{arg_text}\""),
    )
  })?;
  let sig_text = matching_routine_sig(
    engine,
    auth,
    &target.name,
    target.qualifier.as_deref(),
    &arg_sig,
    search_li,
  )?;
  let owner = engine
    .tier2
    .routine_owner_of(auth.tenant_id, auth.db_id, &sig_text);
  require_routine_owner(engine, auth, &sig_text, owner, budget).await?;
  let src = engine
    .tier2
    .routine_src_of(auth.tenant_id, auth.db_id, &sig_text)
    .ok_or_else(|| {
      PgDiag::new(
        SQLSTATE_INTERNAL_ERROR,
        format!("source of function \"{sig_text}\" is not loaded"),
      )
    })?;
  persist_routine_obj(engine, auth, &sig_text, &src, new_owner, budget).await
}

/// Resolves the unique registered signature of one routine overload.
///
/// An unqualified name scans the expanded `search_path` one schema at a time and
/// stops at the first schema that holds a matching overload, mirroring PG name
/// resolution instead of collecting every same-named routine across schemas.
fn matching_routine_sig<B: KvClient>(
  engine: &EngineCtx<B>,
  auth: &SessionIdentity,
  name: &str,
  qualifier: Option<&str>,
  arg_ty_li: &[SigArgTy],
  search_li: &[String],
) -> PgResult<String> {
  let hit_li = match qualifier {
    Some(schema) => engine
      .tier2
      .matching_function_sig_li(
        auth.tenant_id,
        auth.db_id,
        Some(schema),
        name,
        Some(arg_ty_li),
      )
      .map_err(|err| pg_error("42725", err))?,
    None => {
      let mut resolved_li = Vec::new();
      for entry in search_li {
        let candidate = if entry == "$user" {
          auth.role_name.as_str()
        } else {
          entry.as_str()
        };
        if engine
          .catalog
          .dir
          .borrow()
          .schema(auth.tenant_id, auth.db_id, candidate)
          .is_none()
        {
          continue;
        }
        let candidate_li = engine
          .tier2
          .matching_function_sig_li(
            auth.tenant_id,
            auth.db_id,
            Some(candidate),
            name,
            Some(arg_ty_li),
          )
          .map_err(|err| pg_error("42725", err))?;
        if !candidate_li.is_empty() {
          resolved_li = candidate_li;
          break;
        }
      }
      resolved_li
    }
  };
  let mut iter = hit_li.into_iter();
  let Some(sig_text) = iter.next() else {
    return Err(pg_error(
      SQLSTATE_UNDEFINED_FUNCTION,
      format!("function \"{name}\" does not exist"),
    ));
  };
  if iter.next().is_some() {
    return Err(pg_error(
      "42725",
      format!("function name \"{name}\" is not unique"),
    ));
  }
  Ok(sig_text)
}

/// Parsed `ALTER FUNCTION/PROCEDURE/AGGREGATE ... OWNER TO` target.
struct OwnerTarget {
  /// Optional schema qualifier.
  qualifier: Option<String>,
  /// Unqualified routine name.
  name: String,
  /// Raw `(...)` argument list kept for routines.
  arg_text: Option<String>,
}

/// Rejects an ownership transfer by a caller that is neither superuser nor the
/// current owner.
pub(super) fn require_object_owner(
  auth: &SessionIdentity,
  current_owner: RoleId,
  object_name: &str,
) -> PgResult<()> {
  if auth.is_superuser || current_owner == auth.role_id {
    Ok(())
  } else {
    Err(pg_error(
      SQLSTATE_INSUFFICIENT_PRIVILEGE,
      format!("must be owner of {object_name}"),
    ))
  }
}

/// Extracts the optional schema qualifier, name and raw argument list of a
/// routine `ALTER ... OWNER TO`.
fn parse_routine_owner_target(sql: &str) -> Option<OwnerTarget> {
  let masked = super::role_sql::mask_sql_literals(sql);
  let upper = masked.to_ascii_uppercase();
  let owner_pos = find_kw_pos(&upper, "OWNER TO")?;
  let head = sql.get(..owner_pos)?.trim();
  let head_lower = masked.get(..owner_pos)?.trim().to_ascii_lowercase();
  let rest = head_lower.strip_prefix("alter")?.trim_start();
  let alter_prefix_len = head_lower.len() - rest.len();
  let kind_len = if rest.starts_with("function") {
    "function".len()
  } else if rest.starts_with("procedure") {
    "procedure".len()
  } else if rest.starts_with("aggregate") {
    "aggregate".len()
  } else {
    return None;
  };
  let offset = alter_prefix_len + kind_len;
  let raw = head.get(offset..)?.trim_start();
  let name_end = raw
    .find(|ch: char| ch == '(' || ch.is_whitespace())
    .unwrap_or(raw.len());
  let (qualifier, name) = split_qualified_ident(raw.get(..name_end)?.trim());
  if name.is_empty() {
    return None;
  }
  let arg_text = {
    let tail = raw.get(name_end..)?.trim();
    (!tail.is_empty()).then(|| tail.to_owned())
  };
  Some(OwnerTarget {
    qualifier,
    name,
    arg_text,
  })
}

/// Splits one optionally schema-qualified identifier into its parts.
fn split_qualified_ident(raw: &str) -> (Option<String>, String) {
  let mut part_li: Vec<String> = Vec::new();
  let mut cur = String::new();
  let mut quoted = false;
  for ch in raw.chars() {
    match ch {
      '"' => quoted = !quoted,
      '.' if !quoted => part_li.push(take(&mut cur)),
      _ => cur.push(ch),
    }
  }
  part_li.push(cur);
  let name = part_li.pop().unwrap_or_default().trim().to_owned();
  let qualifier = part_li
    .pop()
    .map(|part| part.trim().to_owned())
    .filter(|part| !part.is_empty());
  (qualifier, name)
}
