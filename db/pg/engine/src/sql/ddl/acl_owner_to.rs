//! `OWNER TO` validation and ownership-transfer handlers for schemas, tables,
//! views, sequences, and routines.

use core::mem::take;

use anydb_base::TableId;
use anydb_kv::KvClient;

use super::{
  acl_owner::{find_kw_pos, parse_owner_to_role, resolve_owner_target},
  prelude::*,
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
  catalog_store::persist_schema_row(&engine.catalog, auth.tenant_id, &schema, budget)
    .await
    .map_err(store_diag)?;
  engine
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
      .dir
      .borrow_mut()
      .table_mut_in(auth.tenant_id, auth.db_id, schema_id, table_name)
  {
    slot.meta = embed.meta;
  }
  Ok(true)
}

/// Validates and accepts `OWNER TO <role>` on views, materialized views, sequences,
/// functions, procedures, and aggregates (also updating materialized view backing tables).
pub(super) async fn exec_owner_to_validated<B: KvClient>(
  engine: &EngineCtx<B>,
  auth: &SessionIdentity,
  sql: &str,
  search_li: &[String],
  backing_table: Option<TableId>,
  budget: TimeoutBudget,
) -> PgResult<()> {
  let Some(new_owner_name) = parse_owner_to_role(sql) else {
    return Ok(());
  };
  let new_owner = resolve_owner_target(engine, auth, &new_owner_name, budget).await?;
  if let Some(table_id) = backing_table {
    let target = engine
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
        .dir
        .borrow_mut()
        .table_mut_in(auth.tenant_id, auth.db_id, schema_id, &table_name)
    {
      slot.meta = embed.meta;
    }
    return Ok(());
  }
  // Views, sequences and routines carry no owner column in this catalog; their
  // schema owner is the closest durable ownership boundary. Verify the object
  // exists first so a missing target is never silently accepted.
  let (kind, qualifier, object_name) = parse_owner_object(sql)
    .ok_or_else(|| PgDiag::new(SQLSTATE_SYNTAX_ERROR, "OWNER TO target is malformed"))?;
  let is_routine = matches!(kind, OwnerObject::Routine);
  let schema_id = match kind {
    OwnerObject::View => {
      let dir = engine.dir.borrow();
      let found = match qualifier.as_deref() {
        Some(schema_name) => dir
          .schema(auth.tenant_id, auth.db_id, schema_name)
          .and_then(|schema| {
            dir.view_in(auth.tenant_id, auth.db_id, schema.schema_id, &object_name)
          }),
        None => search_li.iter().find_map(|schema_name| {
          let schema = dir.schema(auth.tenant_id, auth.db_id, schema_name)?;
          dir.view_in(auth.tenant_id, auth.db_id, schema.schema_id, &object_name)
        }),
      };
      found.map(|entry| entry.meta.schema_id)
    }
    OwnerObject::Sequence => {
      let dir = engine.dir.borrow();
      let found = match qualifier.as_deref() {
        Some(schema_name) => dir
          .schema(auth.tenant_id, auth.db_id, schema_name)
          .and_then(|schema| {
            dir.sequence_in(auth.tenant_id, auth.db_id, schema.schema_id, &object_name)
          }),
        None => search_li.iter().find_map(|schema_name| {
          let schema = dir.schema(auth.tenant_id, auth.db_id, schema_name)?;
          dir.sequence_in(auth.tenant_id, auth.db_id, schema.schema_id, &object_name)
        }),
      };
      found.map(|entry| entry.meta.schema_id)
    }
    OwnerObject::Routine => routine_schema_id(engine, auth, &object_name, qualifier.as_deref())?,
  };
  let Some(schema_id) = schema_id else {
    let sqlstate = if is_routine {
      SQLSTATE_UNDEFINED_FUNCTION
    } else {
      SQLSTATE_UNDEFINED_OBJECT
    };
    return Err(pg_error(
      sqlstate,
      format!("object \"{object_name}\" does not exist"),
    ));
  };
  if let Some(qualifier) = &qualifier {
    let matches = {
      let dir = engine.dir.borrow();
      dir
        .schema_by_id(auth.tenant_id, auth.db_id, schema_id)
        .is_some_and(|schema| schema.name.as_str().eq_ignore_ascii_case(qualifier))
    };
    if !matches {
      let sqlstate = if is_routine {
        SQLSTATE_UNDEFINED_FUNCTION
      } else {
        SQLSTATE_UNDEFINED_OBJECT
      };
      return Err(pg_error(
        sqlstate,
        format!("object \"{qualifier}.{object_name}\" does not exist"),
      ));
    }
  }
  let owner = engine
    .dir
    .borrow()
    .schema_by_id(auth.tenant_id, auth.db_id, schema_id)
    .map(|schema| schema.owner_role_id)
    .ok_or_else(|| {
      PgDiag::new(
        "3F000",
        format!("schema of object \"{object_name}\" does not exist"),
      )
    })?;
  require_object_owner(auth, owner, &object_name)
}

/// Object kinds whose ownership is represented by their schema.
enum OwnerObject {
  View,
  Sequence,
  Routine,
}

/// Resolves the schema of one registered PL/pgSQL or `LANGUAGE sql` routine.
///
/// Returns `None` when no routine matches the optional schema qualifier, so
/// the caller can report `42883` instead of silently accepting the statement.
fn routine_schema_id<B: KvClient>(
  engine: &EngineCtx<B>,
  auth: &SessionIdentity,
  name: &str,
  qualifier: Option<&str>,
) -> PgResult<Option<SchemaId>> {
  let schema_name = engine
    .tier2
    .function_schema_name_in(auth.tenant_id, auth.db_id, name, qualifier)
    .or_else(|| {
      engine
        .tier2
        .sql_function_li(auth.tenant_id, auth.db_id)
        .into_iter()
        .find(|routine| {
          routine.name.eq_ignore_ascii_case(name)
            && qualifier.is_none_or(|q| routine.schema.eq_ignore_ascii_case(q))
        })
        .map(|routine| routine.schema)
    });
  let Some(schema_name) = schema_name else {
    return Ok(None);
  };
  Ok(
    engine
      .dir
      .borrow()
      .schema(auth.tenant_id, auth.db_id, &schema_name)
      .map(|schema| schema.schema_id),
  )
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

/// Object kind, optional schema qualifier and unqualified name.
type OwnerTarget = (OwnerObject, Option<String>, String);

/// Extracts the object kind, optional schema qualifier and name of an
/// `ALTER ... OWNER TO`.
fn parse_owner_object(sql: &str) -> Option<OwnerTarget> {
  let masked = super::role_sql::mask_sql_literals(sql);
  let upper = masked.to_ascii_uppercase();
  let owner_pos = find_kw_pos(&upper, "OWNER TO")?;
  let head = sql.get(..owner_pos)?.trim();
  let head_lower = masked.get(..owner_pos)?.trim().to_ascii_lowercase();
  let rest = head_lower.strip_prefix("alter")?.trim_start();
  let alter_prefix_len = head_lower.len() - rest.len();
  let (kind, kind_len) = if let Some(tail) = rest.strip_prefix("materialized") {
    let trimmed = tail.trim_start();
    if !trimmed.starts_with("view") {
      return None;
    }
    (
      OwnerObject::View,
      "materialized".len() + (tail.len() - trimmed.len()) + "view".len(),
    )
  } else if rest.starts_with("view") {
    (OwnerObject::View, "view".len())
  } else if rest.starts_with("sequence") {
    (OwnerObject::Sequence, "sequence".len())
  } else if rest.starts_with("function") {
    (OwnerObject::Routine, "function".len())
  } else if rest.starts_with("procedure") {
    (OwnerObject::Routine, "procedure".len())
  } else if rest.starts_with("aggregate") {
    (OwnerObject::Routine, "aggregate".len())
  } else {
    return None;
  };
  let offset = alter_prefix_len + kind_len;
  let raw = head.get(offset..)?.trim_start();
  let name_end = raw
    .find(|ch: char| ch == '(' || ch.is_whitespace())
    .unwrap_or(raw.len());
  let (qualifier, name) = split_qualified_ident(raw.get(..name_end)?.trim());
  (!name.is_empty()).then_some((kind, qualifier, name))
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

/// Transfers ownership of one view or sequence whose schema is already known.
///
/// These objects have no owner column, so their schema owner is the durable
/// privilege boundary the caller must hold.
pub(super) async fn exec_owner_to_schema_owned<B: KvClient>(
  engine: &EngineCtx<B>,
  auth: &SessionIdentity,
  sql: &str,
  schema_id: SchemaId,
  object_name: &str,
  budget: TimeoutBudget,
) -> PgResult<()> {
  let Some(new_owner_name) = parse_owner_to_role(sql) else {
    return Ok(());
  };
  let _new_owner = resolve_owner_target(engine, auth, &new_owner_name, budget).await?;
  let owner = engine
    .dir
    .borrow()
    .schema_by_id(auth.tenant_id, auth.db_id, schema_id)
    .map(|schema| schema.owner_role_id)
    .ok_or_else(|| {
      PgDiag::new(
        "3F000",
        format!("schema of object \"{object_name}\" does not exist"),
      )
    })?;
  require_object_owner(auth, owner, object_name)
}
