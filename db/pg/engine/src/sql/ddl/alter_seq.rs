//! `ALTER SEQUENCE` execution and sequence option/ownership helpers.

use anydb_kv::KvClient;

use super::{
  acl_object::effective_obj_owner,
  acl_owner::find_kw_pos,
  acl_owner_to::{AlterObjOwnerTarget, exec_alter_obj_owner, require_object_owner},
  context::{DdlCtx, node_list_part_li, resolve_object_schema},
  database_role::require_table_owner,
  prelude::*,
  role_sql::{find_word_ci, has_word_ci, mask_sql_literals},
};
use crate::engine::ObjAclKind;

/// Applies `ALTER SEQUENCE` options, `RESTART`, `OWNED BY`, and `OWNER TO`.
pub(super) async fn exec_alter_sequence<B: KvClient>(
  ctx: &DdlCtx<'_, '_, B>,
  def: &AlterTable,
) -> PgResult<()> {
  let DdlCtx {
    engine,
    auth,
    arena,
    sql,
    search_li,
    budget,
    temp_owner: _,
  } = *ctx;
  let part_li = node_list_part_li(arena, def.name);
  let (schema_id, name) =
    resolve_object_schema(engine, auth, &part_li, search_li, |schema_id, name| {
      engine
        .catalog
        .dir
        .borrow()
        .sequence_in(auth.tenant_id, auth.db_id, schema_id, name)
        .is_some()
    })
    .ok_or_else(|| {
      PgDiag::new(
        SQLSTATE_UNDEFINED_OBJECT,
        format!(
          "sequence \"{}\" does not exist",
          part_li.last().cloned().unwrap_or_default()
        ),
      )
    })?;
  let Some(mut entry) = engine
    .catalog
    .dir
    .borrow()
    .sequence_in(auth.tenant_id, auth.db_id, schema_id, &name)
    .cloned()
  else {
    return Ok(());
  };
  let seq_owner = effective_obj_owner(
    engine,
    auth.tenant_id,
    auth.db_id,
    ObjAclKind::Sequence,
    u64::from(entry.meta.pg_oid.get()),
    schema_id,
  )
  .ok_or_else(|| {
    PgDiag::new(
      "3F000",
      format!("schema of object \"{name}\" does not exist"),
    )
  })?;
  require_object_owner(auth, seq_owner, &name)?;
  let previous_owned_by = entry.owned_by;
  let previous_binds_column_auto_id = entry.binds_column_auto_id;
  let previous_increment_by = entry.increment_by;
  let previous_min_value = entry.min_value;
  let previous_max_value = entry.max_value;
  let mut restart = None;
  for &action_id in arena.list_slice(def.action_li) {
    let Node::AlterAction(action) = arena.node(action_id) else {
      continue;
    };
    let text = action.span.slice(sql).trim();
    let masked = mask_sql_literals(text);
    if let Some(value) = parse_alter_i64(text, "increment") {
      if value == 0 {
        return Err(pg_error(
          SQLSTATE_INVALID_PARAMETER_VALUE,
          "INCREMENT must not be zero",
        ));
      }
      entry.increment_by = value;
    } else if has_kw_pair(&masked, "no", "minvalue") {
      entry.min_value = i64::MIN;
    } else if let Some(value) = parse_alter_i64(text, "minvalue") {
      entry.min_value = value;
    } else if has_kw_pair(&masked, "no", "maxvalue") {
      entry.max_value = i64::MAX;
    } else if let Some(value) = parse_alter_i64(text, "maxvalue") {
      entry.max_value = value;
    } else if action.kind == AlterActionKind::Owner {
      exec_alter_obj_owner(
        engine,
        auth,
        AlterObjOwnerTarget {
          kind: ObjAclKind::Sequence,
          obj_id: u64::from(entry.meta.pg_oid.get()),
          schema_id,
          name: &name,
          backing_table: None,
        },
        text,
        budget,
      )
      .await?;
    } else {
      match parse_owned_by_action(text) {
        OwnedByAction::Target(target) => {
          entry.owned_by = resolve_sequence_owner(engine, auth, &target, schema_id, search_li)?;
        }
        OwnedByAction::Empty => {
          return Err(pg_error(
            SQLSTATE_SYNTAX_ERROR,
            "OWNED BY requires a table.column target or NONE",
          ));
        }
        OwnedByAction::Absent => {
          if has_word_ci(&masked, "restart") {
            restart = Some(parse_alter_i64(text, "restart").unwrap_or(entry.min_value));
          }
        }
      }
    }
  }
  if let Some(value) = restart {
    entry.current_val = value;
    entry.called = false;
  }
  let owned_changed = entry.owned_by != previous_owned_by;
  // Any option that changes how the next value is derived must drop the local
  // `AutoIdCache` window: a cached contiguous window was aligned for the old
  // increment or bounds and would otherwise keep serving old-step values.
  let options_changed = entry.increment_by != previous_increment_by
    || entry.min_value != previous_min_value
    || entry.max_value != previous_max_value;
  // Rebinding a native `SERIAL`/identity sequence to another table or column,
  // or detaching it with `OWNED BY NONE`, severs the shared column watermark:
  // the sequence must allocate on its own `(0, pg_oid)` key and never rebase
  // the new owner's counter.
  if owned_changed {
    entry.binds_column_auto_id = false;
  }
  // Persist the updated options before mutating in-memory sequence state.
  catalog_store::persist_sequence_row(
    &engine.catalog.kv,
    auth.tenant_id,
    auth.db_id,
    &entry,
    budget,
  )
  .await
  .map_err(engine_diag)?;
  engine
    .catalog
    .dir
    .borrow_mut()
    .insert_sequence(auth.tenant_id, auth.db_id, entry.clone());
  let need_rebase = restart.is_some()
    || options_changed
    || (owned_changed && previous_binds_column_auto_id && (entry.called || entry.current_val != 0));
  if need_rebase {
    let (key, kind) = engine
      .sequence_auto_key(
        auth.tenant_id,
        auth.db_id,
        schema_id,
        &name,
        entry.meta.pg_oid,
      )
      .map_err(engine_diag)?;
    let base_val = if entry.called {
      entry
        .current_val
        .saturating_add(entry.increment_by.saturating_sub(1))
    } else {
      entry.current_val.saturating_sub(1)
    };
    let exact =
      restart.is_some() || (options_changed && entry.called && !entry.binds_column_auto_id);
    let watermark = if exact {
      engine
        .catalog
        .auto_id
        .0
        .reset_budget(key, kind, base_val, budget)
        .await
    } else {
      engine
        .catalog
        .auto_id
        .0
        .force_rebase_budget(key, kind, base_val, budget)
        .await
    };
    watermark.map_err(|err| pg_error(err.sqlstate(), err.to_string()))?;
    engine.catalog.sequence.borrow_mut().invalidate_seq(
      auth.tenant_id,
      auth.db_id,
      schema_id,
      &name,
    );
  }
  Ok(())
}

/// Parses the first integer following `keyword` on a word boundary.
pub(super) fn parse_alter_i64(text: &str, keyword: &str) -> Option<i64> {
  let masked = mask_sql_literals(text);
  let pos = find_word_ci(&masked, keyword)?;
  text
    .get(pos + keyword.len()..)?
    .split_whitespace()
    .find_map(|token| {
      token
        .trim_matches(|ch: char| ch == ',' || ch == '\'' || ch == ';')
        .parse::<i64>()
        .ok()
    })
}

fn has_kw_pair(masked: &str, first: &str, second: &str) -> bool {
  let mut iter = masked.split_whitespace();
  while let Some(word) = iter.next() {
    if word.eq_ignore_ascii_case(first)
      && iter
        .clone()
        .next()
        .is_some_and(|next| next.eq_ignore_ascii_case(second))
    {
      return true;
    }
  }
  false
}

/// Parsed `OWNED BY` clause of one `ALTER SEQUENCE` action.
enum OwnedByAction {
  /// The action does not name `OWNED BY`.
  Absent,
  /// The action names a `table.column` target.
  Target(String),
  /// The action names `OWNED BY` without any target.
  Empty,
}

/// Classifies the `OWNED BY <table>.<column> | NONE` clause of one action.
fn parse_owned_by_action(text: &str) -> OwnedByAction {
  let masked = mask_sql_literals(text);
  let upper = masked.to_ascii_uppercase();
  let Some(pos) = find_kw_pos(&upper, "OWNED BY") else {
    return OwnedByAction::Absent;
  };
  let target = text[pos + "OWNED BY".len()..]
    .trim()
    .trim_end_matches(';')
    .trim();
  if target.is_empty() {
    OwnedByAction::Empty
  } else {
    OwnedByAction::Target(target.to_owned())
  }
}

/// Resolves one `OWNED BY` target after validating the column and its owner.
fn resolve_sequence_owner<B: KvClient>(
  engine: &EngineCtx<B>,
  auth: &SessionIdentity,
  target: &str,
  seq_schema_id: SchemaId,
  search_li: &[String],
) -> PgResult<Option<(TableId, ColId)>> {
  if target.eq_ignore_ascii_case("none") {
    return Ok(None);
  }
  let mut part_li: Vec<String> = target.split('.').map(clean_ident).collect();
  if part_li.len() < 2 {
    return Err(pg_error(
      SQLSTATE_SYNTAX_ERROR,
      "OWNED BY requires a table.column target or NONE",
    ));
  }
  let Some(col_name) = part_li.pop() else {
    return Err(pg_error(
      SQLSTATE_SYNTAX_ERROR,
      "OWNED BY requires a table.column target or NONE",
    ));
  };
  let table_parts = part_li;
  let resolved = resolve_object_schema(engine, auth, &table_parts, search_li, |schema_id, name| {
    engine
      .catalog
      .dir
      .borrow()
      .table_in(auth.tenant_id, auth.db_id, schema_id, name)
      .is_some()
  })
  .ok_or_else(|| {
    PgDiag::new(
      SQLSTATE_UNDEFINED_TABLE,
      format!(
        "relation \"{}\" does not exist",
        table_parts.last().cloned().unwrap_or_default()
      ),
    )
  })?;
  let (schema_id, table_name) = resolved;
  let table = engine
    .catalog
    .dir
    .borrow()
    .table_in(auth.tenant_id, auth.db_id, schema_id, &table_name)
    .cloned()
    .ok_or_else(|| {
      PgDiag::new(
        SQLSTATE_UNDEFINED_TABLE,
        format!("relation \"{table_name}\" does not exist"),
      )
    })?;
  require_table_owner(auth, table.meta.owner, &table_name, "change sequence owner")?;
  if table.meta.schema_id != seq_schema_id {
    return Err(pg_error(
      SQLSTATE_FEATURE_NOT_SUPPORTED,
      format!("sequence and table \"{table_name}\" must belong to the same schema for OWNED BY"),
    ));
  }
  let col_id = table
    .meta
    .column_li
    .iter()
    .find(|col| !col.dropped && col.name.as_str().eq_ignore_ascii_case(&col_name))
    .map(|col| col.col_id)
    .ok_or_else(|| {
      PgDiag::new(
        SQLSTATE_UNDEFINED_COLUMN,
        format!("column \"{col_name}\" does not exist"),
      )
    })?;
  Ok(Some((table.meta.table_id, col_id)))
}
