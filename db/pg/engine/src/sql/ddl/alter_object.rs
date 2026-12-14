//! ALTER rename, schema move and sequence option DDL.

use core::num::NonZeroU32;

use anydb_kv::KvClient;

use super::{
  acl_owner::{find_kw_pos, require_schema_id_owner},
  acl_owner_to::{exec_owner_to_schema_owned, exec_owner_to_validated, require_object_owner},
  context::{DdlCtx, node_list_part_li, resolve_object_schema},
  database_role::require_table_owner,
  index_expr::remap_expr_raw,
  prelude::*,
};

/// Extracts `(old, new)` from `RENAME [COLUMN] old TO new`.
pub(super) fn rename_column_target(text: &str) -> Option<(String, String)> {
  let part_li: Vec<&str> = text.split_whitespace().collect();
  let (old_idx, to_idx) = match part_li.as_slice() {
    [kw, _, to, _] if kw.eq_ignore_ascii_case("rename") && to.eq_ignore_ascii_case("to") => (1, 2),
    [kw, column, _, to, _]
      if kw.eq_ignore_ascii_case("rename")
        && column.eq_ignore_ascii_case("column")
        && to.eq_ignore_ascii_case("to") =>
    {
      (2, 3)
    }
    _ => return None,
  };
  let old_name = clean_ident(part_li.get(old_idx)?);
  let new_name = clean_ident(part_li.get(to_idx + 1)?);
  (!old_name.is_empty() && !new_name.is_empty()).then_some((old_name, new_name))
}

/// Extracts the destination name of `RENAME TO`, ignoring `RENAME COLUMN`.
pub(super) fn rename_to_target(text: &str) -> Option<String> {
  let mut part_li = text.split_whitespace();
  if !part_li.next()?.eq_ignore_ascii_case("rename") || !part_li.next()?.eq_ignore_ascii_case("to")
  {
    return None;
  }
  let name = clean_ident(&part_li.collect::<Vec<_>>().join(" "));
  (!name.is_empty()).then_some(name)
}

/// Applies the modelled `ALTER VIEW` / `ALTER MATERIALIZED VIEW` actions.
pub(super) async fn exec_alter_view<B: KvClient>(
  ctx: &DdlCtx<'_, '_, B>,
  tbl: &AlterTable,
  if_exists: bool,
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
  let part_li = node_list_part_li(arena, tbl.name);
  let Some((schema_id, view_name)) =
    resolve_object_schema(engine, auth, &part_li, search_li, |schema_id, name| {
      engine
        .catalog
        .dir
        .borrow()
        .view_in(auth.tenant_id, auth.db_id, schema_id, name)
        .is_some()
    })
  else {
    if if_exists {
      return Ok(());
    }
    return Err(Box::new(PgDiag::new(
      SQLSTATE_UNDEFINED_TABLE,
      format!(
        "view \"{}\" does not exist",
        part_li.last().cloned().unwrap_or_default()
      ),
    )));
  };
  for &action_id in arena.list_slice(tbl.action_li) {
    let Node::AlterAction(action) = arena.node(action_id) else {
      continue;
    };
    if action.kind == AlterActionKind::Owner {
      let backing = engine
        .catalog
        .dir
        .borrow()
        .view_in(auth.tenant_id, auth.db_id, schema_id, &view_name)
        .and_then(|v| v.backing_table);
      let action_sql = action.span.slice(sql);
      match backing {
        Some(table_id) => {
          exec_owner_to_validated(engine, auth, action_sql, search_li, Some(table_id), budget)
            .await?;
        }
        None => {
          exec_owner_to_schema_owned(engine, auth, action_sql, schema_id, &view_name, budget)
            .await?;
        }
      }
      return Ok(());
    }
    if action.kind != AlterActionKind::Rename {
      continue;
    }
    let text = action.span.slice(sql);
    if text.to_ascii_lowercase().contains("rename column") {
      return Err(pg_error(
        SQLSTATE_FEATURE_NOT_SUPPORTED,
        "ALTER VIEW RENAME COLUMN",
      ));
    }
    let Some(new_name) = rename_to_target(text) else {
      continue;
    };
    if new_name == view_name {
      return Ok(());
    }
    let mut entry = {
      let dir = engine.catalog.dir.borrow();
      if dir
        .view_in(auth.tenant_id, auth.db_id, schema_id, &new_name)
        .is_some()
        || dir
          .table_in(auth.tenant_id, auth.db_id, schema_id, &new_name)
          .is_some()
      {
        return Err(pg_error(
          SQLSTATE_DUPLICATE_TABLE,
          format!("relation \"{new_name}\" already exists"),
        ));
      }
      dir
        .view_in(auth.tenant_id, auth.db_id, schema_id, &view_name)
        .cloned()
        .ok_or_else(|| {
          PgDiag::new(
            SQLSTATE_UNDEFINED_TABLE,
            format!("view \"{view_name}\" does not exist"),
          )
        })?
    };
    // Renaming a view requires its schema owner; a materialized view also
    // requires the owner of the backing table, matching `DROP VIEW`.
    require_schema_id_owner(engine, auth, schema_id, &view_name)?;
    if let Some(backing_id) = entry.backing_table {
      let backing = engine
        .catalog
        .dir
        .borrow()
        .table_by_id(auth.tenant_id, auth.db_id, backing_id)
        .map(|table| (table.meta.owner, table.meta.name.to_string()));
      if let Some((owner, backing_name)) = backing {
        require_table_owner(auth, owner, &backing_name, "alter materialized view")?;
      }
    }
    entry.meta.name = LocalHipStr::from(new_name.as_str());
    catalog_store::delete_view_row(
      &engine.catalog.kv,
      auth.tenant_id,
      auth.db_id,
      schema_id,
      entry.meta.view_id,
      budget,
    )
    .await
    .map_err(store_diag)?;
    catalog_store::persist_view_row(
      &engine.catalog.kv,
      auth.tenant_id,
      auth.db_id,
      &entry,
      budget,
    )
    .await
    .map_err(store_diag)?;
    let mut dir = engine.catalog.dir.borrow_mut();
    dir.drop_view_in(auth.tenant_id, auth.db_id, schema_id, &view_name);
    dir.insert_view(auth.tenant_id, auth.db_id, entry);
    return Ok(());
  }
  if arena.list_slice(tbl.action_li).is_empty() {
    return Ok(());
  }
  Err(pg_error(
    SQLSTATE_FEATURE_NOT_SUPPORTED,
    "ALTER VIEW action",
  ))
}

/// Renames one table while keeping its identifier, indexes and constraints.
pub(super) async fn alter_table_rename<B: KvClient>(
  engine: &EngineCtx<B>,
  auth: &SessionIdentity,
  schema_id: SchemaId,
  table_name: &str,
  new_name: &str,
  budget: TimeoutBudget,
) -> PgResult<()> {
  if new_name == table_name {
    return Ok(());
  }
  let embed = {
    let dir = engine.catalog.dir.borrow();
    if dir
      .table_in(auth.tenant_id, auth.db_id, schema_id, new_name)
      .is_some()
    {
      return Err(pg_error(
        SQLSTATE_DUPLICATE_TABLE,
        format!("relation \"{new_name}\" already exists"),
      ));
    }
    dir
      .table_in(auth.tenant_id, auth.db_id, schema_id, table_name)
      .cloned()
      .ok_or_else(|| {
        PgDiag::new(
          SQLSTATE_UNDEFINED_TABLE,
          format!("relation \"{table_name}\" does not exist"),
        )
      })?
  };
  require_table_owner(auth, embed.meta.owner, table_name, "alter table")?;
  let mut meta = embed.meta.clone();
  meta.name = LocalHipStr::from(new_name);
  meta.table_version = meta.table_version.saturating_add(1);
  // Stage the parent partition snapshot with the renamed child before any
  // in-memory mutation.
  let parent_update = engine
    .tier2
    .parent_of_child(auth.tenant_id, auth.db_id, table_name)
    .and_then(|parent_name| {
      let parent = engine
        .catalog
        .dir
        .borrow()
        .table(auth.tenant_id, auth.db_id, &parent_name)
        .map(|entry| {
          (
            entry.meta.schema_id,
            entry.meta.table_id.get(),
            entry.meta.name.to_string(),
          )
        })?;
      let (parent_schema, parent_id, parent_name) = parent;
      let mut snapshot =
        engine
          .tier2
          .part_snapshot_for_table(auth.tenant_id, auth.db_id, parent_id)?;
      for (child_name, ..) in &mut snapshot.child_li {
        if child_name.eq_ignore_ascii_case(table_name) {
          *child_name = new_name.to_owned();
        }
      }
      Some((parent_schema, parent_name, snapshot))
    });
  let mut self_part =
    engine
      .tier2
      .part_snapshot_for_table(auth.tenant_id, auth.db_id, meta.table_id.get());
  if let Some(snapshot) = self_part.as_mut() {
    // The partition scheme key is the parent name, which just changed.
    snapshot.parent = new_name.to_owned();
  }
  engine
    .persist_table_meta_with_part(
      auth.tenant_id,
      auth.db_id,
      &meta,
      self_part.as_ref(),
      budget,
    )
    .await
    .map_err(store_diag)?;
  if let Some((parent_schema, parent_name, snapshot)) = &parent_update {
    engine
      .persist_table_with_part(
        TableRef {
          tenant_id: auth.tenant_id,
          db_id: auth.db_id,
          schema_id: *parent_schema,
          name: parent_name,
        },
        Some(snapshot),
        budget,
      )
      .await
      .map_err(store_diag)?;
  }
  engine
    .tier2
    .rename_partition_table(auth.tenant_id, auth.db_id, table_name, new_name);
  {
    let mut dir = engine.catalog.dir.borrow_mut();
    dir
      .rename_table(auth.tenant_id, auth.db_id, schema_id, table_name, new_name)
      .ok_or_else(|| {
        PgDiag::new(
          SQLSTATE_UNDEFINED_TABLE,
          format!("relation \"{table_name}\" does not exist"),
        )
      })?;
    if let Some(slot) = dir.table_mut_in(auth.tenant_id, auth.db_id, schema_id, new_name) {
      slot.meta = meta;
    }
  }
  Ok(())
}

#[inline(never)]
pub(super) async fn alter_table_set_schema<B: KvClient>(
  engine: &EngineCtx<B>,
  auth: &SessionIdentity,
  src_schema: SchemaId,
  table_name: &str,
  dst_schema_name: &str,
  budget: TimeoutBudget,
) -> PgResult<()> {
  let (dst_schema, dst_owner, src_owner) = {
    let dir = engine.catalog.dir.borrow();
    let (dst_schema, dst_owner) = dir
      .schema(auth.tenant_id, auth.db_id, dst_schema_name)
      .map(|schema| (schema.schema_id, schema.owner_role_id))
      .ok_or_else(|| {
        PgDiag::new(
          "3F000",
          format!("schema \"{dst_schema_name}\" does not exist"),
        )
      })?;
    if dst_schema == src_schema {
      return Ok(());
    }
    if dir
      .table_in(auth.tenant_id, auth.db_id, dst_schema, table_name)
      .is_some()
    {
      return Err(pg_error(
        "42P07",
        format!("relation \"{table_name}\" already exists in schema \"{dst_schema_name}\""),
      ));
    }
    let src_owner = dir
      .table_in(auth.tenant_id, auth.db_id, src_schema, table_name)
      .map(|table| table.meta.owner)
      .ok_or_else(|| {
        PgDiag::new(
          SQLSTATE_UNDEFINED_TABLE,
          format!("relation \"{table_name}\" does not exist"),
        )
      })?;
    (dst_schema, dst_owner, src_owner)
  };
  require_table_owner(auth, src_owner, table_name, "alter table")?;
  require_object_owner(
    auth,
    dst_owner,
    format!("schema {dst_schema_name}").as_str(),
  )?;
  engine
    .move_table_persisted(
      TableRef {
        tenant_id: auth.tenant_id,
        db_id: auth.db_id,
        schema_id: src_schema,
        name: table_name,
      },
      dst_schema,
      budget,
    )
    .await
    .map_err(store_diag)?
    .ok_or_else(|| {
      PgDiag::new(
        SQLSTATE_UNDEFINED_TABLE,
        format!("relation \"{table_name}\" does not exist"),
      )
    })?;
  Ok(())
}

/// Applies `ALTER SEQUENCE` options and persists the updated counter row.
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
  require_schema_id_owner(engine, auth, schema_id, &name)?;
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
    let lower = text.to_ascii_lowercase();
    if let Some(value) = parse_alter_i64(text, "increment") {
      if value == 0 {
        return Err(pg_error(
          SQLSTATE_INVALID_PARAMETER_VALUE,
          "INCREMENT must not be zero",
        ));
      }
      entry.increment_by = value;
    } else if lower.contains("no minvalue") {
      entry.min_value = i64::MIN;
    } else if let Some(value) = parse_alter_i64(text, "minvalue") {
      entry.min_value = value;
    } else if lower.contains("no maxvalue") {
      entry.max_value = i64::MAX;
    } else if let Some(value) = parse_alter_i64(text, "maxvalue") {
      entry.max_value = value;
    } else if action.kind == AlterActionKind::Owner {
      exec_owner_to_schema_owned(engine, auth, text, schema_id, &name, budget).await?;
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
          if lower.contains("restart") {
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
  // Only a sequence that still binds the column allocator shares the durable
  // column watermark, so only a rebind from such a sequence moves the cursor.
  // Once detached it resumes on its own `(0, pg_oid)` key, extending the
  // original cursor there instead of the new owner's counter. An independent
  // sequence attached through `OWNED BY` keeps its own key and must never
  // rewind the owning column. A fresh, never-advanced sequence needs no rebase
  // at all: an absent watermark already starts at the declared minimum.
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
    // Rebase the distributed watermark so a changed owner (a different column
    // key), an option change or an explicit RESTART resumes from the persisted
    // cursor. `RESTART` and an option change on an independent, already-called
    // sequence own the local cursor, so they rewrite the watermark exactly and
    // may move it below a previously reserved window. A sequence bound to a
    // shared column watermark only advances, because a sibling core may already
    // have handed out the reserved range of that column.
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
  let masked = super::role_sql::mask_sql_literals(text);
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
///
/// `seq_schema_id` is the schema of the altered sequence: PostgreSQL only lets
/// a sequence own a column of a table in the same schema, so a cross-schema
/// target is rejected with `0A000` instead of silently linking two namespaces.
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

/// Parses the first integer following `keyword` in one alter action.
pub(super) fn parse_alter_i64(text: &str, keyword: &str) -> Option<i64> {
  let lower = text.to_ascii_lowercase();
  let pos = lower.find(keyword)?;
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

pub(super) fn remap_index_for_child(
  parent: &TableMeta,
  child: &TableMeta,
  index: &IndexMeta,
) -> IndexMeta {
  let mut out = index.clone();
  out.key_col_li = index
    .key_col_li
    .iter()
    .copied()
    .map(|pid| map_parent_col_id(parent, child, pid))
    .collect();
  out.include_col_li = index
    .include_col_li
    .iter()
    .copied()
    .map(|pid| map_parent_col_id(parent, child, pid))
    .collect();
  // Binary expression payloads address columns by parent slot, so a child
  // descriptor needs the slots rewritten to its own column layout.
  if let Some(raw) = &index.expr_raw
    && let Some(remapped) = remap_expr_raw(parent, child, raw)
  {
    out.expr_raw = Some(remapped);
  }
  if let Some(raw) = &index.pred_raw
    && let Some(remapped) = remap_expr_raw(parent, child, raw)
  {
    out.pred_raw = Some(remapped);
  }
  // A child copy never owns the Tier-2 registry entry; the parent descriptor
  // is the single registrable definition.
  out.kind = match &index.kind {
    IndexKind::Gin { raw } => {
      let tokenizer =
        catalog_store::decode_gin_kind_raw(raw).map_or(TsConfig::Auto, |(_, tokenizer)| tokenizer);
      IndexKind::Gin {
        raw: catalog_store::encode_gin_kind_raw(false, tokenizer),
      }
    }
    IndexKind::Hnsw { raw } => {
      let metric =
        catalog_store::decode_hnsw_kind_raw(raw).map_or(VectorMetric::L2, |(_, metric)| metric);
      IndexKind::Hnsw {
        raw: catalog_store::encode_hnsw_kind_raw(false, metric),
      }
    }
    IndexKind::BTree => IndexKind::BTree,
  };
  out
}

/// Copies a parent constraint onto a partition child under a fresh OID.
pub(super) fn remap_constraint_for_child(
  parent: &TableMeta,
  child: &TableMeta,
  constraint: &ConstraintMeta,
  pg_oid: NonZeroU32,
) -> ConstraintMeta {
  let mut out = constraint.clone();
  out.pg_oid = pg_oid;
  out.col_li = constraint
    .col_li
    .iter()
    .copied()
    .map(|pid| map_parent_col_id(parent, child, pid))
    .collect();
  out
}

pub(super) fn map_parent_col_id(parent: &TableMeta, child: &TableMeta, pid: ColId) -> ColId {
  parent
    .column(pid)
    .and_then(|pcol| {
      child
        .column_li
        .iter()
        .find(|ccol| !ccol.dropped && ccol.name.as_str().eq_ignore_ascii_case(pcol.name.as_str()))
        .map(|ccol| ccol.col_id)
    })
    .unwrap_or(pid)
}

pub(super) fn parse_attach_partition(raw: &str) -> Option<(String, String)> {
  let upper = raw.to_ascii_uppercase();
  let pos = upper.find("ATTACH PARTITION")?;
  let after = raw[pos + "ATTACH PARTITION".len()..].trim();
  let after_upper = after.to_ascii_uppercase();
  let (child_part, bound_part) = if let Some(fv) = after_upper.find("FOR VALUES") {
    (&after[..fv], &after[fv + "FOR VALUES".len()..])
  } else {
    let def = after_upper.find("DEFAULT")?;
    (&after[..def], "DEFAULT")
  };
  Some((clean_ident(child_part.trim()), bound_part.trim().to_owned()))
}
