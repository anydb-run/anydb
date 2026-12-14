//! Schema and enum type DDL.

use anydb_kv::KvClient;

use super::{
  context::{
    DdlCtx, check_schema_name, node_list_part_li, resolve_create_schema, resolve_object_schema,
  },
  extension_drop::drop_extension_scope,
  parse_util::node_list_name,
  prelude::*,
  storage::{drop_one_table_in, stage_partition_detach},
};

#[inline(never)]
pub(super) async fn exec_create_schema<B: KvClient>(
  engine: &EngineCtx<B>,
  auth: &SessionIdentity,
  arena: &AstArena<'_>,
  def: &SchemaDef,
  budget: TimeoutBudget,
) -> PgResult<()> {
  let name = match node_list_name(arena, def.name) {
    Ok(name) => name,
    Err(_) => node_list_name(arena, def.authorization)?,
  };
  check_schema_name(&name)?;
  let exists_in_dir = engine
    .catalog
    .dir
    .borrow()
    .schema(auth.tenant_id, auth.db_id, &name)
    .is_some();
  let live_exists = !exists_in_dir
    && engine
      .catalog
      .kv
      .list_schema_li(auth.tenant_id, auth.db_id, budget)
      .await
      .map_err(store_diag)?
      .iter()
      .any(|obj| obj.name.as_str().eq_ignore_ascii_case(&name));
  if exists_in_dir || live_exists {
    if def.if_not_exists {
      return Ok(());
    }
    return Err(pg_error(
      "42P06",
      format!("schema \"{name}\" already exists"),
    ));
  }
  let schema_id = engine.alloc_schema_id(budget).await.map_err(store_diag)?;
  let schema = SchemaMeta {
    schema_id,
    db_id: auth.db_id,
    name: LocalHipStr::from(name.as_str()),
    owner_role_id: auth.role_id,
  };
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

pub(super) fn enum_label_text(arena: &AstArena<'_>, id: NodeId) -> Option<String> {
  let Node::Expr(expr) = arena.node(id) else {
    return None;
  };
  match expr {
    Expr::Literal {
      lit: Literal::String { value, .. },
      ..
    } => Some(value.to_string()),
    _ => None,
  }
}

#[inline(never)]
pub(super) async fn exec_create_enum<B: KvClient>(
  engine: &EngineCtx<B>,
  auth: &SessionIdentity,
  arena: &AstArena<'_>,
  def: &TypeDef,
  search_li: &[String],
  budget: TimeoutBudget,
) -> PgResult<()> {
  let parts = node_list_part_li(arena, def.name);
  let (schema_id, name) = resolve_create_schema(engine, auth, &parts, search_li)?;
  let exists_in_dir = engine
    .catalog
    .dir
    .borrow()
    .enum_in(auth.tenant_id, auth.db_id, schema_id, &name)
    .is_some();
  let live_exists = !exists_in_dir
    && engine
      .catalog
      .kv
      .list_enum_li(auth.tenant_id, auth.db_id, schema_id, budget)
      .await
      .map_err(store_diag)?
      .iter()
      .any(|obj| obj.name.as_str().eq_ignore_ascii_case(&name));
  if exists_in_dir || live_exists {
    if def.if_not_exists {
      return Ok(());
    }
    return Err(pg_error("42710", format!("type \"{name}\" already exists")));
  }
  let pg_oid = engine
    .alloc_oid(auth.tenant_id, auth.db_id, budget)
    .await
    .map_err(store_diag)?;
  let array_oid = engine
    .alloc_oid(auth.tenant_id, auth.db_id, budget)
    .await
    .map_err(store_diag)?;
  let mut label_li = Vec::new();
  for &element_id in arena.list_slice(def.element_li) {
    let Some(label) = enum_label_text(arena, element_id) else {
      continue;
    };
    if label_li
      .iter()
      .any(|item: &EnumLabelMeta| item.name.as_str() == label)
    {
      return Err(pg_error(
        "42710",
        format!("enum label \"{label}\" already exists"),
      ));
    }
    let label_oid = engine
      .alloc_oid(auth.tenant_id, auth.db_id, budget)
      .await
      .map_err(store_diag)?;
    label_li.push(EnumLabelMeta {
      name: LocalHipStr::from(label.as_str()),
      pg_oid: label_oid,
      sort_order: label_li.len() as f32 + 1.0,
    });
  }
  let item = EnumTypeMeta {
    pg_oid,
    array_oid,
    schema_id,
    name: LocalHipStr::from(name.as_str()),
    label_li,
  };
  catalog_store::persist_enum_row(
    &engine.catalog.kv,
    auth.tenant_id,
    auth.db_id,
    &item,
    budget,
  )
  .await
  .map_err(store_diag)?;
  engine
    .catalog
    .dir
    .borrow_mut()
    .insert_enum(auth.tenant_id, auth.db_id, item);
  Ok(())
}

#[inline(never)]
pub(super) async fn exec_alter_type<B: KvClient>(
  ctx: &DdlCtx<'_, '_, B>,
  tbl: &AlterTable,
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
  let parts = node_list_part_li(arena, tbl.name);
  let (schema_id, type_name) =
    resolve_object_schema(engine, auth, &parts, search_li, |schema_id, name| {
      engine
        .catalog
        .dir
        .borrow()
        .enum_in(auth.tenant_id, auth.db_id, schema_id, name)
        .is_some()
    })
    .ok_or_else(|| {
      PgDiag::new(
        "42704",
        format!(
          "type \"{}\" does not exist",
          parts.last().cloned().unwrap_or_default()
        ),
      )
    })?;
  let Some(mut item) = engine
    .catalog
    .dir
    .borrow()
    .enum_in(auth.tenant_id, auth.db_id, schema_id, &type_name)
    .cloned()
  else {
    return Ok(());
  };
  let mut active_name = type_name.clone();
  let mut renamed_to = None;
  let mut changed = false;
  for &action_id in arena.list_slice(tbl.action_li) {
    let Node::AlterAction(action) = arena.node(action_id) else {
      continue;
    };
    let text = action.span.slice(sql).trim();
    let lower = text.to_ascii_lowercase();
    if lower.starts_with("add value") {
      let Some(label) = quoted_text_li(text).first().cloned() else {
        continue;
      };
      let if_not_exists = lower.contains("if not exists");
      let position = value_anchor(text);
      if item.has_label(&label) {
        if if_not_exists {
          continue;
        }
        return Err(pg_error(
          "42710",
          format!("enum label \"{label}\" already exists"),
        ));
      }
      let label_oid = engine
        .alloc_oid(auth.tenant_id, auth.db_id, budget)
        .await
        .map_err(store_diag)?;
      item.push_label(&label, label_oid);
      if let Some((anchor, after)) = position {
        let Some(slot) = item
          .label_li
          .iter()
          .position(|entry| entry.name.as_str() == anchor)
        else {
          return Err(pg_error(
            "22023",
            format!("enum label \"{anchor}\" does not exist"),
          ));
        };
        let moved = item
          .label_li
          .pop()
          .ok_or_else(|| internal("enum label insertion lost its label"))?;
        let at = if after { slot + 1 } else { slot };
        item.label_li.insert(at, moved);
        item.renumber();
      }
      changed = true;
    } else if lower.starts_with("rename value") {
      let quote_li = quoted_text_li(text);
      let (Some(old), Some(new)) = (quote_li.first(), quote_li.get(1)) else {
        continue;
      };
      if !item.has_label(old) {
        return Err(pg_error(
          "42704",
          format!("enum label \"{old}\" does not exist"),
        ));
      }
      if item.has_label(new) {
        return Err(pg_error(
          "42710",
          format!("enum label \"{new}\" already exists"),
        ));
      }
      for label in &mut item.label_li {
        if label.name.as_str() == old {
          label.name = LocalHipStr::from(new.as_str());
        }
      }
      changed = true;
    } else if lower.starts_with("rename to")
      && let Some(new_name) = quoted_text_li(text).first()
    {
      renamed_to = Some(new_name.clone());
    }
  }
  if let Some(new_name) = renamed_to {
    if engine
      .catalog
      .dir
      .borrow()
      .enum_in(auth.tenant_id, auth.db_id, schema_id, &new_name)
      .is_some()
    {
      return Err(pg_error(
        "42710",
        format!("type \"{new_name}\" already exists"),
      ));
    }
    item.name = LocalHipStr::from(new_name.as_str());
    active_name = new_name;
    changed = true;
  }
  if changed {
    // Persist the staged row first; only then mutate the directory.
    catalog_store::persist_enum_row(
      &engine.catalog.kv,
      auth.tenant_id,
      auth.db_id,
      &item,
      budget,
    )
    .await
    .map_err(store_diag)?;
    let mut dir = engine.catalog.dir.borrow_mut();
    if active_name != type_name {
      dir.drop_enum_in(auth.tenant_id, auth.db_id, schema_id, &type_name);
    }
    dir.insert_enum(auth.tenant_id, auth.db_id, item);
  }
  let _ = active_name;
  Ok(())
}

#[inline(never)]
pub(super) async fn drop_schema<B: KvClient>(
  engine: &EngineCtx<B>,
  auth: &SessionIdentity,
  name: &str,
  stmt: &DropStmt,
  plugin_txn: Option<&Rc<RefCell<PluginTxnState>>>,
  budget: TimeoutBudget,
) -> PgResult<()> {
  if check_schema_name(name).is_err() {
    return Err(pg_error(
      "2BP01",
      format!("cannot drop schema {name} because it is required by the database system"),
    ));
  }
  if name.eq_ignore_ascii_case("public") {
    return Err(pg_error(
      SQLSTATE_INSUFFICIENT_PRIVILEGE,
      "cannot drop schema public because it is required by the database system",
    ));
  }
  let (schema_id, table_name_li, view_name_li, sequence_name_li, enum_name_li) = {
    let dir = engine.catalog.dir.borrow();
    let Some(schema_id) = dir
      .schema(auth.tenant_id, auth.db_id, name)
      .map(|schema| schema.schema_id)
    else {
      if stmt.if_exists {
        return Ok(());
      }
      return Err(pg_error(
        "3F000",
        format!("schema \"{name}\" does not exist"),
      ));
    };
    if schema_id == DEFAULT_SCHEMA_ID {
      return Err(pg_error(
        SQLSTATE_INSUFFICIENT_PRIVILEGE,
        "cannot drop schema public because it is required by the database system",
      ));
    }
    let table_name_li: Vec<String> = dir
      .table_li(auth.tenant_id, auth.db_id)
      .filter(|(_, table)| table.meta.schema_id == schema_id)
      .map(|(table_name, _)| table_name.to_owned())
      .collect();
    let view_name_li: Vec<String> = dir
      .view_li(auth.tenant_id, auth.db_id)
      .filter(|entry| entry.meta.schema_id == schema_id)
      .map(|entry| entry.meta.name.as_str().to_owned())
      .collect();
    let sequence_name_li: Vec<String> = dir
      .sequence_li(auth.tenant_id, auth.db_id)
      .filter(|entry| entry.meta.schema_id == schema_id)
      .map(|entry| entry.meta.name.as_str().to_owned())
      .collect();
    let enum_name_li: Vec<String> = dir
      .enum_li(auth.tenant_id, auth.db_id)
      .filter(|item| item.schema_id == schema_id)
      .map(|item| item.name.as_str().to_owned())
      .collect();
    (
      schema_id,
      table_name_li,
      view_name_li,
      sequence_name_li,
      enum_name_li,
    )
  };
  let routine_meta_li =
    engine
      .tier2
      .routine_meta_li_for_schema(auth.tenant_id, auth.db_id, schema_id);
  let ext_li = engine
    .plugin
    .host
    .ext_li_in_schema(auth.tenant_id, auth.db_id, schema_id);
  let c_func_li = engine
    .plugin
    .host
    .c_func_li_in_schema(auth.tenant_id, auth.db_id, schema_id);
  let non_empty = !table_name_li.is_empty()
    || !view_name_li.is_empty()
    || !sequence_name_li.is_empty()
    || !enum_name_li.is_empty()
    || !routine_meta_li.is_empty()
    || !ext_li.is_empty()
    || !c_func_li.is_empty();
  if non_empty && stmt.behavior != Some(DropBehavior::Cascade) {
    return Err(pg_error(
      "2BP01",
      format!("cannot drop schema {name} because other objects depend on it"),
    ));
  }
  for table_name in &table_name_li {
    // Resolve descendants by logical table id so a child in another schema is
    // dropped by its exact qualified name.
    let mut child_route_li = Vec::new();
    let mut stack = engine
      .tier2
      .partition_child_li(auth.tenant_id, auth.db_id, table_name);
    while let Some(route) = stack.pop() {
      if engine
        .tier2
        .is_partitioned(auth.tenant_id, auth.db_id, &route.child_name)
      {
        stack.extend(engine.tier2.partition_child_li(
          auth.tenant_id,
          auth.db_id,
          &route.child_name,
        ));
      }
      child_route_li.push(route);
    }
    stage_partition_detach(engine, auth, table_name, budget).await?;
    let _ = drop_one_table_in(engine, auth, schema_id, table_name, budget).await?;
    for route in child_route_li {
      let child = engine
        .catalog
        .dir
        .borrow()
        .table_by_id(auth.tenant_id, auth.db_id, TableId::new(route.table_id))
        .map(|entry| (entry.meta.schema_id, entry.meta.name.to_string()));
      if let Some((child_schema, child_name)) = child {
        stage_partition_detach(engine, auth, &child_name, budget).await?;
        let _ = drop_one_table_in(engine, auth, child_schema, &child_name, budget).await?;
      }
    }
    engine
      .tier2
      .drop_partition_scheme(auth.tenant_id, auth.db_id, table_name);
    engine
      .tier2
      .detach_partition_child_parent(auth.tenant_id, auth.db_id, table_name);
  }
  // Commit the schema-row and owned-object deletion before mutating in-memory
  // directory state.
  engine
    .catalog
    .kv
    .delete_schema(auth.tenant_id, auth.db_id, schema_id, budget)
    .await
    .map_err(store_diag)?;
  engine
    .tier2
    .drop_schema_routine_li(auth.tenant_id, auth.db_id, schema_id);
  for (ext_name, _) in ext_li {
    drop_extension_scope(engine, auth, plugin_txn, &ext_name, false, budget).await?;
  }
  for (func_name, _) in c_func_li {
    if !engine
      .plugin
      .host
      .other_db_c_func_reference(auth.tenant_id, auth.db_id, &func_name)
    {
      engine
        .plugin
        .host
        .remove_c_func(PluginScope::new(auth.tenant_id, auth.db_id), &func_name);
    }
    let _ = engine
      .plugin
      .host
      .take_c_func_meta(auth.tenant_id, auth.db_id, &func_name);
  }
  {
    let mut dir = engine.catalog.dir.borrow_mut();
    for view_name in &view_name_li {
      dir.drop_view_in(auth.tenant_id, auth.db_id, schema_id, view_name);
    }
    for sequence_name in &sequence_name_li {
      dir.drop_sequence_in(auth.tenant_id, auth.db_id, schema_id, sequence_name);
    }
    for enum_name in &enum_name_li {
      dir.drop_enum_in(auth.tenant_id, auth.db_id, schema_id, enum_name);
    }
    dir.drop_schema(auth.tenant_id, auth.db_id, name);
  }
  Ok(())
}

#[inline(never)]
pub(super) async fn drop_enum_type<B: KvClient>(
  ctx: &DdlCtx<'_, '_, B>,
  parts: &[String],
  name: &str,
  stmt: &DropStmt,
) -> PgResult<()> {
  let DdlCtx {
    engine,
    auth,
    search_li,
    budget,
    ..
  } = *ctx;
  let resolved = resolve_object_schema(engine, auth, parts, search_li, |schema_id, name| {
    engine
      .catalog
      .dir
      .borrow()
      .enum_in(auth.tenant_id, auth.db_id, schema_id, name)
      .is_some()
  });
  let Some((schema_id, type_name)) = resolved else {
    if stmt.if_exists {
      return Ok(());
    }
    return Err(pg_error("42704", format!("type \"{name}\" does not exist")));
  };
  let (item_pg_oid, dependent_li) = {
    let dir = engine.catalog.dir.borrow();
    let Some(item) = dir
      .enum_in(auth.tenant_id, auth.db_id, schema_id, &type_name)
      .cloned()
    else {
      return Ok(());
    };
    let dependent_li: Vec<(SchemaId, String)> = dir
      .table_li(auth.tenant_id, auth.db_id)
      .filter(|(_, table)| {
        table
          .meta
          .column_li
          .iter()
          .any(|col| !col.dropped && col.enum_type_oid == Some(item.pg_oid))
      })
      .map(|(table_name, table)| (table.meta.schema_id, table_name.to_owned()))
      .collect();
    if !dependent_li.is_empty() && stmt.behavior != Some(DropBehavior::Cascade) {
      return Err(pg_error(
        "2BP01",
        format!("cannot drop type {type_name} because other objects depend on it"),
      ));
    }
    (item.pg_oid, dependent_li)
  };
  // Stage every dependent table change on a clone, persist it, and only then
  // drop the enum row and mutate in-memory state.
  let mut updated_li = Vec::new();
  {
    let dir = engine.catalog.dir.borrow();
    for (table_schema, table_name) in &dependent_li {
      if let Some(table) = dir.table_in(auth.tenant_id, auth.db_id, *table_schema, table_name) {
        let mut meta = table.meta.clone();
        for col in &mut meta.column_li {
          if col.enum_type_oid == Some(item_pg_oid) {
            col.dropped = true;
            col.enum_type_oid = None;
          }
        }
        meta.table_version = meta.table_version.saturating_add(1);
        updated_li.push(meta);
      }
    }
  }
  for meta in &updated_li {
    let part_entry =
      engine
        .tier2
        .part_snapshot_for_table(auth.tenant_id, auth.db_id, meta.table_id.get());
    engine
      .persist_table_meta_with_part(
        auth.tenant_id,
        auth.db_id,
        meta,
        part_entry.as_ref(),
        budget,
      )
      .await
      .map_err(store_diag)?;
  }
  catalog_store::delete_enum_row(
    &engine.catalog.kv,
    auth.tenant_id,
    auth.db_id,
    schema_id,
    item_pg_oid,
    budget,
  )
  .await
  .map_err(store_diag)?;
  {
    let mut dir = engine.catalog.dir.borrow_mut();
    for meta in updated_li {
      if let Some(embed) = dir.table_mut_in(
        auth.tenant_id,
        auth.db_id,
        meta.schema_id,
        meta.name.as_str(),
      ) {
        embed.meta = meta;
      }
    }
    dir.drop_enum_in(auth.tenant_id, auth.db_id, schema_id, &type_name);
  }
  Ok(())
}

/// Every single-quoted literal in `text`, in source order.
#[inline(never)]
pub(super) fn quoted_text_li(text: &str) -> Vec<String> {
  let byte_li = text.as_bytes();
  let mut out = Vec::new();
  let mut idx = 0;
  while idx < byte_li.len() {
    if byte_li[idx] != b'\'' {
      idx += 1;
      continue;
    }
    idx += 1;
    let mut value = String::new();
    while idx < byte_li.len() {
      if byte_li[idx] == b'\'' {
        if byte_li.get(idx + 1) == Some(&b'\'') {
          value.push('\'');
          idx += 2;
          continue;
        }
        idx += 1;
        break;
      }
      let ch = text[idx..].chars().next().unwrap_or('\0');
      value.push(ch);
      idx += ch.len_utf8();
    }
    out.push(value);
  }
  out
}

/// Anchor and direction of `ADD VALUE ... BEFORE|AFTER anchor`.
#[inline(never)]
pub(super) fn value_anchor(text: &str) -> Option<(String, bool)> {
  let lower = text.to_ascii_lowercase();
  let (offset, after) = if let Some(pos) = lower.find(" before ") {
    (pos + 8, false)
  } else {
    let pos = lower.find(" after ")?;
    (pos + 7, true)
  };
  quoted_text_li(text.get(offset..)?)
    .into_iter()
    .next()
    .map(|anchor| (anchor, after))
}
