//! View and materialized view DDL.

use super::{
  context::{SCAN_LIMIT, node_list_part_li, resolve_create_schema},
  parse_util::collect_ident_list,
  prelude::*,
  storage::drop_one_table_in,
};

pub(super) struct CreateViewReq<'a> {
  pub(super) engine: &'a EngineCtx,
  pub(super) auth: &'a SessionIdentity,
  pub(super) bypass_rls: bool,
  pub(super) txn: Option<Rc<Mutex<SqlTxn>>>,
  pub(super) bridge: Option<&'a BridgeCtx<'a>>,
  pub(super) catalog: &'a EmbedCatalog,
  pub(super) arena: &'a AstArena<'a>,
  pub(super) def: &'a ViewDef,
  pub(super) sql: &'a str,
  pub(super) search_li: &'a [String],
  pub(super) budget: TimeoutBudget,
}

pub(super) async fn exec_create_view(args: CreateViewReq<'_>) -> PgResult<()> {
  let CreateViewReq {
    engine,
    auth,
    bypass_rls,
    txn,
    bridge,
    catalog,
    arena,
    def,
    sql,
    search_li,
    budget,
  } = args;
  let parts = node_list_part_li(arena, def.name);
  let (schema_id, name) = resolve_create_schema(engine, auth, &parts, search_li)?;
  let replace = has_kw_prefix(sql, &["CREATE", "OR", "REPLACE"]);
  let existing = engine
    .dir
    .borrow()
    .view_in(auth.tenant_id, auth.db_id, schema_id, &name)
    .cloned();
  // Check live catalog rows as well, so two nodes creating the same view
  // without a reload first still detect the conflict.
  let live_view_li = engine
    .catalog
    .list_view_li(auth.tenant_id, auth.db_id, schema_id, budget)
    .await
    .map_err(store_diag)?;
  let live_view = live_view_li
    .iter()
    .find(|obj| obj.name.as_str().eq_ignore_ascii_case(&name));
  let backing_name = format!("__mv_{name}");
  let backing_exists = def.materialized
    && engine
      .dir
      .borrow()
      .table_in(auth.tenant_id, auth.db_id, schema_id, &backing_name)
      .is_some();
  if def.materialized {
    if existing.is_some() || live_view.is_some() || backing_exists {
      if def.if_not_exists {
        return Ok(());
      }
      return Err(pg_error(
        "42P07",
        format!("relation \"{name}\" already exists"),
      ));
    }
  } else if !replace && (existing.is_some() || live_view.is_some()) {
    if def.if_not_exists {
      return Ok(());
    }
    return Err(pg_error(
      "42P07",
      format!("relation \"{name}\" already exists"),
    ));
  }
  let query_sql = def
    .query
    .map(|stmt_id| arena.stmt(stmt_id).span().slice(sql).to_owned())
    .unwrap_or_default();
  let mut col_li: Vec<ViewColumn> = Vec::new();
  if !query_sql.is_empty() {
    let path_ref_li: Vec<&str> = search_li.iter().map(String::as_str).collect();
    let bind_ctx = BindContext::new(
      auth.tenant_id,
      auth.db_id,
      auth.db_name.as_str(),
      auth.role_name.as_str(),
    )
    .with_search_path(&path_ref_li);
    let role_ctx = RoleContext {
      role_id: auth.role_id,
      is_superuser: auth.is_superuser,
      bypass_rls,
      scope: auth.scope,
    };
    let plan = bind_sql(catalog, bind_ctx, role_ctx, &query_sql).map_err(|err| err.to_diag())?;
    let explicit_li = collect_ident_list(arena, def.column_li);
    if !explicit_li.is_empty() && explicit_li.len() > plan.output_li().len() {
      return Err(pg_error(
        SQLSTATE_INVALID_PARAMETER_VALUE,
        "CREATE VIEW specifies more column names than columns",
      ));
    }
    let name_li = plan.name_li();
    for (idx, out) in plan.output_li().iter().enumerate() {
      let cname = explicit_li
        .get(idx)
        .map(String::as_str)
        .or_else(|| name_li.get(out.name_id as usize).map(|name| name.as_str()))
        .unwrap_or("col");
      col_li.push(ViewColumn {
        name: LocalHipStr::from(cname),
        sql_type: out.sql_type,
        nullable: out.nullable,
      });
    }
  } else if !def.column_li.is_empty() {
    for cname in collect_ident_list(arena, def.column_li) {
      col_li.push(ViewColumn {
        name: LocalHipStr::from(cname),
        sql_type: SqlType::Unknown,
        nullable: true,
      });
    }
  }

  let backing_table = if def.materialized {
    let col_meta_li: Vec<ColumnMeta> = if col_li.is_empty() {
      vec![ColumnMeta::new(ColId::new(1), "val", SqlType::Text)]
    } else {
      col_li
        .iter()
        .enumerate()
        .map(|(i, c)| {
          ColumnMeta::new(
            ColId::new(i as u32 + 1),
            c.name.as_str(),
            if c.sql_type == SqlType::Unknown {
              SqlType::Text
            } else {
              c.sql_type
            },
          )
        })
        .collect()
    };
    let meta = engine
      .create_table_with_ext(
        auth.tenant_id,
        auth.db_id,
        CreateTableSpec {
          schema_id,
          name: backing_name.clone(),
          column_li: col_meta_li,
          constraint_li: Vec::new(),
          index_li: Vec::new(),
          owner: auth.role_id,
          temporary: false,
          unlogged: false,
        },
        TableExt {
          identity_col: None,
          fk_li: &[],
        },
        budget,
      )
      .await
      .map_err(store_diag)?;
    let tid = meta.table_id;
    engine.dir.borrow_mut().insert_table(
      auth.tenant_id,
      auth.db_id,
      backing_name.clone(),
      EmbedTable {
        meta,
        identity_col: None,
        policy_li: Vec::new(),
        fk_li: Vec::new(),
      },
    );
    Some(tid)
  } else {
    None
  };

  // `CREATE OR REPLACE VIEW` must reuse the existing row identity, otherwise
  // the old `SYS_META_VIEW` row is left behind as an orphan.
  let reuse_view_id = existing
    .as_ref()
    .map(|entry| entry.meta.view_id)
    .filter(|id| *id != 0)
    .or_else(|| live_view.and_then(|obj| u32::try_from(obj.object_id).ok()));
  let view_id = match reuse_view_id {
    Some(id) if replace || def.materialized => id,
    _ => engine
      .alloc_view_id(auth.tenant_id, auth.db_id, budget)
      .await
      .map_err(store_diag)?,
  };
  let meta = ViewMeta {
    view_id,
    schema_id,
    name: LocalHipStr::from(name.as_str()),
    col_li,
  };
  let entry = ViewEntry {
    meta,
    query_sql: query_sql.clone(),
    materialized: def.materialized,
    backing_table,
  };
  if let Err(err) =
    catalog_store::persist_view_row(&engine.catalog, auth.tenant_id, auth.db_id, &entry, budget)
      .await
  {
    // A materialized view creates its backing table before the view row; clean
    // it up when the view row cannot be persisted.
    if def.materialized {
      let _ = drop_one_table_in(engine, auth, schema_id, &backing_name, budget).await;
    }
    return Err(store_diag(err));
  }
  engine
    .dir
    .borrow_mut()
    .insert_view(auth.tenant_id, auth.db_id, entry);

  if def.materialized && !query_sql.is_empty() {
    exec_refresh_matview(engine, auth, txn, bridge, catalog, &name).await?;
  }
  Ok(())
}

pub(super) async fn exec_refresh_matview(
  engine: &EngineCtx,
  auth: &SessionIdentity,
  txn: Option<Rc<Mutex<SqlTxn>>>,
  bridge: Option<&BridgeCtx<'_>>,
  catalog: &EmbedCatalog,
  name: &str,
) -> PgResult<()> {
  let bypass_rls = bridge.map_or(auth.is_superuser, |bridged| bridged.bypass_rls);
  let entry = engine
    .dir
    .borrow()
    .view(auth.tenant_id, auth.db_id, name)
    .cloned()
    .ok_or_else(|| {
      PgDiag::new(
        SQLSTATE_UNDEFINED_TABLE,
        format!("materialized view \"{name}\" does not exist"),
      )
    })?;
  if !entry.materialized {
    return Err(pg_error(
      "42809",
      format!("\"{name}\" is not a materialized view"),
    ));
  }
  let Some(backing_id) = entry.backing_table else {
    return Ok(());
  };
  let backing_meta = engine
    .dir
    .borrow()
    .table_by_id(auth.tenant_id, auth.db_id, backing_id)
    .map(|e| e.meta.clone())
    .ok_or_else(|| internal("backing table for materialized view is missing"))?;

  let mut row_li: Vec<DataRow> = Vec::new();
  if !entry.query_sql.is_empty()
    && let Some(bridge_ctx) = bridge
  {
    let search_li = effective_search_path(Some(bridge_ctx.guc));
    let path_ref_li: Vec<&str> = search_li.iter().map(String::as_str).collect();
    let bind_ctx = BindContext::new(
      auth.tenant_id,
      auth.db_id,
      auth.db_name.as_str(),
      auth.role_name.as_str(),
    )
    .with_search_path(&path_ref_li);
    let role_ctx = RoleContext {
      role_id: auth.role_id,
      is_superuser: auth.is_superuser,
      bypass_rls,
      scope: auth.scope,
    };
    let sub_plan =
      bind_sql(catalog, bind_ctx, role_ctx, &entry.query_sql).map_err(|err| err.to_diag())?;
    row_li = execute_query_plan(bridge_ctx, &sub_plan, Vec::new(), None, None).await?;
  }

  let Some(txn_rc) = txn else {
    return Err(internal(
      "transaction missing for materialized view refresh",
    ));
  };
  let handle = handle_col(&backing_meta);
  let store = TableStore::new(backing_meta.clone(), handle).map_err(store_diag)?;
  let full_proj = store.full_projection();
  let mut guard = txn_rc.lock().await;
  let old_row_li = store
    .scan(&mut guard, None, None, SCAN_LIMIT, &full_proj)
    .await
    .map_err(store_diag)?;
  for (raw_key, _) in old_row_li {
    let old_h = store.decode_row_handle(&raw_key).map_err(store_diag)?;
    store.delete(&mut guard, &old_h).await.map_err(store_diag)?;
  }
  for (row_idx, row) in row_li.into_iter().enumerate() {
    let mut val_li: Vec<(ColId, OwnedDatum)> = full_proj
      .iter()
      .enumerate()
      .map(|(i, cid)| (*cid, row.get(i).cloned().unwrap_or(OwnedDatum::Null)))
      .collect();
    let key_val = val_li
      .iter()
      .find(|(cid, _)| *cid == handle)
      .map(|(_, v)| v.clone())
      .unwrap_or(OwnedDatum::Int8(row_idx as i64));
    let key = if key_val.is_null() {
      Handle::Int(row_idx as i64)
    } else {
      handle_of(&key_val)
    };
    if let Some((_, first)) = val_li.first_mut()
      && first.is_null()
      && key == Handle::Int(row_idx as i64)
    {
      *first = OwnedDatum::Int8(row_idx as i64);
    }
    store
      .insert(&mut guard, &key, &val_li)
      .map_err(store_diag)?;
  }
  Ok(())
}
