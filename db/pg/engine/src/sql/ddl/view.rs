//! View and materialized view DDL.

use anydb_base::{DatabaseId, LeaseOwnerId};
use anydb_ddl::{MatViewHost, refresh_concurrently, refresh_full, validate_concurrent};
use anydb_spi_kv::KvStore;
use anydb_spi_tenant::CapMask;

use super::{
  acl_object::{effective_obj_owner, require_schema_create_acl},
  acl_owner_to::{persist_non_table_owner, require_object_owner},
  context::{node_list_part_li, resolve_create_schema},
  matview_host::EmbedMatViewHost,
  parse_util::collect_ident_list,
  prelude::*,
  storage::{drop_one_table_in, rebind_ext_after_truncate},
};
use crate::{
  catalog_store::codec::decode_view_entry,
  engine::{ObjAclKind, OrgId, RoleId},
};

mod staging;

use staging::{StagingTarget, build_matview, populate_staging_rows};

pub(super) struct CreateViewReq<'a, B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static> {
  pub(super) engine: &'a EngineCtx<B, P>,
  pub(super) auth: &'a SessionIdentity,
  pub(super) bypass_rls: bool,
  pub(super) bridge: Option<&'a BridgeCtx<'a, B, P>>,
  pub(super) catalog: &'a EmbedCatalog,
  pub(super) arena: &'a AstArena<'a>,
  pub(super) def: &'a ViewDef,
  pub(super) sql: &'a str,
  pub(super) search_li: &'a [String],
  pub(super) budget: TimeoutBudget,
}

pub(super) async fn exec_create_view<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static>(
  args: CreateViewReq<'_, B, P>,
) -> PgResult<()> {
  let CreateViewReq {
    engine,
    auth,
    bypass_rls,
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
  let org_id = OrgId::new(auth.tenant_id.get());
  let db_id = DatabaseId::new(auth.db_id.get());
  let existing = engine
    .catalog
    .dir
    .borrow()
    .view_in(org_id, db_id, schema_id, &name)
    .cloned();
  // Query live storage before authorization so stale local caches cannot
  // bypass owner checks or misroute replacement into `require_schema_create_acl`.
  let live_view = engine
    .catalog
    .kv
    .get_meta_object_by_name(MetaKind::View, (org_id, db_id, schema_id), &name, budget)
    .await
    .map_err(store_diag)?;
  let live_entry = live_view
    .as_ref()
    .map(decode_view_entry)
    .transpose()
    .map_err(store_diag)?;
  let is_existing = existing.is_some() || live_entry.is_some();
  let existing_entry = existing.as_ref().or(live_entry.as_ref());
  if replace
    && !def.materialized
    && let Some(prev) = existing_entry
  {
    if prev.materialized {
      return Err(pg_error(
        SQLSTATE_WRONG_OBJECT_TYPE,
        format!("\"{name}\" is not a view"),
      ));
    }
    let owner = match catalog_store::get_obj_owner(
      &engine.catalog.kv,
      org_id,
      db_id,
      ObjAclKind::View,
      u64::from(prev.meta.view_id),
      budget,
    )
    .await
    .map_err(store_diag)?
    {
      Some(persisted) => persisted,
      None => effective_obj_owner(
        engine,
        org_id,
        db_id,
        ObjAclKind::View,
        u64::from(prev.meta.view_id),
        schema_id,
      )
      .unwrap_or(RoleId::new(0)),
    };
    require_object_owner(auth, owner, &name)?;
  } else {
    require_schema_create_acl(engine, auth, schema_id, budget).await?;
  }
  let backing_name = format!("__mv_{name}");
  let backing_exists = def.materialized
    && engine
      .catalog
      .dir
      .borrow()
      .table_in(org_id, db_id, schema_id, &backing_name)
      .is_some();
  if def.materialized {
    if is_existing || backing_exists {
      if def.if_not_exists {
        return Ok(());
      }
      return Err(pg_error(
        "42P07",
        format!("relation \"{name}\" already exists"),
      ));
    }
  } else if !replace && is_existing {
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
      OrgId::new(auth.tenant_id.get()),
      DatabaseId::new(auth.db_id.get()),
      auth.db_name.as_ref(),
      auth.principal_name.as_ref(),
    )
    .with_search_path(&path_ref_li);
    let role_ctx = RoleContext {
      role_id: RoleId::new(auth.principal_id.get()),
      is_superuser: auth.is_superuser,
      bypass_rls,
      cap_mask: if auth.is_superuser {
        CapMask::ALL
      } else {
        CapMask::from_raw(0)
      },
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
      .create_table_with_budget(
        OrgId::new(auth.tenant_id.get()),
        DatabaseId::new(auth.db_id.get()),
        CreateTableSpec {
          schema_id,
          name: backing_name.clone(),
          column_li: col_meta_li,
          constraint_li: Vec::new(),
          index_li: Vec::new(),
          owner: RoleId::new(auth.principal_id.get()),
          temporary: false,
          unlogged: false,
        },
        budget,
      )
      .await
      .map_err(store_diag)?;
    let tid = meta.table_id;
    engine.catalog.dir.borrow_mut().insert_table(
      OrgId::new(auth.tenant_id.get()),
      DatabaseId::new(auth.db_id.get()),
      backing_name.clone(),
      EmbedTable {
        meta,
        identity_col: None,
        temp_owner: None,
        policy_li: Vec::new(),
        fk_li: Vec::new(),
        fk_conindid_li: Vec::new(),
      },
    );
    Some(tid)
  } else {
    None
  };

  // `CREATE OR REPLACE VIEW` must reuse the existing row identity, otherwise
  // the old `SYS_META_VIEW` row is left behind as an orphan.
  let reuse_view_id = existing_entry
    .map(|entry| entry.meta.view_id)
    .filter(|id| *id != 0);
  let view_id = match reuse_view_id {
    Some(id) if replace || def.materialized => id,
    _ => engine
      .alloc_view_id(
        OrgId::new(auth.tenant_id.get()),
        DatabaseId::new(auth.db_id.get()),
        budget,
      )
      .await
      .map_err(store_diag)?,
  };
  let with_data = def.with_data.unwrap_or(true);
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
    populated: !def.materialized || (with_data && query_sql.is_empty()),
    refresh_epoch: 0,
    refresh_fence: None,
  };
  if let Err(err) = catalog_store::persist_view_row(
    &engine.catalog.kv,
    OrgId::new(auth.tenant_id.get()),
    DatabaseId::new(auth.db_id.get()),
    &entry,
    budget,
  )
  .await
  {
    // A materialized view creates its backing table before the view row; clean
    // it up when the view row cannot be persisted.
    if def.materialized {
      let _ = drop_one_table_in(engine, auth, schema_id, &backing_name, budget).await;
    }
    return Err(engine_diag(err));
  }
  engine.catalog.dir.borrow_mut().insert_view(
    OrgId::new(auth.tenant_id.get()),
    DatabaseId::new(auth.db_id.get()),
    entry,
  );
  if !is_existing {
    persist_non_table_owner(
      engine,
      auth,
      ObjAclKind::View,
      u64::from(view_id),
      RoleId::new(auth.principal_id.get()),
      budget,
    )
    .await?;
  }

  if def.materialized && with_data && !query_sql.is_empty() {
    exec_refresh_matview(RefreshMatViewReq {
      engine,
      auth,
      bridge,
      catalog,
      schema_id,
      name: &name,
      concurrently: false,
      with_data: true,
      budget,
    })
    .await?;
  }
  Ok(())
}

pub(super) struct RefreshMatViewReq<'a, B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static> {
  pub(super) engine: &'a EngineCtx<B, P>,
  pub(super) auth: &'a SessionIdentity,
  pub(super) bridge: Option<&'a BridgeCtx<'a, B, P>>,
  pub(super) catalog: &'a EmbedCatalog,
  pub(super) schema_id: SchemaId,
  pub(super) name: &'a str,
  pub(super) concurrently: bool,
  pub(super) with_data: bool,
  pub(super) budget: TimeoutBudget,
}

pub(super) async fn exec_refresh_matview<
  B: KvStore + Clone + 'static,
  P: TenantPlaneSpi + 'static,
>(
  req: RefreshMatViewReq<'_, B, P>,
) -> PgResult<()> {
  let RefreshMatViewReq {
    engine,
    auth,
    bridge,
    catalog,
    schema_id,
    name,
    concurrently,
    with_data,
    budget,
  } = req;
  if concurrently && !with_data {
    return Err(pg_error(
      SQLSTATE_FEATURE_NOT_SUPPORTED,
      "CONCURRENTLY and WITH NO DATA options cannot be used together",
    ));
  }
  let bypass_rls = bridge.map_or(auth.is_superuser, |bridged| bridged.bypass_rls);
  let entry = engine
    .catalog
    .dir
    .borrow()
    .view_in(
      OrgId::new(auth.tenant_id.get()),
      DatabaseId::new(auth.db_id.get()),
      schema_id,
      name,
    )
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
  let mut backing_meta = engine
    .catalog
    .dir
    .borrow()
    .table_by_id(
      OrgId::new(auth.tenant_id.get()),
      DatabaseId::new(auth.db_id.get()),
      backing_id,
    )
    .map(|e| e.meta.clone())
    .ok_or_else(|| internal("backing table for materialized view is missing"))?;

  if !auth.is_superuser && !auth.is_system {
    let org_id = OrgId::new(auth.tenant_id.get());
    let db_id = DatabaseId::new(auth.db_id.get());
    let view_owner = match effective_obj_owner(
      engine,
      org_id,
      db_id,
      ObjAclKind::View,
      u64::from(entry.meta.view_id),
      entry.meta.schema_id,
    ) {
      Some(id) => id,
      None => backing_meta.owner,
    };
    super::acl_check::require_owner_or_inherited(
      engine,
      auth,
      view_owner,
      "materialized view",
      name,
      budget,
    )
    .await?;
    super::acl_check::require_owner_or_inherited(
      engine,
      auth,
      backing_meta.owner,
      "materialized view",
      name,
      budget,
    )
    .await?;
  }

  if !with_data {
    // A WITH NO DATA refresh also swaps the physical table and clears the
    // refresh fence, so it must claim that fence first. An active concurrent
    // refresh then rejects this statement instead of being overwritten.
    let fence_token = engine.store.tso.tso().await.map_err(store_diag)?;
    let owner_id = LeaseOwnerId::new(engine.node_owner_raw());
    let fence = catalog_store::ViewRefreshFence {
      org_id: OrgId::new(auth.tenant_id.get()),
      db_id: DatabaseId::new(auth.db_id.get()),
      schema_id: entry.meta.schema_id,
      view_id: entry.meta.view_id,
      expected_epoch: entry.refresh_epoch,
      owner_id,
      fence_token,
    };
    let Some(claimed) = catalog_store::claim_view_refresh(&engine.catalog.kv, fence, budget)
      .await
      .map_err(store_diag)?
    else {
      return Err(pg_error(
        SQLSTATE_T_R_SERIALIZATION_FAILURE,
        "materialized view refresh epoch changed",
      ));
    };
    engine.catalog.dir.borrow_mut().insert_view(
      OrgId::new(auth.tenant_id.get()),
      DatabaseId::new(auth.db_id.get()),
      claimed,
    );
    let old_meta = backing_meta.clone();
    let executor = engine
      .ddl_executor()
      .map_err(|err| pg_error(err.sqlstate(), err.to_string()))?;
    let outcome = match executor.truncate_table(&backing_meta, budget).await {
      Ok(outcome) => outcome,
      Err(err) => {
        if let Err(abort) =
          catalog_store::abort_view_refresh(&engine.catalog.kv, fence, false, budget).await
        {
          log::warn!("failed to release matview refresh fence: {abort}");
        }
        return Err(pg_error(err.sqlstate(), err.to_string()));
      }
    };
    engine
      .delete_table_storage_usage(&old_meta, auth, outcome.commit_ts, budget)
      .await
      .map_err(store_diag)?;
    backing_meta.table_version = outcome.table_version;
    if let Some(new_phys) = outcome.new_phys_table_id {
      backing_meta.phys_table_id = new_phys;
    }
    engine.catalog.kv.cache().remove(TableKey::new(
      OrgId::new(auth.tenant_id.get()),
      DatabaseId::new(auth.db_id.get()),
      backing_meta.schema_id,
      backing_meta.table_id,
    ));
    engine
      .catalog
      .table_store
      .borrow_mut()
      .remove(&backing_meta.table_id);
    engine.catalog.auto_id.0.invalidate_table(
      auth.tenant_id.get(),
      auth.db_id.get(),
      backing_meta.table_id.get(),
    );
    // Tier-2 GIN/HNSW indexes are keyed by the physical table, so the swap
    // must rebind them to the fresh physical id even though no rows remain.
    rebind_ext_after_truncate(engine, auth, &backing_meta)?;

    let finish_res = catalog_store::finish_view_refresh(
      &engine.catalog.kv,
      &engine.store.keyspace,
      fence,
      false,
      Vec::new(),
      budget,
    )
    .await;
    let next_entry = match finish_res {
      Ok(Some((next_entry, ..))) => next_entry,
      Ok(None) => {
        // The lease was lost after truncation committed; report the fence
        // conflict and let the new owner decide the visible view state.
        if let Err(abort) =
          catalog_store::abort_view_refresh(&engine.catalog.kv, fence, true, budget).await
        {
          log::warn!("failed to release matview refresh fence: {abort}");
        }
        return Err(pg_error(
          SQLSTATE_T_R_SERIALIZATION_FAILURE,
          "materialized view refresh epoch changed",
        ));
      }
      Err(err) => {
        if let Err(abort) =
          catalog_store::abort_view_refresh(&engine.catalog.kv, fence, true, budget).await
        {
          log::warn!("failed to release matview refresh fence: {abort}");
        }
        return Err(engine_diag(err));
      }
    };
    let mut dir = engine.catalog.dir.borrow_mut();
    if let Some(slot) = dir.table_mut_in(
      OrgId::new(auth.tenant_id.get()),
      DatabaseId::new(auth.db_id.get()),
      backing_meta.schema_id,
      backing_meta.name.as_str(),
    ) {
      slot.meta = backing_meta;
    }
    dir.insert_view(
      OrgId::new(auth.tenant_id.get()),
      DatabaseId::new(auth.db_id.get()),
      next_entry,
    );
    return Ok(());
  }

  let mut matview = build_matview(&entry, &backing_meta);
  if concurrently {
    validate_concurrent(&matview).map_err(|err| pg_error(err.sqlstate(), err.to_string()))?;
  }

  let mut row_li: Vec<DataRow> = Vec::new();
  if !entry.query_sql.is_empty()
    && let Some(bridge_ctx) = bridge
  {
    let search_li = effective_search_path(Some(bridge_ctx.guc));
    let path_ref_li: Vec<&str> = search_li.iter().map(String::as_str).collect();
    let bind_ctx = BindContext::new(
      OrgId::new(auth.tenant_id.get()),
      DatabaseId::new(auth.db_id.get()),
      auth.db_name.as_ref(),
      auth.principal_name.as_ref(),
    )
    .with_search_path(&path_ref_li);
    let role_ctx = RoleContext {
      role_id: RoleId::new(auth.principal_id.get()),
      is_superuser: auth.is_superuser,
      bypass_rls,
      cap_mask: if auth.is_superuser {
        CapMask::ALL
      } else {
        CapMask::from_raw(0)
      },
    };
    let sub_plan =
      bind_sql(catalog, bind_ctx, role_ctx, &entry.query_sql).map_err(|err| err.to_diag())?;
    row_li = execute_query_plan(bridge_ctx, &sub_plan, Vec::new(), None, None).await?;
  }

  let now_ms = tso_physical_ms(engine.store.tso.tso().await.map_err(store_diag)?);
  let staging_phys_table_id = engine
    .reserve_database_phys_table_id(
      OrgId::new(auth.tenant_id.get()),
      DatabaseId::new(auth.db_id.get()),
      now_ms,
      budget,
    )
    .await
    .map_err(store_diag)?;
  let unique_index_id = matview
    .concurrent_index()
    .and_then(|u| u64::try_from(u.index_id).ok().map(IndexId::new));
  // A full refresh bypasses `begin_refresh`, so claim the fence here before
  // the swap can run. The swap then verifies this exact token atomically with
  // the descriptor update.
  let full_fence = if concurrently {
    None
  } else {
    let fence_token = engine.store.tso.tso().await.map_err(store_diag)?;
    let owner_id = LeaseOwnerId::new(engine.node_owner_raw());
    let fence = catalog_store::ViewRefreshFence {
      org_id: OrgId::new(auth.tenant_id.get()),
      db_id: DatabaseId::new(auth.db_id.get()),
      schema_id: entry.meta.schema_id,
      view_id: entry.meta.view_id,
      expected_epoch: entry.refresh_epoch,
      owner_id,
      fence_token,
    };
    let Some(claimed) = catalog_store::claim_view_refresh(&engine.catalog.kv, fence, budget)
      .await
      .map_err(store_diag)?
    else {
      return Err(pg_error(
        SQLSTATE_T_R_SERIALIZATION_FAILURE,
        "materialized view refresh epoch changed",
      ));
    };
    engine.catalog.dir.borrow_mut().insert_view(
      OrgId::new(auth.tenant_id.get()),
      DatabaseId::new(auth.db_id.get()),
      claimed,
    );
    Some(fence)
  };
  let mut host = EmbedMatViewHost::new(
    engine,
    &entry,
    backing_meta.clone(),
    unique_index_id,
    full_fence,
    auth,
  );

  if let Err(err) = populate_staging_rows(
    engine,
    auth,
    &backing_meta,
    StagingTarget {
      phys_table_id: staging_phys_table_id,
      fence: full_fence.as_ref(),
    },
    row_li,
    budget,
  )
  .await
  {
    if let Some(fence) = full_fence
      && let Err(abort) =
        catalog_store::abort_view_refresh(&engine.catalog.kv, fence, false, budget).await
    {
      log::warn!("failed to release matview refresh fence: {abort}");
    }
    let _ = host.enqueue_destroy(staging_phys_table_id, budget).await;
    return Err(err);
  }

  if concurrently {
    refresh_concurrently(&mut host, &mut matview, staging_phys_table_id, budget)
      .await
      .map_err(|err| pg_error(err.sqlstate(), err.to_string()))?;
  } else {
    if let Err(err) = refresh_full(&mut host, &mut matview, staging_phys_table_id, budget).await {
      if let Some(fence) = full_fence
        && let Err(abort) =
          catalog_store::abort_view_refresh(&engine.catalog.kv, fence, false, budget).await
      {
        log::warn!("failed to release matview refresh fence: {abort}");
      }
      // The swap never committed, so the staging table is still invisible.
      let _ = host.enqueue_destroy(staging_phys_table_id, budget).await;
      return Err(pg_error(err.sqlstate(), err.to_string()));
    }
    // A staged Tier-2 index was written under the staging physical id; rebind
    // it to the now-visible id.
    let updated_meta = host.backing_meta().clone();
    rebind_ext_after_truncate(engine, auth, &updated_meta)?;
    if let Some(slot) = engine.catalog.dir.borrow_mut().table_mut_in(
      OrgId::new(auth.tenant_id.get()),
      DatabaseId::new(auth.db_id.get()),
      updated_meta.schema_id,
      updated_meta.name.as_str(),
    ) {
      slot.meta = updated_meta;
    }
  }
  Ok(())
}
