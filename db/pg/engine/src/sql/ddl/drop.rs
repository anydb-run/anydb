//! DROP execution and TRUNCATE re-export.

use anydb_kv::KvClient;

pub(super) use super::storage::exec_truncate;
use super::{
  acl_owner::require_schema_id_owner,
  context::{DdlCtx, PluginDdl, node_id_part_li, resolve_object_schema},
  database_role::require_table_owner,
  extension_drop::drop_extension_scope,
  prelude::*,
  routine::exec_drop_function,
  schema_type::{drop_enum_type, drop_schema},
  storage::{drop_one_table_in, index_gc_range, stage_partition_detach},
};

pub(super) async fn exec_drop<B: KvClient>(
  ctx: &DdlCtx<'_, '_, B>,
  drop: &DropStmt,
  plugin_txn: Option<&Rc<RefCell<PluginTxnState>>>,
) -> PgResult<()> {
  let DdlCtx {
    engine,
    auth,
    arena,
    sql,
    search_li,
    budget,
  } = *ctx;
  let part_li: Vec<Vec<String>> = arena
    .list_slice(drop.name_li)
    .iter()
    .map(|id| node_id_part_li(arena, *id))
    .collect();
  let name_li: Vec<String> = part_li
    .iter()
    .map(|parts| parts.last().cloned().unwrap_or_default())
    .collect();
  match drop.kind {
    DropKind::Table => {
      for (parts, name) in part_li.iter().zip(&name_li) {
        if sysview_relation(name).is_some() {
          return Err(pg_error(
            SQLSTATE_INSUFFICIENT_PRIVILEGE,
            "cannot drop a system or billing view",
          ));
        }
        let resolved = resolve_object_schema(engine, auth, parts, search_li, |schema_id, name| {
          engine
            .dir
            .borrow()
            .table_in(auth.tenant_id, auth.db_id, schema_id, name)
            .is_some()
        });
        let Some((schema_id, table_name)) = resolved else {
          if drop.if_exists {
            continue;
          }
          return Err(pg_error(
            SQLSTATE_UNDEFINED_TABLE,
            format!("table \"{name}\" does not exist"),
          ));
        };
        if let Some(owner) = engine
          .dir
          .borrow()
          .table_in(auth.tenant_id, auth.db_id, schema_id, &table_name)
          .map(|entry| entry.meta.owner)
        {
          require_table_owner(auth, owner, &table_name, "drop table")?;
        }
        // Resolve every descendant by logical table id so children living in
        // another schema are dropped by their exact qualified name.
        let mut child_route_li = Vec::new();
        let mut stack = engine
          .tier2
          .partition_child_li(auth.tenant_id, auth.db_id, &table_name);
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
        // Stage a detached parent snapshot in storage before mutating Tier-2.
        stage_partition_detach(engine, auth, &table_name, budget).await?;
        let _ = drop_one_table_in(engine, auth, schema_id, &table_name, budget).await?;
        for route in child_route_li {
          let child = engine
            .dir
            .borrow()
            .table_by_id(auth.tenant_id, auth.db_id, TableId::new(route.table_id))
            .map(|entry| (entry.meta.schema_id, entry.meta.name.to_string()));
          if let Some((child_schema, child_name)) = child {
            let _ = drop_one_table_in(engine, auth, child_schema, &child_name, budget).await?;
          }
        }
        engine
          .tier2
          .drop_partition_scheme(auth.tenant_id, auth.db_id, &table_name);
        engine
          .tier2
          .detach_partition_child_parent(auth.tenant_id, auth.db_id, &table_name);
      }
    }
    DropKind::Index => {
      // B-tree indexes are driven by `DdlExecutor` through the reverse online
      // states, which removes the descriptor row and queues its GC range in
      // the same catalog transaction. GIN and HNSW indexes live only in the
      // Tier-2 extension, so they keep the extension snapshot path below.
      let mut plain_drop_li: Vec<(TableMeta, Vec<IndexId>)> = Vec::new();
      let mut found_name_li: Vec<String> = Vec::new();
      // Descriptors that exist only in the legacy Tier-2 extension payload and
      // have no `TableMeta::index_li` row yet.
      let mut ext_only_drop_li: Vec<(String, u64, bool)> = Vec::new();
      // GIN/HNSW descriptors already removed by `executor.drop_index`, whose
      // in-memory state still needs eviction without a duplicate GC task.
      let mut tier2_evict_li: Vec<(String, u64, bool)> = Vec::new();
      {
        let dir = engine.dir.borrow();
        let table_name_li: Vec<String> = dir
          .table_li(auth.tenant_id, auth.db_id)
          .map(|(name, _)| name.to_owned())
          .collect();
        for tname in &table_name_li {
          let Some(embed) = dir.table(auth.tenant_id, auth.db_id, tname) else {
            continue;
          };
          let mut index_id_li = Vec::new();
          for index in &embed.meta.index_li {
            if name_li
              .iter()
              .any(|name| name.eq_ignore_ascii_case(index.name.as_str()))
            {
              index_id_li.push(index.index_id);
              found_name_li.push(index.name.as_str().to_ascii_lowercase());
              // GIN and HNSW definitions also live in the Tier-2 registry, so
              // the descriptor drop must evict that runtime state too.
              if !index.is_btree() {
                tier2_evict_li.push((
                  index.name.as_str().to_owned(),
                  embed.meta.table_id.get(),
                  matches!(index.kind, IndexKind::Gin { .. }),
                ));
              }
            }
          }
          if !index_id_li.is_empty() {
            require_table_owner(
              auth,
              embed.meta.owner,
              embed.meta.name.as_str(),
              "drop index",
            )?;
            plain_drop_li.push((embed.meta.clone(), index_id_li));
          }
        }
        let owned_table_id_li: Vec<u64> = dir
          .table_li(auth.tenant_id, auth.db_id)
          .map(|(_, table)| table.meta.table_id.get())
          .collect();
        for idx_name in &name_li {
          if found_name_li
            .iter()
            .any(|name| name.eq_ignore_ascii_case(idx_name))
          {
            continue;
          }
          // Extension indexes live only in Tier-2 state. Locate the owner
          // first; both storage and registry are updated after the scan.
          if let Some(gin_tid) = engine
            .tier2
            .gin_table_of_name(idx_name, |tid| owned_table_id_li.contains(&tid))
          {
            if let Some(tbl) = dir.table_by_id(auth.tenant_id, auth.db_id, TableId::new(gin_tid)) {
              require_table_owner(auth, tbl.meta.owner, tbl.meta.name.as_str(), "drop index")?;
            }
            ext_only_drop_li.push((idx_name.clone(), gin_tid, true));
            found_name_li.push(idx_name.to_ascii_lowercase());
          } else if let Some(hnsw_tid) = engine
            .tier2
            .hnsw_table_of_name(idx_name, |tid| owned_table_id_li.contains(&tid))
          {
            if let Some(tbl) = dir.table_by_id(auth.tenant_id, auth.db_id, TableId::new(hnsw_tid)) {
              require_table_owner(auth, tbl.meta.owner, tbl.meta.name.as_str(), "drop index")?;
            }
            ext_only_drop_li.push((idx_name.clone(), hnsw_tid, false));
            found_name_li.push(idx_name.to_ascii_lowercase());
          }
        }
      }
      if !drop.if_exists {
        for idx_name in &name_li {
          if !found_name_li
            .iter()
            .any(|name| name.eq_ignore_ascii_case(idx_name))
          {
            return Err(pg_error(
              SQLSTATE_UNDEFINED_TABLE,
              format!("index \"{idx_name}\" does not exist"),
            ));
          }
        }
      }
      if !plain_drop_li.is_empty() {
        let executor = engine
          .ddl_executor()
          .map_err(|err| pg_error(err.sqlstate(), err.to_string()))?;
        let abort_source = AbortSource::new();
        let abort = abort_source.token();
        let call = DdlCall {
          budget,
          abort: &abort,
        };
        for (mut meta, index_id_li) in plain_drop_li {
          for index_id in index_id_li {
            let report = executor
              .drop_index(&meta, index_id, call)
              .await
              .map_err(|err| pg_error(err.sqlstate(), err.to_string()))?;
            meta = report.meta;
          }
          engine.evict_table_store(&meta);
          if let Some(embed) = engine.dir.borrow_mut().table_mut_in(
            auth.tenant_id,
            auth.db_id,
            meta.schema_id,
            meta.name.as_str(),
          ) {
            embed.meta = meta;
          }
        }
      }
      // Evict the in-memory state of GIN/HNSW descriptors that the executor
      // already removed. Their index range is already queued by `drop_index`,
      // so this must not persist a second GC task.
      let owned_table_id_li: Vec<u64> = engine
        .dir
        .borrow()
        .table_li(auth.tenant_id, auth.db_id)
        .map(|(_, table)| table.meta.table_id.get())
        .collect();
      for (idx_name, _, is_gin) in &tier2_evict_li {
        let owned = |tid: u64| owned_table_id_li.contains(&tid);
        if *is_gin {
          let _ = engine.tier2.drop_gin_by_name(idx_name, owned);
        } else {
          let _ = engine.tier2.drop_hnsw_by_name(idx_name, owned);
        }
      }
      // Remove the dropped definitions from the legacy extension payload too.
      // The descriptor drop already queued their index range, so this writes
      // the snapshot without a second GC task.
      let mut plain_tid_li: Vec<u64> = Vec::new();
      for (_, tid, _) in &tier2_evict_li {
        if !plain_tid_li.contains(tid) {
          plain_tid_li.push(*tid);
        }
      }
      for tid in plain_tid_li {
        let meta = engine
          .dir
          .borrow()
          .table_by_id(auth.tenant_id, auth.db_id, TableId::new(tid))
          .map(|embed| embed.meta.clone());
        let Some(meta) = meta else {
          continue;
        };
        let gin_li = engine.tier2.gin_snapshot_li_for_table(tid);
        let hnsw_li = engine.tier2.hnsw_snapshot_li_for_table(tid);
        engine
          .persist_table_index_ext(&meta, &gin_li, &hnsw_li, budget)
          .await
          .map_err(store_diag)?;
      }
      // Commit each legacy extension snapshot with the index ranges it
      // orphaned, then evict those Tier-2 registry entries.
      let mut ext_tid_li: Vec<u64> = Vec::new();
      for (_, tid, _) in &ext_only_drop_li {
        if !ext_tid_li.contains(tid) {
          ext_tid_li.push(*tid);
        }
      }
      for tid in ext_tid_li {
        let meta = engine
          .dir
          .borrow()
          .table_by_id(auth.tenant_id, auth.db_id, TableId::new(tid))
          .map(|embed| embed.meta.clone());
        let Some(meta) = meta else {
          continue;
        };
        let drop_name_li: Vec<&str> = ext_only_drop_li
          .iter()
          .filter(|(_, owner, _)| *owner == tid)
          .map(|(name, ..)| name.as_str())
          .collect();
        let gin_all = engine.tier2.gin_snapshot_li_for_table(tid);
        let hnsw_all = engine.tier2.hnsw_snapshot_li_for_table(tid);
        let mut range_li = Vec::new();
        for gin in &gin_all {
          if drop_name_li
            .iter()
            .any(|name| gin.index_name.eq_ignore_ascii_case(name))
            && let Ok(index_id) = i64::try_from(gin.index_id)
            && let Some(pair) = index_gc_range(meta.phys_table_id, meta.scope_id, index_id)
          {
            range_li.push(pair);
          }
        }
        for hnsw in &hnsw_all {
          if drop_name_li
            .iter()
            .any(|name| hnsw.index_name.eq_ignore_ascii_case(name))
            && let Ok(index_id) = i64::try_from(hnsw.index_id)
            && let Some(pair) = index_gc_range(meta.phys_table_id, meta.scope_id, index_id)
          {
            range_li.push(pair);
          }
        }
        let gin_li: Vec<_> = gin_all
          .into_iter()
          .filter(|item| {
            !drop_name_li
              .iter()
              .any(|name| item.index_name.eq_ignore_ascii_case(name))
          })
          .collect();
        let hnsw_li: Vec<_> = hnsw_all
          .into_iter()
          .filter(|item| {
            !drop_name_li
              .iter()
              .any(|name| item.index_name.eq_ignore_ascii_case(name))
          })
          .collect();
        if range_li.is_empty() {
          engine
            .persist_table_index_ext(&meta, &gin_li, &hnsw_li, budget)
            .await
            .map_err(store_diag)?;
        } else {
          let task_id = engine.tso.tso().await.map_err(store_diag)?;
          let task = GcTask::new(
            task_id,
            auth.tenant_id.get(),
            0,
            meta.phys_table_id,
            meta.scope_id.map(|scope| scope.get()),
            range_li,
          );
          engine
            .persist_table_index_ext_and_gc(&meta, &gin_li, &hnsw_li, vec![task], budget)
            .await
            .map_err(store_diag)?;
        }
      }
      for (idx_name, _, is_gin) in &ext_only_drop_li {
        let owned = |tid: u64| owned_table_id_li.contains(&tid);
        if *is_gin {
          let _ = engine.tier2.drop_gin_by_name(idx_name, owned);
        } else {
          let _ = engine.tier2.drop_hnsw_by_name(idx_name, owned);
        }
      }
    }
    DropKind::View | DropKind::MaterializedView => {
      for (parts, name) in part_li.iter().zip(&name_li) {
        let resolved = resolve_object_schema(engine, auth, parts, search_li, |schema_id, name| {
          engine
            .dir
            .borrow()
            .view_in(auth.tenant_id, auth.db_id, schema_id, name)
            .is_some()
        });
        let Some((schema_id, view_name)) = resolved else {
          if drop.if_exists {
            continue;
          }
          return Err(pg_error(
            SQLSTATE_UNDEFINED_TABLE,
            format!("view \"{name}\" does not exist"),
          ));
        };
        let entry = engine
          .dir
          .borrow()
          .view_in(auth.tenant_id, auth.db_id, schema_id, &view_name)
          .cloned();
        match entry {
          Some(entry) => {
            require_schema_id_owner(engine, auth, schema_id, &view_name)?;
            if let Some(backing_id) = entry.backing_table {
              let backing_owner = engine
                .dir
                .borrow()
                .table_by_id(auth.tenant_id, auth.db_id, backing_id)
                .map(|e| (e.meta.owner, e.meta.name.to_string()));
              if let Some((owner, bname)) = backing_owner {
                require_table_owner(auth, owner, &bname, "drop materialized view")?;
              }
            }
            // Delete the catalog row before mutating the directory.
            catalog_store::delete_view_row(
              &engine.catalog,
              auth.tenant_id,
              auth.db_id,
              schema_id,
              entry.meta.view_id,
              budget,
            )
            .await
            .map_err(store_diag)?;
            engine
              .dir
              .borrow_mut()
              .drop_view_in(auth.tenant_id, auth.db_id, schema_id, &view_name);
            if let Some(backing_id) = entry.backing_table {
              let backing = engine
                .dir
                .borrow()
                .table_by_id(auth.tenant_id, auth.db_id, backing_id)
                .map(|e| (e.meta.schema_id, e.meta.name.as_str().to_owned()));
              if let Some((b_schema_id, bname)) = backing {
                let _ = drop_one_table_in(engine, auth, b_schema_id, &bname, budget).await?;
              }
            }
          }
          None if !drop.if_exists => {
            return Err(pg_error(
              SQLSTATE_UNDEFINED_TABLE,
              format!("view \"{name}\" does not exist"),
            ));
          }
          None => {}
        }
      }
    }
    DropKind::Sequence => {
      for (parts, name) in part_li.iter().zip(&name_li) {
        let resolved = resolve_object_schema(engine, auth, parts, search_li, |schema_id, name| {
          engine
            .dir
            .borrow()
            .sequence_in(auth.tenant_id, auth.db_id, schema_id, name)
            .is_some()
        });
        let Some((schema_id, seq_name)) = resolved else {
          if drop.if_exists {
            continue;
          }
          return Err(pg_error(
            SQLSTATE_UNDEFINED_TABLE,
            format!("sequence \"{name}\" does not exist"),
          ));
        };
        let entry = engine
          .dir
          .borrow()
          .sequence_in(auth.tenant_id, auth.db_id, schema_id, &seq_name)
          .cloned();
        if let Some(entry) = entry {
          require_schema_id_owner(engine, auth, schema_id, &seq_name)?;
          catalog_store::delete_sequence_row(
            &engine.catalog,
            auth.tenant_id,
            auth.db_id,
            schema_id,
            entry.meta.pg_oid.get(),
            budget,
          )
          .await
          .map_err(store_diag)?;
          engine.dir.borrow_mut().drop_sequence_in(
            auth.tenant_id,
            auth.db_id,
            schema_id,
            &seq_name,
          );
        }
      }
    }
    DropKind::Schema => {
      for name in &name_li {
        drop_schema(engine, auth, name, drop, plugin_txn, budget).await?;
      }
    }
    DropKind::Type | DropKind::Domain => {
      for (parts, name) in part_li.iter().zip(&name_li) {
        drop_enum_type(ctx, parts, name, drop).await?;
      }
    }
    DropKind::Publication => {
      for name in name_li {
        let entry = engine
          .dir
          .borrow()
          .publication_li(auth.tenant_id, auth.db_id)
          .find(|entry| entry.name == name)
          .cloned();
        if let Some(entry) = entry {
          catalog_store::delete_publication_row(
            &engine.catalog,
            auth.tenant_id,
            auth.db_id,
            entry.pg_oid,
            budget,
          )
          .await
          .map_err(store_diag)?;
          engine
            .dir
            .borrow_mut()
            .drop_publication(auth.tenant_id, auth.db_id, &name);
        }
      }
    }
    DropKind::Subscription => {
      for name in name_li {
        let entry = engine
          .dir
          .borrow()
          .subscription_li(auth.tenant_id, auth.db_id)
          .find(|entry| entry.name == name)
          .cloned();
        if let Some(entry) = entry {
          catalog_store::delete_subscription_row(
            &engine.catalog,
            auth.tenant_id,
            auth.db_id,
            entry.pg_oid,
            budget,
          )
          .await
          .map_err(store_diag)?;
          engine.stop_subscription(auth.tenant_id, auth.db_id, &name);
          engine
            .dir
            .borrow_mut()
            .drop_subscription(auth.tenant_id, auth.db_id, &name);
        }
      }
    }
    DropKind::Policy => {
      if name_li.len() < 2 {
        return Err(pg_error(
          SQLSTATE_SYNTAX_ERROR,
          "DROP POLICY requires a policy name and table name",
        ));
      }
      let pol_name = &name_li[0];
      let tbl_name = &name_li[1];
      let target = engine
        .dir
        .borrow()
        .table(auth.tenant_id, auth.db_id, tbl_name)
        .map(|embed| (embed.meta.table_id.get(), embed.meta.schema_id));
      if let Some((tid, schema_id)) = target {
        let pid = engine.tier2.policy_id_of(tid, pol_name);
        if let Some(pid) = pid {
          catalog_store::delete_policy_row(
            &engine.catalog,
            auth.tenant_id,
            auth.db_id,
            schema_id,
            pid,
            budget,
          )
          .await
          .map_err(store_diag)?;
        }
        if let Some(embed) = engine
          .dir
          .borrow_mut()
          .table_mut(auth.tenant_id, auth.db_id, tbl_name)
        {
          embed
            .policy_li
            .retain(|p| !p.name.as_str().eq_ignore_ascii_case(pol_name));
        }
        if let Some(pid) = engine.tier2.take_policy_id(tid, pol_name) {
          engine.tier2.drop_policy(tid, Some(pid));
        }
      }
    }
    DropKind::Trigger => {
      if name_li.len() < 2 {
        return Err(pg_error(
          SQLSTATE_SYNTAX_ERROR,
          "DROP TRIGGER requires a trigger name and table name",
        ));
      }
      let trig_name = &name_li[0];
      let tbl_name = &name_li[1];
      let target = engine
        .dir
        .borrow()
        .table(auth.tenant_id, auth.db_id, tbl_name)
        .map(|embed| (embed.meta.table_id.get(), embed.meta.schema_id));
      match target {
        Some((tid, schema_id)) => {
          let trig_id = engine
            .tier2
            .trigger_li_for_table(tid)
            .into_iter()
            .find(|(_, meta)| meta.name.as_str().eq_ignore_ascii_case(trig_name))
            .map(|(id, _)| id);
          if trig_id.is_none() && !drop.if_exists {
            return Err(pg_error(
              SQLSTATE_UNDEFINED_OBJECT,
              format!("trigger \"{trig_name}\" for table \"{tbl_name}\" does not exist"),
            ));
          }
          if let Some(trig_id) = trig_id {
            catalog_store::delete_trigger_row(
              &engine.catalog,
              auth.tenant_id,
              auth.db_id,
              schema_id,
              trig_id,
              budget,
            )
            .await
            .map_err(store_diag)?;
            engine.tier2.drop_trigger(tid, trig_name);
            let _ = engine.tier2.take_trigger_id(tid, trig_name);
          }
        }
        None if !drop.if_exists => {
          return Err(pg_error(
            SQLSTATE_UNDEFINED_TABLE,
            format!("relation \"{tbl_name}\" does not exist"),
          ));
        }
        None => {}
      }
    }
    DropKind::Function => {
      exec_drop_function(
        PluginDdl {
          engine,
          auth,
          txn: plugin_txn,
          budget,
        },
        arena,
        drop,
        sql,
      )
      .await?;
    }
    DropKind::Extension => {
      // Validate every target against this database's own installation before
      // deleting any catalog row.
      if !drop.if_exists {
        let schema_id_li: Vec<SchemaId> = engine
          .dir
          .borrow()
          .schema_li(auth.tenant_id, auth.db_id)
          .map(|schema| schema.schema_id)
          .collect();
        for name in &name_li {
          let local = engine
            .plugin_host
            .is_ext_installed(auth.tenant_id, auth.db_id, name);
          let mut live = false;
          if !local {
            for schema_id in &schema_id_li {
              let found = catalog_store::live_extension_name_li(
                &engine.catalog,
                auth.tenant_id,
                auth.db_id,
                *schema_id,
                budget,
              )
              .await
              .map_err(store_diag)?
              .iter()
              .any(|ext| ext.eq_ignore_ascii_case(name));
              if found {
                live = true;
                break;
              }
            }
          }
          if !local && !live {
            return Err(pg_error(
              SQLSTATE_UNDEFINED_OBJECT,
              format!("extension \"{name}\" does not exist"),
            ));
          }
        }
      }
      let cascade = matches!(drop.behavior, Some(DropBehavior::Cascade));
      for name in &name_li {
        drop_extension_scope(engine, auth, plugin_txn, name, cascade, budget).await?;
      }
    }
    other => {
      return Err(pg_error(
        SQLSTATE_FEATURE_NOT_SUPPORTED,
        format!("DROP {other:?} is not supported"),
      ));
    }
  }
  Ok(())
}
