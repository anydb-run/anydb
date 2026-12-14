//! DROP execution and TRUNCATE re-export.

use anydb_kv::KvClient;

pub(super) use super::storage::exec_truncate;
use super::{
  acl_object::effective_obj_owner,
  acl_owner_to::require_object_owner,
  context::{DdlCtx, PluginDdl, node_id_part_li, resolve_object_schema},
  database_role::{exec_drop_tenant, require_table_owner, require_tenant_admin},
  extension_drop::drop_extension_scope,
  prelude::*,
  routine::exec_drop_function,
  schema_type::{drop_enum_type, drop_schema},
  storage::{drop_one_table_in, remove_sequence_watermark, stage_partition_detach},
};
use crate::engine::ObjAclKind;

/// Resolves the table named by one `DROP POLICY` / `DROP TRIGGER` statement.
///
/// The schema qualifier and the session search path both take part, so a
/// same-named relation in another schema never receives the drop.
fn resolve_dropped_table<B: KvClient>(
  engine: &EngineCtx<B>,
  auth: &SessionIdentity,
  table_parts: &[String],
  search_li: &[String],
) -> Option<(u64, SchemaId, RoleId, String)> {
  resolve_object_schema(engine, auth, table_parts, search_li, |schema_id, name| {
    engine
      .catalog
      .dir
      .borrow()
      .table_in(auth.tenant_id, auth.db_id, schema_id, name)
      .is_some()
  })
  .and_then(|(schema_id, table_name)| {
    engine
      .catalog
      .dir
      .borrow()
      .table_in(auth.tenant_id, auth.db_id, schema_id, &table_name)
      .map(|embed| {
        (
          embed.meta.table_id.get(),
          schema_id,
          embed.meta.owner,
          table_name,
        )
      })
  })
}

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
    temp_owner: _,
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
            .catalog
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
          .catalog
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
            .catalog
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
      // `TableMeta::index_li` is the single source of truth for every index
      // family, so all drops run through the reverse online states of
      // `DdlExecutor`, which removes the descriptor row and queues its GC
      // range in the same catalog transaction.
      let mut plain_drop_li: Vec<(TableMeta, Vec<IndexId>)> = Vec::new();
      // GIN/HNSW descriptors removed by `executor.drop_index` still need their
      // Tier-2 runtime state evicted; the executor already queued their range.
      let mut tier2_evict_li: Vec<(String, bool)> = Vec::new();
      {
        let dir = engine.catalog.dir.borrow();
        let mut target_index_set: HashSet<IndexId> = HashSet::default();
        for (parts, idx_name) in part_li.iter().zip(&name_li) {
          // A qualified name restricts the lookup to that schema. An
          // unqualified name follows `search_path`, so two schemas holding a
          // same-named table can no longer shadow each other.
          let schema_id_li: Vec<SchemaId> = if parts.len() >= 2 {
            let schema_name = parts
              .get(parts.len() - 2)
              .map(String::as_str)
              .unwrap_or_default();
            dir
              .schema(auth.tenant_id, auth.db_id, schema_name)
              .map(|schema| schema.schema_id)
              .into_iter()
              .collect()
          } else {
            search_li
              .iter()
              .filter_map(|entry| {
                let candidate = if entry == "$user" {
                  auth.role_name.as_str()
                } else {
                  entry.as_str()
                };
                dir
                  .schema(auth.tenant_id, auth.db_id, candidate)
                  .map(|schema| schema.schema_id)
              })
              .collect()
          };
          // Follow the `search_path` order and stop at the first schema that
          // holds a matching index, so a same-named index in a later schema
          // cannot shadow the intended target.
          let mut found = false;
          for schema_id in &schema_id_li {
            let anchor = dir.table_li(auth.tenant_id, auth.db_id).find(|(_, embed)| {
              embed.meta.schema_id == *schema_id
                && embed
                  .meta
                  .index_li
                  .iter()
                  .any(|index| index.name.as_str().eq_ignore_ascii_case(idx_name))
            });
            let Some((_, anchor)) = anchor else {
              continue;
            };
            for index in &anchor.meta.index_li {
              if index.name.as_str().eq_ignore_ascii_case(idx_name) {
                target_index_set.insert(index.index_id);
              }
            }
            found = true;
            break;
          }
          if !found && !drop.if_exists {
            return Err(pg_error(
              SQLSTATE_UNDEFINED_TABLE,
              format!("index \"{}\" does not exist", parts.join(".")),
            ));
          }
        }
        // Every partition child stores a remapped copy of the parent index and
        // shares its index id, so one logical drop removes all copies even when
        // the children live in another schema.
        for (_, embed) in dir.table_li(auth.tenant_id, auth.db_id) {
          let mut index_id_li = Vec::new();
          for index in &embed.meta.index_li {
            if target_index_set.contains(&index.index_id) {
              index_id_li.push(index.index_id);
              if !index.is_btree() {
                tier2_evict_li.push((
                  index.name.as_str().to_owned(),
                  matches!(index.kind, IndexKind::Gin { .. }),
                ));
              }
            }
          }
          if index_id_li.is_empty() {
            continue;
          }
          require_table_owner(
            auth,
            embed.meta.owner,
            embed.meta.name.as_str(),
            "drop index",
          )?;
          plain_drop_li.push((embed.meta.clone(), index_id_li));
        }
      }
      let target_table_id_li: Vec<u64> = plain_drop_li
        .iter()
        .map(|(meta, _)| meta.table_id.get())
        .collect();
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
            let report = match executor.drop_index(&meta, index_id, call).await {
              Ok(report) => report,
              Err(err) => {
                // The executor may have persisted an intermediate reverse state
                // before failing, so the resident descriptor version is stale.
                engine.mark_db_stale(auth.tenant_id, auth.db_id, 0, None);
                if let Err(reload) = engine
                  .ensure_db_loaded(auth.tenant_id, auth.db_id, budget)
                  .await
                {
                  log::warn!("failed to reload database after DROP INDEX failure: {reload}");
                }
                return Err(pg_error(err.sqlstate(), err.to_string()));
              }
            };
            meta = report.meta;
          }
          engine.evict_table_store(&meta);
          if let Some(embed) = engine.catalog.dir.borrow_mut().table_mut_in(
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
      for (idx_name, is_gin) in &tier2_evict_li {
        let owned = |tid: u64| target_table_id_li.contains(&tid);
        if *is_gin {
          let _removed: Option<u64> = engine.tier2.drop_gin_by_name(idx_name, owned);
        } else {
          let _removed: bool = engine.tier2.drop_hnsw_by_name(idx_name, owned);
        }
      }
    }
    DropKind::View | DropKind::MaterializedView => {
      for (parts, name) in part_li.iter().zip(&name_li) {
        let resolved = resolve_object_schema(engine, auth, parts, search_li, |schema_id, name| {
          engine
            .catalog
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
          .catalog
          .dir
          .borrow()
          .view_in(auth.tenant_id, auth.db_id, schema_id, &view_name)
          .cloned();
        match entry {
          Some(entry) => {
            let view_owner = effective_obj_owner(
              engine,
              auth.tenant_id,
              auth.db_id,
              ObjAclKind::View,
              u64::from(entry.meta.view_id),
              schema_id,
            )
            .ok_or_else(|| {
              PgDiag::new(
                "3F000",
                format!("schema of object \"{view_name}\" does not exist"),
              )
            })?;
            require_object_owner(auth, view_owner, &view_name)?;
            if let Some(backing_id) = entry.backing_table {
              let backing_owner = engine
                .catalog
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
              &engine.catalog.kv,
              auth.tenant_id,
              auth.db_id,
              schema_id,
              entry.meta.view_id,
              budget,
            )
            .await
            .map_err(store_diag)?;
            engine.catalog.dir.borrow_mut().drop_view_in(
              auth.tenant_id,
              auth.db_id,
              schema_id,
              &view_name,
            );
            let obj_id = u64::from(entry.meta.view_id);
            let _ = catalog_store::delete_obj_acl(
              &engine.catalog.kv,
              auth.tenant_id,
              auth.db_id,
              ObjAclKind::View,
              obj_id,
              budget,
            )
            .await;
            let _ = catalog_store::delete_obj_owner(
              &engine.catalog.kv,
              auth.tenant_id,
              auth.db_id,
              ObjAclKind::View,
              obj_id,
              budget,
            )
            .await;
            {
              let mut acl = engine.catalog.acl.borrow_mut();
              acl.drop_obj_acl(auth.tenant_id, auth.db_id, ObjAclKind::View, obj_id);
              acl.drop_obj_owner(auth.tenant_id, auth.db_id, ObjAclKind::View, obj_id);
            }
            if let Some(backing_id) = entry.backing_table {
              let backing = engine
                .catalog
                .dir
                .borrow()
                .table_by_id(auth.tenant_id, auth.db_id, backing_id)
                .map(|e| (e.meta.schema_id, e.meta.name.as_str().to_owned()));
              if let Some((b_schema_id, bname)) = backing {
                let _ = drop_one_table_in(engine, auth, b_schema_id, &bname, budget).await?;
              }
            }
            engine.bump_catalog_epoch(auth.tenant_id, auth.db_id, None);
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
            .catalog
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
          .catalog
          .dir
          .borrow()
          .sequence_in(auth.tenant_id, auth.db_id, schema_id, &seq_name)
          .cloned();
        if let Some(entry) = entry {
          let seq_oid = u64::from(entry.meta.pg_oid.get());
          let seq_owner = effective_obj_owner(
            engine,
            auth.tenant_id,
            auth.db_id,
            ObjAclKind::Sequence,
            seq_oid,
            schema_id,
          )
          .ok_or_else(|| {
            PgDiag::new(
              "3F000",
              format!("schema of object \"{seq_name}\" does not exist"),
            )
          })?;
          require_object_owner(auth, seq_owner, &seq_name)?;
          // An owned sequence backs a column default or identity. Dropping it
          // without `CASCADE` would leave a dangling dependency, so PostgreSQL
          // rejects the statement with `2BP01`.
          if entry.owned_by.is_some() && !matches!(drop.behavior, Some(DropBehavior::Cascade)) {
            return Err(pg_error(
              "2BP01",
              format!("cannot drop sequence {seq_name} because other objects depend on it"),
            ));
          }
          // Resolve the allocation key before the metadata disappears; the
          // durable watermark must be dropped in the same operation or the
          // `SYS_AUTOID` row leaks for the rest of the database lifetime.
          let (seq_key, _) = engine
            .sequence_auto_key(
              auth.tenant_id,
              auth.db_id,
              schema_id,
              &seq_name,
              entry.meta.pg_oid,
            )
            .map_err(engine_diag)?;
          catalog_store::delete_sequence_row(
            &engine.catalog.kv,
            auth.tenant_id,
            auth.db_id,
            schema_id,
            entry.meta.pg_oid.get(),
            budget,
          )
          .await
          .map_err(engine_diag)?;
          engine.catalog.dir.borrow_mut().drop_sequence_in(
            auth.tenant_id,
            auth.db_id,
            schema_id,
            &seq_name,
          );
          engine.catalog.sequence.borrow_mut().invalidate_seq(
            auth.tenant_id,
            auth.db_id,
            schema_id,
            &seq_name,
          );
          remove_sequence_watermark(engine, seq_key, budget).await?;
          let _ = catalog_store::delete_obj_acl(
            &engine.catalog.kv,
            auth.tenant_id,
            auth.db_id,
            ObjAclKind::Sequence,
            seq_oid,
            budget,
          )
          .await;
          let _ = catalog_store::delete_obj_owner(
            &engine.catalog.kv,
            auth.tenant_id,
            auth.db_id,
            ObjAclKind::Sequence,
            seq_oid,
            budget,
          )
          .await;
          {
            let mut acl = engine.catalog.acl.borrow_mut();
            acl.drop_obj_acl(auth.tenant_id, auth.db_id, ObjAclKind::Sequence, seq_oid);
            acl.drop_obj_owner(auth.tenant_id, auth.db_id, ObjAclKind::Sequence, seq_oid);
          }
          engine.bump_catalog_epoch(auth.tenant_id, auth.db_id, None);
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
      require_tenant_admin(auth, "drop publication")?;
      for name in name_li {
        let entry = engine
          .catalog
          .dir
          .borrow()
          .publication_li(auth.tenant_id, auth.db_id)
          .find(|entry| entry.name == name)
          .cloned();
        if let Some(entry) = entry {
          catalog_store::delete_publication_row(
            &engine.catalog.kv,
            auth.tenant_id,
            auth.db_id,
            entry.pg_oid,
            budget,
          )
          .await
          .map_err(store_diag)?;
          engine
            .catalog
            .dir
            .borrow_mut()
            .drop_publication(auth.tenant_id, auth.db_id, &name);
        }
      }
    }
    DropKind::Subscription => {
      require_tenant_admin(auth, "drop subscription")?;
      for name in name_li {
        let entry = engine
          .catalog
          .dir
          .borrow()
          .subscription_li(auth.tenant_id, auth.db_id)
          .find(|entry| entry.name == name)
          .cloned();
        if let Some(entry) = entry {
          catalog_store::delete_subscription_row(
            &engine.catalog.kv,
            auth.tenant_id,
            auth.db_id,
            entry.pg_oid,
            budget,
          )
          .await
          .map_err(store_diag)?;
          engine.stop_subscription(auth.tenant_id, auth.db_id, &name);
          engine
            .catalog
            .dir
            .borrow_mut()
            .drop_subscription(auth.tenant_id, auth.db_id, &name);
        }
      }
    }
    DropKind::Policy => {
      if part_li.len() < 2 {
        return Err(pg_error(
          SQLSTATE_SYNTAX_ERROR,
          "DROP POLICY requires a policy name and table name",
        ));
      }
      let pol_name = &name_li[0];
      let target = resolve_dropped_table(engine, auth, &part_li[1], search_li);
      match target {
        Some((tid, schema_id, owner, table_name)) => {
          require_table_owner(auth, owner, &table_name, "drop policy")?;
          if let Some(pid) = engine.tier2.policy_id_of(tid, pol_name) {
            catalog_store::delete_policy_row(
              &engine.catalog.kv,
              auth.tenant_id,
              auth.db_id,
              schema_id,
              pid,
              budget,
            )
            .await
            .map_err(store_diag)?;
          }
          if let Some(embed) = engine.catalog.dir.borrow_mut().table_mut_in(
            auth.tenant_id,
            auth.db_id,
            schema_id,
            &table_name,
          ) {
            embed
              .policy_li
              .retain(|p| !p.name.as_str().eq_ignore_ascii_case(pol_name));
          }
          if let Some(pid) = engine.tier2.take_policy_id(tid, pol_name) {
            engine.tier2.drop_policy(tid, Some(pid));
          }
        }
        None if !drop.if_exists => {
          return Err(pg_error(
            SQLSTATE_UNDEFINED_TABLE,
            format!("relation \"{}\" does not exist", name_li[1]),
          ));
        }
        None => {}
      }
    }
    DropKind::Trigger => {
      if part_li.len() < 2 {
        return Err(pg_error(
          SQLSTATE_SYNTAX_ERROR,
          "DROP TRIGGER requires a trigger name and table name",
        ));
      }
      let trig_name = &name_li[0];
      let target = resolve_dropped_table(engine, auth, &part_li[1], search_li);
      match target {
        Some((tid, schema_id, owner, table_name)) => {
          require_table_owner(auth, owner, &table_name, "drop trigger")?;
          let trig_id = engine
            .tier2
            .trigger_li_for_table(tid)
            .into_iter()
            .find(|(_, meta)| meta.name.as_str().eq_ignore_ascii_case(trig_name))
            .map(|(id, _)| id);
          if trig_id.is_none() && !drop.if_exists {
            return Err(pg_error(
              SQLSTATE_UNDEFINED_OBJECT,
              format!("trigger \"{trig_name}\" for table \"{table_name}\" does not exist"),
            ));
          }
          if let Some(trig_id) = trig_id {
            catalog_store::delete_trigger_row(
              &engine.catalog.kv,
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
            format!("relation \"{}\" does not exist", name_li[1]),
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
        search_li,
      )
      .await?;
    }
    DropKind::Extension => {
      // Validate every target against this database's own installation before
      // deleting any catalog row.
      if !drop.if_exists {
        let schema_id_li: Vec<SchemaId> = engine
          .catalog
          .dir
          .borrow()
          .schema_li(auth.tenant_id, auth.db_id)
          .map(|schema| schema.schema_id)
          .collect();
        for name in &name_li {
          let local = engine
            .plugin
            .host
            .is_ext_installed(auth.tenant_id, auth.db_id, name);
          let mut live = false;
          if !local {
            for schema_id in &schema_id_li {
              let found = catalog_store::live_extension_name_li(
                &engine.catalog.kv,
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
    DropKind::Tenant => {
      exec_drop_tenant(engine, auth, arena, drop, budget).await?;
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
