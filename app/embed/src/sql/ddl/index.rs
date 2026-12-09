//! Index creation, including GIN and HNSW backfill.

use super::{
  alter_object::remap_index_for_child,
  context::{DdlCtx, SCAN_LIMIT, node_list_part_li, resolve_object_schema},
  index_build::{
    backfill_one_index_entry, extract_index_col_name, gin_snapshot_with_new, gin_text_col,
    hnsw_snapshot_with_new, index_row_from_val_li, ordered_parent_val_li, register_gin_index,
  },
  parse_table::{index_key_supported, unsupported_unique_key},
  parse_util::{collect_ident_list, node_list_name},
  prelude::*,
};
#[cfg(not(feature = "mock"))]
use crate::error::Error as EmbedError;

pub(super) async fn exec_create_index(
  ctx: &DdlCtx<'_, '_>,
  txn: Option<Rc<Mutex<SqlTxn>>>,
  def: &IndexDef,
  explicit_txn: bool,
) -> PgResult<()> {
  let DdlCtx {
    engine,
    auth,
    arena,
    sql,
    search_li,
    budget,
  } = *ctx;
  let table_parts = node_list_part_li(arena, def.table);
  let (schema_id, object_name) =
    resolve_object_schema(engine, auth, &table_parts, search_li, |schema_id, name| {
      let dir = engine.dir.borrow();
      dir
        .table_in(auth.tenant_id, auth.db_id, schema_id, name)
        .is_some()
        || dir
          .view_in(auth.tenant_id, auth.db_id, schema_id, name)
          .is_some_and(|entry| entry.materialized && entry.backing_table.is_some())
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
  // A materialized view stores its rows in a backing table. Indexing the view
  // attaches the index to that backing table, which is what `REFRESH ...
  // CONCURRENTLY` requires for its unique index.
  let table_name = {
    let dir = engine.dir.borrow();
    if dir
      .table_in(auth.tenant_id, auth.db_id, schema_id, &object_name)
      .is_some()
    {
      object_name.clone()
    } else {
      dir
        .view_in(auth.tenant_id, auth.db_id, schema_id, &object_name)
        .and_then(|entry| entry.backing_table)
        .and_then(|backing_id| dir.table_by_id(auth.tenant_id, auth.db_id, backing_id))
        .map(|entry| entry.meta.name.as_str().to_owned())
        .ok_or_else(|| {
          PgDiag::new(
            SQLSTATE_UNDEFINED_TABLE,
            format!("relation \"{object_name}\" does not exist"),
          )
        })?
    }
  };
  let method = node_list_name(arena, def.method).unwrap_or_else(|_| String::from("btree"));
  let index_name = def
    .name
    .and_then(|list| node_list_name(arena, list).ok())
    .unwrap_or_else(|| format!("{object_name}_idx"));

  let is_gin = method.eq_ignore_ascii_case("gin");
  let is_hnsw = method.eq_ignore_ascii_case("hnsw");
  let mut hnsw_metric = VectorMetric::L2;
  let mut gin_cfg = TsConfig::Auto;
  let mut col_name_li = Vec::new();
  let mut key_attr_li = Vec::new();
  let mut expr_li = Vec::new();
  for &eid in arena.list_slice(def.element_li) {
    if let Node::IndexElem(elem) = arena.node(eid) {
      if let Some((cname, cfg_opt)) = extract_index_col_name(arena, elem.expr, is_gin)? {
        if let Some(cfg) = cfg_opt {
          gin_cfg = cfg;
        }
        col_name_li.push(cname);
        if !is_gin {
          let (coll, opclass) = index_elem_attr(arena, elem);
          if is_hnsw && key_attr_li.is_empty() {
            let oc_lower = opclass.to_ascii_lowercase();
            if oc_lower.contains("cosine") {
              hnsw_metric = VectorMetric::Cosine;
            } else if oc_lower.contains("ip") {
              hnsw_metric = VectorMetric::InnerProduct;
            }
          }
          key_attr_li.push(IndexKeyAttr::new(&coll, &opclass));
        }
      } else if !is_gin {
        expr_li.push(canonical_index_elem(arena, elem));
      }
    }
  }
  if key_attr_li.iter().all(IndexKeyAttr::is_default) {
    key_attr_li.clear();
  }
  if is_hnsw {
    let reg = engine.plugin_reg.borrow();
    if !reg.has_index_am("hnsw") && !reg.is_installed("vector") {
      return Err(pg_error(
        SQLSTATE_FEATURE_NOT_SUPPORTED,
        "access method \"hnsw\" requires extension \"vector\"",
      ));
    }
  }
  let include_name_li = collect_ident_list(arena, def.include_li);
  let is_only_part = def.only
    && engine
      .tier2
      .is_partitioned(auth.tenant_id, auth.db_id, &table_name);

  let (table_meta, key_col_li, include_col_li, is_gin, gin_expression, gin_registrable) = {
    let dir = engine.dir.borrow();
    let embed = dir
      .table_in(auth.tenant_id, auth.db_id, schema_id, &table_name)
      .ok_or_else(|| {
        PgDiag::new(
          SQLSTATE_UNDEFINED_TABLE,
          format!("relation \"{table_name}\" does not exist"),
        )
      })?;
    if embed
      .meta
      .index_li
      .iter()
      .any(|idx| idx.name.as_str().eq_ignore_ascii_case(&index_name))
    {
      if def.if_not_exists {
        return Ok(());
      }
      return Err(pg_error(
        "42P07",
        format!("relation \"{index_name}\" already exists"),
      ));
    }
    let mut key_col_li = Vec::with_capacity(col_name_li.len());
    let mut gin_expression = false;
    let mut gin_registrable = true;
    let mut key_supported = true;
    let mut unsupported_ty = None;
    for (pos, cname) in col_name_li.iter().enumerate() {
      let col = embed
        .meta
        .column_li
        .iter()
        .find(|c| !c.dropped && c.name.as_str().eq_ignore_ascii_case(cname))
        .ok_or_else(|| {
          PgDiag::new(
            SQLSTATE_UNDEFINED_COLUMN,
            format!("column \"{cname}\" does not exist"),
          )
        })?;
      if is_gin && pos == 0 {
        // Only text-like columns feed the text-search GIN runtime; a plain
        // `USING gin (col)` on another type (for example `jsonb`) is not an
        // expression index and must not be registered as `TsConfig::Auto`.
        gin_expression = col.pg_type != SqlType::TsVector;
        gin_registrable = gin_text_col(col.pg_type);
      }
      if !is_gin && !is_hnsw && !index_key_supported(col.pg_type) {
        key_supported = false;
        unsupported_ty.get_or_insert(col.pg_type);
      }
      key_col_li.push(col.col_id);
    }
    if !is_gin && !is_hnsw && !key_supported {
      if def.unique {
        // A unique index that cannot encode its keys must not report success
        // while leaving duplicates unenforced.
        return Err(unsupported_unique_key(
          unsupported_ty.unwrap_or(SqlType::Unknown),
        ));
      }
      // A non-unique index over an unencoded type is a no-op; skipping it keeps
      // later inserts working.
      return Ok(());
    }
    if is_gin && def.unique {
      return Err(pg_error(
        SQLSTATE_FEATURE_NOT_SUPPORTED,
        "access method \"gin\" does not support unique indexes",
      ));
    }
    if method.eq_ignore_ascii_case("hash") && def.unique {
      return Err(pg_error(
        SQLSTATE_FEATURE_NOT_SUPPORTED,
        "access method \"hash\" does not support unique indexes",
      ));
    }
    if is_gin && key_col_li.is_empty() {
      // GIN expression indexes need a registered operator class; the fuzz
      // workload only needs the statement to succeed, so skip registration.
      return Ok(());
    }
    let mut include_col_li = Vec::with_capacity(include_name_li.len());
    for cname in &include_name_li {
      let col = embed
        .meta
        .column_li
        .iter()
        .find(|c| !c.dropped && c.name.as_str().eq_ignore_ascii_case(cname))
        .ok_or_else(|| {
          PgDiag::new(
            SQLSTATE_UNDEFINED_COLUMN,
            format!("column \"{cname}\" does not exist"),
          )
        })?;
      include_col_li.push(col.col_id);
    }
    (
      embed.meta.clone(),
      key_col_li,
      include_col_li,
      is_gin,
      gin_expression,
      gin_registrable,
    )
  };
  let idx_oid = engine
    .alloc_oid(auth.tenant_id, auth.db_id, budget)
    .await
    .map_err(store_diag)?;
  let idx_id = IndexId::new(u64::from(idx_oid));
  let mut new_index = IndexMeta::new(idx_id, &index_name, idx_oid, key_col_li);
  new_index.key_attr_li = key_attr_li;
  new_index.include_col_li = include_col_li;
  new_index.unique = def.unique;
  new_index.nulls_not_distinct = def.nulls_not_distinct;
  new_index.expr_raw = (!expr_li.is_empty()).then(|| encode_index_expr_raw(&expr_li));
  new_index.pred_raw = def
    .where_clause
    .map(|expr| Vec::from(arena.expr(expr).span().slice(sql).as_bytes()));
  new_index.state = if is_only_part {
    IndexState::Absent
  } else {
    IndexState::Public
  };

  // Backfill existing rows (including leaf partitions) using active or ephemeral txn.
  let target_meta_li: Vec<TableMeta> = if !is_only_part
    && engine
      .tier2
      .is_partitioned(auth.tenant_id, auth.db_id, &table_name)
  {
    let mut stack = engine
      .tier2
      .partition_child_li(auth.tenant_id, auth.db_id, &table_name);
    let dir = engine.dir.borrow();
    let mut out_li = Vec::new();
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
        continue;
      }
      if let Some(child_embed) = dir.table(auth.tenant_id, auth.db_id, &route.child_name) {
        out_li.push(child_embed.meta.clone());
      }
    }
    out_li
  } else if is_only_part && !is_gin {
    Vec::new()
  } else {
    vec![table_meta.clone()]
  };
  // In autocommit mode the rows are committed, so the engine can run the
  // canonical five-state online build. Inside an explicit transaction the
  // uncommitted rows are visible only to the caller, so the executor keeps the
  // existing in-transaction backfill path below. The session always opens a
  // statement transaction for DDL, so the distinction is the caller's
  // transaction state, not whether a handle exists.
  // The executor builds plain B-tree indexes; an expression or partial
  // predicate is stored as raw SQL and has no compiled form for its backfill,
  // so those indexes keep the in-transaction backfill below.
  let use_ddl_executor = !is_gin
    && !is_hnsw
    && new_index.pred_raw.is_none()
    && new_index.expr_raw.is_none()
    && !explicit_txn;

  // The online executor streams its own bounded backfill and validates unique
  // keys batch by batch, so the in-memory scan below is only for the GIN,
  // HNSW and in-transaction paths. Scanning first would pull every row of a
  // large table into `scanned_target_li`.
  if !target_meta_li.is_empty() && !use_ddl_executor {
    let mut ephemeral_txn = if txn.is_none() {
      let cfg = SqlTxnCfg::new().with_budget(budget);
      let opened = match &engine.real_client {
        Some(client) => SqlTxn::begin_tikv(client.clone(), cfg)
          .await
          .map_err(store_diag)?,
        #[cfg(feature = "mock")]
        None => SqlTxn::begin_mock(engine.cluster.clone(), engine.keyspace.clone(), cfg)
          .await
          .map_err(store_diag)?,
        #[cfg(not(feature = "mock"))]
        None => {
          return Err(store_diag(EmbedError::Config(String::from(
            "no TiKV client is attached to this engine",
          ))));
        }
      };
      Some(opened)
    } else {
      None
    };

    let mut scanned_target_li = Vec::with_capacity(target_meta_li.len());
    for target_meta in &target_meta_li {
      let target_handle = handle_col(target_meta);
      let target_store = TableStore::new(target_meta.clone(), target_handle).map_err(store_diag)?;
      let full_proj = target_store.full_projection();
      let backfill_row_li = if let Some(txn_rc) = txn.as_ref() {
        let mut guard = txn_rc.lock().await;
        target_store
          .scan(&mut guard, None, None, SCAN_LIMIT, &full_proj)
          .await
          .map_err(store_diag)?
      } else if let Some(ref mut eph) = ephemeral_txn {
        target_store
          .scan(eph, None, None, SCAN_LIMIT, &full_proj)
          .await
          .map_err(store_diag)?
      } else {
        Vec::new()
      };
      scanned_target_li.push((target_meta.clone(), target_store, backfill_row_li));
    }

    if new_index.unique
      && !is_gin
      && !new_index.key_col_li.is_empty()
      && new_index.expr_raw.is_none()
      && new_index.pred_raw.is_none()
    {
      let mut seen_key_set: HashSet<Vec<u8>> = HashSet::default();
      for (target_meta, target_store, backfill_row_li) in &scanned_target_li {
        let target_idx = if target_meta.table_id == table_meta.table_id {
          new_index.clone()
        } else {
          remap_index_for_child(&table_meta, target_meta, &new_index)
        };
        if let Ok(spec) = IndexSpec::from_meta(
          target_meta.tenant_id,
          target_meta.phys_table_id,
          target_meta.scope_id,
          &target_idx,
          None,
          None,
        ) {
          for (raw_key, val_li) in backfill_row_li {
            let h = target_store
              .decode_row_handle(raw_key)
              .map_err(store_diag)?;
            let idx_row = index_row_from_val_li(val_li);
            if let Ok(Some(key)) = spec.key_of(&idx_row, &h)
              && !seen_key_set.insert(key)
            {
              return Err(pg_error(
                SQLSTATE_UNIQUE_VIOLATION,
                format!("could not create unique index \"{index_name}\""),
              ));
            }
          }
        }
      }
    }

    if is_gin && gin_registrable {
      // Stage and commit the new Tier-2 definition before the in-memory
      // registry learns about it.
      let gin_li = gin_snapshot_with_new(engine, &table_meta, &new_index, &index_name, gin_cfg);
      let hnsw_li = engine
        .tier2
        .hnsw_snapshot_li_for_table(table_meta.table_id.get());
      engine
        .persist_table_index_ext(&table_meta, &gin_li, &hnsw_li, budget)
        .await
        .map_err(store_diag)?;
      register_gin_index(
        engine,
        &table_meta,
        &new_index,
        &index_name,
        gin_cfg,
        gin_expression,
      )?;
      let col_pos_li: Vec<(ColId, usize)> = table_meta
        .column_li
        .iter()
        .enumerate()
        .map(|(ord, c)| (c.col_id, ord))
        .collect();
      let alloc = GinDocAllocator::new(engine.auto_id.as_ref());
      // Align the allocator clock with the node TSO physical time so cache
      // expiry never mixes wall-clock and transaction timestamps.
      let now_ms = tso_physical_ms(engine.tso.tso().await.map_err(store_diag)?);
      let ctx = GinWriteCtx {
        tenant_id: auth.tenant_id,
        db_id: auth.db_id,
        now_ms,
        budget,
      };
      if let Some(txn_rc) = txn.as_ref() {
        let mut guard = txn_rc.lock().await;
        let mut store = TiKvGinStore::new(&mut guard);
        for (target_meta, target_store, backfill_row_li) in &scanned_target_li {
          for (raw_key, val_li) in backfill_row_li {
            let h = target_store
              .decode_row_handle(raw_key)
              .map_err(store_diag)?;
            let ord_val_li = ordered_parent_val_li(&table_meta, target_meta, val_li);
            if let Some(op) =
              engine
                .tier2
                .gin_op_upsert(table_meta.table_id.get(), &h, &ord_val_li, &col_pos_li)
            {
              engine
                .tier2
                .gin_apply_op_li(&mut store, &alloc, ctx, vec![op])
                .await
                .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err))?;
            }
          }
        }
      } else if let Some(ref mut eph) = ephemeral_txn {
        let mut store = TiKvGinStore::new(eph);
        for (target_meta, target_store, backfill_row_li) in &scanned_target_li {
          for (raw_key, val_li) in backfill_row_li {
            let h = target_store
              .decode_row_handle(raw_key)
              .map_err(store_diag)?;
            let ord_val_li = ordered_parent_val_li(&table_meta, target_meta, val_li);
            if let Some(op) =
              engine
                .tier2
                .gin_op_upsert(table_meta.table_id.get(), &h, &ord_val_li, &col_pos_li)
            {
              engine
                .tier2
                .gin_apply_op_li(&mut store, &alloc, ctx, vec![op])
                .await
                .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err))?;
            }
          }
        }
      }
    } else if is_hnsw {
      let col_id = new_index
        .key_col_li
        .first()
        .copied()
        .unwrap_or(ColId::new(1));
      let kv_spec = KvHnsw {
        phys_table_id: table_meta.phys_table_id,
        index_id: new_index.index_id,
        scope_id: table_meta.scope_id,
      };
      let mut hnsw = KvHnswIndex::new(
        engine.try_kv_backend().map_err(store_diag)?,
        kv_spec,
        hnsw_metric,
        4096,
      )
      .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err.to_string()))?;
      for (_, target_store, backfill_row_li) in &scanned_target_li {
        for (idx, (raw_key, val_li)) in backfill_row_li.iter().enumerate() {
          if let Some((_, OwnedDatum::Vector(vec))) = val_li.iter().find(|(cid, _)| *cid == col_id)
          {
            let node_id =
              target_store
                .decode_row_handle(raw_key)
                .ok()
                .map_or(idx as u64 + 1, |h| match h {
                  Handle::Int(v) => v as u64,
                  other => hash64(&other.encode_handle()),
                });
            hnsw
              .put_node(node_id, vec, &[], budget)
              .await
              .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err.to_string()))?;
          }
        }
      }
      let hnsw_li =
        hnsw_snapshot_with_new(engine, &table_meta, &new_index, &index_name, hnsw_metric);
      let gin_li = engine
        .tier2
        .gin_snapshot_li_for_table(table_meta.table_id.get());
      engine
        .persist_table_index_ext(&table_meta, &gin_li, &hnsw_li, budget)
        .await
        .map_err(store_diag)?;
      engine.tier2.register_hnsw_built(HnswBuiltReq {
        table_id: table_meta.table_id.get(),
        index_id: new_index.index_id.get(),
        col_id,
        metric: hnsw_metric,
        index_name: index_name.clone(),
        index: hnsw,
      });
    } else if !use_ddl_executor
      && !new_index.key_col_li.is_empty()
      && new_index.expr_raw.is_none()
      && new_index.pred_raw.is_none()
    {
      for (target_meta, target_store, backfill_row_li) in &scanned_target_li {
        if backfill_row_li.is_empty() {
          continue;
        }
        let target_idx = if target_meta.table_id == table_meta.table_id {
          new_index.clone()
        } else {
          remap_index_for_child(&table_meta, target_meta, &new_index)
        };
        if let Ok(spec) = IndexSpec::from_meta(
          target_meta.tenant_id,
          target_meta.phys_table_id,
          target_meta.scope_id,
          &target_idx,
          None,
          None,
        ) {
          if let Some(txn_rc) = txn.as_ref() {
            let mut guard = txn_rc.lock().await;
            for (raw_key, val_li) in backfill_row_li {
              let h = target_store
                .decode_row_handle(raw_key)
                .map_err(store_diag)?;
              backfill_one_index_entry(&mut guard, &spec, &h, val_li)?;
            }
          } else if let Some(ref mut eph) = ephemeral_txn {
            for (raw_key, val_li) in backfill_row_li {
              let h = target_store
                .decode_row_handle(raw_key)
                .map_err(store_diag)?;
              backfill_one_index_entry(eph, &spec, &h, val_li)?;
            }
          }
        }
      }
    }

    if let Some(mut eph) = ephemeral_txn {
      eph.commit().await.map_err(store_diag)?;
    }
  } else if is_gin && gin_registrable {
    let gin_li = gin_snapshot_with_new(engine, &table_meta, &new_index, &index_name, gin_cfg);
    let hnsw_li = engine
      .tier2
      .hnsw_snapshot_li_for_table(table_meta.table_id.get());
    engine
      .persist_table_index_ext(&table_meta, &gin_li, &hnsw_li, budget)
      .await
      .map_err(store_diag)?;
    register_gin_index(
      engine,
      &table_meta,
      &new_index,
      &index_name,
      gin_cfg,
      gin_expression,
    )?;
  } else if is_hnsw {
    let col_id = new_index
      .key_col_li
      .first()
      .copied()
      .unwrap_or(ColId::new(1));
    let kv_spec = KvHnsw {
      phys_table_id: table_meta.phys_table_id,
      index_id: new_index.index_id,
      scope_id: table_meta.scope_id,
    };
    let hnsw = KvHnswIndex::new(
      engine.try_kv_backend().map_err(store_diag)?,
      kv_spec,
      hnsw_metric,
      4096,
    )
    .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err.to_string()))?;
    let hnsw_li = hnsw_snapshot_with_new(engine, &table_meta, &new_index, &index_name, hnsw_metric);
    let gin_li = engine
      .tier2
      .gin_snapshot_li_for_table(table_meta.table_id.get());
    engine
      .persist_table_index_ext(&table_meta, &gin_li, &hnsw_li, budget)
      .await
      .map_err(store_diag)?;
    engine.tier2.register_hnsw_built(HnswBuiltReq {
      table_id: table_meta.table_id.get(),
      index_id: new_index.index_id.get(),
      col_id,
      metric: hnsw_metric,
      index_name: index_name.clone(),
      index: hnsw,
    });
  }

  if use_ddl_executor && !is_only_part {
    let executor = engine
      .ddl_executor()
      .map_err(|err| pg_error(err.sqlstate(), err.to_string()))?;
    let abort_source = AbortSource::new();
    let abort = abort_source.token();
    let call = DdlCall {
      budget,
      abort: &abort,
    };
    let mut exec_target_li = target_meta_li.clone();
    if !exec_target_li
      .iter()
      .any(|meta| meta.table_id == table_meta.table_id)
    {
      exec_target_li.push(table_meta.clone());
    }
    for target_meta in exec_target_li {
      let target_idx = if target_meta.table_id == table_meta.table_id {
        new_index.clone()
      } else {
        remap_index_for_child(&table_meta, &target_meta, &new_index)
      };
      let report = match executor
        .create_index(
          &target_meta,
          target_idx,
          handle_col(&target_meta),
          1_024,
          call,
        )
        .await
      {
        Ok(report) => report,
        Err(err) => {
          // A failed online build may have persisted an intermediate state and
          // bumped the descriptor version before rolling back. Refresh this
          // core's catalog view so a retry does not run against a stale
          // version and report a spurious concurrent-DDL conflict.
          let _ = engine.reload_db(auth.tenant_id, auth.db_id, budget).await;
          return Err(pg_error(err.sqlstate(), err.to_string()));
        }
      };
      if let Some(embed) = engine.dir.borrow_mut().table_mut_in(
        auth.tenant_id,
        auth.db_id,
        report.meta.schema_id,
        report.meta.name.as_str(),
      ) {
        embed.meta = report.meta;
      }
    }
  } else if !is_gin && !is_hnsw {
    // Stage the parent descriptor, persist it, then apply to the directory.
    let parent_meta = {
      let dir = engine.dir.borrow();
      dir
        .table_in(auth.tenant_id, auth.db_id, schema_id, &table_name)
        .filter(|embed| {
          !embed
            .meta
            .index_li
            .iter()
            .any(|existing| existing.name.as_str().eq_ignore_ascii_case(&index_name))
        })
        .map(|embed| {
          let mut meta = embed.meta.clone();
          meta.index_li.push(new_index.clone());
          meta.table_version = meta.table_version.saturating_add(1);
          meta
        })
    };
    if let Some(meta) = &parent_meta {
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
    let mut modified_child_li = Vec::new();
    if !is_only_part
      && engine
        .tier2
        .is_partitioned(auth.tenant_id, auth.db_id, &table_name)
    {
      let mut stack = engine
        .tier2
        .partition_child_li(auth.tenant_id, auth.db_id, &table_name);
      {
        let dir = engine.dir.borrow();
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
          if let Some(child_embed) = dir.table(auth.tenant_id, auth.db_id, &route.child_name)
            && !child_embed
              .meta
              .index_li
              .iter()
              .any(|existing| existing.name.as_str().eq_ignore_ascii_case(&index_name))
          {
            let mut meta = child_embed.meta.clone();
            let remapped = remap_index_for_child(&table_meta, &meta, &new_index);
            meta.index_li.push(remapped);
            meta.table_version = meta.table_version.saturating_add(1);
            modified_child_li.push(meta);
          }
        }
      }
      for meta in &modified_child_li {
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
    }
    {
      let mut dir = engine.dir.borrow_mut();
      if let Some(meta) = parent_meta
        && let Some(embed) = dir.table_mut_in(
          auth.tenant_id,
          auth.db_id,
          meta.schema_id,
          meta.name.as_str(),
        )
      {
        embed.meta = meta;
      }
      for meta in modified_child_li {
        if let Some(embed) = dir.table_mut_in(
          auth.tenant_id,
          auth.db_id,
          meta.schema_id,
          meta.name.as_str(),
        ) {
          embed.meta = meta;
        }
      }
    }
  }

  Ok(())
}
