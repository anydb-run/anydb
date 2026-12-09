//! Index creation, including GIN and HNSW backfill.

use anydb_tuple::NON_UNIQUE_INDEX_VALUE;

use super::{
  alter_col::flush_alter_table_ext,
  alter_object::remap_index_for_child,
  context::{DdlCtx, SCAN_LIMIT, node_list_part_li, resolve_object_schema},
  index_build::{
    backfill_one_index_entry, compile_index_spec, extract_index_col_name, gin_text_col,
    index_row_from_val_li, new_kv_hnsw, ordered_parent_val_li, register_gin_index,
  },
  index_exec::{IndexExecReq, run_index_exec},
  index_expr::compile_index_expr_bytes,
  parse_table::{index_key_supported, unsupported_unique_key},
  parse_util::{collect_ident_list, node_list_name},
  prelude::*,
};
#[cfg(not(feature = "mock"))]
use crate::error::Error as EmbedError;

pub(super) async fn exec_create_index(
  ctx: &DdlCtx<'_, '_>,
  catalog: &EmbedCatalog,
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
  let table_part_li = node_list_part_li(arena, def.table);
  let (schema_id, object_name) = resolve_object_schema(
    engine,
    auth,
    &table_part_li,
    search_li,
    |schema_id, name| {
      let dir = engine.dir.borrow();
      dir
        .table_in(auth.tenant_id, auth.db_id, schema_id, name)
        .is_some()
        || dir
          .view_in(auth.tenant_id, auth.db_id, schema_id, name)
          .is_some_and(|entry| entry.materialized && entry.backing_table.is_some())
    },
  )
  .ok_or_else(|| {
    PgDiag::new(
      SQLSTATE_UNDEFINED_TABLE,
      format!(
        "relation \"{}\" does not exist",
        table_part_li.last().cloned().unwrap_or_default()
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
  let mut expr_sql_li = Vec::new();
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
        expr_sql_li.push(arena.expr(elem.expr).span().slice(sql).to_owned());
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
  let is_partitioned = engine
    .tier2
    .is_partitioned(auth.tenant_id, auth.db_id, &table_name);
  let is_only_part = def.only && is_partitioned;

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
      // An index that cannot encode its keys must not report success while
      // leaving lookups unindexed, whether or not it is unique.
      return Err(if def.unique {
        unsupported_unique_key(unsupported_ty.unwrap_or(SqlType::Unknown))
      } else {
        pg_error(
          SQLSTATE_FEATURE_NOT_SUPPORTED,
          format!(
            "index key type {} has no encoding",
            unsupported_ty.unwrap_or(SqlType::Unknown).name()
          ),
        )
      });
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
      // A GIN expression index needs a registered operator class to build a
      // posting list, which the catalog cannot infer from an arbitrary text.
      return Err(pg_error(
        SQLSTATE_FEATURE_NOT_SUPPORTED,
        "GIN expression index requires a supported operator class",
      ));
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
  // `KvHnswIndex` writes graph nodes outside the caller's `SqlTxn`, so a user
  // `ROLLBACK` could not undo a partially built graph. Reject the build inside
  // an explicit transaction block instead of leaving orphaned metadata. The
  // `IF NOT EXISTS` no-op above still returns before this check.
  if is_hnsw && explicit_txn {
    return Err(pg_error(
      SQLSTATE_ACTIVE_SQL_TRANSACTION,
      "CREATE INDEX USING hnsw cannot run inside a transaction block",
    ));
  }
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
  // Only a pure single-expression key compiles into the binary `EXPR_MAGIC`
  // layout. `IndexSpec` rejects mixing an expression with key columns, and a
  // multi-expression key has no single root, so those keep the legacy
  // canonical SQL text and stay out of the storage-layer maintenance path.
  let (expr_raw, expr_binary) = if expr_li.is_empty() {
    (None, true)
  } else if expr_li.len() == 1
    && col_name_li.is_empty()
    && let Some(expr_sql) = expr_sql_li.first()
  {
    match compile_index_expr_bytes(engine, auth, catalog, &table_meta, expr_sql, false) {
      Some(raw) => (Some(raw), true),
      None => (Some(encode_index_expr_raw(&expr_li)), false),
    }
  } else {
    (Some(encode_index_expr_raw(&expr_li)), false)
  };
  // A non-compilable key never reaches storage maintenance, so a unique index
  // over it would silently accept duplicates. Reject it instead of publishing
  // a constraint the engine cannot enforce.
  if def.unique && !expr_binary {
    return Err(pg_error(
      SQLSTATE_FEATURE_NOT_SUPPORTED,
      "unique index over a non-compilable expression key is not supported",
    ));
  }
  let (pred_raw, pred_binary) = match def.where_clause {
    Some(expr) => {
      let pred_sql = arena.expr(expr).span().slice(sql);
      match compile_index_expr_bytes(engine, auth, catalog, &table_meta, pred_sql, true) {
        Some(raw) => (Some(raw), true),
        None => (Some(Vec::from(pred_sql.as_bytes())), false),
      }
    }
    None => (None, true),
  };
  new_index.expr_raw = expr_raw;
  new_index.pred_raw = pred_raw;
  new_index.state = if is_only_part {
    IndexState::Absent
  } else {
    IndexState::Public
  };
  // The descriptor carries the physical family so the online executor picks
  // the matching backfill and DML maintenance sees a non-B-tree index.
  if is_hnsw {
    new_index.kind = IndexKind::Hnsw {
      raw: catalog_store::encode_hnsw_kind_raw(true, hnsw_metric),
    };
  } else if is_gin {
    new_index.kind = IndexKind::Gin {
      raw: catalog_store::encode_gin_kind_raw(gin_registrable, gin_cfg),
    };
  }

  // Backfill existing rows (including leaf partitions) using active or ephemeral txn.
  let target_meta_li: Vec<TableMeta> = if !is_only_part && is_partitioned {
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
  // In autocommit mode the rows are committed, so the engine runs the
  // canonical five-state online build for B-tree, GIN and HNSW. Inside an
  // explicit transaction the uncommitted rows are visible only to the caller,
  // so the executor keeps the in-transaction backfill. A partitioned HNSW index
  // stays in memory because its graph key space is rooted at the parent
  // physical table, which the per-child executor build cannot address. An
  // expression or predicate still stored as SQL text keeps the in-memory
  // backfill too.
  let family_in_memory = is_hnsw && is_partitioned;
  let use_ddl_executor =
    !is_only_part && !explicit_txn && !family_in_memory && expr_binary && pred_binary;

  // A fallback HNSW build writes its graph nodes before the descriptor is
  // published, so the same object is registered after backfill.
  let mut fallback_hnsw = if !use_ddl_executor && is_hnsw {
    Some(new_kv_hnsw(engine, &table_meta, &new_index, hnsw_metric)?)
  } else {
    None
  };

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

    if new_index.unique && !is_gin && !new_index.key_col_li.is_empty() {
      let mut seen_key_set: HashSet<Vec<u8>> = HashSet::default();
      for (target_meta, target_store, backfill_row_li) in &scanned_target_li {
        let target_idx = if target_meta.table_id == table_meta.table_id {
          new_index.clone()
        } else {
          remap_index_for_child(&table_meta, target_meta, &new_index)
        };
        let Some(spec) = compile_index_spec(target_meta, &target_idx)? else {
          // An expression or predicate still stored as SQL text cannot be
          // compiled here; the DML arbiter path enforces it instead.
          continue;
        };
        for (raw_key, val_li) in backfill_row_li {
          let h = target_store
            .decode_row_handle(raw_key)
            .map_err(store_diag)?;
          let idx_row = index_row_from_val_li(val_li);
          let Some(entry) = spec
            .entry(&idx_row, &h)
            .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err.to_string()))?
          else {
            continue;
          };
          // A `NULLS DISTINCT` key carries its handle as a demoted non-unique
          // tail, so multiple NULL rows must not be reported as duplicates.
          if entry.value == NON_UNIQUE_INDEX_VALUE.as_slice()
            || entry.value.first() == Some(&LOCAL_INCLUDE_TAG)
          {
            continue;
          }
          if !seen_key_set.insert(entry.key) {
            return Err(pg_error(
              SQLSTATE_UNIQUE_VIOLATION,
              format!("could not create unique index \"{index_name}\""),
            ));
          }
        }
      }
    }

    if is_gin && gin_registrable {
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
    } else if let Some(hnsw) = fallback_hnsw.as_mut() {
      let col_id = new_index
        .key_col_li
        .first()
        .copied()
        .unwrap_or(ColId::new(1));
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
            hnsw
              .enqueue(node_id, budget)
              .await
              .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err.to_string()))?;
          }
        }
      }
      while hnsw
        .flush_delta(usize::MAX, budget)
        .await
        .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err.to_string()))?
        > 0
      {}
    } else if !is_gin && !is_hnsw && !new_index.key_col_li.is_empty() {
      for (target_meta, target_store, backfill_row_li) in &scanned_target_li {
        if backfill_row_li.is_empty() {
          continue;
        }
        let target_idx = if target_meta.table_id == table_meta.table_id {
          new_index.clone()
        } else {
          remap_index_for_child(&table_meta, target_meta, &new_index)
        };
        let Some(spec) = compile_index_spec(target_meta, &target_idx)? else {
          continue;
        };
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

    if let Some(mut eph) = ephemeral_txn {
      eph.commit().await.map_err(store_diag)?;
    }
  }

  if use_ddl_executor {
    run_index_exec(IndexExecReq {
      engine,
      auth,
      budget,
      catalog,
      table_meta: &table_meta,
      target_meta_li: &target_meta_li,
      new_index: &new_index,
      index_name: &index_name,
      gin_cfg,
      gin_expression,
      gin_registrable,
      is_gin,
      is_hnsw,
      hnsw_metric,
      is_partitioned,
    })
    .await?;
  } else {
    // Fallback paths keep the in-memory backfill but still publish the index
    // family in `TableMeta::index_li` so a reload restores it.
    if is_gin && gin_registrable {
      register_gin_index(
        engine,
        &table_meta,
        &new_index,
        &index_name,
        gin_cfg,
        gin_expression,
      )?;
    } else if let Some(hnsw) = fallback_hnsw {
      let col_id = new_index
        .key_col_li
        .first()
        .copied()
        .unwrap_or(ColId::new(1));
      engine.tier2.register_hnsw_built(HnswBuiltReq {
        table_id: table_meta.table_id.get(),
        index_id: new_index.index_id.get(),
        col_id,
        metric: hnsw_metric,
        index_name: index_name.clone(),
        index: hnsw,
      });
    }
    persist_fallback_index(FallbackPersistReq {
      engine,
      auth,
      table_meta: &table_meta,
      target_meta_li: &target_meta_li,
      new_index: &new_index,
      is_only_part,
      is_partitioned,
      budget,
    })
    .await?;
  }

  Ok(())
}

/// Inputs of one fallback descriptor publish.
struct FallbackPersistReq<'a> {
  engine: &'a EngineCtx,
  auth: &'a SessionIdentity,
  table_meta: &'a TableMeta,
  target_meta_li: &'a [TableMeta],
  new_index: &'a IndexMeta,
  is_only_part: bool,
  is_partitioned: bool,
  budget: TimeoutBudget,
}

/// Persists the parent and child descriptors of one fallback index build.
async fn persist_fallback_index(req: FallbackPersistReq<'_>) -> PgResult<()> {
  let FallbackPersistReq {
    engine,
    auth,
    table_meta,
    target_meta_li,
    new_index,
    is_only_part,
    is_partitioned,
    budget,
  } = req;
  let Some(mut parent_embed) = engine
    .dir
    .borrow()
    .table_in(
      auth.tenant_id,
      auth.db_id,
      table_meta.schema_id,
      table_meta.name.as_str(),
    )
    .cloned()
  else {
    return Ok(());
  };
  if !parent_embed
    .meta
    .index_li
    .iter()
    .any(|existing| existing.index_id == new_index.index_id)
  {
    parent_embed.meta.index_li.push(new_index.clone());
  }
  flush_alter_table_ext(engine, auth, &mut parent_embed, budget).await?;
  if let Some(embed) = engine.dir.borrow_mut().table_mut_in(
    auth.tenant_id,
    auth.db_id,
    parent_embed.meta.schema_id,
    parent_embed.meta.name.as_str(),
  ) {
    embed.meta = parent_embed.meta.clone();
  }
  engine.evict_table_store(&parent_embed.meta);
  if is_only_part || !is_partitioned {
    return Ok(());
  }
  for target_meta in target_meta_li {
    if target_meta.table_id == table_meta.table_id {
      continue;
    }
    let Some(mut child_embed) = engine
      .dir
      .borrow()
      .table_by_id(auth.tenant_id, auth.db_id, target_meta.table_id)
      .cloned()
    else {
      continue;
    };
    if !child_embed
      .meta
      .index_li
      .iter()
      .any(|existing| existing.index_id == new_index.index_id)
    {
      child_embed
        .meta
        .index_li
        .push(remap_index_for_child(table_meta, target_meta, new_index));
    }
    flush_alter_table_ext(engine, auth, &mut child_embed, budget).await?;
    if let Some(embed) = engine.dir.borrow_mut().table_mut_in(
      auth.tenant_id,
      auth.db_id,
      child_embed.meta.schema_id,
      child_embed.meta.name.as_str(),
    ) {
      embed.meta = child_embed.meta.clone();
    }
    engine.evict_table_store(&child_embed.meta);
  }
  Ok(())
}
