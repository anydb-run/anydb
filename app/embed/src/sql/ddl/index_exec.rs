//! Online index build through `engine/ddl::DdlExecutor`.
//!
//! The executor owns the five-state descriptor lifecycle, the durable job
//! cursor and family-specific paging. This module only binds the embed
//! context, the GIN host and the post-build Tier-2 snapshots.

use super::{
  alter_object::remap_index_for_child,
  gin_host::{EmbedGinCfg, EmbedGinHost},
  index_build::{gin_snapshot_with_new, hnsw_snapshot_with_new, register_gin_index},
  prelude::*,
};

/// Inputs of one `CREATE INDEX` executor run.
pub(super) struct IndexExecReq<'a> {
  pub(super) engine: &'a EngineCtx,
  pub(super) auth: &'a SessionIdentity,
  pub(super) budget: TimeoutBudget,
  pub(super) table_meta: &'a TableMeta,
  pub(super) target_meta_li: &'a [TableMeta],
  pub(super) new_index: &'a IndexMeta,
  pub(super) index_name: &'a str,
  pub(super) gin_cfg: TsConfig,
  pub(super) gin_expression: bool,
  pub(super) gin_registrable: bool,
  pub(super) is_gin: bool,
  pub(super) is_hnsw: bool,
  pub(super) hnsw_metric: VectorMetric,
  pub(super) txn: Option<Rc<Mutex<SqlTxn>>>,
}

/// Builds one index through the online DDL executor and publishes its
/// family-specific Tier-2 state.
pub(super) async fn run_index_exec(req: IndexExecReq<'_>) -> PgResult<()> {
  let IndexExecReq {
    engine,
    auth,
    budget,
    table_meta,
    target_meta_li,
    new_index,
    index_name,
    gin_cfg,
    gin_expression,
    gin_registrable,
    is_gin,
    is_hnsw,
    hnsw_metric,
    txn,
  } = req;
  let executor = engine
    .ddl_executor()
    .map_err(|err| pg_error(err.sqlstate(), err.to_string()))?;
  let abort_source = AbortSource::new();
  let abort = abort_source.token();
  let call = DdlCall {
    budget,
    abort: &abort,
  };
  let mut exec_target_li = target_meta_li.to_vec();
  if !exec_target_li
    .iter()
    .any(|meta| meta.table_id == table_meta.table_id)
  {
    exec_target_li.push(table_meta.clone());
  }
  let gin_host_txn = if is_gin && gin_registrable {
    Some(txn.clone().ok_or_else(|| {
      pg_error(
        SQLSTATE_INTERNAL_ERROR,
        "GIN backfill requires an open statement transaction",
      )
    })?)
  } else {
    None
  };
  let gin_alloc = if is_gin && gin_registrable {
    Some(GinDocAllocator::new(engine.auto_id.as_ref()))
  } else {
    None
  };
  let gin_now_ms = if gin_alloc.is_some() {
    tso_physical_ms(engine.tso.tso().await.map_err(store_diag)?)
  } else {
    0
  };
  let mut built_meta = None;
  for target_meta in exec_target_li {
    let target_idx = if target_meta.table_id == table_meta.table_id {
      new_index.clone()
    } else {
      remap_index_for_child(table_meta, &target_meta, new_index)
    };
    let build = if is_gin && gin_registrable {
      let Some((txn_rc, alloc)) = gin_host_txn.as_ref().zip(gin_alloc.as_ref()) else {
        return Err(pg_error(
          SQLSTATE_INTERNAL_ERROR,
          "GIN backfill requires an open statement transaction",
        ));
      };
      let col_id = target_idx.key_col_li.first().copied().ok_or_else(|| {
        pg_error(
          SQLSTATE_INVALID_OBJECT_DEFINITION,
          "GIN index requires at least one key column",
        )
      })?;
      let mut host = EmbedGinHost::new(
        Rc::clone(txn_rc),
        EmbedGinCfg {
          phys_table_id: target_meta.phys_table_id,
          index_id: target_idx.index_id.get(),
          tokenizer: gin_cfg,
          expression: gin_expression,
          tenant_id: auth.tenant_id.get(),
          db_id: auth.db_id.get(),
          col_id,
          now_ms: gin_now_ms,
        },
        alloc,
      )
      .map_err(|err| pg_error(err.sqlstate(), err.to_string()))?;
      executor
        .create_index_with_gin(
          &target_meta,
          target_idx,
          handle_col(&target_meta),
          1_024,
          IndexBuildReq {
            call,
            gin: &mut host,
          },
        )
        .await
    } else {
      executor
        .create_index(
          &target_meta,
          target_idx,
          handle_col(&target_meta),
          1_024,
          call,
        )
        .await
    };
    let report = match build {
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
      embed.meta = report.meta.clone();
    }
    built_meta = Some(report.meta);
  }
  if let Some(meta) = built_meta {
    if is_gin && gin_registrable {
      let gin_li = gin_snapshot_with_new(engine, &meta, new_index, index_name, gin_cfg);
      let hnsw_li = engine.tier2.hnsw_snapshot_li_for_table(meta.table_id.get());
      engine
        .persist_table_index_ext(&meta, &gin_li, &hnsw_li, budget)
        .await
        .map_err(store_diag)?;
      register_gin_index(
        engine,
        &meta,
        new_index,
        index_name,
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
        phys_table_id: meta.phys_table_id,
        index_id: new_index.index_id,
        scope_id: meta.scope_id,
      };
      let hnsw = KvHnswIndex::new(
        engine.try_kv_backend().map_err(store_diag)?,
        kv_spec,
        hnsw_metric,
        4096,
      )
      .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err.to_string()))?;
      let hnsw_li = hnsw_snapshot_with_new(engine, &meta, new_index, index_name, hnsw_metric);
      let gin_li = engine.tier2.gin_snapshot_li_for_table(meta.table_id.get());
      engine
        .persist_table_index_ext(&meta, &gin_li, &hnsw_li, budget)
        .await
        .map_err(store_diag)?;
      engine.tier2.register_hnsw_built(HnswBuiltReq {
        table_id: meta.table_id.get(),
        index_id: new_index.index_id.get(),
        col_id,
        metric: hnsw_metric,
        index_name: index_name.to_owned(),
        index: hnsw,
      });
    }
  }
  Ok(())
}
