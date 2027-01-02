//! Leaf operator construction for scans, views and table functions.

use std::rc::Rc;

use anydb_base::DatabaseId;
use anydb_exec::{Error as ExecError, PkScanPart, Result as ExecResult};
use anydb_partition::PartitionDirectory;
use anydb_plan::opt::index::is_index_usable;
use anydb_spi_kv::KvStore;
use anydb_spi_tenant::{TenantPlaneSpi, sys_table_id};
use anydb_spi_type::TableId as SpiTableId;
use anydb_store::{ReadShape, SqlTxnHandle};

use super::{
  LeafOuter,
  ctx::{GucUpdateLi, PlanCompileCfg, compile_plan_rc_with_spi},
  index_scan::HnswExecCfg,
  prelude::*,
  range::prune_partition_phys_li,
  *,
};
use crate::static_rel::{
  BoundedScanReq, StaticScanMap, cron_view_entries, mail_view_entries, to_pg_table_meta,
};

mod cron_bounds;
mod op;
mod part;
mod scan;

pub use cron_bounds::static_cron_run_bounds;
use op::LeafFn;
use part::{PkScanPartReq, build_pk_scan_part_opt, collect_part_child_map};
use scan::{
  BaseTableScanReq, PointGetSpec, TableFuncReq, ViewScanReq, build_base_table_scan_exec,
  build_point_get_exec, build_table_func_exec, build_view_scan_exec,
};

/// Plan artifacts the leaf builder needs for statement compilation.
pub(super) struct LeafPlan<'a, B: KvStore, P: TenantPlaneSpi + 'static> {
  /// Bound plan the leaf builder resolves nodes against.
  pub(super) plan_rc: &'a Rc<PlanIr>,
  /// Pre-evaluated async `LANGUAGE sql` SRF outputs keyed by `TableFunc` node ID.
  pub(super) sql_srf: sql_srf::SqlSrfMap,
  /// Preloaded `SYS_STATS` snapshot shared with secondary-index selection.
  pub(super) stats: Option<Rc<stats::LoadedStats>>,
  /// Authorized static scans and their shared read snapshot.
  pub(super) static_scans: Option<Rc<StaticScanMap<B, P>>>,
}

/// Precompiled non-materialized view entry keyed by its `ViewScan` node.
enum ViewPrecompile<B: KvStore + Clone + 'static> {
  Ready {
    exec: Option<Box<PhysExec<B>>>,
    sub_plan: Rc<PlanIr>,
  },
  BindErr(&'static str),
  DiagErr(Box<SqlDiag>),
}

type ViewExecMap<B> = Rc<RefCell<HashMap<PlanId, ViewPrecompile<B>>>>;

fn build_scan_residual(
  filter: Option<ExprId>,
  plan_for_leaf: &Rc<PlanIr>,
  shared_slot: &Rc<SlotValue>,
) -> Option<Predicate> {
  filter.map(|expr| {
    Predicate::Bound(ScalarExpr::Bound(Box::new(anydb_exec::BoundScalar {
      plan: Rc::clone(plan_for_leaf),
      expr,
      slot: Rc::clone(shared_slot),
    })))
  })
}

/// Resolves projected user and system column types, failing closed if a
/// projected `ColId` is absent from `meta`.
pub(super) fn scan_out_ty(
  meta: &TableMeta,
  projection: &[ColId],
  sys_col_li: &[SystemColumn],
) -> ExecResult<Vec<SqlType>> {
  let mut out_ty = Vec::with_capacity(projection.len().saturating_add(sys_col_li.len()));
  for cid in projection {
    let col = meta.column(*cid).ok_or(ExecError::Invalid(
      "scanned column is missing from table metadata",
    ))?;
    out_ty.push(col.pg_type);
  }
  for sys in sys_col_li {
    out_ty.push(sys.sql_type());
  }
  Ok(out_ty)
}

struct LeafEnv<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static> {
  txn: SqlTxnHandle<B>,
  effect: Rc<RefCell<EvalEffect>>,
  auth: SessionIdentity,
  shared_slot: Rc<SlotValue>,
  stmt_now_micro: i64,
  plan_cell: Rc<RefCell<Rc<PlanIr>>>,
  engine_rc: Rc<EngineCtx<B, P>>,
  backend_pid: i32,
  transition_table_map: Option<Rc<TransitionTableMap>>,
  hnsw_guc: Option<Rc<HashMap<String, String>>>,
  hnsw_guc_update_li: GucUpdateLi,
  hnsw_budget: TimeoutBudget,
  catalog_opt: Option<Rc<EmbedCatalog>>,
  view_li: Vec<ViewEntry>,
  view_exec_map: ViewExecMap<B>,
  table_map: Rc<HashMap<TableId, TableMeta>>,
  part_child_map: HashMap<TableId, Vec<TableMeta>>,
  part_dir_map: HashMap<TableId, PartitionDirectory>,
  sql_srf: sql_srf::SqlSrfMap,
  stats: Option<Rc<stats::LoadedStats>>,
  static_scans: Option<Rc<StaticScanMap<B, P>>>,
  sys_host: Option<Rc<PgQueryHost<B, P>>>,
  gin_cand_map: HashMap<PlanId, Vec<Handle>>,
}

fn build_scan_or_index_leaf<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static>(
  env: &LeafEnv<B, P>,
  plan: &PlanRef<'_>,
  id: PlanId,
  plan_for_leaf: &Rc<PlanIr>,
  node: &PlanNode,
) -> ExecResult<Option<Box<PhysExec<B>>>> {
  match node {
    PlanNode::Scan(scan) => {
      if let Some(map) = &env.transition_table_map
        && let Some(exec) =
          ctx::transition_scan_exec(map, plan_for_leaf, &env.shared_slot.param_li, plan, scan)?
      {
        return Ok(Some(exec));
      }
      let Some(meta) = env.table_map.get(&scan.table_id).cloned() else {
        return Err(ExecError::Invalid("scanned relation is not in catalog"));
      };
      let projection = extract_col_ref_li(plan, scan.col_li.clone())?;
      let out_ty = scan_out_ty(&meta, &projection, &scan.sys_col_li)?;
      let pred_ctx = collect_scan_context_pred(&ScanPredReq {
        plan,
        scan_id: id,
        scan_filter: scan.filter,
        meta: &meta,
        projection: &projection,
        slot: &env.shared_slot,
        now_micro: Some(env.stmt_now_micro),
      });
      if scan.table_id.get() <= SpiTableId::STATIC_MAX
        && let Some(schema) = env.engine_rc.static_schema(scan.table_id)
      {
        let scan_plan = env
          .static_scans
          .as_ref()
          .ok_or(ExecError::Invalid("missing static scan plan"))?;
        let (bound_start, bound_stop) = if scan.table_id == sys_table_id::CRON_RUN {
          static_cron_run_bounds(&meta, &pred_ctx.eq_li, &pred_ctx.range_li)
        } else {
          (Vec::new(), None)
        };
        let source = scan_plan.scan_bounded(BoundedScanReq {
          schema,
          projection,
          sys_col_li: scan.sys_col_li.clone(),
          out_ty,
          start: bound_start,
          stop: bound_stop,
        })?;
        let mut exec = PhysExec::Scan(Box::new(ScanExec::Chunk(source)));
        if let Some(pred) = build_scan_residual(scan.filter, plan_for_leaf, &env.shared_slot) {
          let exec_schema = exec.schema().to_vec();
          exec = PhysExec::Filter(FilterExec::new(Box::new(exec), pred, exec_schema));
        }
        return Ok(Some(Box::new(exec)));
      }
      let handle = handle_col(&meta);
      let store = TableStore::new(meta.clone(), handle).map_err(ExecError::from)?;
      let child_meta_li = env.part_child_map.get(&scan.table_id);
      let is_partitioned = child_meta_li.is_some();
      let scan_lock = scan_lock_of(plan, id);

      if !is_partitioned && let Some(cand_li) = env.gin_cand_map.get(&id) {
        return Ok(Some(build_point_get_exec(PointGetSpec {
          store,
          txn: env.txn.clone(),
          handle_li: cand_li.clone(),
          projection,
          out_ty,
          sys_col_li: scan.sys_col_li.clone(),
          residual: build_scan_residual(scan.filter, plan_for_leaf, &env.shared_slot),
          lock: scan_lock,
          shape: ReadShape::Predicate,
        })));
      }
      if !is_partitioned
        && let Some(pk_handle_li) = extract_pk_point_handle_li_with_prefix(
          plan,
          &pred_ctx.direct_pred_li,
          &PkPointCtx {
            meta: &meta,
            projection: Some(&projection),
            now_micro: Some(env.stmt_now_micro),
          },
          &env.shared_slot,
          &pred_ctx.eq_li,
        )
      {
        return Ok(Some(build_point_get_exec(PointGetSpec {
          store,
          txn: env.txn.clone(),
          handle_li: pk_handle_li,
          projection,
          out_ty,
          sys_col_li: scan.sys_col_li.clone(),
          residual: build_scan_residual(scan.filter, plan_for_leaf, &env.shared_slot),
          lock: scan_lock,
          shape: ReadShape::Point,
        })));
      }

      let used_slot_li = compute_scan_used_slot_li(
        plan,
        id,
        projection.len().saturating_add(scan.sys_col_li.len()),
      );
      let hint_ctx = ScanHintCtx {
        plan,
        scan_id: id,
        pred_ctx: &pred_ctx,
        meta: &meta,
        projection: &projection,
        used_slot_li: used_slot_li.as_deref(),
        slot: &env.shared_slot,
        now_micro: Some(env.stmt_now_micro),
      };
      let range_hint = if !is_partitioned {
        extract_pk_range_and_limit_ctx(&hint_ctx)
      } else {
        RangeLimitHint::default()
      };
      if !is_partitioned && range_hint.limit == Some(0) {
        return Ok(Some(Box::new(PhysExec::Values(ValuesExec::new(
          out_ty,
          Vec::new(),
        )))));
      }

      if !is_partitioned
        && scan.sys_col_li.is_empty()
        && scan_lock.is_none()
        && let Some(idx_pick) =
          select_best_secondary_index_with_stats(&hint_ctx, &range_hint, env.stats.as_deref())
      {
        let exec = build_secondary_index_exec(SecondaryIndexExecCfg {
          store,
          txn: env.txn.clone(),
          meta: &meta,
          index: idx_pick.index.clone(),
          projection,
          used_slot_li: used_slot_li.as_deref(),
          out_ty,
          sys_col_li: &scan.sys_col_li,
          has_lock: false,
          allow_covering: true,
          hint: Some(idx_pick),
          residual: build_scan_residual(scan.filter, plan_for_leaf, &env.shared_slot),
          hnsw: None::<HnswExecCfg<B, P>>,
        })?;
        return Ok(Some(exec));
      }
      let mut table_scan = build_base_table_scan_exec(BaseTableScanReq {
        plan,
        plan_owner: plan_for_leaf,
        scan_filter: scan.filter,
        sys_col_li: scan.sys_col_li.clone(),
        store,
        txn: env.txn.clone(),
        projection: projection.clone(),
        out_ty,
        range_hint,
        apply_limit: true,
        used_slot_li,
        scan_lock,
        shared_slot: &env.shared_slot,
      });
      if let Some(child_meta_li) = child_meta_li {
        let pruned_phys_li = env.part_dir_map.get(&scan.table_id).and_then(|part_dir| {
          prune_partition_phys_li(
            plan,
            &pred_ctx,
            &projection,
            &env.shared_slot,
            Some(env.stmt_now_micro),
            part_dir,
          )
        });
        let mut store_li = Vec::with_capacity(child_meta_li.len());
        for child in child_meta_li {
          if let Some(phys_li) = &pruned_phys_li
            && !phys_li.contains(&child.phys_table_id)
          {
            continue;
          }
          store_li
            .push(TableStore::new(child.clone(), handle_col(child)).map_err(ExecError::from)?);
        }
        table_scan = table_scan.with_parent_meta(meta).with_store_li(store_li);
      }
      Ok(Some(Box::new(PhysExec::Scan(Box::new(ScanExec::Table(
        table_scan,
      ))))))
    }
    PlanNode::IndexScan(scan) => {
      let Some(meta) = env.table_map.get(&scan.table_id).cloned() else {
        return Err(ExecError::Invalid("indexed relation is not in catalog"));
      };
      let handle = handle_col(&meta);
      let store = TableStore::new(meta.clone(), handle).map_err(ExecError::from)?;
      let projection = extract_col_ref_li(plan, scan.col_li.clone())?;
      let out_ty = scan_out_ty(&meta, &projection, &scan.sys_col_li)?;
      if let Some(child_meta_li) = env.part_child_map.get(&scan.table_id) {
        let table_scan = build_base_table_scan_exec(BaseTableScanReq {
          plan,
          plan_owner: plan_for_leaf,
          scan_filter: scan.filter,
          sys_col_li: scan.sys_col_li.clone(),
          store,
          txn: env.txn.clone(),
          projection,
          out_ty,
          range_hint: RangeLimitHint::default(),
          apply_limit: false,
          used_slot_li: None,
          scan_lock: None,
          shared_slot: &env.shared_slot,
        });
        let mut store_li = Vec::with_capacity(child_meta_li.len());
        for child in child_meta_li {
          store_li
            .push(TableStore::new(child.clone(), handle_col(child)).map_err(ExecError::from)?);
        }
        let table_scan = table_scan.with_parent_meta(meta).with_store_li(store_li);
        return Ok(Some(Box::new(PhysExec::Scan(Box::new(ScanExec::Table(
          table_scan,
        ))))));
      }
      let scan_lock = scan_lock_of(plan, id);
      if scan.sys_col_li.is_empty()
        && scan_lock.is_none()
        && let Some(index) = meta
          .index_li
          .iter()
          .find(|item| item.index_id == scan.index_id)
          .cloned()
      {
        let pred_ctx = collect_scan_context_pred(&ScanPredReq {
          plan,
          scan_id: id,
          scan_filter: scan.filter,
          meta: &meta,
          projection: &projection,
          slot: &env.shared_slot,
          now_micro: Some(env.stmt_now_micro),
        });
        let used_slot_li = compute_scan_used_slot_li(plan, id, projection.len());
        let hint_ctx = ScanHintCtx {
          plan,
          scan_id: id,
          pred_ctx: &pred_ctx,
          meta: &meta,
          projection: &projection,
          used_slot_li: used_slot_li.as_deref(),
          slot: &env.shared_slot,
          now_micro: Some(env.stmt_now_micro),
        };
        let hint = is_index_usable(&index)
          .then(|| build_index_lookup_hint(&hint_ctx, &index))
          .flatten();
        let hnsw = plan.hnsw_ann_of(id).cloned().map(|ann| HnswExecCfg {
          ann,
          plan: Rc::clone(plan_for_leaf),
          engine: Rc::clone(&env.engine_rc),
          sys_host: env.sys_host.clone(),
          guc: env.hnsw_guc.clone(),
          guc_update_li: Some(Rc::clone(&env.hnsw_guc_update_li)),
          param_li: env.shared_slot.param_li.clone(),
          effect: Rc::clone(&env.effect),
          now_micro: Some(env.stmt_now_micro),
          budget: env.hnsw_budget,
        });
        let exec = build_secondary_index_exec(SecondaryIndexExecCfg {
          store,
          txn: env.txn.clone(),
          meta: &meta,
          index,
          projection,
          used_slot_li: used_slot_li.as_deref(),
          out_ty,
          sys_col_li: &scan.sys_col_li,
          has_lock: false,
          allow_covering: scan.index_only,
          hint,
          residual: build_scan_residual(scan.filter, plan_for_leaf, &env.shared_slot),
          hnsw,
        })?;
        return Ok(Some(exec));
      }
      let table_scan = build_base_table_scan_exec(BaseTableScanReq {
        plan,
        plan_owner: plan_for_leaf,
        scan_filter: scan.filter,
        sys_col_li: scan.sys_col_li.clone(),
        store,
        txn: env.txn.clone(),
        projection,
        out_ty,
        range_hint: RangeLimitHint::default(),
        apply_limit: false,
        used_slot_li: None,
        scan_lock,
        shared_slot: &env.shared_slot,
      });
      Ok(Some(Box::new(PhysExec::Scan(Box::new(ScanExec::Table(
        table_scan,
      ))))))
    }
    _ => Ok(None),
  }
}

pub(super) fn make_leaf_fn<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static>(
  ctx: &BridgeCtx<'_, B, P>,
  leaf_plan: LeafPlan<'_, B, P>,
  param_li: &[OwnedDatum],
  sys_host: Option<Rc<PgQueryHost<B, P>>>,
  gin_cand_map: HashMap<PlanId, Vec<Handle>>,
) -> Rc<RefCell<impl LeafBuilder<B> + 'static>> {
  let LeafPlan {
    plan_rc,
    sql_srf,
    stats,
    static_scans,
  } = leaf_plan;
  let org_id = OrgId::new(ctx.auth.tenant_id.get());
  let db_id = DatabaseId::new(ctx.auth.db_id.get());
  let role_id = RoleId::new(ctx.auth.principal_id.get());
  let cap_mask = if ctx.auth.is_superuser || ctx.auth.is_system {
    CapMask::from_raw(CAP_TENANT_ADMIN)
  } else {
    CapMask::from_raw(0)
  };
  let search_li = util::effective_search_path(Some(ctx.guc));
  let shared_slot = Rc::new(SlotValue {
    param_li: param_li.to_vec(),
    effect: Some(Rc::clone(&ctx.effect)),
    ..SlotValue::default()
  });
  let plan_cell = Rc::new(RefCell::new(Rc::clone(plan_rc)));
  let plan_ref_scan = PlanIr::as_ref(plan_rc);
  let hnsw_guc = (!plan_ref_scan.hnsw_li.is_empty()).then(|| Rc::new(ctx.guc.clone()));
  let (mut ref_table_id_li, ref_view_id_li) = op::collect_plan_rel_refs(plan_ref_scan.node_li);
  let has_view_scan = !ref_view_id_li.is_empty();
  let catalog_opt = has_view_scan
    .then_some(ctx.catalog.as_ref())
    .flatten()
    .cloned();
  let view_li = op::collect_leaf_views(ctx.engine, org_id, db_id, &ref_view_id_li);
  let (view_exec_map, needs_full_table_map) = op::precompile_leaf_views(
    op::ViewCompileCtx {
      bridge: ctx,
      plan_node_li: plan_ref_scan.node_li,
      param_li,
      org_id,
      role_id,
      cap_mask,
      search_li: &search_li,
      catalog_opt: catalog_opt.as_ref(),
      view_li: &view_li,
      sys_host: sys_host.as_ref(),
      static_scans: static_scans.as_ref(),
    },
    &mut ref_table_id_li,
  );
  let table_map =
    op::build_leaf_table_map(ctx, org_id, db_id, &ref_table_id_li, needs_full_table_map);
  let (part_child_map, part_dir_map) =
    collect_part_child_map(ctx.engine, ctx.auth, &plan_ref_scan, &table_map);
  let env = Rc::new(LeafEnv {
    txn: ctx.txn.clone(),
    effect: Rc::clone(&ctx.effect),
    auth: ctx.auth.clone(),
    shared_slot,
    stmt_now_micro: ctx.stmt_now_micro,
    plan_cell: Rc::clone(&plan_cell),
    engine_rc: Rc::clone(&ctx.engine_rc),
    backend_pid: ctx.backend_pid,
    transition_table_map: ctx.transition_table_map.clone(),
    hnsw_guc,
    hnsw_guc_update_li: Rc::clone(&ctx.guc_update_li),
    hnsw_budget: ctx.budget,
    catalog_opt,
    view_li,
    view_exec_map,
    table_map,
    part_child_map,
    part_dir_map,
    sql_srf,
    stats,
    static_scans,
    sys_host,
    gin_cand_map,
  });

  let pk_env = Rc::clone(&env);
  let pk_fn = move |plan: &PlanRef<'_>, id: PlanId| -> ExecResult<Option<PkScanPart<B>>> {
    let owner = Rc::clone(&pk_env.plan_cell.borrow());
    build_pk_scan_part_opt(PkScanPartReq {
      plan,
      id,
      plan_owner: &owner,
      txn: &pk_env.txn,
      param_owned: &pk_env.shared_slot.param_li,
      table_map: &pk_env.table_map,
      transition_table_map: pk_env.transition_table_map.as_deref(),
      part_child_map: &pk_env.part_child_map,
    })
  };
  let leaf_fn =
    move |plan: &PlanRef<'_>, id: PlanId, outer: LeafOuter<'_>, plan_for_leaf: &Rc<PlanIr>| {
      let Some(node) = plan.node(id) else {
        return Ok(None);
      };
      match node {
        PlanNode::Scan(_) | PlanNode::IndexScan(_) => {
          build_scan_or_index_leaf(&env, plan, id, plan_for_leaf, node)
        }
        PlanNode::SysViewScan(scan) => build_sys_scan_exec(SysScanCfg {
          scan_id: id,
          scan,
          effect: Some(env.effect.as_ref()),
          plan_rc: plan_for_leaf,
          param_owned: &env.shared_slot.param_li,
          sys_host: env.sys_host.clone(),
          now_micro: env.stmt_now_micro,
        })
        .map(|exec| Some(Box::new(exec))),
        PlanNode::TableFunc(func) => build_table_func_exec(TableFuncReq {
          plan,
          plan_for_leaf,
          id,
          func: func.as_ref(),
          shared_slot: &env.shared_slot,
          outer,
          sql_srf: &env.sql_srf,
        }),
        PlanNode::ViewScan(view) => build_view_scan_exec(ViewScanReq {
          plan_for_leaf,
          id,
          view,
          view_exec_map: &env.view_exec_map,
          view_li: &env.view_li,
          table_map: &env.table_map,
          txn: env.txn.clone(),
          effect: Rc::clone(&env.effect),
          engine_rc: Rc::clone(&env.engine_rc),
          auth: &env.auth,
          catalog_opt: &env.catalog_opt,
          backend_pid: env.backend_pid,
          sys_host: env.sys_host.clone(),
          shared_slot: &env.shared_slot,
          static_scans: env.static_scans.clone(),
        }),
        _ => Ok(None),
      }
    };
  Rc::new(RefCell::new(LeafFn {
    f: leaf_fn,
    pk_f: pk_fn,
    plan: plan_cell,
  }))
}
