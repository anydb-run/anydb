//! Leaf operator construction for scans, views and table functions.

use std::rc::Rc;

use anydb_base::DatabaseId;
use anydb_exec::{Error as ExecError, PkScanPart, Result as ExecResult};
use anydb_plan::opt::index::is_index_usable;
use anydb_spi_kv::KvStore;
use anydb_spi_tenant::{TenantPlaneSpi, sys_table_id};
use anydb_spi_type::TableId as SpiTableId;
use anydb_store::ReadShape;

use super::{
  LeafOuter,
  ctx::{PlanCompileCfg, compile_plan_rc_with_spi},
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
  let txn = ctx.txn.clone();
  let effect = Rc::clone(&ctx.effect);
  let auth = ctx.auth.clone();
  let org_id = OrgId::new(auth.tenant_id.get());
  let role_id = RoleId::new(auth.principal_id.get());
  let cap_mask = if auth.is_superuser || auth.is_system {
    CapMask::from_raw(CAP_TENANT_ADMIN)
  } else {
    CapMask::from_raw(0)
  };
  let bypass_rls = ctx.bypass_rls;
  let search_li = util::effective_search_path(Some(ctx.guc));
  let shared_slot = Rc::new(SlotValue {
    param_li: param_li.to_vec(),
    effect: Some(Rc::clone(&effect)),
    ..SlotValue::default()
  });
  let stmt_now_micro = ctx.stmt_now_micro;
  let plan_cell = Rc::new(RefCell::new(Rc::clone(plan_rc)));
  let dir = Rc::clone(&ctx.engine.catalog.dir);
  let engine_rc = Rc::clone(&ctx.engine_rc);
  let backend_pid = ctx.backend_pid;
  let transition_table_map = ctx.transition_table_map.clone();

  // Pre-collect only referenced tables and (when needed) views so OLTP queries
  // do not clone unrelated catalog descriptors on every execution.
  let plan_ref_scan = PlanIr::as_ref(plan_rc);
  let hnsw_guc = (!plan_ref_scan.hnsw_li.is_empty()).then(|| Rc::new(ctx.guc.clone()));
  let hnsw_guc_update_li = Rc::clone(&ctx.guc_update_li);
  let hnsw_budget = ctx.budget;
  let mut ref_table_id_li: Vec<TableId> = Vec::new();
  let mut ref_view_id_li: Vec<u32> = Vec::new();
  for node in plan_ref_scan.node_li {
    match node {
      PlanNode::Scan(scan) => {
        if !ref_table_id_li.contains(&scan.table_id) {
          ref_table_id_li.push(scan.table_id);
        }
      }
      PlanNode::IndexScan(scan) => {
        if !ref_table_id_li.contains(&scan.table_id) {
          ref_table_id_li.push(scan.table_id);
        }
      }
      PlanNode::ViewScan(view) if !ref_view_id_li.contains(&view.view_id) => {
        ref_view_id_li.push(view.view_id);
      }
      _ => {}
    }
  }
  let has_view_scan = !ref_view_id_li.is_empty();
  let catalog_opt = has_view_scan
    .then_some(ctx.catalog.as_ref())
    .flatten()
    .cloned();
  let view_li: Vec<ViewEntry> = if has_view_scan {
    let dir_borrow = dir.borrow();
    let mut collected: Vec<ViewEntry> = dir_borrow
      .view_li(org_id, DatabaseId::new(auth.db_id.get()))
      .filter(|view| ref_view_id_li.contains(&view.meta.view_id))
      .cloned()
      .collect();
    let mut missing_view_id_li: Vec<u32> = ref_view_id_li
      .iter()
      .copied()
      .filter(|vid| !collected.iter().any(|view| view.meta.view_id == *vid))
      .collect();
    if !missing_view_id_li.is_empty() {
      for view in cron_view_entries() {
        if let Some(pos) = missing_view_id_li
          .iter()
          .position(|vid| *vid == view.meta.view_id)
        {
          missing_view_id_li.swap_remove(pos);
          collected.push(view);
        }
      }
    }
    if !missing_view_id_li.is_empty() {
      for view in mail_view_entries() {
        if let Some(pos) = missing_view_id_li
          .iter()
          .position(|vid| *vid == view.meta.view_id)
        {
          missing_view_id_li.swap_remove(pos);
          collected.push(view);
        }
      }
    }
    collected
  } else {
    Vec::new()
  };
  // Non-materialized views are bound and compiled once per ViewScan node up
  // front, so their subplans take the same constant folding and local
  // execution path as top-level queries. Bind and privilege failures are
  // cached in `view_exec_map` so `build_view_scan_exec` does not re-bind the
  // same failing view; only a compiler fallback requests the full table map.
  let view_exec_map: ViewExecMap<B> = Rc::new(RefCell::new(HashMap::default()));
  let mut needs_full_table_map = false;
  if has_view_scan {
    let path_ref_li: Vec<&str> = search_li.iter().map(String::as_str).collect();
    for (index, node) in plan_ref_scan.node_li.iter().enumerate() {
      let PlanNode::ViewScan(view) = node else {
        continue;
      };
      let Some(entry) = view_li
        .iter()
        .find(|item| item.meta.view_id == view.view_id)
      else {
        continue;
      };
      if entry.materialized {
        if let Some(backing_id) = entry.backing_table
          && !ref_table_id_li.contains(&backing_id)
        {
          ref_table_id_li.push(backing_id);
        }
        continue;
      }
      if entry.query_sql.is_empty() {
        continue;
      }
      let Some(catalog) = catalog_opt.as_ref() else {
        continue;
      };
      let bind_ctx = BindContext::new(
        org_id,
        DatabaseId::new(auth.db_id.get()),
        auth.db_name.as_ref(),
        auth.principal_name.as_ref(),
      )
      .with_search_path(&path_ref_li);
      let role_ctx = RoleContext {
        role_id,
        is_superuser: auth.is_superuser,
        bypass_rls,
        cap_mask,
      };
      let mut sub_plan = match bind_sql(catalog.as_ref(), bind_ctx, role_ctx, &entry.query_sql) {
        Ok(plan) => plan,
        Err(_err) => {
          view_exec_map.borrow_mut().insert(
            PlanId(index as u32),
            ViewPrecompile::BindErr("view definition could not bind"),
          );
          continue;
        }
      };
      if let Err(err) = check_billing_privilege(&sub_plan, &auth) {
        view_exec_map
          .borrow_mut()
          .insert(PlanId(index as u32), ViewPrecompile::DiagErr(err));
        continue;
      }
      if let Err(err) = check_plan_table_priv_with_transition(
        &engine_rc,
        &auth,
        Some(catalog.as_ref()),
        &sub_plan,
        transition_table_map.as_deref(),
        backend_pid,
      ) {
        view_exec_map
          .borrow_mut()
          .insert(PlanId(index as u32), ViewPrecompile::DiagErr(err));
        continue;
      }
      let _ = OptimizerPipeline::optimize_logical(&mut sub_plan, dialect_policy::<PgDialect>());
      for sub_node in PlanIr::as_ref(&sub_plan).node_li {
        match sub_node {
          PlanNode::Scan(scan) => {
            if !ref_table_id_li.contains(&scan.table_id) {
              ref_table_id_li.push(scan.table_id);
            }
          }
          PlanNode::IndexScan(scan) => {
            if !ref_table_id_li.contains(&scan.table_id) {
              ref_table_id_li.push(scan.table_id);
            }
          }
          PlanNode::ViewScan(_) => {
            needs_full_table_map = true;
          }
          _ => {}
        }
      }
      let sub_rc = Rc::new(sub_plan);
      let exec = match compile_plan_rc_with_spi(
        ctx,
        Rc::clone(&sub_rc),
        param_li,
        PlanCompileCfg {
          sys_host: sys_host.clone(),
          cte_state: HashMap::default(),
          gin: GinPushdown::default(),
          scan_stat: None,
          outer: None,
          sql_srf: HashMap::default(),
          reorder_report: None,
          stats: None,
          static_scans: static_scans.clone(),
        },
      ) {
        Ok(exec) => Some(Box::new(exec)),
        Err(_err) => {
          needs_full_table_map = true;
          None
        }
      };
      view_exec_map.borrow_mut().insert(
        PlanId(index as u32),
        ViewPrecompile::Ready {
          exec,
          sub_plan: sub_rc,
        },
      );
    }
  }
  let table_map: Rc<HashMap<TableId, TableMeta>> = Rc::new({
    let dir_borrow = dir.borrow();
    let mut map: HashMap<TableId, TableMeta> = dir_borrow
      .table_li(org_id, DatabaseId::new(auth.db_id.get()))
      .filter(|(_, embed)| needs_full_table_map || ref_table_id_li.contains(&embed.meta.table_id))
      .map(|(_, embed)| {
        let meta = ctx
          .private_meta(&embed.meta, embed.temp_owner)
          .unwrap_or(&embed.meta);
        (meta.table_id, meta.clone())
      })
      .collect();
    for schema in engine_rc.static_schemas() {
      let tid = TableId::new(schema.table_id.get());
      if needs_full_table_map || ref_table_id_li.contains(&tid) {
        map.insert(
          tid,
          to_pg_table_meta(schema, org_id, DatabaseId::new(auth.db_id.get())),
        );
      }
    }
    map
  });
  // Pre-collect partition child maps per scan node in this query.
  let (part_child_map, part_dir_map) =
    collect_part_child_map(engine_rc.as_ref(), &auth, &plan_ref_scan, &table_map);

  let pk_plan_cell = Rc::clone(&plan_cell);
  let pk_table_map = Rc::clone(&table_map);
  let pk_txn = txn.clone();
  let pk_slot = Rc::clone(&shared_slot);
  let pk_transition_table_map = transition_table_map.clone();
  let pk_part_child_map = part_child_map.clone();
  let pk_fn = move |plan: &PlanRef<'_>, id: PlanId| -> ExecResult<Option<PkScanPart<B>>> {
    let owner = Rc::clone(&pk_plan_cell.borrow());
    build_pk_scan_part_opt(PkScanPartReq {
      plan,
      id,
      plan_owner: &owner,
      txn: &pk_txn,
      param_owned: &pk_slot.param_li,
      table_map: &pk_table_map,
      transition_table_map: pk_transition_table_map.as_deref(),
      part_child_map: &pk_part_child_map,
    })
  };
  let leaf_fn =
    move |plan: &PlanRef<'_>, id: PlanId, outer: LeafOuter<'_>, plan_for_leaf: &Rc<PlanIr>| {
      let Some(node) = plan.node(id) else {
        return Ok(None);
      };
      match node {
        PlanNode::Scan(scan) => {
          if let Some(map) = &transition_table_map
            && let Some(exec) =
              ctx::transition_scan_exec(map, plan_for_leaf, &shared_slot.param_li, plan, scan)?
          {
            return Ok(Some(exec));
          }
          let Some(meta) = table_map.get(&scan.table_id).cloned() else {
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
            slot: &shared_slot,
            now_micro: Some(stmt_now_micro),
          });
          if scan.table_id.get() <= SpiTableId::STATIC_MAX
            && let Some(schema) = engine_rc.static_schema(scan.table_id)
          {
            let scan_plan = static_scans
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
            if let Some(pred) = build_scan_residual(scan.filter, plan_for_leaf, &shared_slot) {
              let exec_schema = exec.schema().to_vec();
              exec = PhysExec::Filter(FilterExec::new(Box::new(exec), pred, exec_schema));
            }
            return Ok(Some(Box::new(exec)));
          }
          let handle = handle_col(&meta);
          let store = TableStore::new(meta.clone(), handle).map_err(ExecError::from)?;
          let child_meta_li = part_child_map.get(&scan.table_id);
          let is_partitioned = child_meta_li.is_some();
          let scan_lock = scan_lock_of(plan, id);

          // 1. GIN candidate pushdown when a `to_tsvector(col) @@ query` or stored `tsvector @@ query` predicate matched.
          if !is_partitioned && let Some(cand_li) = gin_cand_map.get(&id) {
            // A full-text candidate list is a predicate read: rows may appear or
            // disappear between the candidate scan and this lookup, so the table
            // epoch must stay tracked even though the lookup itself is by handle.
            return Ok(Some(build_point_get_exec(PointGetSpec {
              store,
              txn: txn.clone(),
              handle_li: cand_li.clone(),
              projection,
              out_ty,
              sys_col_li: scan.sys_col_li.clone(),
              residual: build_scan_residual(scan.filter, plan_for_leaf, &shared_slot),
              lock: scan_lock,
              shape: ReadShape::Predicate,
            })));
          }

          // 2. Bind predicates that were collected before leaf construction.
          if !is_partitioned
            && let Some(pk_handle_li) = extract_pk_point_handle_li_with_prefix(
              plan,
              &pred_ctx.direct_pred_li,
              &PkPointCtx {
                meta: &meta,
                projection: Some(&projection),
                now_micro: Some(stmt_now_micro),
              },
              &shared_slot,
              &pred_ctx.eq_li,
            )
          {
            return Ok(Some(build_point_get_exec(PointGetSpec {
              store,
              txn: txn.clone(),
              handle_li: pk_handle_li,
              projection,
              out_ty,
              sys_col_li: scan.sys_col_li.clone(),
              residual: build_scan_residual(scan.filter, plan_for_leaf, &shared_slot),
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
            slot: &shared_slot,
            now_micro: Some(stmt_now_micro),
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

          // 3. Transactional secondary index scan (covering or two-stage lookup).
          if !is_partitioned
            && scan.sys_col_li.is_empty()
            && scan_lock.is_none()
            && let Some(idx_pick) =
              select_best_secondary_index_with_stats(&hint_ctx, &range_hint, stats.as_deref())
          {
            let exec = build_secondary_index_exec(SecondaryIndexExecCfg {
              store,
              txn: txn.clone(),
              meta: &meta,
              index: idx_pick.index.clone(),
              projection,
              used_slot_li: used_slot_li.as_deref(),
              out_ty,
              sys_col_li: &scan.sys_col_li,
              has_lock: false,
              allow_covering: true,
              hint: Some(idx_pick),
              residual: build_scan_residual(scan.filter, plan_for_leaf, &shared_slot),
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
            txn: txn.clone(),
            projection: projection.clone(),
            out_ty,
            range_hint,
            apply_limit: true,
            used_slot_li,
            scan_lock,
            shared_slot: &shared_slot,
          });
          if let Some(child_meta_li) = child_meta_li {
            let pruned_phys_li = part_dir_map.get(&scan.table_id).and_then(|part_dir| {
              prune_partition_phys_li(
                plan,
                &pred_ctx,
                &projection,
                &shared_slot,
                Some(stmt_now_micro),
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
              let child_store =
                TableStore::new(child.clone(), handle_col(child)).map_err(ExecError::from)?;
              store_li.push(child_store);
            }
            table_scan = table_scan
              .with_parent_meta(meta.clone())
              .with_store_li(store_li);
          }
          Ok(Some(Box::new(PhysExec::Scan(Box::new(ScanExec::Table(
            table_scan,
          ))))))
        }
        PlanNode::IndexScan(scan) => {
          let Some(meta) = table_map.get(&scan.table_id).cloned() else {
            return Err(ExecError::Invalid("indexed relation is not in catalog"));
          };
          let handle = handle_col(&meta);
          let store = TableStore::new(meta.clone(), handle).map_err(ExecError::from)?;
          let projection = extract_col_ref_li(plan, scan.col_li.clone())?;
          let out_ty = scan_out_ty(&meta, &projection, &scan.sys_col_li)?;
          if let Some(child_meta_li) = part_child_map.get(&scan.table_id) {
            let table_scan = build_base_table_scan_exec(BaseTableScanReq {
              plan,
              plan_owner: plan_for_leaf,
              scan_filter: scan.filter,
              sys_col_li: scan.sys_col_li.clone(),
              store,
              txn: txn.clone(),
              projection,
              out_ty,
              range_hint: RangeLimitHint::default(),
              apply_limit: false,
              used_slot_li: None,
              scan_lock: None,
              shared_slot: &shared_slot,
            });
            let mut store_li = Vec::with_capacity(child_meta_li.len());
            for child in child_meta_li {
              let child_store =
                TableStore::new(child.clone(), handle_col(child)).map_err(ExecError::from)?;
              store_li.push(child_store);
            }
            let table_scan = table_scan
              .with_parent_meta(meta.clone())
              .with_store_li(store_li);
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
              slot: &shared_slot,
              now_micro: Some(stmt_now_micro),
            });
            let used_slot_li = compute_scan_used_slot_li(plan, id, projection.len());
            let hint_ctx = ScanHintCtx {
              plan,
              scan_id: id,
              pred_ctx: &pred_ctx,
              meta: &meta,
              projection: &projection,
              used_slot_li: used_slot_li.as_deref(),
              slot: &shared_slot,
              now_micro: Some(stmt_now_micro),
            };
            let hint = is_index_usable(&index)
              .then(|| build_index_lookup_hint(&hint_ctx, &index))
              .flatten();
            let hnsw = plan.hnsw_ann_of(id).cloned().map(|ann| HnswExecCfg {
              ann,
              plan: Rc::clone(plan_for_leaf),
              engine: Rc::clone(&engine_rc),
              sys_host: sys_host.clone(),
              guc: hnsw_guc.clone(),
              guc_update_li: Some(Rc::clone(&hnsw_guc_update_li)),
              param_li: shared_slot.param_li.clone(),
              effect: Rc::clone(&effect),
              now_micro: Some(stmt_now_micro),
              budget: hnsw_budget,
            });
            let exec = build_secondary_index_exec(SecondaryIndexExecCfg {
              store,
              txn: txn.clone(),
              meta: &meta,
              index,
              projection,
              used_slot_li: used_slot_li.as_deref(),
              out_ty,
              sys_col_li: &scan.sys_col_li,
              has_lock: false,
              allow_covering: scan.index_only,
              hint,
              residual: build_scan_residual(scan.filter, plan_for_leaf, &shared_slot),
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
            txn: txn.clone(),
            projection,
            out_ty,
            range_hint: RangeLimitHint::default(),
            apply_limit: false,
            used_slot_li: None,
            scan_lock,
            shared_slot: &shared_slot,
          });
          Ok(Some(Box::new(PhysExec::Scan(Box::new(ScanExec::Table(
            table_scan,
          ))))))
        }
        PlanNode::SysViewScan(scan) => build_sys_scan_exec(SysScanCfg {
          scan_id: id,
          scan,
          effect: Some(effect.as_ref()),
          plan_rc: plan_for_leaf,
          param_owned: &shared_slot.param_li,
          sys_host: sys_host.clone(),
          now_micro: stmt_now_micro,
        })
        .map(|exec| Some(Box::new(exec))),
        PlanNode::TableFunc(func) => build_table_func_exec(TableFuncReq {
          plan,
          plan_for_leaf,
          id,
          func: func.as_ref(),
          shared_slot: &shared_slot,
          outer,
          sql_srf: &sql_srf,
        }),
        PlanNode::ViewScan(view) => build_view_scan_exec(ViewScanReq {
          plan_for_leaf,
          id,
          view,
          view_exec_map: &view_exec_map,
          view_li: &view_li,
          table_map: &table_map,
          txn: txn.clone(),
          effect: Rc::clone(&effect),
          engine_rc: Rc::clone(&engine_rc),
          auth: &auth,
          catalog_opt: &catalog_opt,
          backend_pid,
          sys_host: sys_host.clone(),
          shared_slot: &shared_slot,
          static_scans: static_scans.clone(),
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
