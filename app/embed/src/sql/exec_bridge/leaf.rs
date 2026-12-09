//! Leaf operator construction for scans, views and table functions.

use anydb_exec::{Error as ExecError, Result as ExecResult};

use super::{LeafOuter, prelude::*, *};

/// Plan artifacts the leaf builder needs: the bound plan, the splitter output
/// and the DAG compiled once from it.
pub(super) struct LeafPlan<'a> {
  /// Bound plan the leaf builder resolves nodes against.
  pub(super) plan_rc: &'a Rc<PlanIr>,
  /// Splitter output for this query.
  pub(super) pushdown: &'a PushdownPlan,
  /// Precompiled DAG of the pushed scan pipeline, when it is safe to run.
  pub(super) scan_dag: Option<(PlanId, CompiledDag)>,
}

/// Closure-backed builder that forwards the correlated outer stack.
struct LeafFn<F>(F);

impl<F> LeafBuilder for LeafFn<F>
where
  F: FnMut(&PlanRef<'_>, PlanId, LeafOuter<'_>) -> ExecResult<Option<Box<PhysExec>>> + 'static,
{
  fn build_leaf(&mut self, plan: &PlanRef<'_>, id: PlanId) -> ExecResult<Option<Box<PhysExec>>> {
    self.0(plan, id, None)
  }

  fn build_leaf_with_outer(
    &mut self,
    plan: &PlanRef<'_>,
    id: PlanId,
    outer: LeafOuter<'_>,
  ) -> ExecResult<Option<Box<PhysExec>>> {
    self.0(plan, id, outer)
  }
}

pub(super) fn make_leaf_fn(
  ctx: &BridgeCtx<'_>,
  leaf_plan: LeafPlan<'_>,
  param_li: &[OwnedDatum],
  sys_host: Option<Rc<PgHost>>,
  gin_cand_map: HashMap<PlanId, Vec<Handle>>,
) -> Rc<RefCell<impl LeafBuilder + 'static>> {
  let LeafPlan {
    plan_rc,
    pushdown,
    scan_dag,
  } = leaf_plan;
  let dag_backend = ctx.engine.try_kv_backend().ok();
  let copr_client = ctx.engine.copr_client.clone();
  // A mock-backed engine truncates the pushed pipeline before its `Selection`,
  // so a scan-filter predicate must be reapplied locally above the DAG.
  let dag_omits_selection = ctx.engine.real_client.is_none();
  let txn_start_ts = ctx.txn_start_ts;
  let txn = Rc::clone(&ctx.txn);
  let auth = ctx.auth.clone();
  let bypass_rls = ctx.bypass_rls;
  let search_li = util::effective_search_path(Some(ctx.guc));
  let param_owned = param_li.to_vec();
  let stmt_now_micro = ctx.stmt_now_micro;
  let plan_for_leaf = Rc::clone(plan_rc);
  let pushdown_clone = pushdown.clone();
  let dir = Rc::clone(&ctx.engine.dir);
  let tier2_snapshot = &ctx.engine.tier2;
  let transition_table_map = ctx.transition_table_map.clone();

  // Pre-collect only referenced tables and (when needed) views so OLTP queries
  // do not clone unrelated catalog descriptors on every execution.
  let plan_ref_scan = PlanIr::as_ref(plan_rc);
  let mut ref_table_id_li: Vec<TableId> = Vec::new();
  let mut has_view_or_sys_scan = false;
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
      PlanNode::ViewScan(_) | PlanNode::SysViewScan(_) => {
        has_view_or_sys_scan = true;
      }
      _ => {}
    }
  }
  let catalog_opt = has_view_or_sys_scan
    .then_some(ctx.catalog.as_ref())
    .flatten()
    .cloned();
  let view_li: Vec<ViewEntry> = if has_view_or_sys_scan {
    let dir_borrow = dir.borrow();
    let collected: Vec<ViewEntry> = dir_borrow
      .view_li(auth.tenant_id, auth.db_id)
      .cloned()
      .collect();
    for view in &collected {
      if let Some(backing_id) = view.backing_table
        && !ref_table_id_li.contains(&backing_id)
      {
        ref_table_id_li.push(backing_id);
      }
    }
    collected
  } else {
    Vec::new()
  };
  let table_map: HashMap<TableId, TableMeta> = {
    let dir_borrow = dir.borrow();
    dir_borrow
      .table_li(auth.tenant_id, auth.db_id)
      .filter(|(_, embed)| has_view_or_sys_scan || ref_table_id_li.contains(&embed.meta.table_id))
      .map(|(_, embed)| (embed.meta.table_id, embed.meta.clone()))
      .collect()
  };

  // Pre-collect partition child maps per scan node in this query.
  let mut part_child_map: HashMap<TableId, Vec<TableMeta>> = HashMap::default();
  for node in plan_ref_scan.node_li.iter() {
    if let PlanNode::Scan(scan) = node
      && let Some(meta) = table_map.get(&scan.table_id)
      && tier2_snapshot.is_partitioned(meta.tenant_id, meta.db_id, meta.name.as_str())
    {
      let dir_borrow = dir.borrow();
      let mut stack =
        tier2_snapshot.partition_child_li(meta.tenant_id, meta.db_id, meta.name.as_str());
      let mut child_li = Vec::new();
      while let Some(route) = stack.pop() {
        if tier2_snapshot.is_partitioned(meta.tenant_id, meta.db_id, &route.child_name) {
          stack.extend(tier2_snapshot.partition_child_li(
            meta.tenant_id,
            meta.db_id,
            &route.child_name,
          ));
          continue;
        }
        if let Some(child) = dir_borrow.table(auth.tenant_id, auth.db_id, &route.child_name) {
          child_li.push(child.meta.clone());
        }
      }
      part_child_map.insert(meta.table_id, child_li);
    }
  }

  let leaf_fn = move |plan: &PlanRef<'_>, id: PlanId, outer: LeafOuter<'_>| {
    let Some(node) = plan.node(id) else {
      return Ok(None);
    };
    match node {
      PlanNode::Scan(scan) => {
        if let Some(map) = &transition_table_map
          && let Some(exec) =
            ctx::transition_scan_exec(map, &plan_for_leaf, &param_owned, plan, scan)?
        {
          return Ok(Some(exec));
        }
        let Some(meta) = table_map.get(&scan.table_id).cloned() else {
          return Err(ExecError::Invalid("scanned relation is not in catalog"));
        };
        let handle = handle_col(&meta);
        let store = TableStore::new(meta.clone(), handle).map_err(ExecError::Store)?;
        let projection = extract_col_ref_li(plan, scan.col_li.clone())?;
        let mut out_ty: Vec<SqlType> = projection
          .iter()
          .map(|cid| {
            meta
              .column(*cid)
              .map_or(SqlType::Unknown, |col| col.pg_type)
          })
          .collect();
        for sys in &scan.sys_col_li {
          out_ty.push(sys.sql_type());
        }
        let residual = scan.filter.map(|expr| {
          Predicate::Bound(ScalarExpr::Bound {
            plan: Rc::clone(&plan_for_leaf),
            expr,
            slot: SlotValue {
              param_li: param_owned.clone(),
              ..SlotValue::default()
            },
          })
        });
        let child_meta_li = part_child_map.get(&scan.table_id);
        let is_partitioned = child_meta_li.is_some();
        let scan_lock = plan
          .lock_li
          .iter()
          .find(|spec| spec.plan == id)
          .map(|spec| {
            let strength = match spec.strength {
              AstLockStrength::Update => StoreLockStrength::Update,
              AstLockStrength::NoKeyUpdate => StoreLockStrength::NoKeyUpdate,
              AstLockStrength::Share => StoreLockStrength::Share,
              AstLockStrength::KeyShare => StoreLockStrength::KeyShare,
            };
            let policy = match spec.wait {
              AstLockWait::Block => LockWait::Block,
              AstLockWait::NoWait => LockWait::NoWait,
              AstLockWait::SkipLocked => LockWait::SkipLocked,
            };
            (strength, policy)
          });

        // 1. GIN candidate pushdown when a `to_tsvector(col) @@ query` or stored `tsvector @@ query` predicate matched.
        if !is_partitioned && let Some(cand_li) = gin_cand_map.get(&id) {
          return Ok(Some(build_point_get_exec(PointGetSpec {
            store,
            txn: Rc::clone(&txn),
            handle_li: cand_li.clone(),
            projection,
            out_ty,
            sys_col_li: scan.sys_col_li.clone(),
            residual,
            lock: scan_lock,
          })));
        }

        // 2. Collect local + equivalence-propagated predicates across enclosing filters and inner joins.
        let pred_ctx = collect_scan_context_pred(&ScanPredReq {
          plan,
          scan_id: id,
          scan_filter: scan.filter,
          meta: &meta,
          projection: &projection,
          slot: &eval_slot_val(&param_owned),
          now_micro: Some(stmt_now_micro),
        });
        let eval_slot = SlotValue {
          param_li: param_owned.clone(),
          ..SlotValue::default()
        };
        if !is_partitioned
          && let Some(pk_handle_li) = extract_pk_point_handle_li_with_prefix(
            plan,
            &pred_ctx.direct_pred_li,
            &PkPointCtx {
              meta: &meta,
              projection: Some(&projection),
              now_micro: Some(stmt_now_micro),
            },
            &eval_slot,
            &pred_ctx.eq_li,
          )
        {
          return Ok(Some(build_point_get_exec(PointGetSpec {
            store,
            txn: Rc::clone(&txn),
            handle_li: pk_handle_li,
            projection,
            out_ty,
            sys_col_li: scan.sys_col_li.clone(),
            residual,
            lock: scan_lock,
          })));
        }

        let hint_ctx = ScanHintCtx {
          plan,
          scan_id: id,
          pred_ctx: &pred_ctx,
          meta: &meta,
          projection: &projection,
          slot: &eval_slot,
          now_micro: Some(stmt_now_micro),
        };
        let range_hint = if !is_partitioned {
          extract_pk_range_and_limit_ctx(&hint_ctx)
        } else {
          RangeLimitHint::default()
        };

        // 3. Transactional secondary index lookup; the index side streams from
        // TiKV through the shared coprocessor client when one exists.
        if !is_partitioned
          && scan.sys_col_li.is_empty()
          && scan_lock.is_none()
          && let Some(idx_pick) = select_best_secondary_index(&hint_ctx, &range_hint)
        {
          let mut lookup = IndexLookUpExec::from_index(
            store,
            Rc::clone(&txn),
            idx_pick.index,
            projection,
            out_ty,
          )?;
          if let Some(shared_copr) = &copr_client {
            lookup = lookup.with_copr(Rc::clone(shared_copr));
          }
          // `pushdown.range_li` holds primary-key bound derived from the scan
          // key slot, not bound of this locally chosen secondary index.
          lookup = lookup.with_range(idx_pick.start, idx_pick.stop);
          if idx_pick.reverse {
            lookup = lookup.with_reverse(true);
          }
          if let Some(lim) = idx_pick.limit {
            lookup = lookup.with_limit(lim);
          }
          if let Some(pred) = residual {
            lookup = lookup.with_residual(pred);
          }
          return Ok(Some(Box::new(PhysExec::Scan(Box::new(
            ScanExec::IndexLookUp(lookup),
          )))));
        }

        // 4. Real TiKV coprocessor DAG compiled once from the splitter output.
        if let Some((dag_scan_id, compiled)) = &scan_dag
          && *dag_scan_id == id
          && !is_partitioned
          && scan_lock.is_none()
        {
          // Consume the splitter's pruned ranges wherever the storage handle
          // form is known; the locally derived bound cover the remaining
          // shapes (for example a key bound that cannot be proven).
          let dag_range_li = match pushdown_row_span_li(&store, &meta, &pushdown_clone.range_li) {
            Some(range_li) if !range_li.is_empty() => range_li,
            _ => {
              if !range_hint.range_li.is_empty() {
                range_hint
                  .range_li
                  .iter()
                  .map(|(s, e)| store.row_span(s.as_deref(), e.as_deref()))
                  .filter(|(s, e)| e.is_empty() || s < e)
                  .collect()
              } else {
                let (s, e) =
                  store.row_span(range_hint.start.as_deref(), range_hint.stop.as_deref());
                if e.is_empty() || s < e {
                  vec![(s, e)]
                } else {
                  Vec::new()
                }
              }
            }
          };
          if dag_range_li.is_empty() {
            return Ok(Some(Box::new(PhysExec::Values(ValuesExec::new(
              out_ty,
              Vec::new(),
            )))));
          }
          // A pruned key range starts or ends on a row boundary. Paging
          // resumes from a returned key, which would skip that boundary row,
          // so only the full-table span keeps paging enabled.
          let full_span = store.row_span(None, None);
          let paging_size = if dag_range_li.len() == 1 && dag_range_li[0] == full_span {
            compiled.paging_size()
          } else {
            0
          };
          let read_mode = dag_read_mode(pushdown_clone.read);
          let busy_ms = u32::try_from(pushdown_clone.read.busy_threshold_ms).unwrap_or(u32::MAX);
          let mut dag = TiKvDagExec::new(
            dag_backend.clone().ok_or(ExecError::Unsupported(
              "no TiKV client is attached to this engine",
            ))?,
            compiled.plan.clone(),
            dag_range_li[0].0.clone(),
            dag_range_li[0].1.clone(),
            txn_start_ts,
            out_ty.clone(),
          )
          .with_range_li(dag_range_li)
          .with_cop_cache(pushdown_clone.read.cop_cache)
          .with_read_mode(read_mode)
          .with_busy_threshold_ms(busy_ms)
          .with_paging_size(paging_size)
          .with_epoch(Rc::clone(&txn), meta.phys_table_id, meta.scope_id);
          if let Some(shared_copr) = &copr_client {
            dag = dag.with_client(Rc::clone(shared_copr));
          }
          let exec: Box<PhysExec> = Box::new(PhysExec::Scan(Box::new(ScanExec::Dag(dag))));
          let needs_local_filter = dag_omits_selection
            || pushdown_clone
              .local_li
              .iter()
              .any(|local| matches!(local, LocalExec::LocalFilter { .. }));
          if needs_local_filter && let Some(pred) = residual {
            return Ok(Some(Box::new(PhysExec::Filter(FilterExec::new(
              exec, pred, out_ty,
            )))));
          }
          return Ok(Some(exec));
        }
        let mut table_scan = TableScanExec::new(store, Rc::clone(&txn), projection.clone(), out_ty)
          .with_sys_col_li(scan.sys_col_li.clone());
        if let Some((strength, policy)) = scan_lock {
          table_scan = table_scan.with_lock(strength, policy);
        }
        if let Some(used_slot_li) = compute_scan_used_slot_li(
          plan,
          id,
          projection.len().saturating_add(scan.sys_col_li.len()),
        ) && used_slot_li.len() < projection.len().saturating_add(scan.sys_col_li.len())
        {
          table_scan = table_scan.with_decode_slot_li(used_slot_li);
        }
        if !range_hint.range_li.is_empty() {
          table_scan = table_scan.with_range_li(range_hint.range_li);
        } else {
          if let Some(start) = range_hint.start {
            table_scan = table_scan.with_start(start);
          }
          if let Some(stop) = range_hint.stop {
            table_scan = table_scan.with_stop(stop);
          }
        }
        if range_hint.reverse {
          table_scan = table_scan.with_reverse(true);
        }
        if let Some(limit) = range_hint.limit {
          table_scan = table_scan.with_limit(limit);
        }
        if let Some(child_meta_li) = child_meta_li {
          let mut store_li = Vec::with_capacity(child_meta_li.len());
          for child in child_meta_li {
            let child_store =
              TableStore::new(child.clone(), handle_col(child)).map_err(ExecError::Store)?;
            store_li.push(child_store);
          }
          table_scan = table_scan
            .with_parent_meta(meta.clone())
            .with_store_li(store_li);
        }
        if let Some(pred) = residual {
          table_scan = table_scan.with_residual(pred);
          if let Some(filter_expr) = scan.filter {
            let mut filter_slot_li = Vec::new();
            collect_expr_col(plan, filter_expr, projection.len(), &mut filter_slot_li);
            filter_slot_li.sort_unstable();
            filter_slot_li.dedup();
            if !filter_slot_li.is_empty() {
              table_scan = table_scan.with_filter_slot_li(filter_slot_li);
            }
          }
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
        let store = TableStore::new(meta.clone(), handle).map_err(ExecError::Store)?;
        let projection = extract_col_ref_li(plan, scan.col_li.clone())?;
        let out_ty: Vec<SqlType> = projection
          .iter()
          .map(|cid| {
            meta
              .column(*cid)
              .map_or(SqlType::Unknown, |col| col.pg_type)
          })
          .collect();
        let residual = scan.filter.map(|expr| {
          Predicate::Bound(ScalarExpr::Bound {
            plan: Rc::clone(&plan_for_leaf),
            expr,
            slot: SlotValue {
              param_li: param_owned.clone(),
              ..SlotValue::default()
            },
          })
        });
        if let Some(index) = meta
          .index_li
          .iter()
          .find(|item| item.index_id == scan.index_id)
          .cloned()
        {
          let eval_slot = eval_slot_val(&param_owned);
          let pred_ctx = collect_scan_context_pred(&ScanPredReq {
            plan,
            scan_id: id,
            scan_filter: scan.filter,
            meta: &meta,
            projection: &projection,
            slot: &eval_slot,
            now_micro: Some(stmt_now_micro),
          });
          let mut lookup = IndexLookUpExec::from_index(
            store,
            Rc::clone(&txn),
            index.clone(),
            projection.clone(),
            out_ty,
          )?;
          if let Some(shared_copr) = &copr_client {
            lookup = lookup.with_copr(Rc::clone(shared_copr));
          }
          if let Some((start, stop)) = pushdown_index_range(&meta, &index, &pushdown_clone.range_li)
          {
            lookup = lookup.with_range(start, stop);
          }
          let hint_ctx = ScanHintCtx {
            plan,
            scan_id: id,
            pred_ctx: &pred_ctx,
            meta: &meta,
            projection: &projection,
            slot: &eval_slot,
            now_micro: Some(stmt_now_micro),
          };
          if index.pred_raw.is_none()
            && index.expr_raw.is_none()
            && index.key_attr_li.iter().all(IndexKeyAttr::is_default)
            && !index.key_col_li.is_empty()
            && let Some(idx_hint) = build_index_lookup_hint(&hint_ctx, &index)
          {
            lookup = lookup.with_range(idx_hint.start, idx_hint.stop);
            if idx_hint.reverse {
              lookup = lookup.with_reverse(true);
            }
            if let Some(lim) = idx_hint.limit {
              lookup = lookup.with_limit(lim);
            }
          }
          if let Some(pred) = residual {
            lookup = lookup.with_residual(pred);
          }
          return Ok(Some(Box::new(PhysExec::Scan(Box::new(
            ScanExec::IndexLookUp(lookup),
          )))));
        }
        let proj_len = projection.len();
        let mut table_scan = TableScanExec::new(store, Rc::clone(&txn), projection, out_ty);
        if let Some(pred) = residual {
          table_scan = table_scan.with_residual(pred);
          if let Some(filter_expr) = scan.filter {
            let mut filter_slot_li = Vec::new();
            collect_expr_col(plan, filter_expr, proj_len, &mut filter_slot_li);
            filter_slot_li.sort_unstable();
            filter_slot_li.dedup();
            if !filter_slot_li.is_empty() {
              table_scan = table_scan.with_filter_slot_li(filter_slot_li);
            }
          }
        }
        Ok(Some(Box::new(PhysExec::Scan(Box::new(ScanExec::Table(
          table_scan,
        ))))))
      }
      PlanNode::SysViewScan(scan) => build_sys_scan_exec(SysScanCfg {
        scan_id: id,
        scan,
        plan_rc: &plan_for_leaf,
        param_owned: &param_owned,
        sys_host: sys_host.clone(),
        now_micro: stmt_now_micro,
      })
      .map(|exec| Some(Box::new(exec))),
      PlanNode::TableFunc(func) => {
        let arg_li = extract_expr_ref_li(plan, func.arg_li.clone())?;
        let slot = SlotValue {
          param_li: param_owned.clone(),
          outer_shared: outer.cloned(),
          ..SlotValue::default()
        };
        let env = EvalEnv {
          host: sys_host.as_deref(),
          policy: dialect_policy::<PgDialect>(),
          now_micro: Some(stmt_now_micro),
          effect: sys_host.as_ref().and_then(|host| host.effect()),
        };
        let mut eval_arg_li = Vec::with_capacity(arg_li.len());
        for expr in arg_li {
          eval_arg_li.push(eval_expr_env(plan, expr, &[], &slot, env)?);
        }
        if func.func == TableFunc::ExtSrf {
          let host = sys_host.as_ref().ok_or(ExecError::Invalid(
            "session context missing for extension set-returning function",
          ))?;
          let fname = func.ext_func_name.as_ref().map_or("", LocalHipStr::as_str);
          let (func_def, raw_row_li) = eval_plugin_srf(host, fname, &eval_arg_li)?;
          let base_col_li = func.col_len.max(1) as usize;
          let col_cnt = if func.ordinality {
            base_col_li + 1
          } else {
            base_col_li
          };
          let mut out_ty = vec![SqlType::Unknown; col_cnt];
          for (i, ty) in out_ty.iter_mut().take(base_col_li).enumerate() {
            *ty = func_def
              .out_col_li
              .get(i)
              .map_or(func_def.ret_ty, |(_, col_ty)| *col_ty);
          }
          if func.ordinality
            && let Some(last) = out_ty.last_mut()
          {
            *last = SqlType::Int8;
          }
          let mut row_li = Vec::with_capacity(raw_row_li.len());
          for (row_idx, mut row) in raw_row_li.into_iter().enumerate() {
            while row.len() < base_col_li {
              row.push(OwnedDatum::Null);
            }
            for (col_idx, val) in row.iter().take(base_col_li).enumerate() {
              if out_ty[col_idx] == SqlType::Unknown
                && let Some(ty) = val.as_datum().sql_type()
              {
                out_ty[col_idx] = ty;
              }
            }
            if func.ordinality {
              row.truncate(base_col_li);
              row.push(OwnedDatum::Int8(
                i64::try_from(row_idx + 1).unwrap_or(i64::MAX),
              ));
            } else {
              row.truncate(base_col_li);
            }
            row_li.push(row);
          }
          return Ok(Some(Box::new(PhysExec::Values(ValuesExec::new(
            out_ty, row_li,
          )))));
        }
        let col_li: Vec<Vec<OwnedDatum>> = match func.func {
          TableFunc::GenerateSeries => vec![generate_series(&eval_arg_li)?],
          TableFunc::Unnest | TableFunc::RowsFrom => {
            eval_arg_li.iter().map(datum_element_li).collect()
          }
          TableFunc::JsonbEach | TableFunc::JsonbEachText => {
            jsonb_each_col_li(func.func, eval_arg_li.first().cloned())?
          }
          TableFunc::JsonbArrayElements | TableFunc::JsonbArrayElementsText => {
            vec![jsonb_array_element_li(
              func.func,
              eval_arg_li.first().cloned(),
            )?]
          }
          TableFunc::JsonbObjectKeys => {
            vec![jsonb_object_key_li(eval_arg_li.first().cloned())?]
          }
          TableFunc::ExtSrf => {
            return Err(ExecError::Unsupported(
              "extension set-returning function reached the builtin table-function path",
            ));
          }
        };
        let row_cnt = col_li.iter().map(Vec::len).max().unwrap_or(0);
        let col_cnt = (col_li.len() + usize::from(func.ordinality)).max(func.col_len as usize);
        let mut row_li = Vec::with_capacity(row_cnt);
        let mut out_ty = vec![SqlType::Unknown; col_cnt];
        for row_idx in 0..row_cnt {
          let mut row = Vec::with_capacity(col_cnt);
          for (col_idx, col) in col_li.iter().enumerate() {
            let val = col.get(row_idx).cloned().unwrap_or(OwnedDatum::Null);
            if out_ty[col_idx] == SqlType::Unknown
              && let Some(ty) = val.as_datum().sql_type()
            {
              out_ty[col_idx] = ty;
            }
            row.push(val);
          }
          if func.ordinality {
            if let Some(ty_slot) = out_ty.get_mut(col_li.len()) {
              *ty_slot = SqlType::Int8;
            }
            row.push(OwnedDatum::Int8(
              i64::try_from(row_idx + 1).unwrap_or(i64::MAX),
            ));
          }
          while row.len() < col_cnt {
            row.push(OwnedDatum::Null);
          }
          row_li.push(row);
        }
        Ok(Some(Box::new(PhysExec::Values(ValuesExec::new(
          out_ty, row_li,
        )))))
      }
      PlanNode::ViewScan(view) => {
        let Some(entry) = view_li
          .iter()
          .find(|item| item.meta.view_id == view.view_id)
        else {
          return Ok(Some(Box::new(PhysExec::Values(ValuesExec::new(
            Vec::new(),
            Vec::new(),
          )))));
        };
        let out_ty: Vec<SqlType> = entry.meta.col_li.iter().map(|col| col.sql_type).collect();
        let mut base_exec = if entry.materialized
          && let Some(backing_id) = entry.backing_table
          && let Some(backing_meta) = table_map.get(&backing_id).cloned()
        {
          let store = TableStore::new(backing_meta.clone(), handle_col(&backing_meta))
            .map_err(ExecError::Store)?;
          let projection = store.full_projection();
          let col_ty: Vec<SqlType> = projection
            .iter()
            .map(|cid| {
              backing_meta
                .column(*cid)
                .map_or(SqlType::Unknown, |c| c.pg_type)
            })
            .collect();
          PhysExec::Scan(Box::new(ScanExec::Table(TableScanExec::new(
            store,
            Rc::clone(&txn),
            projection,
            col_ty,
          ))))
        } else if !entry.query_sql.is_empty()
          && let Some(catalog) = catalog_opt.as_ref()
        {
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
          let mut sub_plan = bind_sql(catalog.as_ref(), bind_ctx, role_ctx, &entry.query_sql)
            .map_err(|_err| ExecError::Unsupported("view definition could not bind"))?;
          let _ = prune_columns(&mut sub_plan);
          let sub_rc = Rc::new(sub_plan);
          let sub_leaf = build_sub_leaf(SubLeafCfg {
            plan_rc: &sub_rc,
            table_map: &table_map,
            txn: Rc::clone(&txn),
            param_owned: &param_owned,
          });
          let mut compiler = Compiler::<PgDialect, PgSysViewProvider, _>::new_rc(sub_rc, sub_leaf)
            .with_param_li(param_owned.clone());
          if let Some(host) = sys_host.as_ref() {
            compiler = compiler.with_sys_host(Rc::clone(host));
          }
          compiler.build_root()?
        } else {
          PhysExec::Values(ValuesExec::new(out_ty.clone(), Vec::new()))
        };
        if let Some(filter) = view.filter {
          let schema = base_exec.schema().to_vec();
          let pred = Predicate::Bound(ScalarExpr::Bound {
            plan: Rc::clone(&plan_for_leaf),
            expr: filter,
            slot: SlotValue {
              param_li: param_owned.clone(),
              ..SlotValue::default()
            },
          });
          base_exec = PhysExec::Filter(FilterExec::new(Box::new(base_exec), pred, schema));
        }
        Ok(Some(Box::new(base_exec)))
      }
      _ => Ok(None),
    }
  };
  Rc::new(RefCell::new(LeafFn(leaf_fn)))
}

/// Inputs used to assemble a [`PointGetExec`] scan node.
pub(super) struct PointGetSpec {
  pub(super) store: TableStore,
  pub(super) txn: Rc<Mutex<SqlTxn>>,
  pub(super) handle_li: Vec<Handle>,
  pub(super) projection: Vec<ColId>,
  pub(super) out_ty: Vec<SqlType>,
  pub(super) sys_col_li: Vec<SystemColumn>,
  pub(super) residual: Option<Predicate>,
  pub(super) lock: Option<(StoreLockStrength, LockWait)>,
}

/// Builds a [`PointGetExec`] boxed operator with optional residual filter and row locks.
pub(super) fn build_point_get_exec(spec: PointGetSpec) -> Box<PhysExec> {
  let mut point = PointGetExec::new(
    spec.store,
    spec.txn,
    spec.handle_li,
    spec.projection,
    spec.out_ty,
  )
  .with_sys_col_li(spec.sys_col_li);
  if let Some(pred) = spec.residual {
    point = point.with_residual(pred);
  }
  if let Some((strength, policy)) = spec.lock {
    point = point.with_lock(strength, policy);
  }
  Box::new(PhysExec::Scan(Box::new(ScanExec::Point(point))))
}
