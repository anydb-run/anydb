//! Closure-backed leaf builder adapter and plan reference precompilation helpers.

use anydb_base::DatabaseId;
use anydb_spi_kv::KvStore;
use anydb_spi_tenant::TenantPlaneSpi;

use super::*;

pub(super) fn collect_plan_rel_refs(node_li: &[PlanNode]) -> (Vec<TableId>, Vec<u32>) {
  let mut ref_table_id_li: Vec<TableId> = Vec::new();
  let mut ref_view_id_li: Vec<u32> = Vec::new();
  for node in node_li {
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
  (ref_table_id_li, ref_view_id_li)
}

pub(super) fn collect_leaf_views<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static>(
  engine: &EngineCtx<B, P>,
  org_id: OrgId,
  db_id: DatabaseId,
  ref_view_id_li: &[u32],
) -> Vec<ViewEntry> {
  if ref_view_id_li.is_empty() {
    return Vec::new();
  }
  let dir_borrow = engine.catalog.dir.borrow();
  let mut collected: Vec<ViewEntry> = dir_borrow
    .view_li(org_id, db_id)
    .filter(|view| ref_view_id_li.contains(&view.meta.view_id))
    .cloned()
    .collect();
  drop(dir_borrow);
  let mut missing_view_id_li: Vec<u32> = ref_view_id_li
    .iter()
    .copied()
    .filter(|vid| !collected.iter().any(|view| view.meta.view_id == *vid))
    .collect();
  for fallback_li in [cron_view_entries(), mail_view_entries()] {
    if missing_view_id_li.is_empty() {
      break;
    }
    for view in fallback_li {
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
}

pub(super) struct ViewCompileCtx<'a, B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static> {
  pub(super) bridge: &'a BridgeCtx<'a, B, P>,
  pub(super) plan_node_li: &'a [PlanNode],
  pub(super) param_li: &'a [OwnedDatum],
  pub(super) org_id: OrgId,
  pub(super) role_id: RoleId,
  pub(super) cap_mask: CapMask,
  pub(super) search_li: &'a [String],
  pub(super) catalog_opt: Option<&'a Rc<EmbedCatalog>>,
  pub(super) view_li: &'a [ViewEntry],
  pub(super) sys_host: Option<&'a Rc<PgQueryHost<B, P>>>,
  pub(super) static_scans: Option<&'a Rc<StaticScanMap<B, P>>>,
}

pub(super) fn precompile_leaf_views<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static>(
  vctx: ViewCompileCtx<'_, B, P>,
  ref_table_id_li: &mut Vec<TableId>,
) -> (ViewExecMap<B>, bool) {
  let view_exec_map: ViewExecMap<B> = Rc::new(RefCell::new(HashMap::default()));
  let mut needs_full_table_map = false;
  if vctx.view_li.is_empty() && vctx.catalog_opt.is_none() {
    return (view_exec_map, false);
  }
  let ctx = vctx.bridge;
  let path_ref_li: Vec<&str> = vctx.search_li.iter().map(String::as_str).collect();
  for (index, node) in vctx.plan_node_li.iter().enumerate() {
    let PlanNode::ViewScan(view) = node else {
      continue;
    };
    let Some(entry) = vctx
      .view_li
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
    let Some(catalog) = vctx.catalog_opt else {
      continue;
    };
    let bind_ctx = BindContext::new(
      vctx.org_id,
      DatabaseId::new(ctx.auth.db_id.get()),
      ctx.auth.db_name.as_ref(),
      ctx.auth.principal_name.as_ref(),
    )
    .with_search_path(&path_ref_li);
    let role_ctx = RoleContext {
      role_id: vctx.role_id,
      is_superuser: ctx.auth.is_superuser,
      bypass_rls: ctx.bypass_rls,
      cap_mask: vctx.cap_mask,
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
    if let Err(err) = check_billing_privilege(&sub_plan, ctx.auth) {
      view_exec_map
        .borrow_mut()
        .insert(PlanId(index as u32), ViewPrecompile::DiagErr(err));
      continue;
    }
    if let Err(err) = check_plan_table_priv_with_transition(
      &ctx.engine_rc,
      ctx.auth,
      Some(catalog.as_ref()),
      &sub_plan,
      ctx.transition_table_map.as_deref(),
      ctx.backend_pid,
    ) {
      view_exec_map
        .borrow_mut()
        .insert(PlanId(index as u32), ViewPrecompile::DiagErr(err));
      continue;
    }
    if let Err(err) =
      OptimizerPipeline::optimize_logical(&mut sub_plan, dialect_policy::<PgDialect>())
    {
      log::debug!("view subplan optimization skipped: {err}");
    }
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
      vctx.param_li,
      PlanCompileCfg {
        sys_host: vctx.sys_host.cloned(),
        cte_state: HashMap::default(),
        gin: GinPushdown::default(),
        scan_stat: None,
        outer: None,
        sql_srf: HashMap::default(),
        reorder_report: None,
        stats: None,
        static_scans: vctx.static_scans.cloned(),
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
  (view_exec_map, needs_full_table_map)
}

pub(super) fn build_leaf_table_map<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static>(
  ctx: &BridgeCtx<'_, B, P>,
  org_id: OrgId,
  db_id: DatabaseId,
  ref_table_id_li: &[TableId],
  needs_full_table_map: bool,
) -> Rc<HashMap<TableId, TableMeta>> {
  let dir_borrow = ctx.engine.catalog.dir.borrow();
  let mut map: HashMap<TableId, TableMeta> = dir_borrow
    .table_li(org_id, db_id)
    .filter(|(_, embed)| needs_full_table_map || ref_table_id_li.contains(&embed.meta.table_id))
    .map(|(_, embed)| {
      let meta = ctx
        .private_meta(&embed.meta, embed.temp_owner)
        .unwrap_or(&embed.meta);
      (meta.table_id, meta.clone())
    })
    .collect();
  drop(dir_borrow);
  for schema in ctx.engine.static_schemas() {
    let tid = TableId::new(schema.table_id.get());
    if needs_full_table_map || ref_table_id_li.contains(&tid) {
      map.insert(tid, to_pg_table_meta(schema, org_id, db_id));
    }
  }
  Rc::new(map)
}

/// Closure-backed builder that forwards the correlated outer stack.
pub(super) struct LeafFn<F, G> {
  // Fields are shared with the parent leaf module constructor.
  pub(super) f: F,
  pub(super) pk_f: G,
  pub(super) plan: Rc<RefCell<Rc<PlanIr>>>,
}

impl<F, G, B: KvStore + Clone + 'static> LeafBuilder<B> for LeafFn<F, G>
where
  F: FnMut(&PlanRef<'_>, PlanId, LeafOuter<'_>, &Rc<PlanIr>) -> ExecResult<Option<Box<PhysExec<B>>>>
    + 'static,
  G: FnMut(&PlanRef<'_>, PlanId) -> ExecResult<Option<PkScanPart<B>>> + 'static,
{
  fn build_leaf(&mut self, plan: &PlanRef<'_>, id: PlanId) -> ExecResult<Option<Box<PhysExec<B>>>> {
    let current = Rc::clone(&self.plan.borrow());
    (self.f)(plan, id, None, &current)
  }

  fn build_leaf_with_outer(
    &mut self,
    plan: &PlanRef<'_>,
    id: PlanId,
    outer: LeafOuter<'_>,
  ) -> ExecResult<Option<Box<PhysExec<B>>>> {
    let current = Rc::clone(&self.plan.borrow());
    (self.f)(plan, id, outer, &current)
  }

  fn build_pk_scan_part(
    &mut self,
    plan: &PlanRef<'_>,
    id: PlanId,
  ) -> ExecResult<Option<PkScanPart<B>>> {
    (self.pk_f)(plan, id)
  }

  fn sync_plan(&mut self, plan: &Rc<PlanIr>) {
    *self.plan.borrow_mut() = Rc::clone(plan);
  }
}
