//! Sub-plan leaf builder and system-view scan execution.

use super::{prelude::*, *};

pub(super) struct SubLeafCfg<'a> {
  pub(super) plan_rc: &'a Rc<PlanIr>,
  pub(super) table_map: &'a HashMap<TableId, TableMeta>,
  pub(super) txn: Rc<Mutex<SqlTxn>>,
  pub(super) catalog_opt: Option<&'a EmbedCatalog>,
  pub(super) view_li: &'a [ViewEntry],
  pub(super) auth: &'a SessionIdentity,
  pub(super) sys_ctx: Option<&'a SysContext>,
  pub(super) param_owned: &'a [OwnedDatum],
  pub(super) sys_host: Option<Rc<PgHost>>,
  /// Statement timestamp shared by nested scans.
  pub(super) now_micro: i64,
}

pub(super) fn build_sub_leaf(cfg: SubLeafCfg<'_>) -> Rc<RefCell<impl LeafBuilder + 'static>> {
  let table_map = cfg.table_map.clone();
  let txn = cfg.txn;
  let catalog_opt = cfg.catalog_opt.cloned();
  let view_li = cfg.view_li.to_vec();
  let auth = cfg.auth.clone();
  let sys_ctx = cfg.sys_ctx.cloned();
  let param_owned = cfg.param_owned.to_vec();
  let plan_for_leaf = Rc::clone(cfg.plan_rc);
  let sys_host = cfg.sys_host;
  let now_micro = cfg.now_micro;
  Rc::new(RefCell::new(move |plan: &PlanRef<'_>, id: PlanId| {
    let Some(node) = plan.node(id) else {
      return Ok(None);
    };
    match node {
      PlanNode::Scan(scan) => {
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
        let mut table_scan = TableScanExec::new(store, Rc::clone(&txn), projection.clone(), out_ty)
          .with_sys_col_li(scan.sys_col_li.clone());
        if let Some(used_slot_li) = compute_scan_used_slot_li(
          plan,
          id,
          projection.len().saturating_add(scan.sys_col_li.len()),
        ) && used_slot_li.len() < projection.len().saturating_add(scan.sys_col_li.len())
        {
          table_scan = table_scan.with_decode_slot_li(used_slot_li);
        }
        if let Some(expr) = scan.filter {
          table_scan = table_scan.with_residual(Predicate::Bound(ScalarExpr::Bound {
            plan: Rc::clone(&plan_for_leaf),
            expr,
            slot: SlotValue {
              param_li: param_owned.clone(),
              ..SlotValue::default()
            },
          }));
        }
        Ok(Some(Box::new(PhysExec::Scan(Box::new(ScanExec::Table(
          table_scan,
        ))))))
      }
      PlanNode::SysViewScan(scan) => build_sys_scan_exec(SysScanCfg {
        scan_id: id,
        scan,
        catalog_opt: catalog_opt.as_ref(),
        view_li: &view_li,
        auth: &auth,
        sys_ctx: sys_ctx.as_ref(),
        plan_rc: &plan_for_leaf,
        param_owned: &param_owned,
        sys_host: sys_host.clone(),
        now_micro,
      })
      .map(|exec| Some(Box::new(exec))),
      _ => Ok(None),
    }
  }))
}

pub(super) struct SysScanCfg<'a> {
  pub(super) scan_id: PlanId,
  pub(super) scan: &'a SysViewScanNode,
  pub(super) catalog_opt: Option<&'a EmbedCatalog>,
  pub(super) view_li: &'a [ViewEntry],
  pub(super) auth: &'a SessionIdentity,
  pub(super) sys_ctx: Option<&'a SysContext>,
  pub(super) plan_rc: &'a Rc<PlanIr>,
  pub(super) param_owned: &'a [OwnedDatum],
  pub(super) sys_host: Option<Rc<PgHost>>,
  /// Statement timestamp shared by the system-view filter.
  pub(super) now_micro: i64,
}

pub(super) fn expr_has_column(ir: &ExprIr<'_>, id: ExprId) -> bool {
  let Some(node) = ir.node(id) else {
    return false;
  };
  match node {
    ExprNode::Column(_) => true,
    ExprNode::Unary { arg, .. } | ExprNode::Cast { arg, .. } | ExprNode::Not(arg) => {
      expr_has_column(ir, *arg)
    }
    ExprNode::Binary { left, right, .. }
    | ExprNode::And(left, right)
    | ExprNode::Or(left, right)
    | ExprNode::IsDistinct { left, right, .. }
    | ExprNode::NullIf(left, right) => expr_has_column(ir, *left) || expr_has_column(ir, *right),
    ExprNode::Case { when_li, default } => {
      ir.arg_slice(when_li.clone())
        .is_some_and(|arg_li| arg_li.iter().any(|child| expr_has_column(ir, *child)))
        || expr_has_column(ir, *default)
    }
    ExprNode::Coalesce(range) | ExprNode::FuncCall { arg_li: range, .. } => ir
      .arg_slice(range.clone())
      .is_some_and(|arg_li| arg_li.iter().any(|child| expr_has_column(ir, *child))),
    _ => false,
  }
}

pub(super) fn is_attrelid_col(ir: &ExprIr<'_>, mut expr_id: ExprId) -> bool {
  while let Some(node) = ir.node(expr_id) {
    match node {
      ExprNode::Column(0) => return true,
      ExprNode::Cast {
        arg,
        to:
          SqlType::Oid
          | SqlType::Regclass
          | SqlType::Int4
          | SqlType::Int8
          | SqlType::Uint4
          | SqlType::Uint8,
        ..
      } => expr_id = *arg,
      _ => return false,
    }
  }
  false
}

pub(super) fn collect_scan_pred_li(
  plan: &PlanRef<'_>,
  scan_id: PlanId,
  scan_filter: Option<ExprId>,
) -> Vec<ExprId> {
  let mut pred_li = Vec::new();
  if let Some(filter) = scan_filter {
    pred_li.push(filter);
  }
  for node in plan.node_li {
    if let PlanNode::Filter { input, pred } = node
      && *input == scan_id
    {
      pred_li.push(*pred);
    }
  }
  pred_li
}

/// Collects a scan's predicates paired with the node that owns each of them.
pub(super) fn collect_scan_pred_owner_li(
  plan: &PlanRef<'_>,
  scan_id: PlanId,
  scan_filter: Option<ExprId>,
) -> Vec<(PlanId, ExprId)> {
  let mut pred_li = Vec::new();
  if let Some(filter) = scan_filter {
    pred_li.push((scan_id, filter));
  }
  for (idx, node) in plan.node_li.iter().enumerate() {
    if let PlanNode::Filter { input, pred } = node
      && *input == scan_id
    {
      let owner = PlanId(u32::try_from(idx).unwrap_or(u32::MAX));
      pred_li.push((owner, *pred));
    }
  }
  pred_li
}

pub(super) fn collect_conjunct_li(ir: &ExprIr<'_>, pred_li: &[ExprId]) -> Vec<ExprId> {
  let mut out = Vec::new();
  let mut stack: Vec<ExprId> = pred_li.iter().copied().rev().collect();
  while let Some(id) = stack.pop() {
    match ir.node(id) {
      Some(ExprNode::And(left, right)) => {
        stack.push(*right);
        stack.push(*left);
      }
      Some(_) => out.push(id),
      None => {}
    }
  }
  out
}

pub(super) fn extract_sys_attrelid(
  plan: &PlanRef<'_>,
  scan_id: PlanId,
  scan_filter: Option<ExprId>,
  slot: &SlotValue,
  env: EvalEnv<'_, PgSysViewProvider>,
) -> Option<u32> {
  let pred_li = collect_scan_pred_li(plan, scan_id, scan_filter);
  for expr_id in collect_conjunct_li(&plan.expr, &pred_li) {
    let Some(ExprNode::Binary {
      op: BinaryOp::Eq,
      left,
      right,
    }) = plan.expr.node(expr_id)
    else {
      continue;
    };
    let val_expr = if is_attrelid_col(&plan.expr, *left) {
      *right
    } else if is_attrelid_col(&plan.expr, *right) {
      *left
    } else {
      continue;
    };
    if expr_has_column(&plan.expr, val_expr) {
      continue;
    }
    let Ok(datum) = eval_expr_env(plan, val_expr, &[], slot, env) else {
      continue;
    };
    match datum {
      OwnedDatum::Oid(oid) => return Some(oid),
      OwnedDatum::Int4(v) if v >= 0 => return u32::try_from(v).ok(),
      OwnedDatum::Int8(v) if v >= 0 => return u32::try_from(v).ok(),
      _ => {}
    }
  }
  None
}

pub(super) fn build_sys_scan_exec(cfg: SysScanCfg<'_>) -> Result<PhysExec, ExecError> {
  let Some(spec) = relation_by_oid(cfg.scan.view_id) else {
    return Err(ExecError::Invalid("virtual relation is not registered"));
  };
  let catalog = cfg
    .catalog_opt
    .ok_or(ExecError::Invalid("catalog snapshot is missing"))?;
  let mut source = cfg.sys_host.as_ref().map_or_else(
    || {
      let mut s = SnapshotSource::new(
        cfg.auth.tenant_id,
        catalog.db_li.clone(),
        catalog.schema_li.clone(),
        catalog.table_li.clone(),
        catalog.view_li.clone(),
        catalog.sequence_li.clone(),
      );
      for view in cfg.view_li {
        s = s.with_view_definition(view.meta.view_id, view.query_sql.clone());
      }
      s
    },
    |host| host.provider.source.clone(),
  );
  if cfg.sys_host.is_none() {
    for view in cfg.view_li {
      source = source.with_view_definition(view.meta.view_id, view.query_sql.clone());
    }
  }
  let attrelid = if cfg.scan.view_id == 1_249 {
    let plan_ref = PlanIr::as_ref(cfg.plan_rc);
    let eval_slot = SlotValue {
      param_li: cfg.param_owned.to_vec(),
      ..SlotValue::default()
    };
    let env = EvalEnv {
      host: cfg.sys_host.as_deref(),
      policy: dialect_policy::<PgDialect>(),
      now_micro: Some(cfg.now_micro),
      effect: cfg.sys_host.as_ref().and_then(|host| host.effect()),
    };
    extract_sys_attrelid(&plan_ref, cfg.scan_id, cfg.scan.filter, &eval_slot, env)
  } else {
    None
  };
  let sys_ctx = cfg
    .sys_ctx
    .ok_or(ExecError::Invalid("system context is missing"))?;
  let out_ty: Vec<SqlType> = spec.col_li.iter().map(|col| col.sql_type).collect();
  let provider = PgSysViewProvider::new(sys_ctx.clone(), source);
  let row_li = provider.scan_row_attrelid(cfg.scan.view_id, attrelid)?;
  let scan_exec = SysScanExec::new::<PgSysViewProvider>(cfg.scan.view_id, row_li, out_ty.clone())?;
  let mut exec = PhysExec::Scan(Box::new(ScanExec::Virtual(scan_exec)));
  if let Some(filter) = cfg.scan.filter {
    let pred = Predicate::Bound(ScalarExpr::Bound {
      plan: Rc::clone(cfg.plan_rc),
      expr: filter,
      slot: SlotValue {
        param_li: cfg.param_owned.to_vec(),
        ..SlotValue::default()
      },
    });
    exec = PhysExec::Filter(FilterExec::new(Box::new(exec), pred, out_ty));
  }
  Ok(exec)
}

pub(super) fn dag_read_mode(read: ReadStrategy) -> ReadMode {
  if !matches!(read.stale_read, StaleRead::None) {
    ReadMode::StaleRead
  } else if read.rc_check_ts {
    ReadMode::RcCheckTs
  } else if matches!(
    read.replica_read,
    ReplicaRead::Follower | ReplicaRead::LeaderAndFollower | ReplicaRead::Learner
  ) {
    ReadMode::Follower
  } else {
    ReadMode::Leader
  }
}
