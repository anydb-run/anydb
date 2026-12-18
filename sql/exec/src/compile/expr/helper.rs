
/// Children of one plan node, restricted to the operators a CTE can nest in.
fn plan_child_li(node: &PlanNode) -> Vec<PlanId> {
  match node {
    PlanNode::Filter { input, .. }
    | PlanNode::Project { input, .. }
    | PlanNode::Limit { input, .. }
    | PlanNode::Distinct { input, .. }
    | PlanNode::Sort { input, .. }
    | PlanNode::Lateral { input, .. }
    | PlanNode::CteRef(input) => vec![*input],
    PlanNode::Aggregate(agg) => vec![agg.input],
    PlanNode::Window(window) => vec![window.input],
    PlanNode::Join(join) => vec![join.left, join.right],
    PlanNode::SetOp { left, right, .. } => vec![*left, *right],
    _ => Vec::new(),
  }
}

/// Whether `target` is reachable from `root`, which detects a recursive CTE.
fn subtree_contains(plan: &PlanIr, root: PlanId, target: PlanId) -> bool {
  let mut stack = vec![root];
  let mut seen = Vec::new();
  while let Some(id) = stack.pop() {
    if id == target {
      return true;
    }
    if seen.contains(&id) {
      continue;
    }
    seen.push(id);
    if let Some(node) = plan.node(id) {
      stack.extend(plan_child_li(node));
    }
  }
  false
}

fn as_plain_unbounded_scan<B: KvClient>(exec: &PhysExec<B>) -> Option<&TableScanExec<B>> {
  match exec {
    PhysExec::<B>::Scan(scan) => match scan.as_ref() {
      ScanExec::Table(ts) if ts.is_plain_unbounded() => Some(ts),
      _ => None,
    },
    _ => None,
  }
}

fn as_pk_lookup_target<B: KvClient>(exec: &PhysExec<B>) -> Option<&TableScanExec<B>> {
  match exec {
    PhysExec::<B>::Scan(scan) => match scan.as_ref() {
      ScanExec::Table(ts) if ts.is_pk_lookup_target() => Some(ts),
      _ => None,
    },
    _ => None,
  }
}

fn is_plain_unbounded_scan<B: KvClient>(exec: &PhysExec<B>) -> bool {
  as_plain_unbounded_scan(exec).is_some()
}

fn combined_out_ty<B: KvClient>(left: &PhysExec<B>, right: &PhysExec<B>) -> Vec<SqlType> {
  let mut out_ty = left.schema().to_vec();
  out_ty.extend_from_slice(right.schema());
  out_ty
}

fn finish_pk_lookup_join<B: KvClient>(
  outer: PhysExec<B>,
  inner: PhysExec<B>,
  mut cfg: PkLookupJoinCfg,
) -> Result<PhysExec<B>> {
  let PhysExec::<B>::Scan(scan_box) = inner else {
    return Err(Error::Invalid("pk lookup inner is not a scan"));
  };
  let ScanExec::Table(table_scan) = *scan_box else {
    return Err(Error::Invalid("pk lookup inner is not a table scan"));
  };
  let Some((store, txn, projection, inner_scan_residual, _)) = table_scan.into_pk_lookup_part()
  else {
    return Err(Error::Invalid("pk lookup inner scan is not eligible"));
  };
  cfg.projection = projection;
  cfg.inner_scan_residual = inner_scan_residual;
  Ok(PhysExec::<B>::PkLookupJoin(Box::new(
    PkLookupJoinExec::new(Box::new(outer), store, txn, cfg),
  )))
}

struct PkLookupBuildReq<'a, B: KvClient = TiKvClient> {
  inner: &'a PhysExec<B>,
  inner_offset: usize,
  outer_offset: usize,
  inner_only_li: &'a [ExprId],
  join_conjunct_li: &'a [ExprId],
  swap_output: bool,
  /// Whether unmatched outer rows are preserved with NULL inner columns.
  left_join: bool,
  out_ty: Vec<SqlType>,
}

fn unwrap_same_family_slot(plan: &PlanRef<'_>, mut expr: ExprId) -> Option<usize> {
  while let Some(node) = plan.expr.node(expr) {
    match node {
      ExprNode::Column(slot) => return Some(*slot as usize),
      ExprNode::Cast { arg, to, .. } => {
        let from_ty = plan.expr_ty(*arg).sql_type;
        let same_int = matches!(
          from_ty,
          SqlType::Int1 | SqlType::Int2 | SqlType::Int4 | SqlType::Int8
        ) && matches!(
          to,
          SqlType::Int1 | SqlType::Int2 | SqlType::Int4 | SqlType::Int8
        );
        let same_text = matches!(from_ty, SqlType::Text | SqlType::Varchar | SqlType::Char)
          && matches!(to, SqlType::Text | SqlType::Varchar | SqlType::Char);
        if same_int || same_text {
          expr = *arg;
        } else {
          return None;
        }
      }
      _ => return None,
    }
  }
  None
}

fn column_of(plan: &PlanRef<'_>, expr: anydb_expr::ExprId) -> Option<usize> {
  match plan.expr.node(expr)? {
    ExprNode::Column(slot) => Some(*slot as usize),
    _ => None,
  }
}

/// Keeps the first reference to each subquery plan so one shared slot is
/// populated once even when several aggregate operands use the same subquery.
fn dedupe_subquery_li(mut ref_li: Vec<SubqueryRef>) -> Vec<SubqueryRef> {
  let mut seen_li: HashSet<usize> = HashSet::default();
  ref_li.retain(|reference| {
    let index = reference.plan.index();
    seen_li.insert(index)
  });
  ref_li
}
