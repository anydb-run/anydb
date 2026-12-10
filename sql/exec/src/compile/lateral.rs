// LATERAL right-side schema derivation without operator building.

/// Whether any node of the subtree rooted at `root` is a table function.
fn subtree_has_table_func(plan: &PlanRef<'_>, root: PlanId) -> bool {
  let mut pending_li = vec![root];
  // A recursive CTE reference forms a cycle in the plan graph.
  let mut seen_li: Vec<PlanId> = Vec::new();
  while let Some(id) = pending_li.pop() {
    if seen_li.contains(&id) {
      continue;
    }
    seen_li.push(id);
    let Some(node) = plan.node(id) else {
      continue;
    };
    if matches!(node, PlanNode::TableFunc(_)) {
      return true;
    }
    visit_plan_node(plan, id, node, |_| {}, &mut pending_li);
  }
  false
}

/// Output types of one table function, derived from bound argument types.
fn table_func_out_ty(plan: &PlanRef<'_>, tf: &TableFuncNode) -> Vec<SqlType> {
  let arg_ty_li: Vec<SqlType> = plan
    .expr_ref_li
    .get(tf.arg_li.start as usize..tf.arg_li.end as usize)
    .map(|expr_li| {
      expr_li
        .iter()
        .map(|expr| plan.expr_ty(*expr).sql_type)
        .collect()
    })
    .unwrap_or_default();
  let mut out = match tf.func {
    // `generate_series` keeps the argument domain, defaulting to bigint.
    TableFunc::GenerateSeries => vec![match arg_ty_li.first().copied() {
      Some(SqlType::Timestamp) => SqlType::Timestamp,
      Some(SqlType::TimestampTz | SqlType::Date) => SqlType::TimestampTz,
      Some(SqlType::Numeric) => SqlType::Numeric,
      Some(SqlType::Float4) => SqlType::Float4,
      Some(SqlType::Float8) => SqlType::Float8,
      _ => SqlType::Int8,
    }],
    TableFunc::Unnest | TableFunc::RowsFrom => {
      let width = arg_ty_li.len().max(1);
      (0..width)
        .map(|index| {
          arg_ty_li
            .get(index)
            .and_then(|ty| ty.array_element())
            .unwrap_or(SqlType::Text)
        })
        .collect()
    }
    TableFunc::JsonbEach => vec![SqlType::Text, SqlType::Jsonb],
    TableFunc::JsonEach => vec![SqlType::Text, SqlType::Json],
    TableFunc::JsonbEachText => vec![SqlType::Text, SqlType::Text],
    TableFunc::JsonbArrayElements => vec![SqlType::Jsonb],
    TableFunc::JsonbArrayElementsText | TableFunc::JsonbObjectKeys => vec![SqlType::Text],
    TableFunc::JsonToRecord
    | TableFunc::JsonToRecordset
    | TableFunc::JsonbToRecord
    | TableFunc::JsonbToRecordset => tf
      .col_def_li
      .iter()
      .map(|(_, sql_type)| *sql_type)
      .collect(),
    // An extension SRF's column types live in the catalog, which the executor
    // compiler cannot read; the width is still known from the bound node.
    TableFunc::ExtSrf => vec![SqlType::Unknown; tf.col_len as usize],
  };
  if tf.ordinality {
    out.push(SqlType::Int8);
  }
  out
}

impl<D: SqlDialect, P: SysViewHostSpi, L: LeafBuilder<B> + 'static, B: KvClient>
  Compiler<D, P, L, B>
{
  /// Derives a plan's output types without building or evaluating an operator.
  ///
  /// Only the shapes that can appear under a `LATERAL` right side with a table
  /// function are covered; every type comes from bound expression metadata.
  fn lateral_schema(&self, plan: &PlanRef<'_>, id: PlanId) -> Result<Option<Vec<SqlType>>> {
    let Some(node) = plan.node(id) else {
      return Ok(None);
    };
    match node {
      PlanNode::TableFunc(tf) => Ok(Some(table_func_out_ty(plan, tf))),
      PlanNode::Project { item_li, .. } => {
        let item_li = plan
          .project_item_li
          .get(item_li.start as usize..item_li.end as usize)
          .ok_or(Error::Invalid("lateral projection range is out of range"))?;
        Ok(Some(
          item_li
            .iter()
            .map(|item| plan.expr_ty(item.expr).sql_type)
            .collect(),
        ))
      }
      PlanNode::Values(node) => {
        let expr_li = plan
          .expr_ref_li
          .get(node.item_li.start as usize..node.item_li.end as usize)
          .ok_or(Error::Invalid("lateral VALUES range is out of range"))?;
        Ok(Some(
          expr_li
            .iter()
            .take(node.col_len as usize)
            .map(|expr| plan.expr_ty(*expr).sql_type)
            .collect(),
        ))
      }
      PlanNode::Aggregate(agg) => {
        let mut out = Vec::new();
        if let Some(group_li) = plan
          .expr_ref_li
          .get(agg.group_li.start as usize..agg.group_li.end as usize)
        {
          for &expr in group_li {
            out.push(plan.expr_ty(expr).sql_type);
          }
        }
        if let Some(agg_ref_li) = plan
          .agg_ref_li
          .get(agg.agg_li.start as usize..agg.agg_li.end as usize)
        {
          for &index in agg_ref_li {
            let item = plan
              .agg_item_li
              .get(index as usize)
              .ok_or(Error::Invalid("lateral aggregate item is out of range"))?;
            let arg_ty = item.arg.map(|expr| plan.expr_ty(expr).sql_type);
            out.push(agg_out_ty(item.func, arg_ty));
          }
        }
        Ok(Some(out))
      }
      PlanNode::Join(join) => {
        let Some(mut left) = self.lateral_schema(plan, join.left)? else {
          return Ok(None);
        };
        let Some(right) = self.lateral_schema(plan, join.right)? else {
          return Ok(None);
        };
        left.extend(right);
        Ok(Some(left))
      }
      PlanNode::Filter { input, .. }
      | PlanNode::Limit { input, .. }
      | PlanNode::Distinct { input, .. }
      | PlanNode::Sort { input, .. }
      | PlanNode::Lateral { input, .. } => self.lateral_schema(plan, *input),
      PlanNode::SetOp { left, .. } => self.lateral_schema(plan, *left),
      _ => Ok(None),
    }
  }
}

impl<D: SqlDialect, P: SysViewHostSpi, L: LeafBuilder<B> + 'static, B: KvClient>
  Compiler<D, P, L, B>
{
  fn plan_width(&self, id: PlanId) -> Option<usize> {
    if let Some(hierarchy) = self.plan.hierarchy_of(id) {
      return Some(hierarchy.out_width());
    }
    if let Some(sequence) = self.plan.sequence_of(id) {
      return self
        .plan_width(sequence.input)
        .map(|width| width.saturating_add(sequence.width()));
    }
    let node = self.plan.node(id)?;
    match node {
      PlanNode::SingleRow => Some(0),
      PlanNode::Scan(scan) => {
        Some((scan.col_li.end - scan.col_li.start) as usize + scan.sys_col_li.len())
      }
      PlanNode::IndexScan(scan) => Some((scan.col_li.end - scan.col_li.start) as usize),
      PlanNode::Values(node) => Some(node.col_len as usize),
      PlanNode::TableFunc(tf) => Some(tf.col_len as usize),
      PlanNode::Filter { input, .. }
      | PlanNode::Limit { input, .. }
      | PlanNode::Distinct { input, .. }
      | PlanNode::Sort { input, .. }
      | PlanNode::Lateral { input, .. }
      | PlanNode::CteRef(input) => self.plan_width(*input),
      PlanNode::Project { item_li, .. } => Some((item_li.end - item_li.start) as usize),
      PlanNode::Aggregate(agg) => Some(
        (agg.group_li.end - agg.group_li.start) as usize
          + (agg.agg_li.end - agg.agg_li.start) as usize,
      ),
      PlanNode::Window(win) => {
        Some(win.input_col_len as usize + (win.window_li.end - win.window_li.start) as usize)
      }
      PlanNode::Join(join) => Some(self.plan_width(join.left)? + self.plan_width(join.right)?),
      PlanNode::SetOp { left, .. } => self.plan_width(*left),
      PlanNode::ViewScan(_)
      | PlanNode::SysViewScan(_)
      | PlanNode::Insert(_)
      | PlanNode::Update(_)
      | PlanNode::Delete(_)
      | PlanNode::Merge(_)
      | PlanNode::Copy(_)
      | PlanNode::Ddl(_)
      | PlanNode::Explain(_) => None,
    }
  }
}
