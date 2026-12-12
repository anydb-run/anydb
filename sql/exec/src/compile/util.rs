fn agg_out_ty(func: AggFunc, arg: Option<SqlType>) -> SqlType {
  let arg = arg.unwrap_or(SqlType::Int8);
  match func {
    AggFunc::Count => SqlType::Int8,
    AggFunc::Sum => match arg {
      SqlType::Int1
      | SqlType::Uint1
      | SqlType::Int2
      | SqlType::Uint2
      | SqlType::Int4
      | SqlType::Uint4 => SqlType::Int8,
      SqlType::Float4 => SqlType::Float4,
      SqlType::Float8 => SqlType::Float8,
      _ => SqlType::Numeric,
    },
    AggFunc::Avg | AggFunc::VarPop | AggFunc::VarSamp => match arg {
      SqlType::Float4 | SqlType::Float8 => SqlType::Float8,
      _ => SqlType::Numeric,
    },
    AggFunc::Min | AggFunc::Max => match arg {
      SqlType::Unknown => SqlType::Text,
      other => other,
    },
    AggFunc::ArrayAgg => {
      if arg == SqlType::Unknown {
        SqlType::TextArray
      } else {
        arg.array_of()
      }
    }
    AggFunc::BoolAnd | AggFunc::BoolOr | AggFunc::Every => SqlType::Bool,
    AggFunc::BitAnd | AggFunc::BitOr => match arg {
      SqlType::Unknown => SqlType::Int8,
      other => other,
    },
    AggFunc::StringAgg => SqlType::Text,
    AggFunc::JsonbAgg | AggFunc::JsonbObjectAgg => SqlType::Jsonb,
    AggFunc::JsonAgg | AggFunc::JsonObjectAgg => SqlType::Json,
    AggFunc::PercentileCont => match arg {
      SqlType::Interval => SqlType::Interval,
      _ => SqlType::Float8,
    },
    AggFunc::PercentileDisc => match arg {
      SqlType::Unknown => SqlType::Text,
      other => other,
    },
  }
}

impl<B: KvClient> From<Box<PhysExec<B>>> for PhysExec<B> {
  fn from(value: Box<PhysExec<B>>) -> Self {
    *value
  }
}

/// Walks every `Slot` index reachable from `root` in an expression DAG.
fn walk_expr_slot(
  plan: &PlanRef<'_>,
  root: ExprId,
  mut on_col: impl FnMut(u32) -> bool,
  mut on_slot: impl FnMut(&Slot) -> bool,
) -> bool {
  let mut stack = vec![root];
  while let Some(id) = stack.pop() {
    let Some(node) = plan.expr.node(id) else {
      continue;
    };
    match node {
      ExprNode::Column(col) => {
        if on_col(*col) {
          return true;
        }
      }
      ExprNode::Param(slot) => {
        if let Some(entry) = plan.slot_li.get(*slot as usize)
          && on_slot(entry)
        {
          return true;
        }
      }
      ExprNode::Unary { arg, .. } | ExprNode::Not(arg) | ExprNode::Cast { arg, .. } => {
        stack.push(*arg);
      }
      ExprNode::Binary { left, right, .. }
      | ExprNode::And(left, right)
      | ExprNode::Or(left, right)
      | ExprNode::IsDistinct { left, right, .. }
      | ExprNode::NullIf(left, right) => {
        stack.push(*left);
        stack.push(*right);
      }
      ExprNode::Case { when_li, default } => {
        stack.push(*default);
        if let Some(slice) = plan.expr.arg_slice(when_li.clone()) {
          stack.extend_from_slice(slice);
        }
      }
      ExprNode::Coalesce(range) | ExprNode::FuncCall { arg_li: range, .. } => {
        if let Some(slice) = plan.expr.arg_slice(range.clone()) {
          stack.extend_from_slice(slice);
        }
      }
      _ => {}
    }
  }
  false
}

/// Whether `expr` reads one column slot directly.
pub(crate) fn expr_reads_col(plan: &PlanRef<'_>, expr_id: ExprId, col: u32) -> bool {
  walk_expr_slot(plan, expr_id, |slot| slot == col, |_| false)
}

/// Whether `expr` or one of its `IN` operands references a subquery result.
pub(crate) fn expr_has_subquery(plan: &PlanRef<'_>, expr_id: ExprId) -> bool {
  let mut left_extra = Vec::new();
  let found = walk_expr_slot(
    plan,
    expr_id,
    |_| false,
    |entry| {
      if let Slot::Subquery(reference) = entry {
        if let Some(left_li) = plan.expr.arg_slice(reference.left_li.clone()) {
          left_extra.extend_from_slice(left_li);
        }
        return true;
      }
      false
    },
  );
  found || left_extra.iter().any(|expr| expr_has_subquery(plan, *expr))
}

/// Collects every subquery reference reachable from `expr`.
pub fn expr_subquery_li(plan: &PlanRef<'_>, expr_id: ExprId) -> Vec<SubqueryRef> {
  let mut out = Vec::new();
  collect_expr_subquery_li(plan, expr_id, &mut out);
  out
}

fn collect_expr_subquery_li(plan: &PlanRef<'_>, expr_id: ExprId, out: &mut Vec<SubqueryRef>) {
  let mut left_extra = Vec::new();
  walk_expr_slot(
    plan,
    expr_id,
    |_| false,
    |entry| {
      if let Slot::Subquery(reference) = entry
        && !out.iter().any(|existing| existing.plan == reference.plan)
      {
        out.push(reference.clone());
        if let Some(left_li) = plan.expr.arg_slice(reference.left_li.clone()) {
          left_extra.extend_from_slice(left_li);
        }
      }
      false
    },
  );
  for extra in left_extra {
    collect_expr_subquery_li(plan, extra, out);
  }
}

fn expr_uses_outer(plan: &PlanRef<'_>, expr_id: ExprId) -> bool {
  walk_expr_slot(
    plan,
    expr_id,
    |_| false,
    |entry| matches!(entry, Slot::OuterRef(_)),
  )
}

fn expr_uses_outer_or_col(plan: &PlanRef<'_>, expr_id: ExprId) -> bool {
  walk_expr_slot(
    plan,
    expr_id,
    |_| true,
    |entry| matches!(entry, Slot::OuterRef(_)),
  )
}

/// Collects direct `ExprId`s and child `PlanId`s referenced by one `PlanNode`.
fn visit_plan_node(
  plan: &PlanRef<'_>,
  id: PlanId,
  node: &PlanNode,
  mut on_expr: impl FnMut(ExprId),
  stack: &mut Vec<PlanId>,
) {
  match node {
    PlanNode::Scan(scan) => {
      if let Some(expr) = scan.filter {
        on_expr(expr);
      }
    }
    PlanNode::IndexScan(scan) => {
      if let Some(expr) = scan.filter {
        on_expr(expr);
      }
    }
    PlanNode::ViewScan(scan) => {
      if let Some(expr) = scan.filter {
        on_expr(expr);
      }
    }
    PlanNode::SysViewScan(scan) => {
      if let Some(expr) = scan.filter {
        on_expr(expr);
      }
    }
    PlanNode::Values(node) => {
      if let Some(slice) = plan
        .expr_ref_li
        .get(node.item_li.start as usize..node.item_li.end as usize)
      {
        for &expr in slice {
          on_expr(expr);
        }
      }
    }
    PlanNode::TableFunc(tf) => {
      if let Some(slice) = plan
        .expr_ref_li
        .get(tf.arg_li.start as usize..tf.arg_li.end as usize)
      {
        for &expr in slice {
          on_expr(expr);
        }
      }
    }
    PlanNode::Filter { input, pred } => {
      on_expr(*pred);
      stack.push(*input);
    }
    PlanNode::Project { input, item_li } => {
      if let Some(slice) = plan
        .project_item_li
        .get(item_li.start as usize..item_li.end as usize)
      {
        for item in slice {
          on_expr(item.expr);
        }
      }
      stack.push(*input);
    }
    PlanNode::Join(join) => {
      if let Some(expr) = join.on {
        on_expr(expr);
      }
      stack.push(join.left);
      stack.push(join.right);
    }
    PlanNode::Aggregate(agg) => {
      if let Some(expr) = agg.having {
        on_expr(expr);
      }
      if let Some(slice) = plan
        .expr_ref_li
        .get(agg.group_li.start as usize..agg.group_li.end as usize)
      {
        for &expr in slice {
          on_expr(expr);
        }
      }
      if let Some(agg_ref_slice) = plan
        .agg_ref_li
        .get(agg.agg_li.start as usize..agg.agg_li.end as usize)
      {
        for &idx in agg_ref_slice {
          if let Some(item) = plan.agg_item_li.get(idx as usize) {
            if let Some(expr) = item.arg {
              on_expr(expr);
            }
            if let Some(expr) = item.delim {
              on_expr(expr);
            }
            if let Some(expr) = item.filter {
              on_expr(expr);
            }
          }
        }
      }
      stack.push(agg.input);
    }
    PlanNode::Window(win) => {
      if let Some(expr) = win.qualify {
        on_expr(expr);
      }
      if let Some(win_ref_slice) = plan
        .window_ref_li
        .get(win.window_li.start as usize..win.window_li.end as usize)
      {
        for &idx in win_ref_slice {
          if let Some(item) = plan.window_item_li.get(idx as usize) {
            if let Some(expr) = item.arg {
              on_expr(expr);
            }
            if let Some(expr) = item.offset {
              on_expr(expr);
            }
            if let Some(expr) = item.default {
              on_expr(expr);
            }
            if let Some(slice) = plan
              .expr_ref_li
              .get(item.partition_li.start as usize..item.partition_li.end as usize)
            {
              for &expr in slice {
                on_expr(expr);
              }
            }
            if let Some(slice) = plan
              .sort_key_li
              .get(item.order_li.start as usize..item.order_li.end as usize)
            {
              for key in slice {
                on_expr(key.expr);
              }
            }
          }
        }
      }
      stack.push(win.input);
    }
    PlanNode::Sort { input, key_li } => {
      if let Some(slice) = plan
        .sort_key_li
        .get(key_li.start as usize..key_li.end as usize)
      {
        for key in slice {
          on_expr(key.expr);
        }
      }
      stack.push(*input);
    }
    PlanNode::Limit {
      input,
      limit,
      offset,
    } => {
      if let Some(expr) = *limit {
        on_expr(expr);
      }
      if let Some(expr) = *offset {
        on_expr(expr);
      }
      stack.push(*input);
    }
    PlanNode::Distinct { input, on_li } => {
      if let Some(slice) = plan
        .expr_ref_li
        .get(on_li.start as usize..on_li.end as usize)
      {
        for &expr in slice {
          on_expr(expr);
        }
      }
      stack.push(*input);
    }
    PlanNode::Lateral { input, .. } => {
      if let Some(hierarchy) = plan.hierarchy_of(id) {
        if let Some(expr) = hierarchy.start_with {
          on_expr(expr);
        }
        on_expr(hierarchy.connect_by);
        for key in &hierarchy.sibling_key_li {
          on_expr(key.expr);
        }
      }
      stack.push(*input);
    }
    PlanNode::CteRef(input) => {
      stack.push(*input);
    }
    PlanNode::SetOp { left, right, .. } => {
      stack.push(*left);
      stack.push(*right);
    }
    PlanNode::Insert(insert) => {
      if let Some(expr) = insert.check {
        on_expr(expr);
      }
      if let Some(slice) = plan
        .expr_ref_li
        .get(insert.source_li.start as usize..insert.source_li.end as usize)
      {
        for &expr in slice {
          on_expr(expr);
        }
      }
      if let Some(slice) = plan
        .expr_ref_li
        .get(insert.returning_li.start as usize..insert.returning_li.end as usize)
      {
        for &expr in slice {
          on_expr(expr);
        }
      }
      if let Some(source) = insert.source_plan {
        stack.push(source);
      }
      if let Some(conflict) = &insert.on_conflict {
        if let Some(expr) = conflict.where_clause {
          on_expr(expr);
        }
        if let Some(expr) = conflict.using_filter {
          on_expr(expr);
        }
        if let Some(expr) = conflict.check {
          on_expr(expr);
        }
        match &conflict.action {
          ConflictAction::Update {
            set_li,
            where_clause,
          } => {
            if let Some(slice) = plan
              .assignment_li
              .get(set_li.start as usize..set_li.end as usize)
            {
              for entry in slice {
                on_expr(entry.value);
              }
            }
            if let Some(expr) = where_clause {
              on_expr(*expr);
            }
          }
          ConflictAction::Select { where_clause, .. } => {
            if let Some(expr) = where_clause {
              on_expr(*expr);
            }
          }
          ConflictAction::Nothing => {}
        }
      }
    }
    PlanNode::Update(update) => {
      if let Some(expr) = update.filter {
        on_expr(expr);
      }
      if let Some(expr) = update.check {
        on_expr(expr);
      }
      if let Some(slice) = plan
        .assignment_li
        .get(update.assignment_li.start as usize..update.assignment_li.end as usize)
      {
        for entry in slice {
          on_expr(entry.value);
        }
      }
      if let Some(slice) = plan
        .expr_ref_li
        .get(update.returning_li.start as usize..update.returning_li.end as usize)
      {
        for &expr in slice {
          on_expr(expr);
        }
      }
      if let Some(slice) = plan
        .plan_ref_li
        .get(update.from_plan_li.start as usize..update.from_plan_li.end as usize)
      {
        stack.extend_from_slice(slice);
      }
    }
    PlanNode::Delete(delete) => {
      if let Some(expr) = delete.filter {
        on_expr(expr);
      }
      if let Some(slice) = plan
        .expr_ref_li
        .get(delete.returning_li.start as usize..delete.returning_li.end as usize)
      {
        for &expr in slice {
          on_expr(expr);
        }
      }
      if let Some(slice) = plan
        .plan_ref_li
        .get(delete.using_plan_li.start as usize..delete.using_plan_li.end as usize)
      {
        stack.extend_from_slice(slice);
      }
    }
    PlanNode::Merge(merge) => {
      on_expr(merge.on);
      if let Some(expr) = merge.using_filter {
        on_expr(expr);
      }
      if let Some(slice) = plan
        .expr_ref_li
        .get(merge.returning_li.start as usize..merge.returning_li.end as usize)
      {
        for &expr in slice {
          on_expr(expr);
        }
      }
      if let Some(slice) = plan
        .merge_when_li
        .get(merge.when_li.start as usize..merge.when_li.end as usize)
      {
        for when in slice {
          if let Some(expr) = when.condition {
            on_expr(expr);
          }
          if let Some(expr) = when.using_filter {
            on_expr(expr);
          }
          if let Some(expr) = when.check {
            on_expr(expr);
          }
          match &when.action {
            MergeActionPlan::Update { assignment_li } => {
              if let Some(entry_li) = plan
                .assignment_li
                .get(assignment_li.start as usize..assignment_li.end as usize)
              {
                for entry in entry_li {
                  on_expr(entry.value);
                }
              }
            }
            MergeActionPlan::Insert { value_li, .. } => {
              if let Some(expr_li) = plan
                .expr_ref_li
                .get(value_li.start as usize..value_li.end as usize)
              {
                for &expr in expr_li {
                  on_expr(expr);
                }
              }
            }
            MergeActionPlan::Nothing | MergeActionPlan::Delete => {}
          }
        }
      }
      stack.push(merge.source);
    }
    PlanNode::Copy(copy) => {
      if let Some(query) = copy.query {
        stack.push(query);
      }
    }
    PlanNode::SingleRow | PlanNode::Ddl(_) | PlanNode::Explain(_) => {}
  }
}

/// Collects subqueries nested inside data-modifying nodes whose subtree reads
/// an enclosing row.
///
/// An `INSERT`, `UPDATE`, `DELETE` or `MERGE` clause binds its target columns
/// as depth-1 `OuterRef`s, so such a subquery must run per locked row instead
/// of being pre-evaluated once by [`crate::CompiledDag`]'s subquery wrapper.
pub fn dml_correlated_subquery_li(plan: &PlanRef<'_>, root: PlanId) -> Vec<SubqueryRef> {
  let mut out = Vec::new();
  let mut visited = HashSet::default();
  let mut stack = vec![root];
  while let Some(id) = stack.pop() {
    if !visited.insert(id) {
      continue;
    }
    let Some(node) = plan.node(id) else {
      continue;
    };
    let mut expr_li = Vec::new();
    visit_plan_node(plan, id, node, |expr| expr_li.push(expr), &mut stack);
    if !matches!(
      node,
      PlanNode::Insert(_) | PlanNode::Update(_) | PlanNode::Delete(_) | PlanNode::Merge(_)
    ) {
      continue;
    }
    for expr in expr_li {
      let mut sub_li = Vec::new();
      collect_expr_subquery_li(plan, expr, &mut sub_li);
      for reference in sub_li {
        // An `IN` / row-`IN` operand column lives in the DML row, so the
        // subquery must run per locked row even when the subquery itself reads
        // no outer reference. Pre-evaluating it once would compare against an
        // empty row and always yield `NULL`.
        let correlated = plan_uses_outer(plan, reference.plan)
          || (matches!(reference.kind, SubqueryKind::In | SubqueryKind::RowIn)
            && plan
              .expr
              .arg_slice(reference.left_li.clone())
              .is_some_and(|left_li| {
                left_li
                  .iter()
                  .any(|&left| expr_uses_outer_or_col(plan, left))
              }));
        if correlated
          && !out
            .iter()
            .any(|existing: &SubqueryRef| existing.plan == reference.plan)
        {
          out.push(reference);
        }
      }
    }
  }
  out
}

fn collect_plan_subquery_li(plan: &PlanRef<'_>, root: PlanId, out: &mut Vec<SubqueryRef>) {
  let mut visited = HashSet::default();
  let mut stack = vec![root];
  while let Some(id) = stack.pop() {
    if visited.contains(&id) {
      continue;
    }
    visited.insert(id);
    let Some(node) = plan.node(id) else {
      continue;
    };
    visit_plan_node(
      plan,
      id,
      node,
      |expr| collect_expr_subquery_li(plan, expr, out),
      &mut stack,
    );
  }
}

fn expr_only_outer_depth1(plan: &PlanRef<'_>, expr_id: ExprId) -> bool {
  let mut has_outer = false;
  let bad = walk_expr_slot(
    plan,
    expr_id,
    |_| true,
    |entry| match entry {
      Slot::OuterRef(r) if r.depth == 1 => {
        has_outer = true;
        false
      }
      Slot::OuterRef(_) | Slot::Subquery(_) => true,
      _ => false,
    },
  );
  !bad && has_outer
}

fn expr_has_deep_outer(plan: &PlanRef<'_>, expr_id: ExprId) -> bool {
  walk_expr_slot(
    plan,
    expr_id,
    |_| false,
    |entry| matches!(entry, Slot::OuterRef(r) if r.depth != 1),
  )
}

fn plan_has_deep_outer(plan: &PlanRef<'_>, root: PlanId) -> bool {
  let mut visited = HashSet::default();
  let mut stack = vec![root];
  while let Some(id) = stack.pop() {
    if visited.contains(&id) {
      continue;
    }
    visited.insert(id);
    let Some(node) = plan.node(id) else {
      continue;
    };
    let mut expr_li = Vec::new();
    let mut sub_li = Vec::new();
    visit_plan_node(plan, id, node, |expr| expr_li.push(expr), &mut stack);
    for expr in expr_li {
      if expr_has_deep_outer(plan, expr) {
        return true;
      }
      collect_expr_subquery_li(plan, expr, &mut sub_li);
    }
    for sub in sub_li {
      if !visited.contains(&sub.plan) {
        stack.push(sub.plan);
      }
    }
  }
  false
}

/// Whether any expression in the plan rooted at `root` reads an outer row.
pub fn plan_uses_outer(plan: &PlanRef<'_>, root: PlanId) -> bool {
  let mut visited = HashSet::default();
  let mut stack = vec![root];
  while let Some(id) = stack.pop() {
    if visited.contains(&id) {
      continue;
    }
    visited.insert(id);
    let Some(node) = plan.node(id) else {
      continue;
    };
    let mut expr_li = Vec::new();
    let mut sub_li = Vec::new();
    visit_plan_node(plan, id, node, |expr| expr_li.push(expr), &mut stack);
    for expr in expr_li {
      if expr_uses_outer(plan, expr) {
        return true;
      }
      collect_expr_subquery_li(plan, expr, &mut sub_li);
    }
    for sub in sub_li {
      if !visited.contains(&sub.plan) {
        stack.push(sub.plan);
      }
    }
  }
  false
}

impl<D: SqlDialect, P: SysViewHostSpi, L: LeafBuilder<B> + 'static, B: KvClient>
  Compiler<D, P, L, B>
{
  fn int_const(&self, expr: anydb_expr::ExprId) -> Result<i64> {
    self
      .int_const_opt(expr)?
      .ok_or(Error::Invalid("constant is not an integer"))
  }

  /// Evaluates one integer constant, treating SQL `NULL` as absent.
  ///
  /// `LIMIT NULL` means "no limit" and `OFFSET NULL` means zero, so callers
  /// distinguish a NULL constant from a non-constant expression.
  fn int_const_opt(&self, expr: ExprId) -> Result<Option<i64>> {
    let plan_ref = PlanIr::as_ref(&self.plan);
    let slot = SlotValue {
      param_li: self.param_li.clone(),
      ..SlotValue::default()
    };
    let value = eval_expr_env(&plan_ref, expr, &[], &slot, self.env())?;
    if value.is_null() {
      return Ok(None);
    }
    datum_to_i64(&value)
      .map(Some)
      .ok_or(Error::Invalid("constant is not an integer"))
  }
}
