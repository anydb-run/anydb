//! `GROUP BY` validation and functional dependencies.

use anydb_catalog::ConstraintKind;
use anydb_expr::{ExprId, ExprNode};
use anydb_plan::{
  AggFunc, Error, Result,
  catalog::CatalogView,
  ir::{PlanId, PlanNode, Slot},
};

use super::Binder;

impl<C: CatalogView> Binder<'_, C> {
  // --- grouping -----------------------------------------------------------

  /// Returns column slots functionally determined by primary keys in `group_col_li`.
  pub(crate) fn func_dep_col_li(&self, group_col_li: &[u32]) -> Vec<u32> {
    let Some(scope) = self.scope_li.last() else {
      return Vec::new();
    };
    let mut dep_li = Vec::new();
    for rel in &scope.relation_li {
      let Some(table_id) = rel.table_id else {
        continue;
      };
      let Some(table) = self.catalog.table_by_id(table_id) else {
        continue;
      };
      let Some(pk_constraint) = table
        .meta
        .constraint_li
        .iter()
        .find(|c| c.kind == ConstraintKind::PrimaryKey && !c.col_li.is_empty())
      else {
        continue;
      };
      let start = rel.col_start as usize;
      let end = start
        .saturating_add(rel.col_len as usize)
        .min(scope.col_li.len());
      let Some(rel_col_li) = scope.col_li.get(start..end) else {
        continue;
      };
      let all_pk_grouped = pk_constraint.col_li.iter().all(|pk_cid| {
        let Some(pk_col_meta) = table.meta.column(*pk_cid) else {
          return false;
        };
        if pk_col_meta.dropped {
          return false;
        }
        rel_col_li
          .iter()
          .find(|bound| bound.name.as_str() == pk_col_meta.name.as_str())
          .is_some_and(|bound| group_col_li.contains(&bound.slot))
      });
      if !all_pk_grouped {
        continue;
      }
      for bound in rel_col_li {
        if !group_col_li.contains(&bound.slot) && !dep_li.contains(&bound.slot) {
          dep_li.push(bound.slot);
        }
      }
    }
    dep_li
  }

  /// Collects column slots from `dep_col_li` referenced in `id`.
  pub(crate) fn collect_dep_col_li_in_expr(
    &self,
    id: ExprId,
    dep_col_li: &[u32],
    out: &mut Vec<u32>,
  ) {
    let Some(node) = self.plan.expr_node_li.get(id.index()) else {
      return;
    };
    match node {
      ExprNode::Column(slot) => {
        if dep_col_li.contains(slot) && !out.contains(slot) {
          out.push(*slot);
        }
      }
      ExprNode::Unary { arg, .. } | ExprNode::Cast { arg, .. } | ExprNode::Not(arg) => {
        self.collect_dep_col_li_in_expr(*arg, dep_col_li, out);
      }
      ExprNode::Binary { left, right, .. }
      | ExprNode::And(left, right)
      | ExprNode::Or(left, right)
      | ExprNode::IsDistinct { left, right, .. }
      | ExprNode::NullIf(left, right) => {
        self.collect_dep_col_li_in_expr(*left, dep_col_li, out);
        self.collect_dep_col_li_in_expr(*right, dep_col_li, out);
      }
      ExprNode::Case { when_li, default } => {
        for index in when_li.start..when_li.end {
          if let Some(&arg) = self.plan.expr_arg_li.get(index as usize) {
            self.collect_dep_col_li_in_expr(arg, dep_col_li, out);
          }
        }
        self.collect_dep_col_li_in_expr(*default, dep_col_li, out);
      }
      ExprNode::Coalesce(range) | ExprNode::FuncCall { arg_li: range, .. } => {
        for index in range.start..range.end {
          if let Some(&arg) = self.plan.expr_arg_li.get(index as usize) {
            self.collect_dep_col_li_in_expr(arg, dep_col_li, out);
          }
        }
      }
      _ => {}
    }
  }

  /// Rejects a column used outside `GROUP BY` and aggregate functions.
  pub(crate) fn validate_group(
    &self,
    root: ExprId,
    group_expr_li: &[ExprId],
    group_col_li: &[u32],
  ) -> Result<()> {
    self.validate_group_expr(root, group_expr_li, group_col_li)
  }

  pub(super) fn validate_group_expr(
    &self,
    id: ExprId,
    group_expr_li: &[ExprId],
    group_col_li: &[u32],
  ) -> Result<()> {
    if group_expr_li.iter().any(|group| self.expr_eq(*group, id)) {
      return Ok(());
    }
    let Some(node) = self.plan.expr_node_li.get(id.index()) else {
      return Ok(());
    };
    match node {
      ExprNode::Column(slot) => {
        if !group_col_li.contains(slot) {
          return Err(Error::Grouping {
            name: self.column_name(*slot),
          });
        }
      }
      ExprNode::Param(slot) => match self.plan.slot_li.get(*slot as usize) {
        Some(Slot::Subquery(subquery)) => {
          self.validate_subquery_group(subquery.plan, group_col_li)?
        }
        // The direct argument of an ordered-set aggregate is evaluated once
        // per group, so its columns must be grouped like any other output
        // expression instead of being hidden behind the aggregate.
        Some(Slot::Aggregate(index)) => {
          if let Some(item) = self.plan.agg_item_li.get(*index as usize)
            && matches!(item.func, AggFunc::PercentileCont | AggFunc::PercentileDisc)
            && let Some(delim) = item.delim
          {
            self.validate_group_expr(delim, &[], group_col_li)?;
          }
        }
        Some(Slot::Window(_)) => {}
        _ => {}
      },
      ExprNode::Unary { arg, .. } | ExprNode::Cast { arg, .. } | ExprNode::Not(arg) => {
        self.validate_group_expr(*arg, group_expr_li, group_col_li)?;
      }
      ExprNode::Binary { left, right, .. }
      | ExprNode::And(left, right)
      | ExprNode::Or(left, right)
      | ExprNode::IsDistinct { left, right, .. }
      | ExprNode::NullIf(left, right) => {
        self.validate_group_expr(*left, group_expr_li, group_col_li)?;
        self.validate_group_expr(*right, group_expr_li, group_col_li)?;
      }
      ExprNode::Case { when_li, default } => {
        for index in when_li.start..when_li.end {
          if let Some(arg) = self.plan.expr_arg_li.get(index as usize) {
            self.validate_group_expr(*arg, group_expr_li, group_col_li)?;
          }
        }
        self.validate_group_expr(*default, group_expr_li, group_col_li)?;
      }
      ExprNode::Coalesce(range) | ExprNode::FuncCall { arg_li: range, .. } => {
        for index in range.start..range.end {
          if let Some(arg) = self.plan.expr_arg_li.get(index as usize) {
            self.validate_group_expr(*arg, group_expr_li, group_col_li)?;
          }
        }
      }
      _ => {}
    }
    Ok(())
  }

  pub(super) fn validate_subquery_group(&self, plan: PlanId, group_col_li: &[u32]) -> Result<()> {
    let mut visited_li = Vec::new();
    self.walk_group_plan(plan, group_col_li, &mut visited_li)
  }

  pub(super) fn walk_group_plan(
    &self,
    id: PlanId,
    group_col_li: &[u32],
    visited_li: &mut Vec<PlanId>,
  ) -> Result<()> {
    if visited_li.contains(&id) {
      return Ok(());
    }
    visited_li.push(id);
    let Some(node) = self.plan.node_li.get(id.index()) else {
      return Ok(());
    };
    match node {
      PlanNode::SingleRow | PlanNode::Ddl(_) => {}
      PlanNode::Scan(scan) => {
        if let Some(pred) = scan.filter {
          self.walk_group_expr(pred, group_col_li)?;
        }
      }
      PlanNode::IndexScan(scan) => {
        if let Some(pred) = scan.filter {
          self.walk_group_expr(pred, group_col_li)?;
        }
      }
      PlanNode::ViewScan(view) => {
        if let Some(pred) = view.filter {
          self.walk_group_expr(pred, group_col_li)?;
        }
      }
      PlanNode::SysViewScan(view) => {
        if let Some(pred) = view.filter {
          self.walk_group_expr(pred, group_col_li)?;
        }
      }
      PlanNode::Values(value_node) => {
        self.walk_group_range(
          value_node.item_li.start,
          value_node.item_li.end,
          group_col_li,
        )?;
      }
      PlanNode::TableFunc(func) => {
        self.walk_group_range(func.arg_li.start, func.arg_li.end, group_col_li)?;
      }
      PlanNode::Filter { input, pred } => {
        self.walk_group_expr(*pred, group_col_li)?;
        self.walk_group_plan(*input, group_col_li, visited_li)?;
      }
      PlanNode::Project { input, item_li } => {
        for index in item_li.start..item_li.end {
          if let Some(item) = self.plan.project_item_li.get(index as usize) {
            self.walk_group_expr(item.expr, group_col_li)?;
          }
        }
        self.walk_group_plan(*input, group_col_li, visited_li)?;
      }
      PlanNode::Join(join) => {
        if let Some(on) = join.on {
          self.walk_group_expr(on, group_col_li)?;
        }
        self.walk_group_plan(join.left, group_col_li, visited_li)?;
        self.walk_group_plan(join.right, group_col_li, visited_li)?;
      }
      PlanNode::Aggregate(agg) => {
        self.walk_group_range(agg.group_li.start, agg.group_li.end, group_col_li)?;
        for index in agg.agg_li.start..agg.agg_li.end {
          if let Some(&agg_ref) = self.plan.agg_ref_li.get(index as usize)
            && let Some(item) = self.plan.agg_item_li.get(agg_ref as usize)
          {
            if let Some(arg) = item.arg {
              self.walk_group_expr(arg, group_col_li)?;
            }
            if let Some(delim) = item.delim {
              self.walk_group_expr(delim, group_col_li)?;
            }
          }
        }
        if let Some(having) = agg.having {
          self.walk_group_expr(having, group_col_li)?;
        }
        self.walk_group_plan(agg.input, group_col_li, visited_li)?;
      }
      PlanNode::Window(window) => {
        for index in window.window_li.start..window.window_li.end {
          if let Some(&window_ref) = self.plan.window_ref_li.get(index as usize)
            && let Some(item) = self.plan.window_item_li.get(window_ref as usize)
          {
            if let Some(arg) = item.arg {
              self.walk_group_expr(arg, group_col_li)?;
            }
            self.walk_group_range(item.partition_li.start, item.partition_li.end, group_col_li)?;
          }
        }
        if let Some(qualify) = window.qualify {
          self.walk_group_expr(qualify, group_col_li)?;
        }
        self.walk_group_plan(window.input, group_col_li, visited_li)?;
      }
      PlanNode::Sort { input, key_li } => {
        for index in key_li.start..key_li.end {
          if let Some(key) = self.plan.sort_key_li.get(index as usize) {
            self.walk_group_expr(key.expr, group_col_li)?;
          }
        }
        self.walk_group_plan(*input, group_col_li, visited_li)?;
      }
      PlanNode::Limit {
        input,
        limit,
        offset,
      } => {
        if let Some(expr) = limit {
          self.walk_group_expr(*expr, group_col_li)?;
        }
        if let Some(expr) = offset {
          self.walk_group_expr(*expr, group_col_li)?;
        }
        self.walk_group_plan(*input, group_col_li, visited_li)?;
      }
      PlanNode::Distinct { input, on_li } => {
        self.walk_group_range(on_li.start, on_li.end, group_col_li)?;
        self.walk_group_plan(*input, group_col_li, visited_li)?;
      }
      PlanNode::SetOp { left, right, .. } => {
        self.walk_group_plan(*left, group_col_li, visited_li)?;
        self.walk_group_plan(*right, group_col_li, visited_li)?;
      }
      PlanNode::CteRef(inner) | PlanNode::Lateral { input: inner, .. } => {
        self.walk_group_plan(*inner, group_col_li, visited_li)?;
      }
      PlanNode::Insert(insert) => {
        if let Some(plan) = insert.source_plan {
          self.walk_group_plan(plan, group_col_li, visited_li)?;
        }
      }
      PlanNode::Update(update) => {
        for index in update.from_plan_li.start..update.from_plan_li.end {
          if let Some(plan) = self.plan.plan_ref_li.get(index as usize) {
            self.walk_group_plan(*plan, group_col_li, visited_li)?;
          }
        }
      }
      PlanNode::Delete(delete) => {
        for index in delete.using_plan_li.start..delete.using_plan_li.end {
          if let Some(plan) = self.plan.plan_ref_li.get(index as usize) {
            self.walk_group_plan(*plan, group_col_li, visited_li)?;
          }
        }
      }
      PlanNode::Merge(merge) => {
        self.walk_group_expr(merge.on, group_col_li)?;
        self.walk_group_plan(merge.source, group_col_li, visited_li)?;
      }
      PlanNode::Copy(copy) => {
        if let Some(plan) = copy.query {
          self.walk_group_plan(plan, group_col_li, visited_li)?;
        }
      }
      PlanNode::Explain(explain) => {
        self.walk_group_plan(explain.input, group_col_li, visited_li)?;
      }
    }
    Ok(())
  }

  pub(super) fn walk_group_range(&self, start: u32, end: u32, group_col_li: &[u32]) -> Result<()> {
    for index in start..end {
      if let Some(expr) = self.plan.expr_ref_li.get(index as usize) {
        self.walk_group_expr(*expr, group_col_li)?;
      }
    }
    Ok(())
  }

  pub(super) fn walk_group_expr(&self, id: ExprId, group_col_li: &[u32]) -> Result<()> {
    let Some(node) = self.plan.expr_node_li.get(id.index()) else {
      return Ok(());
    };
    match node {
      ExprNode::Param(slot) => {
        if let Some(Slot::OuterRef(outer)) = self.plan.slot_li.get(*slot as usize)
          && outer.depth == 1
          && !group_col_li.contains(&outer.col_slot)
        {
          return Err(Error::Grouping {
            name: self.column_name(outer.col_slot),
          });
        }
      }
      ExprNode::Unary { arg, .. } | ExprNode::Cast { arg, .. } | ExprNode::Not(arg) => {
        self.walk_group_expr(*arg, group_col_li)?;
      }
      ExprNode::Binary { left, right, .. }
      | ExprNode::And(left, right)
      | ExprNode::Or(left, right)
      | ExprNode::IsDistinct { left, right, .. }
      | ExprNode::NullIf(left, right) => {
        self.walk_group_expr(*left, group_col_li)?;
        self.walk_group_expr(*right, group_col_li)?;
      }
      ExprNode::Case { when_li, default } => {
        for index in when_li.start..when_li.end {
          if let Some(arg) = self.plan.expr_arg_li.get(index as usize) {
            self.walk_group_expr(*arg, group_col_li)?;
          }
        }
        self.walk_group_expr(*default, group_col_li)?;
      }
      ExprNode::Coalesce(range) | ExprNode::FuncCall { arg_li: range, .. } => {
        for index in range.start..range.end {
          if let Some(arg) = self.plan.expr_arg_li.get(index as usize) {
            self.walk_group_expr(*arg, group_col_li)?;
          }
        }
      }
      _ => {}
    }
    Ok(())
  }
}
