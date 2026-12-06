//! SELECT lowering.

use super::*;

impl<'c, C: CatalogView, D: SqlDialect, S: SysCatalogProvider> IrBinder<'c, C, D, S> {
  pub(super) fn bind_select(&mut self, select: &QueryStmt) -> Result<SelectOut> {
    if self.query_depth >= MAX_DEPTH {
      return Err(Error::StackDepthExceeded);
    }
    self.query_depth += 1;
    let out = self.bind_select_inner(select);
    self.query_depth -= 1;
    out
  }

  fn bind_select_inner(&mut self, select: &QueryStmt) -> Result<SelectOut> {
    if select.with.is_some() {
      return Err(Error::Unsupported("WITH clause over the generic binder"));
    }
    if !select.locking_li.is_empty() {
      return Err(Error::Unsupported("row locking over the generic binder"));
    }
    let SetExpr::Select(core) = &select.body else {
      return Err(Error::Unsupported(
        "set operation or VALUES over the generic binder",
      ));
    };
    if !core.group_by_li.is_empty() || core.having.is_some() {
      return Err(Error::Unsupported("GROUP BY over the generic binder"));
    }
    let (mut plan, scope) = self.bind_from_li(&core.from_li)?;
    if let Some(predicate) = &core.where_clause {
      let (pred, _) = self.lower_expr(predicate, &scope)?;
      plan = self
        .plan
        .push_node(PlanNode::Filter { input: plan, pred })?;
    }
    let (item_li, col_li) = self.bind_target_li(&core.item_li, &scope)?;
    let visible_cnt = item_li.len();
    let item_start = self.plan.mark_project_item();
    for item in item_li {
      self.plan.push_project_item(item)?;
    }
    let out_scope = self.output_scope(&col_li)?;
    let mut sort_expr_li = Vec::with_capacity(select.order_by_li.len());
    let mut hidden_cnt = 0usize;
    for item in &select.order_by_li {
      let expr = match self.lower_expr(&item.expr, &out_scope) {
        Ok((expr, _)) => expr,
        Err(Error::UndefinedColumn { .. } | Error::MissingFromEntry { .. }) => {
          // Sort on a column that is not part of the output: append a hidden
          // projection item and trim it above the Sort.
          if core.distinct {
            return Err(Error::DistinctOrder);
          }
          let (input_expr, ty) = self.lower_expr(&item.expr, &scope)?;
          let name = output_name::<D>(&item.expr);
          let name_id = self.plan.push_name(&name)?;
          self.plan.push_project_item(ProjectItem {
            expr: input_expr,
            name_id,
          })?;
          let slot = u32::try_from(visible_cnt.saturating_add(hidden_cnt))
            .map_err(|_| Error::Internal("projection width exceeds u32"))?;
          hidden_cnt += 1;
          self.plan.push_expr(ExprNode::Column(slot), ty)?
        }
        Err(err) => return Err(err),
      };
      sort_expr_li.push((expr, item.direction, item.null_order));
    }
    let item_range = self.plan.project_range_tail(item_start)?;
    plan = self.plan.push_node(PlanNode::Project {
      input: plan,
      item_li: item_range,
    })?;
    if core.distinct {
      plan = self.plan.push_node(PlanNode::Distinct {
        input: plan,
        on_li: 0..0,
      })?;
    }
    if !sort_expr_li.is_empty() {
      let key_start = self.plan.mark_sort_key();
      for (expr, direction, null_order) in sort_expr_li {
        self.plan.push_sort_key(SortKey {
          expr,
          dir: direction,
          null_order: resolve_null_order::<D>(direction, null_order),
        })?;
      }
      let key_li = self.plan.sort_range_tail(key_start)?;
      plan = self.plan.push_node(PlanNode::Sort {
        input: plan,
        key_li,
      })?;
    }
    if hidden_cnt > 0 {
      let trim_start = self.plan.mark_project_item();
      for (slot, col) in col_li.iter().enumerate().take(visible_cnt) {
        let ty = ExprTy {
          sql_type: col.sql_type,
          nullable: col.nullable,
        };
        let Ok(slot) = u32::try_from(slot) else {
          return Err(Error::Internal("projection width exceeds u32"));
        };
        let expr = self.plan.push_expr(ExprNode::Column(slot), ty)?;
        self.plan.push_project_item(ProjectItem {
          expr,
          name_id: col.name_id,
        })?;
      }
      let trim_li = self.plan.project_range_tail(trim_start)?;
      plan = self.plan.push_node(PlanNode::Project {
        input: plan,
        item_li: trim_li,
      })?;
    }
    if select.limit.is_some() || select.offset.is_some() {
      // `LIMIT` and `OFFSET` are evaluated in an empty scope: SQL forbids
      // column references there, so only parameters and literals bind.
      let empty = Scope::default();
      let limit = match &select.limit {
        Some(expr) => Some(self.lower_expr(expr, &empty)?.0),
        None => None,
      };
      let offset = match &select.offset {
        Some(expr) => Some(self.lower_expr(expr, &empty)?.0),
        None => None,
      };
      plan = self.plan.push_node(PlanNode::Limit {
        input: plan,
        limit,
        offset,
      })?;
    }
    Ok(SelectOut { plan, col_li })
  }
}
