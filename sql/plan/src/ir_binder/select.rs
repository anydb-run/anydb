//! SELECT lowering.

use core::mem::take;

use super::{
  agg::has_agg_call,
  oracle::{collect_sequence_call_li, has_rownum, is_oracle, rownum_name, split_rownum_where},
  oracle_func::is_listagg,
  *,
};
use crate::ir::{AggFunc, AggItem, AggregateNode};

/// Lowered plan and the aggregate-result column of every target item.
type AggSlotOut = (PlanId, Vec<Option<u32>>);

impl<'c, C: CatalogView, D: SqlDialect, S: SysCatalogProvider> IrBinder<'c, C, D, S> {
  #[inline(never)]
  pub(super) fn bind_select(&mut self, select: &QueryStmt) -> Result<SelectOut> {
    if self.query_depth >= MAX_DEPTH {
      return Err(Error::StackDepthExceeded);
    }
    self.query_depth += 1;
    let out = self.bind_select_inner(select);
    self.query_depth -= 1;
    out
  }

  #[inline(never)]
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
    let prev_hier = self.hier_out.clone();
    let prev_path = take(&mut self.path_li);
    let prev_prior = self.prior_offset;
    let prev_seq = self.seq_slot.take();
    let prev_window = take(&mut self.window_ref_li);
    let prev_agg = self.agg_ctx.take();
    let oracle = is_oracle::<D>();
    if !oracle {
      if select.hierarchy.is_some() {
        return Err(Error::Unsupported("hierarchical query outside Oracle"));
      }
      if select.sibling_order {
        return Err(Error::Unsupported("ORDER SIBLINGS BY outside Oracle"));
      }
    }
    let sibling_order = select.sibling_order;
    let mut order_item_li = select.order_by_li.clone();
    let (mut plan, mut scope) = self.bind_from_li(&core.from_li)?;
    if let Some(hierarchy) = select.hierarchy.as_deref() {
      let sibling_key_li: &[OrderByItem] = if sibling_order { &order_item_li } else { &[] };
      let (next, out_scope) =
        self.build_hierarchy(plan, &scope, hierarchy, sibling_key_li, &core.item_li)?;
      plan = next;
      scope = out_scope;
      if sibling_order {
        // `ORDER SIBLINGS BY` orders the traversal, not the final result.
        order_item_li.clear();
      }
    } else if sibling_order {
      // Oracle only defines `ORDER SIBLINGS BY` for a hierarchical query.
      return Err(Error::Unsupported(
        "ORDER SIBLINGS BY requires a CONNECT BY query",
      ));
    }
    let residual_where = core.where_clause.as_deref().cloned();
    let (residual_where, rownum_present, rownum_bound) = if oracle {
      let (residual, present, bound) = split_rownum_where(residual_where)?;
      (residual, present, Some(bound))
    } else {
      (residual_where, false, None)
    };
    if let Some(predicate) = &residual_where {
      let (pred, _) = self.lower_expr(predicate, &scope)?;
      plan = self
        .plan
        .push_node(PlanNode::Filter { input: plan, pred })?;
    }
    if let Some(bound) = rownum_bound
      && rownum_present
    {
      // Oracle assigns `ROWNUM` before the projection and stops at the first
      // bound. A lower bound above one can never be satisfied because the
      // counter only advances after a row passes the whole filter.
      let limit = if bound.impossible {
        0
      } else {
        bound.limit.unwrap_or(u64::MAX)
      };
      if limit != u64::MAX {
        let (value, _) = self.lower_int(i128::from(limit))?;
        plan = self.plan.push_node(PlanNode::Limit {
          input: plan,
          limit: Some(value),
          offset: None,
          ties: None,
        })?;
      }
    }
    let rownum_in_target = oracle
      && (core.item_li.iter().any(|item| has_rownum(&item.expr))
        || order_item_li.iter().any(|item| has_rownum(&item.expr))
        || core.having.as_deref().is_some_and(has_rownum));
    if rownum_in_target {
      let width = scope.width();
      let window_start = self.plan.mark_window_ref();
      let item = self.plan.push_window_item(WindowItem {
        func: WindowFunc::RowNumber,
        arg: None,
        offset: None,
        default: None,
        filter: None,
        partition_li: 0..0,
        order_li: 0..0,
        frame: None,
      })?;
      self.plan.push_window_ref(item)?;
      let window_li = self.plan.window_range_tail(window_start)?;
      plan = self.plan.push_node(PlanNode::Window(WindowNode {
        input: plan,
        window_li,
        input_col_len: width,
        qualify: None,
      }))?;
      scope.push_hidden(rownum_name(), width, SqlType::Int8);
    }
    let seq_call_li = if oracle {
      collect_sequence_call_li(&core.item_li)
    } else {
      Vec::new()
    };
    if !seq_call_li.is_empty() {
      let width = scope.width();
      let meta_li = self.sequence_meta_li(&seq_call_li);
      let carrier = self.plan.push_node(PlanNode::Lateral {
        input: plan,
        depth: 0,
      })?;
      self.plan.try_push_sequence(
        carrier,
        SequencePlan {
          input: plan,
          call_li: seq_call_li.clone(),
          meta_li,
        },
      )?;
      plan = carrier;
      self.seq_slot = Some(SequenceSlot {
        base: width,
        call_li: seq_call_li,
        cursor: 0,
      });
    }
    let use_general_agg = !core.group_by_li.is_empty()
      || core.having.is_some()
      || (!oracle
        && core
          .item_li
          .iter()
          .any(|item| has_agg_call::<D>(&item.expr)));
    let has_group = !core.group_by_li.is_empty() || core.having.is_some();
    let (group_range, agg_start) = if use_general_agg {
      let group_ref_start = self.plan.mark_expr_ref();
      let mut group_li = Vec::with_capacity(core.group_by_li.len());
      for (slot_idx, raw_expr) in core.group_by_li.iter().enumerate() {
        let slot =
          u32::try_from(slot_idx).map_err(|_| Error::Internal("GROUP BY width exceeds u32"))?;
        let (resolved_ir, expr_id, ty) = self.lower_group_expr(raw_expr, &core.item_li, &scope)?;
        self.plan.push_expr_ref(expr_id)?;
        group_li.push(GroupKey {
          expr: resolved_ir,
          slot,
          ty,
        });
      }
      let group_range = self.plan.range_tail(group_ref_start)?;
      let agg_start = self.plan.mark_agg_ref();
      let group_cnt =
        u32::try_from(group_li.len()).map_err(|_| Error::Internal("GROUP BY width exceeds u32"))?;
      self.agg_ctx = Some(AggState {
        input_scope: scope.clone(),
        group_li,
        group_cnt,
        agg_cnt: 0,
      });
      (Some(group_range), Some(agg_start))
    } else {
      (None, None)
    };
    let (next_plan, agg_slot_li) = if oracle && !use_general_agg {
      self.bind_listagg(plan, &core.item_li, &scope)?
    } else {
      (plan, Vec::new())
    };
    plan = next_plan;
    let (item_li, col_li) = if agg_slot_li.iter().any(Option::is_some) {
      self.bind_agg_target_li(&core.item_li, &agg_slot_li)?
    } else {
      self.bind_target_li(&core.item_li, &scope)?
    };
    let having_expr = match &core.having {
      Some(having) => Some(self.lower_expr(having, &scope)?.0),
      None => None,
    };
    let visible_cnt = item_li.len();
    let item_start = self.plan.mark_project_item();
    for item in item_li {
      self.plan.push_project_item(item)?;
    }
    let out_scope = self.output_scope(&col_li)?;
    let mut sort_expr_li = Vec::with_capacity(order_item_li.len());
    let mut hidden_cnt = 0usize;
    for item in &order_item_li {
      let saved_agg = self.agg_ctx.take();
      let out_res = self.lower_expr(&item.expr, &out_scope);
      self.agg_ctx = saved_agg;
      let expr = match out_res {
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
    if let (Some(group_li), Some(agg_start)) = (group_range, agg_start) {
      self.agg_ctx = None;
      let agg_li = self.plan.agg_range_tail(agg_start)?;
      plan = self
        .plan
        .push_node(PlanNode::Aggregate(Box::new(AggregateNode {
          input: plan,
          group_li,
          agg_li,
          having: None,
          grouping_set_li: Vec::new(),
        })))?;
      if let Some(pred) = having_expr {
        plan = self
          .plan
          .push_node(PlanNode::Filter { input: plan, pred })?;
      }
    }
    if !self.window_ref_li.is_empty() {
      if has_group {
        return Err(Error::Unsupported(
          "window over grouping over the generic binder",
        ));
      }
      let window_start = self.plan.mark_window_ref();
      for &index in &self.window_ref_li {
        self.plan.push_window_ref(index)?;
      }
      let window_li = self.plan.window_range_tail(window_start)?;
      plan = self.plan.push_node(PlanNode::Window(WindowNode {
        input: plan,
        window_li,
        input_col_len: scope.width(),
        qualify: None,
      }))?;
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
        Some(expr) => {
          let id = self.lower_expr(expr, &empty)?.0;
          self.constrain_param_expr(id, SqlType::Int8)?;
          Some(id)
        }
        None => None,
      };
      let offset = match &select.offset {
        Some(expr) => {
          let id = self.lower_expr(expr, &empty)?.0;
          self.constrain_param_expr(id, SqlType::Int8)?;
          Some(id)
        }
        None => None,
      };
      plan = self.plan.push_node(PlanNode::Limit {
        input: plan,
        limit,
        offset,
        ties: None,
      })?;
    }
    self.hier_out = prev_hier;
    self.path_li = prev_path;
    self.prior_offset = prev_prior;
    self.seq_slot = prev_seq;
    self.window_ref_li = prev_window;
    self.agg_ctx = prev_agg;
    Ok(SelectOut { plan, col_li })
  }

  fn lower_group_expr(
    &mut self,
    raw_expr: &IrExpr,
    item_li: &[SelectItem],
    scope: &Scope,
  ) -> Result<(IrExpr, ExprId, ExprTy)> {
    let target = match raw_expr {
      IrExpr::Int(pos) => {
        let ordinal = i64::try_from(*pos)
          .map_err(|_| Error::InvalidParameter("GROUP BY ordinal is out of range"))?;
        let idx = usize::try_from(*pos)
          .ok()
          .and_then(|v| v.checked_sub(1))
          .ok_or(Error::InvalidOrdinal(ordinal))?;
        let item = item_li.get(idx).ok_or(Error::InvalidOrdinal(ordinal))?;
        item.expr.clone()
      }
      IrExpr::Column { qualifier_li, name } if qualifier_li.is_empty() => {
        match self.lower_expr(raw_expr, scope) {
          Ok((id, ty)) => return Ok((raw_expr.clone(), id, ty)),
          Err(Error::UndefinedColumn { .. }) => {
            let folded = fold::<D>(name);
            let aliased = item_li.iter().find(|item| {
              item
                .alias
                .as_ref()
                .is_some_and(|alias| ident_eq(D::COLUMN_CASE_SENSITIVE, &fold::<D>(alias), &folded))
            });
            match aliased {
              Some(item) => item.expr.clone(),
              None => {
                return Err(Error::UndefinedColumn {
                  name: folded.into(),
                });
              }
            }
          }
          Err(err) => return Err(err),
        }
      }
      other => other.clone(),
    };
    let (id, ty) = self.lower_expr(&target, scope)?;
    Ok((target, id, ty))
  }

  /// Lowers a `LISTAGG` target list onto one whole-table aggregate node.
  ///
  /// Oracle `LISTAGG` is the only aggregate the generic binder handles, so a
  /// query that mixes it with a non-aggregate target expression is rejected
  /// instead of producing a grouping the executor cannot evaluate.
  fn bind_listagg(
    &mut self,
    plan: PlanId,
    item_li: &[SelectItem],
    scope: &Scope,
  ) -> Result<AggSlotOut> {
    let mut slot_li = vec![None; item_li.len()];
    let agg_start = self.plan.mark_agg_ref();
    let mut agg_cnt = 0u32;
    let mut found = false;
    for (index, item) in item_li.iter().enumerate() {
      let IrExpr::FuncCall(call) = &item.expr else {
        continue;
      };
      if !call
        .name
        .last()
        .is_some_and(|name| is_listagg(name.as_str()))
      {
        continue;
      }
      if call.over.is_some()
        || call.filter.is_some()
        || call.arg_li.is_empty()
        || call.arg_li.len() > 2
      {
        return Err(Error::Unsupported("LISTAGG modifiers"));
      }
      let (arg, _) = self.lower_expr(&call.arg_li[0], scope)?;
      let delim = match call.arg_li.get(1) {
        Some(expr) => Some(self.lower_expr(expr, scope)?.0),
        // An omitted delimiter joins the values with no separator.
        None => Some(self.lower_text("")?.0),
      };
      let order_start = self.plan.mark_sort_key();
      for order in &call.order_by_li {
        let (expr, _) = self.lower_expr(&order.expr, scope)?;
        self.plan.push_sort_key(SortKey {
          expr,
          dir: order.direction,
          null_order: resolve_null_order::<D>(order.direction, order.null_order),
        })?;
      }
      let order_li = self.plan.sort_range_tail(order_start)?;
      let agg_index = self.plan.push_agg_item(AggItem {
        func: AggFunc::StringAgg,
        arg: Some(arg),
        delim,
        distinct: call.distinct,
        filter: None,
        order_li,
        within_group_dir: None,
      })?;
      self.plan.push_agg_ref(agg_index)?;
      slot_li[index] = Some(agg_cnt);
      agg_cnt = agg_cnt.saturating_add(1);
      found = true;
    }
    if !found {
      return Ok((plan, slot_li));
    }
    if slot_li.iter().any(Option::is_none) {
      return Err(Error::Unsupported("mixed aggregate target list"));
    }
    let agg_li = self.plan.agg_range_tail(agg_start)?;
    let plan = self
      .plan
      .push_node(PlanNode::Aggregate(Box::new(AggregateNode {
        input: plan,
        group_li: 0..0,
        agg_li,
        having: None,
        grouping_set_li: Vec::new(),
      })))?;
    Ok((plan, slot_li))
  }
}
