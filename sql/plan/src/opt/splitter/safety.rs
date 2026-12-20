//! Legality checks, range pruning, schema hints, and sort verification for pushdown splitting.

use super::*;
use crate::opt::order::collect_eq_fixed;

impl<'a, D: SqlDialect> TiKvPushdownSplitter<'a, D> {
  /// Whether TiKV can execute the chosen index scan.
  pub(super) fn index_pushdown_safe(&self, index: &IndexScanNode) -> bool {
    self
      .ctx
      .index_meta
      .as_ref()
      .map_or(index.index_only, |meta| {
        // Key columns lead `col_li`; an absent hint list cannot prove the
        // wire format, so the scan stays local instead of guessing.
        let start = index.col_li.start as usize;
        let key_type_li: Vec<SqlType> = self
          .ctx
          .col_hint_li
          .get(start..start.saturating_add(meta.key_col_li.len()))
          .map_or_else(Vec::new, |hint_li| {
            hint_li.iter().map(|hint| hint.kind).collect()
          });
        key_type_li.len() == meta.key_col_li.len()
          && supports_tikv_index_pushdown_type_li(meta, &key_type_li)
      })
  }

  /// Number of primary-key handle columns carried by one index scan.
  ///
  /// The scan's column list ends with the primary-key handle, so the handle
  /// width is whatever follows the declared index key columns. Without index
  /// metadata the frozen interface cannot prove a composite handle, and the
  /// conservative single-column default keeps the existing wire contract.
  pub(super) fn index_handle_col_cnt(&self, index: &IndexScanNode) -> u32 {
    let col_cnt = index.col_li.end.saturating_sub(index.col_li.start);
    self.ctx.index_meta.as_ref().map_or(1, |meta| {
      let key_cnt = u32::try_from(meta.key_col_li.len()).unwrap_or(u32::MAX);
      col_cnt.saturating_sub(key_cnt).max(1)
    })
  }

  /// Whether every sort key is exactly ordered the way TiKV's top-N sorts.
  ///
  /// A `NOT NULL` key never produces a null, so its requested null placement is
  /// irrelevant and any direction is exact. The hint is consulted only when no
  /// projection renumbered the row slots, so a projected output can never be
  /// mistaken for the scan column it replaced.
  pub(super) fn sort_pushdown_safe(
    &self,
    sort_key_li: &[SortKey],
    slots_are_scan: bool,
    rls: bool,
  ) -> bool {
    let (col_hint_li, param_hint_li, param_value_li) = self.schema_hint();
    let hint = SchemaHint::with_param_value(&col_hint_li, &param_hint_li, &param_value_li);
    self.sort_key_li_safe(sort_key_li, &hint, slots_are_scan, rls)
  }

  /// Whether a window partition top-N may be pushed into TiKV.
  ///
  /// The window input must be the scan row itself, every partition column must
  /// be a pushable scan column, and the partition order keys must pass the
  /// same null-placement, pushability and leakproof checks as a plain top-N.
  pub(super) fn partition_top_n_safe(
    &self,
    cop: &CopTask,
    pending_window: &PendingWindow,
    topn: &PartitionTopN,
  ) -> bool {
    let window = &pending_window.node;
    if pending_window.input_project_depth != 0 || window.input_col_len != cop.scan.row_width() {
      return false;
    }
    let Some(window_ref) = self.plan.window_ref_li.get(window.window_li.start as usize) else {
      return false;
    };
    let Some(item) = self.plan.window_item_li.get(*window_ref as usize) else {
      return false;
    };
    if item
      .partition_li
      .end
      .saturating_sub(item.partition_li.start)
      != u32::try_from(topn.partition_by.len()).unwrap_or(u32::MAX)
    {
      return false;
    }
    let (col_hint_li, param_hint_li, param_value_li) = self.schema_hint();
    let hint = SchemaHint::with_param_value(&col_hint_li, &param_hint_li, &param_value_li);
    let partition_ok = (item.partition_li.start..item.partition_li.end).all(|index| {
      let Some(&expr) = self.plan.expr_ref_li.get(index as usize) else {
        return false;
      };
      matches!(
        self.plan.expr.node(expr),
        Some(ExprNode::Column(slot)) if *slot < window.input_col_len
      ) && !expr_has_float(&self.plan, expr, &hint)
        && !expr_has_locale(&self.plan, expr, &hint)
        && self.pushable_expr(expr, &hint, cop.rls)
    });
    partition_ok && self.sort_key_li_safe(&topn.order_li, &hint, true, cop.rls)
  }

  /// Whether every key in `key_li` is exactly ordered the way TiKV's top-N
  /// sorts and may cross into TiKV.
  pub(super) fn sort_key_li_safe(
    &self,
    key_li: &[SortKey],
    hint: &SchemaHint<'_>,
    slots_are_scan: bool,
    rls: bool,
  ) -> bool {
    key_li.iter().all(|key| {
      let null_ok = resolve_null_order::<D>(key.dir, key.null_order) == natural_scan_null(key.dir)
        || (slots_are_scan
          && matches!(
            self.plan.expr.node(key.expr),
            Some(ExprNode::Column(slot))
              if hint.column(*slot).is_some_and(|col| col.not_null)
          ));
      let vector_metric = matches!(
        self.plan.expr.node(key.expr),
        Some(ExprNode::FuncCall { id, .. }) if is_vector_metric(*id)
      );
      null_ok
        && (vector_metric
          || (!expr_has_float(&self.plan, key.expr, hint)
            && !expr_has_locale(&self.plan, key.expr, hint)))
        && self.pushable_expr(key.expr, hint, rls)
    })
  }

  /// Whether every non-distinct aggregate argument and resolved grouping
  /// expression is safe to evaluate inside TiKV.
  pub(super) fn aggregate_items_pushdown_safe(
    &self,
    rls: bool,
    agg: &AggregateNode,
    group_by_li: &[ExprId],
  ) -> bool {
    let (col_hint_li, param_hint_li, param_value_li) = self.schema_hint();
    let hint = SchemaHint::with_param_value(&col_hint_li, &param_hint_li, &param_value_li);
    if !group_by_li
      .iter()
      .all(|expr| self.pushable_expr(*expr, &hint, rls))
    {
      return false;
    }
    let Some(agg_ref_li) = self
      .plan
      .agg_ref_li
      .get(agg.agg_li.start as usize..agg.agg_li.end as usize)
    else {
      return false;
    };
    for &agg_ref in agg_ref_li {
      let Some(item) = self.plan.agg_item_li.get(agg_ref as usize) else {
        return false;
      };
      // `COUNT(DISTINCT expr)` is pushed through `group_by_li` and verified
      // above; non-distinct aggregates must keep every operand pushable.
      if item.distinct {
        continue;
      }
      if item
        .arg
        .is_some_and(|arg| !self.pushable_expr(arg, &hint, rls))
        || item
          .delim
          .is_some_and(|delim| !self.pushable_expr(delim, &hint, rls))
        || item
          .filter
          .is_some_and(|filter| !self.pushable_expr(filter, &hint, rls))
      {
        return false;
      }
      if !item.order_li.is_empty()
        && !self
          .plan
          .sort_key_li
          .get(item.order_li.start as usize..item.order_li.end as usize)
          .is_some_and(|key_li| {
            key_li
              .iter()
              .all(|key| self.pushable_expr(key.expr, &hint, rls))
          })
      {
        return false;
      }
    }
    true
  }

  /// Whether every synthesized grouping key of a correlated scalar
  /// aggregate may cross into TiKV under the same rules as a logical
  /// aggregate group key.
  pub(super) fn aggregate_group_li_safe(&self, rls: bool, group_li: &[ExprId]) -> bool {
    let (col_hint_li, param_hint_li, param_value_li) = self.schema_hint();
    let hint = SchemaHint::with_param_value(&col_hint_li, &param_hint_li, &param_value_li);
    group_li.iter().all(|&expr| {
      group_key_blacklist(&self.plan, expr, &col_hint_li).is_none()
        && self.pushable_expr(expr, &hint, rls)
    })
  }

  /// Whether `expr` is a strictly guarded `DateTruncTs` or `ExtractTs` call
  /// lowered by `anydb_copr` to exact TiKV integer arithmetic over plain
  /// microsecond `timestamp` storage.
  fn temporal_pushable_expr(&self, expr: ExprId, hint: &SchemaHint<'_>) -> bool {
    let Some(ExprNode::FuncCall { id, arg_li }) = self.plan.expr.node(expr) else {
      return false;
    };
    if !matches!(
      id,
      anydb_expr::FuncId::DateTruncTs | anydb_expr::FuncId::ExtractTs
    ) {
      return false;
    }
    let Some([unit_id, ts_id]) = self.plan.expr.arg_slice(arg_li.clone()) else {
      return false;
    };
    let unit = match self.plan.expr.node(*unit_id) {
      Some(ExprNode::Text(text)) => Some(*text),
      Some(ExprNode::Param(slot)) => match hint.param_value(*slot) {
        Some(ParamValue::Text(text)) => Some(text),
        _ => None,
      },
      _ => None,
    };
    let Some(unit) = unit else {
      return false;
    };
    let singular = unit.strip_suffix('s').unwrap_or(unit);
    let unit_ok = match id {
      anydb_expr::FuncId::DateTruncTs => {
        singular.eq_ignore_ascii_case("microsecond")
          || singular.eq_ignore_ascii_case("millisecond")
          || singular.eq_ignore_ascii_case("second")
          || singular.eq_ignore_ascii_case("minute")
          || singular.eq_ignore_ascii_case("hour")
          || singular.eq_ignore_ascii_case("day")
      }
      anydb_expr::FuncId::ExtractTs => {
        singular.eq_ignore_ascii_case("minute") || singular.eq_ignore_ascii_case("hour")
      }
      _ => false,
    };
    unit_ok
      && self.plan.expr_ty(*ts_id).sql_type == SqlType::Timestamp
      && self.pushable_expr(*ts_id, hint, false)
  }

  /// Whether one expression may cross into TiKV under the dialect policy.
  pub(super) fn pushable_expr(&self, expr: ExprId, hint: &SchemaHint<'_>, require_leakproof: bool) -> bool {
    if require_leakproof && !is_leakproof(&self.plan, expr) {
      return false;
    }
    if !dialect_pushdown_safe::<D>(&self.plan, expr, hint, self.ctx.sql_mode) {
      return false;
    }
    if !require_leakproof && self.temporal_pushable_expr(expr, hint) {
      return true;
    }
    match is_tikv_pushable(&self.plan.expr, expr, hint, dialect_eval_policy::<D>()) {
      TiKvPushdownPolicy::ExactPushable => true,
      TiKvPushdownPolicy::GuardPushable(guard) => guard_satisfied(guard, &self.plan, hint, expr),
      TiKvPushdownPolicy::LocalOnly => false,
    }
  }

  /// Whether every projection expression is safe to evaluate inside TiKV.
  pub(super) fn projection_safe(&self, expr_li: &[ExprId], rls: bool) -> bool {
    let (col_hint_li, param_hint_li, param_value_li) = self.schema_hint();
    let hint = SchemaHint::with_param_value(&col_hint_li, &param_hint_li, &param_value_li);
    expr_li.iter().all(|expr| {
      if rls && !is_leakproof(&self.plan, *expr) {
        return false;
      }
      if !dialect_pushdown_safe::<D>(&self.plan, *expr, &hint, self.ctx.sql_mode) {
        return false;
      }
      matches!(
        is_tikv_pushable(&self.plan.expr, *expr, &hint, dialect_eval_policy::<D>()),
        TiKvPushdownPolicy::ExactPushable
      )
    })
  }

  /// Forces a linear-consistent read strategy for locking or writing statements.
  pub(super) fn read_strategy(&self) -> ReadStrategy {
    let base = if self.ctx.cop_cache {
      ReadStrategy::cop_cache()
    } else {
      ReadStrategy::store_batch()
    };
    let read_only = self.plan.lock_li.is_empty() && self.plan.stmt_kind == StmtKind::Select;
    base
      .with_replica_read(self.ctx.replica_read)
      .with_stale_read(self.ctx.stale_read)
      .with_busy_threshold_ms(self.ctx.busy_threshold_ms)
      .with_rc_check_ts(self.ctx.rc_check_ts)
      .with_read_only(read_only)
  }

  pub(super) fn range_li_of(
    &self,
    key_slot: Option<u32>,
    filter_li: &[ExprId],
    rls_filter_li: &[ExprId],
    rls: bool,
    scope_id: Option<ScopeId>,
  ) -> Result<Vec<KeyRange>> {
    let Some(key_slot) = key_slot else {
      return Ok(vec![match scope_id {
        Some(scope) => scope_range(scope),
        None => KeyRange::all(),
      }]);
    };
    let (_, param_value_li) = param_schema_hint_with_value(
      self.plan.slot_li,
      self.plan.param_li,
      &self.ctx.param_value_li,
    );
    let mut acc: Option<Vec<KeyRange>> = None;
    for &filter in filter_li {
      // Pruning the key range also happens before the security barrier: a
      // non-leakproof user predicate must not narrow rows the policy hides.
      if rls && !rls_filter_li.contains(&filter) && !is_leakproof(&self.plan, filter) {
        continue;
      }
      let next = prune_scan_with_params(
        &self.plan,
        Some(filter),
        key_slot,
        scope_id,
        &param_value_li,
      )?
      .range_li;
      acc = Some(match acc {
        Some(current) => intersect_list(&current, &next),
        None => next,
      });
    }
    Ok(acc.unwrap_or_else(|| {
      vec![match scope_id {
        Some(scope) => scope_range(scope),
        None => KeyRange::all(),
      }]
    }))
  }

  /// Splits `cop.filter_li` into pushed `TiKvExec::Selection` and retained
  /// coordinator predicates (keeping RLS predicates first). Returns the count
  /// of unpushable predicates strictly below the shape-changing boundary.
  pub(super) fn push_cop_selection(
    &self,
    cop: &CopTask,
    exec_li: &mut Vec<TiKvExec>,
    local_pred_li: &mut Vec<ExprId>,
  ) -> u32 {
    let mut below_local_cnt = 0u32;
    if !cop.filter_li.is_empty() {
      let (col_hint_li, param_hint_li, param_value_li) = self.schema_hint();
      let hint = SchemaHint::with_param_value(&col_hint_li, &param_hint_li, &param_value_li);
      let mut push_li = Vec::new();
      let ordered_filter_li = cop.rls_filter_li.iter().copied().chain(
        cop
          .filter_li
          .iter()
          .copied()
          .filter(|filter| !cop.rls_filter_li.contains(filter)),
      );
      for filter in ordered_filter_li {
        let require_leakproof = cop.rls && !cop.rls_filter_li.contains(&filter);
        for conjunct in conjunct_li(&self.plan, filter) {
          if self.pushable_expr(conjunct, &hint, require_leakproof) {
            push_li.push(conjunct);
          } else {
            below_local_cnt = below_local_cnt.saturating_add(1);
            local_pred_li.push(conjunct);
          }
        }
      }
      if !push_li.is_empty() {
        exec_li.push(TiKvExec::Selection { pred_li: push_li });
      }
    }
    below_local_cnt
  }

  pub(super) fn schema_hint(&self) -> SchemaHintLi<'_> {
    let mut col_hint_li = self.ctx.col_hint_li.clone();
    let max_slot = self
      .plan
      .expr
      .node_li()
      .iter()
      .filter_map(|node| match node {
        ExprNode::Column(slot) => Some(*slot as usize),
        _ => None,
      })
      .max();
    if let Some(max_slot) = max_slot
      && col_hint_li.len() <= max_slot
    {
      col_hint_li.resize(max_slot + 1, ColumnHint::new(SqlType::Unknown));
    }
    // Fill slots reserved above with the real column type; an already-known
    // hint from the caller always wins.
    for (index, node) in self.plan.expr.node_li().iter().enumerate() {
      let ExprNode::Column(slot) = node else {
        continue;
      };
      let Some(hint) = col_hint_li.get_mut(*slot as usize) else {
        continue;
      };
      if hint.kind != SqlType::Unknown {
        continue;
      }
      let ty = self
        .plan
        .expr_ty_li
        .get(index)
        .map_or(SqlType::Unknown, |ty| ty.sql_type);
      if ty != SqlType::Unknown {
        *hint = ColumnHint::new(ty);
      }
    }
    // `ExprNode::Param` indexes the runtime slot pool, not the parameter
    // table, so every hint must be built over `slot_li` and only then map
    // through `Slot::Param`. Bound literals carry the value the compiler
    // inlines; runtime parameters stay value-less and local.
    let (param_hint_li, param_value_li) = param_schema_hint_with_value(
      self.plan.slot_li,
      self.plan.param_li,
      &self.ctx.param_value_li,
    );
    (col_hint_li, param_hint_li, param_value_li)
  }

  pub(super) fn static_in_hint_of(&self, cop: &CopTask) -> Option<RuntimeFilterHint> {
    if !self.ctx.collation_is_binary {
      return None;
    }
    for &filter in &cop.filter_li {
      if cop.rls && !cop.rls_filter_li.contains(&filter) && !is_leakproof(&self.plan, filter) {
        continue;
      }
      if let Some(hint) = static_in_hint(&self.plan, filter, &self.ctx) {
        return Some(hint);
      }
    }
    None
  }

  pub(super) fn index_sort_ok(
    &self,
    index: &IndexScanNode,
    sort_key_li: &[SortKey],
  ) -> (bool, bool) {
    if !index.order_li.is_empty() {
      return scan_sort_match::<D>(
        &self.plan,
        index.col_li.clone(),
        index.filter,
        &index.order_li,
        sort_key_li,
        Some(&self.ctx.col_hint_li),
      )
      .map_or((false, false), |desc| (desc, true));
    }
    if sort_key_li.is_empty() {
      return (false, false);
    }
    let Some(meta) = self.ctx.index_meta.as_ref() else {
      return (false, false);
    };
    let Some(col_slice) = self
      .plan
      .col_ref_li
      .get(index.col_li.start as usize..index.col_li.end as usize)
    else {
      return (false, false);
    };
    let map: Vec<Option<ColId>> = col_slice.iter().copied().map(Some).collect();
    let mut fixed_li = Vec::new();
    if let Some(pred) = index.filter {
      collect_eq_fixed(&self.plan, pred, &map, &mut fixed_li);
    }
    let mut dir_opt: Option<SortDir> = None;
    let mut pos = 0usize;
    for key in sort_key_li {
      let Some(ExprNode::Column(slot)) = self.plan.expr.node(key.expr) else {
        return (false, false);
      };
      let Some(&col_id) = col_slice.get(*slot as usize) else {
        return (false, false);
      };
      if fixed_li.contains(&col_id) {
        continue;
      }
      while pos < meta.key_col_li.len() && fixed_li.contains(&meta.key_col_li[pos]) {
        pos += 1;
      }
      if meta.key_col_li.get(pos).copied() != Some(col_id) {
        return (false, false);
      }
      let dir = if matches!(key.dir, SortDir::Desc) {
        SortDir::Desc
      } else {
        SortDir::Asc
      };
      match dir_opt {
        Some(prev) if prev != dir => return (false, false),
        Some(_) => {}
        None => {
          if sort_key_li.len() == 1 && Some(*slot) != index.key_slot {
            return (false, false);
          }
          dir_opt = Some(dir);
        }
      }
      let not_null = self
        .ctx
        .col_hint_li
        .get(*slot as usize)
        .is_some_and(|hint| hint.not_null);
      if !not_null && resolve_null_order::<D>(key.dir, key.null_order) != natural_scan_null(key.dir)
      {
        return (false, false);
      }
      pos += 1;
    }
    dir_opt.map_or((false, false), |dir| (dir == SortDir::Desc, true))
  }

  /// Checks whether one standalone scan filter predicate satisfies every TiKV
  /// pushdown legality, dialect, overflow, float, and collation guard.
  pub fn pred_pushdown_safe(plan: PlanRef<'a>, pred: ExprId, ctx: &SplitterCtx) -> bool {
    let splitter = Self::new(plan, ctx.clone());
    let (col_hint_li, param_hint_li, param_value_li) = splitter.schema_hint();
    let hint = SchemaHint::with_param_value(&col_hint_li, &param_hint_li, &param_value_li);
    splitter.pushable_expr(pred, &hint, false)
  }
}

