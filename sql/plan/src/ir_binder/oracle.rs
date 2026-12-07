//! Oracle marker interpretation: hierarchy, sequence pseudocolumns and
//! pre-projection `ROWNUM`.
//!
//! The shared IR keeps Oracle-only clauses on existing nodes: `START WITH` and
//! `CONNECT BY` are boolean calls conjoined into the filter, `PRIOR` is
//! `$oracle_prior$` and `ROWNUM`/`LEVEL` stay ordinary column references. This
//! module unwraps those markers before ordinary name resolution sees them.

use core::mem::take;

use anydb_base::EngineKind;

use super::*;

/// Whether the binder is lowering for the Oracle dialect.
///
/// Every Oracle-only marker below is meaningful only for Oracle identifiers.
/// Other dialects may legally have user columns named `ROWNUM`, `LEVEL` or a
/// user function named `NEXTVAL`, so the rules must stay behind this gate.
pub(super) fn is_oracle<D: SqlDialect>() -> bool {
  D::KIND == EngineKind::Oracle
}

/// Residual filter and extracted hierarchy clause.
type HierarchySplit = (Option<IrExpr>, Option<HierarchyClause>);
/// Residual filter, whether `ROWNUM` was present and the folded bound.
type RownumSplit = (Option<IrExpr>, bool, RownumBound);

/// Marker function naming one prior-row operand.
const MARK_PRIOR: &str = "$oracle_prior$";
/// Marker call naming `START WITH`.
const MARK_START_WITH: &str = "start_with";
/// Marker call naming `CONNECT BY`.
const MARK_CONNECT_BY: &str = "connect_by";
/// Marker call naming `CONNECT BY NOCYCLE`.
const MARK_CONNECT_BY_NOCYCLE: &str = "connect_by_nocycle";
/// Marker call naming `ORDER SIBLINGS BY`.
const MARK_ORDER_SIBLINGS: &str = "$oracle_order_siblings$";
/// Pseudo column names exposed by a hierarchical query.
const PSEUDO_LEVEL: &str = "LEVEL";
/// Pseudo column naming whether a row has children.
const PSEUDO_ISLEAF: &str = "CONNECT_BY_ISLEAF";
/// Pseudo column naming whether a row closes a cycle.
const PSEUDO_ISCYCLE: &str = "CONNECT_BY_ISCYCLE";
/// Pseudo column naming the pre-projection row number.
const PSEUDO_ROWNUM: &str = "ROWNUM";
/// Built-in call rendering the path from the root.
const FN_PATH: &str = "sys_connect_by_path";
/// Built-in call naming the leaf flag.
const FN_ISLEAF: &str = "connect_by_isleaf";
/// Built-in call naming the cycle flag.
const FN_ISCYCLE: &str = "connect_by_iscycle";

/// Bound `START WITH ... CONNECT BY` clause extracted from a filter.
pub(super) struct HierarchyClause {
  /// Root predicate.
  pub(super) start_with: Option<IrExpr>,
  /// Parent-to-child predicate.
  pub(super) connect_by: IrExpr,
  /// Whether `NOCYCLE` suppressed the cycle diagnostic.
  pub(super) nocycle: bool,
}

/// Result of folding a `ROWNUM` filter.
pub(super) struct RownumBound {
  /// Lower bound that no row can satisfy, making the query empty.
  pub(super) impossible: bool,
  /// Largest row number the query may return, if bounded.
  pub(super) limit: Option<u64>,
}

impl RownumBound {
  const fn none() -> Self {
    Self {
      impossible: false,
      limit: None,
    }
  }

  fn narrow(&mut self, other: Self) {
    self.impossible |= other.impossible;
    self.limit = match (self.limit, other.limit) {
      (Some(left), Some(right)) => Some(left.min(right)),
      (left, right) => left.or(right),
    };
  }
}

/// Whether a call name matches one marker, ignoring the dialect fold.
pub(super) fn call_is(name: &str, marker: &str) -> bool {
  name.eq_ignore_ascii_case(marker)
}

/// Extracts the hierarchy markers from a filter expression.
///
/// Returns the residual filter with the markers removed and the extracted
/// clause, if any. A marker under a non-conjunctive operator has no defined
/// Oracle evaluation order and is rejected.
pub(super) fn split_hierarchy_where(expr: Option<&IrExpr>) -> Result<HierarchySplit> {
  let mut start_with = None;
  let mut connect_by = None;
  let mut nocycle = false;
  let residual = match expr {
    Some(expr) => split_hierarchy_expr(expr, &mut start_with, &mut connect_by, &mut nocycle)?,
    None => None,
  };
  let clause = match connect_by {
    Some(connect_by) => Some(HierarchyClause {
      start_with,
      connect_by,
      nocycle,
    }),
    None => {
      if start_with.is_some() {
        return Err(Error::Unsupported(
          "START WITH without CONNECT BY over the generic binder",
        ));
      }
      None
    }
  };
  Ok((residual, clause))
}

fn split_hierarchy_expr(
  expr: &IrExpr,
  start_with: &mut Option<IrExpr>,
  connect_by: &mut Option<IrExpr>,
  nocycle: &mut bool,
) -> Result<Option<IrExpr>> {
  if let IrExpr::Binary {
    op: BinaryOp::And,
    left,
    right,
  } = expr
  {
    let left = split_hierarchy_expr(left, start_with, connect_by, nocycle)?;
    let right = split_hierarchy_expr(right, start_with, connect_by, nocycle)?;
    return Ok(combine_and(left, right));
  }
  let IrExpr::FuncCall(call) = expr else {
    return Ok(Some(expr.clone()));
  };
  let Some(name) = call.name.last().map(Ident::as_str) else {
    return Ok(Some(expr.clone()));
  };
  if call_is(name, MARK_START_WITH) {
    if start_with.is_some() || call.arg_li.len() != 1 {
      return Err(Error::Unsupported(
        "duplicate START WITH over the generic binder",
      ));
    }
    *start_with = call.arg_li.first().cloned();
    return Ok(None);
  }
  if call_is(name, MARK_CONNECT_BY) || call_is(name, MARK_CONNECT_BY_NOCYCLE) {
    if connect_by.is_some() || call.arg_li.len() != 1 {
      return Err(Error::Unsupported(
        "duplicate CONNECT BY over the generic binder",
      ));
    }
    *nocycle = call_is(name, MARK_CONNECT_BY_NOCYCLE);
    *connect_by = call.arg_li.first().cloned();
    return Ok(None);
  }
  if contains_hierarchy_marker(expr) {
    return Err(Error::Unsupported(
      "hierarchical marker outside a conjunction",
    ));
  }
  Ok(Some(expr.clone()))
}

fn combine_and(left: Option<IrExpr>, right: Option<IrExpr>) -> Option<IrExpr> {
  match (left, right) {
    (Some(left), Some(right)) => Some(IrExpr::Binary {
      op: BinaryOp::And,
      left: Box::new(left),
      right: Box::new(right),
    }),
    (Some(expr), None) | (None, Some(expr)) => Some(expr),
    (None, None) => None,
  }
}

/// Whether an expression contains a hierarchy marker call.
fn contains_hierarchy_marker(expr: &IrExpr) -> bool {
  let mut found = false;
  walk_expr(expr, &mut |node| {
    if let IrExpr::FuncCall(call) = node
      && let Some(name) = call.name.last()
      && (call_is(name.as_str(), MARK_START_WITH)
        || call_is(name.as_str(), MARK_CONNECT_BY)
        || call_is(name.as_str(), MARK_CONNECT_BY_NOCYCLE))
    {
      found = true;
    }
  });
  found
}

/// Removes the `ORDER SIBLINGS BY` marker from the query tail.
pub(super) fn split_sibling_order(item_li: &[OrderByItem]) -> (bool, Vec<OrderByItem>) {
  let sibling_order = item_li.first().is_some_and(|item| {
    matches!(
      &item.expr,
      IrExpr::FuncCall(call)
        if call.name.last().is_some_and(|name| call_is(name.as_str(), MARK_ORDER_SIBLINGS))
    )
  });
  let keep = if sibling_order {
    item_li.get(1..).unwrap_or(&[])
  } else {
    item_li
  };
  (sibling_order, keep.to_vec())
}

/// Whether an expression references the unqualified `ROWNUM` pseudocolumn.
pub(super) fn has_rownum(expr: &IrExpr) -> bool {
  let mut found = false;
  walk_expr(expr, &mut |node| {
    if let IrExpr::Column { qualifier_li, name } = node
      && qualifier_li.is_empty()
      && name.as_str().eq_ignore_ascii_case(PSEUDO_ROWNUM)
    {
      found = true;
    }
  });
  found
}

/// Extracts `ROWNUM` comparisons from a filter and returns the residual.
pub(super) fn split_rownum_where(expr: Option<IrExpr>) -> Result<RownumSplit> {
  let mut bound = RownumBound::none();
  let mut present = false;
  let Some(expr) = expr else {
    return Ok((None, false, bound));
  };
  let residual = split_rownum_expr(&expr, &mut present, &mut bound)?;
  Ok((residual, present, bound))
}

fn split_rownum_expr(
  expr: &IrExpr,
  present: &mut bool,
  bound: &mut RownumBound,
) -> Result<Option<IrExpr>> {
  if let IrExpr::Binary {
    op: BinaryOp::And,
    left,
    right,
  } = expr
  {
    let left = split_rownum_expr(left, present, bound)?;
    let right = split_rownum_expr(right, present, bound)?;
    return Ok(combine_and(left, right));
  }
  if !has_rownum(expr) {
    return Ok(Some(expr.clone()));
  }
  *present = true;
  let next = rownum_comparison(expr)?;
  bound.narrow(next);
  Ok(None)
}

/// Folds one simple `ROWNUM <op> literal` comparison into a bound.
fn rownum_comparison(expr: &IrExpr) -> Result<RownumBound> {
  let IrExpr::Binary { op, left, right } = expr else {
    return Err(Error::Unsupported("ROWNUM outside a comparison"));
  };
  let (value, op) = if is_rownum(left) {
    (int_literal(right)?, *op)
  } else if is_rownum(right) {
    (int_literal(left)?, flip(*op))
  } else {
    return Err(Error::Unsupported("ROWNUM comparison without ROWNUM"));
  };
  let bound = match op {
    BinaryOp::LtEq => bounded(value),
    BinaryOp::Lt => bounded(value.saturating_sub(1)),
    BinaryOp::Eq => {
      if value == 1 {
        bounded(1)
      } else {
        impossible()
      }
    }
    BinaryOp::NotEq => {
      if value < 1 {
        // Every row number is at least one, so the test never rejects a row.
        RownumBound::none()
      } else {
        // A rejected row does not consume a row number, so the first row that
        // reaches `N` stops the scan: exactly `N - 1` rows are returned.
        bounded(value.saturating_sub(1))
      }
    }
    BinaryOp::Gt => {
      if value < 1 {
        RownumBound::none()
      } else {
        impossible()
      }
    }
    BinaryOp::GtEq => {
      if value <= 1 {
        RownumBound::none()
      } else {
        impossible()
      }
    }
    _ => return Err(Error::Unsupported("ROWNUM comparison operator")),
  };
  Ok(bound)
}

fn is_rownum(expr: &IrExpr) -> bool {
  matches!(
    expr,
    IrExpr::Column { qualifier_li, name }
      if qualifier_li.is_empty() && name.as_str().eq_ignore_ascii_case(PSEUDO_ROWNUM)
  )
}

fn int_literal(expr: &IrExpr) -> Result<i128> {
  match expr {
    IrExpr::Int(value) => Ok(*value),
    IrExpr::Uint(value) => {
      i128::try_from(*value).map_err(|_| Error::Unsupported("ROWNUM bound exceeds i128"))
    }
    _ => Err(Error::Unsupported("ROWNUM bound is not an integer literal")),
  }
}

const fn flip(op: BinaryOp) -> BinaryOp {
  match op {
    BinaryOp::Lt => BinaryOp::Gt,
    BinaryOp::LtEq => BinaryOp::GtEq,
    BinaryOp::Gt => BinaryOp::Lt,
    BinaryOp::GtEq => BinaryOp::LtEq,
    other => other,
  }
}

fn bounded(value: i128) -> RownumBound {
  if value < 0 {
    return impossible();
  }
  RownumBound {
    impossible: false,
    limit: Some(value as u64),
  }
}

fn impossible() -> RownumBound {
  RownumBound {
    impossible: true,
    limit: None,
  }
}

/// One sequence pseudocolumn call, when `expr` is one.
pub(super) fn sequence_call(call: &FuncCall) -> Option<(SequenceCallKind, String)> {
  let name = call.name.last()?.as_str();
  let kind = if call_is(name, "nextval") {
    SequenceCallKind::NextVal
  } else if call_is(name, "currval") {
    SequenceCallKind::CurrVal
  } else {
    return None;
  };
  if call.distinct
    || call.filter.is_some()
    || !call.order_by_li.is_empty()
    || call.over.is_some()
    || call.arg_li.len() != 1
  {
    return None;
  }
  let IrExpr::Text(name) = call.arg_li.first()? else {
    return None;
  };
  Some((kind, name.to_string()))
}

/// Collects sequence pseudocolumn occurrences from one expression.
pub(super) fn collect_sequence_call_of_expr(expr: &IrExpr, out: &mut Vec<SequenceCall>) {
  walk_expr(expr, &mut |node| {
    if let IrExpr::FuncCall(call) = node
      && let Some((kind, name)) = sequence_call(call)
    {
      out.push(SequenceCall { kind, name });
    }
  });
}

/// Collects sequence pseudocolumn occurrences from a target list.
pub(super) fn collect_sequence_call_li(item_li: &[SelectItem]) -> Vec<SequenceCall> {
  let mut out = Vec::new();
  for item in item_li {
    collect_sequence_call_of_expr(&item.expr, &mut out);
  }
  out
}

/// Collects sequence pseudocolumn occurrences in binding evaluation order.
pub(super) fn collect_sequence_call_li_of_exprs<'e>(
  expr_li: impl IntoIterator<Item = &'e IrExpr>,
) -> Vec<SequenceCall> {
  let mut out = Vec::new();
  for expr in expr_li {
    collect_sequence_call_of_expr(expr, &mut out);
  }
  out
}

/// Whether `expr` mentions the `PRIOR` marker.
///
/// A `CONNECT BY` predicate without `PRIOR` never follows a parent-to-child
/// edge, so revisiting an input row is an intentional fan-out rather than a
/// cycle.
pub(super) fn contains_prior(expr: &IrExpr) -> bool {
  let mut found = false;
  walk_expr(expr, &mut |node| {
    if let IrExpr::FuncCall(call) = node
      && prior_operand(call).is_some()
    {
      found = true;
    }
  });
  found
}

/// Visits every subexpression that is not a nested query.
pub(super) fn walk_expr(expr: &IrExpr, visit: &mut impl FnMut(&IrExpr)) {
  visit(expr);
  match expr {
    IrExpr::Unary { expr, .. } | IrExpr::IsNull { expr, .. } | IrExpr::Cast { expr, .. } => {
      walk_expr(expr, visit)
    }
    IrExpr::Binary { left, right, .. } => {
      walk_expr(left, visit);
      walk_expr(right, visit);
    }
    IrExpr::Like {
      expr,
      pattern,
      escape,
      ..
    } => {
      walk_expr(expr, visit);
      walk_expr(pattern, visit);
      if let Some(escape) = escape {
        walk_expr(escape, visit);
      }
    }
    IrExpr::Between {
      expr, low, high, ..
    } => {
      walk_expr(expr, visit);
      walk_expr(low, visit);
      walk_expr(high, visit);
    }
    IrExpr::InList { expr, item_li, .. } => {
      walk_expr(expr, visit);
      for item in item_li {
        walk_expr(item, visit);
      }
    }
    IrExpr::FuncCall(call) => {
      for arg in &call.arg_li {
        walk_expr(arg, visit);
      }
    }
    IrExpr::Case {
      operand,
      when_li,
      else_expr,
    } => {
      if let Some(operand) = operand {
        walk_expr(operand, visit);
      }
      for arm in when_li {
        walk_expr(&arm.when, visit);
        walk_expr(&arm.then, visit);
      }
      if let Some(else_expr) = else_expr {
        walk_expr(else_expr, visit);
      }
    }
    IrExpr::Array { elem_li } => {
      for elem in elem_li {
        walk_expr(elem, visit);
      }
    }
    IrExpr::Row { field_li } => {
      for field in field_li {
        walk_expr(field, visit);
      }
    }
    IrExpr::Null
    | IrExpr::Bool(_)
    | IrExpr::Int(_)
    | IrExpr::Uint(_)
    | IrExpr::Float(_)
    | IrExpr::Numeric(_)
    | IrExpr::Text(_)
    | IrExpr::Bytea(_)
    | IrExpr::Column { .. }
    | IrExpr::Param(_)
    | IrExpr::Subquery(_)
    | IrExpr::InSubquery { .. }
    | IrExpr::Exists { .. }
    | IrExpr::Star
    | IrExpr::QualifiedStar { .. } => {}
  }
}

/// Resolves the `PRIOR` marker while binding a `CONNECT BY` predicate.
pub(super) fn prior_operand(call: &FuncCall) -> Option<&IrExpr> {
  if call
    .name
    .last()
    .is_some_and(|name| call_is(name.as_str(), MARK_PRIOR))
    && call.arg_li.len() == 1
  {
    call.arg_li.first()
  } else {
    None
  }
}

/// Lowered pseudo column slot of one built-in call.
///
/// `CONNECT_BY_ISLEAF` and `CONNECT_BY_ISCYCLE` are bare pseudocolumns: a
/// distinct modifier, filter, ordering, window or any argument is a malformed
/// hierarchical query rather than an ordinary function call.
pub(super) fn pseudo_fn_slot(
  hier: &HierarchyOut,
  call: &FuncCall,
) -> Result<Option<(u32, SqlType)>> {
  let Some(name) = call.name.last() else {
    return Ok(None);
  };
  let lower = name.as_str().as_bytes();
  let is_isleaf = eq_ignore_case(lower, FN_ISLEAF.as_bytes());
  let slot = if is_isleaf {
    hier.isleaf
  } else if eq_ignore_case(lower, FN_ISCYCLE.as_bytes()) {
    hier.iscycle
  } else {
    return Ok(None);
  };
  if call.distinct
    || !call.arg_li.is_empty()
    || call.filter.is_some()
    || !call.order_by_li.is_empty()
    || call.over.is_some()
  {
    return Err(Error::Unsupported(if is_isleaf {
      "CONNECT_BY_ISLEAF takes no arguments"
    } else {
      "CONNECT_BY_ISCYCLE takes no arguments"
    }));
  }
  Ok(Some((slot, SqlType::Bool)))
}

fn eq_ignore_case(left: &[u8], right: &[u8]) -> bool {
  left.len() == right.len()
    && left
      .iter()
      .zip(right)
      .all(|(left, right)| left.eq_ignore_ascii_case(right))
}

/// Whether a call renders the root-to-row path.
pub(super) fn is_path_call(name: &str) -> bool {
  call_is(name, FN_PATH)
}

/// Pseudo names the hierarchy operator appends.
pub(super) const fn pseudo_spec() -> (&'static str, &'static str, &'static str) {
  (PSEUDO_LEVEL, PSEUDO_ISLEAF, PSEUDO_ISCYCLE)
}

/// Name of the pre-projection row number.
pub(super) const fn rownum_name() -> &'static str {
  PSEUDO_ROWNUM
}

/// Maximum traversal depth of one hierarchical query.
const MAX_HIER_DEPTH: u32 = 1_000;

impl<'c, C: CatalogView, D: SqlDialect, S: SysCatalogProvider> IrBinder<'c, C, D, S> {
  /// Builds the hierarchical operator and returns its output scope.
  pub(super) fn build_hierarchy(
    &mut self,
    input: PlanId,
    base: &Scope,
    clause: HierarchyClause,
    sibling_item_li: &[OrderByItem],
    item_li: &[SelectItem],
  ) -> Result<(PlanId, Scope)> {
    let base_width = base.width();
    let mut path_li = Vec::new();
    if let Some(start) = &clause.start_with {
      self.collect_path_li(start, base, &mut path_li)?;
    }
    self.collect_path_li(&clause.connect_by, base, &mut path_li)?;
    for item in item_li {
      self.collect_path_li(&item.expr, base, &mut path_li)?;
    }
    for item in sibling_item_li {
      self.collect_path_li(&item.expr, base, &mut path_li)?;
    }
    let uses_prior = contains_prior(&clause.connect_by);
    let (level, isleaf, iscycle) = pseudo_spec();
    let pred_base = base_width.saturating_mul(2);
    let mut pred_scope = base.clone();
    pred_scope.push_hidden(level, pred_base, SqlType::Int8);
    pred_scope.push_hidden(isleaf, pred_base.saturating_add(1), SqlType::Bool);
    pred_scope.push_hidden(iscycle, pred_base.saturating_add(2), SqlType::Bool);
    let pred_path_li: Vec<u32> = (0..path_li.len())
      .map(|index| pred_base.saturating_add(3).saturating_add(index as u32))
      .collect();
    let prev_hier = self.hier_out.take();
    let prev_path = take(&mut self.path_li);
    self.hier_out = Some(HierarchyOut {
      base_width,
      isleaf: pred_base.saturating_add(1),
      iscycle: pred_base.saturating_add(2),
      path_li: pred_path_li,
    });
    self.path_li = path_li.clone();
    self.prior_offset = None;
    let start_with = match &clause.start_with {
      Some(expr) => Some(self.lower_expr(expr, &pred_scope)?.0),
      None => None,
    };
    let connect_by = self.lower_expr(&clause.connect_by, &pred_scope)?.0;
    self.prior_offset = None;
    let mut sibling_key_li = Vec::with_capacity(sibling_item_li.len());
    for item in sibling_item_li {
      let (expr, _) = self.lower_expr(&item.expr, base)?;
      sibling_key_li.push(SortKey {
        expr,
        dir: item.direction,
        null_order: resolve_null_order::<D>(item.direction, item.null_order),
      });
    }
    self.hier_out = prev_hier;
    self.path_li = prev_path;
    let carrier = self.plan.push_node(PlanNode::Lateral { input, depth: 0 })?;
    self.plan.push_hierarchy(
      carrier,
      HierarchyPlan {
        input,
        base_width,
        start_with,
        connect_by,
        nocycle: clause.nocycle,
        path_li: path_li.clone(),
        sibling_key_li,
        max_depth: MAX_HIER_DEPTH,
        uses_prior,
      },
    );
    let out_base = base_width.saturating_mul(2);
    let out_path_li: Vec<u32> = (0..path_li.len())
      .map(|index| out_base.saturating_add(3).saturating_add(index as u32))
      .collect();
    let mut out_scope = base.clone();
    out_scope.push_hidden(level, out_base, SqlType::Int8);
    out_scope.push_hidden(isleaf, out_base.saturating_add(1), SqlType::Bool);
    out_scope.push_hidden(iscycle, out_base.saturating_add(2), SqlType::Bool);
    self.hier_out = Some(HierarchyOut {
      base_width,
      isleaf: out_base.saturating_add(1),
      iscycle: out_base.saturating_add(2),
      path_li: out_path_li,
    });
    self.path_li = path_li;
    Ok((carrier, out_scope))
  }

  /// Collects every `SYS_CONNECT_BY_PATH` call reachable from `expr`.
  fn collect_path_li(
    &self,
    expr: &IrExpr,
    base: &Scope,
    out: &mut Vec<HierarchyPath>,
  ) -> Result<()> {
    let mut failure = None;
    walk_expr(expr, &mut |node| {
      if failure.is_some() {
        return;
      }
      let IrExpr::FuncCall(call) = node else {
        return;
      };
      let Some(name) = call.name.last() else {
        return;
      };
      if !is_path_call(name.as_str()) {
        return;
      }
      match self.path_spec(call, base) {
        Ok(spec) => {
          if !out
            .iter()
            .any(|known| known.col_slot == spec.col_slot && known.sep == spec.sep)
          {
            out.push(spec);
          }
        }
        Err(err) => failure = Some(err),
      }
    });
    match failure {
      Some(err) => Err(err),
      None => Ok(()),
    }
  }

  /// Resolves the column and separator of one path call against `base`.
  fn path_spec(&self, call: &FuncCall, base: &Scope) -> Result<HierarchyPath> {
    if call.distinct
      || call.filter.is_some()
      || !call.order_by_li.is_empty()
      || call.over.is_some()
      || call.arg_li.len() != 2
    {
      return Err(Error::Unsupported(
        "SYS_CONNECT_BY_PATH over the generic binder",
      ));
    }
    let Some(IrExpr::Column { qualifier_li, name }) = call.arg_li.first() else {
      return Err(Error::Unsupported(
        "SYS_CONNECT_BY_PATH requires a column argument",
      ));
    };
    let qualifier_li: Vec<String> = qualifier_li.iter().map(fold::<D>).collect();
    let name = fold::<D>(name);
    let col = base.resolve(&qualifier_li, &name, D::COLUMN_CASE_SENSITIVE)?;
    let Some(IrExpr::Text(sep)) = call.arg_li.get(1) else {
      return Err(Error::Unsupported(
        "SYS_CONNECT_BY_PATH requires a literal separator",
      ));
    };
    Ok(HierarchyPath {
      col_slot: col.slot,
      sep: sep.to_string(),
    })
  }

  /// Resolves one path call to its pseudo slot during expression lowering.
  pub(super) fn path_slot(&self, call: &FuncCall, scope: &Scope) -> Result<Option<u32>> {
    let Some(name) = call.name.last() else {
      return Ok(None);
    };
    if !is_path_call(name.as_str()) {
      return Ok(None);
    }
    let spec = self.path_spec(call, scope)?;
    let Some(index) = self
      .path_li
      .iter()
      .position(|known| known.col_slot == spec.col_slot && known.sep == spec.sep)
    else {
      return Err(Error::Unsupported(
        "SYS_CONNECT_BY_PATH outside a hierarchical query",
      ));
    };
    Ok(
      self
        .hier_out
        .as_ref()
        .and_then(|hier| hier.path_li.get(index).copied()),
    )
  }
}
