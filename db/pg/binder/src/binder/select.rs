//! `SELECT`, set operations, scope construction and row-source binding.

use anydb_base::{RoleScope, SqlType};
use anydb_catalog::ConstraintKind;
use anydb_expr::{BinaryOp, CastContext, ExprId, ExprNode, can_cast};
use anydb_parser::{
  AstArena, Cte, Distinct, Expr, ExprAstId, FetchClause, FromItem, FromKind, GroupingSet, Join,
  Limit, Literal, Node, NodeId, NodeList, NumKind, OrderByItem, SelectCore, SelectStmt, SetExpr,
  SetOp as AstSetOp, Stmt, StmtId, WithClause,
};
use anydb_plan::{
  Error, Result,
  catalog::{CatalogView, TableSnapshot, ViewMeta},
  ir::{
    AggregateNode, JoinNode, LockSpec, Name, PlanId, PlanNode, ProjectItem, ScanNode, SortKey,
    SourceRef, SysViewScanNode, SystemColumn, TableFunc, TableFuncNode, ValuesNode, ViewScanNode,
    WindowNode,
  },
};
use anydb_sql_ir::{JoinKind, PolicyCommand, SetOpKind};
use anydb_sysview::is_tenant_scope_view;
use hipstr::LocalHipStr;
use ihash::{HashSet, HashSetExt};

/// PostgreSQL caps the expanded grouping-set count at 4096.
const MAX_GROUPING_SETS: usize = 4_096;

use super::{
  Binder, BodyOut, BoundColumn, CteBinding, ExprTy, FromOut, OutCol, QueryOut, RelationBinding,
  ResolvedRelation, Scope, name_text, numeric_common,
};

type TargetOut = (Vec<ProjectItem>, Vec<OutCol>, Vec<ExprId>, Vec<String>);
type GroupOut = (Vec<ExprId>, Vec<u32>, Vec<Vec<u32>>);

/// Bound output metadata used while resolving `ORDER BY` and `DISTINCT ON`.
struct TargetCtx<'a> {
  target_expr_li: &'a [ExprId],
  target_name_li: &'a [String],
  col_li: &'a [OutCol],
  visible_count: usize,
  hidden_item_li: &'a mut Vec<ProjectItem>,
  distinct: bool,
}

/// Join predicate supplied either as an AST expression or already bound.
enum OnPred {
  Ast(ExprAstId),
  Bound(ExprId),
}

impl<C: CatalogView> Binder<'_, C> {
  /// Binds one query statement.
  pub(crate) fn bind_query_stmt(
    &mut self,
    arena: &AstArena<'_>,
    stmt_id: StmtId,
  ) -> Result<QueryOut> {
    self.check_stack()?;
    // A subquery has its own `excluded` namespace, so the restriction only
    // applies to the `RETURNING` list that encloses it.
    let saved = self.deny_excluded;
    self.deny_excluded = false;
    let out = match arena.stmt(stmt_id) {
      Stmt::Select(select) => self.bind_select_stmt(arena, select),
      _ => Err(Error::Unsupported("subquery statement")),
    };
    self.deny_excluded = saved;
    out
  }

  /// Binds a `SELECT` statement including its CTEs, ordering and limits.
  pub(crate) fn bind_select_stmt(
    &mut self,
    arena: &AstArena<'_>,
    stmt: &SelectStmt,
  ) -> Result<QueryOut> {
    if !stmt.locking_li.is_empty()
      && let Some(relation) = self.virtual_lock_target(arena, stmt.body)?
    {
      return Err(Error::InsufficientPrivilege {
        relation,
        reason: "row locking is not allowed on a system or billing view",
      });
    }
    let pushed = self.bind_with_clause(arena, stmt.with.as_ref())?;
    let mut body = match arena.node(stmt.body) {
      Node::SetExpr(SetExpr::Select(core)) => self.bind_select_core(arena, core, stmt.order_li)?,
      _ => {
        let mut body = self.bind_set_node(arena, stmt.body)?;
        if !stmt.order_li.is_empty() {
          body = self.bind_order_li(arena, stmt.order_li, body)?;
        }
        body
      }
    };
    body = self.bind_limit(arena, stmt.limit, stmt.offset, stmt.fetch, body)?;
    self.bind_locking(arena, stmt.locking_li, body.plan)?;
    if pushed {
      self.cte_level_li.pop();
    }
    Ok(QueryOut {
      plan: body.plan,
      col_li: body.col_li,
      uses_outer: body.uses_outer,
    })
  }

  /// Records `FOR UPDATE` / `FOR SHARE` requests against the base-table scans
  /// the clause names, leaving the locking decision to the storage leaf.
  fn bind_locking(
    &mut self,
    arena: &AstArena<'_>,
    locking_li: NodeList,
    root: PlanId,
  ) -> Result<()> {
    if locking_li.is_empty() {
      return Ok(());
    }
    let mut scan_id_li = Vec::new();
    self.collect_scan_id_li(root, &mut scan_id_li, &mut Vec::new());
    for &node_id in arena.list_slice(locking_li) {
      let Node::Locking(clause) = arena.node(node_id) else {
        continue;
      };
      let mut target_li = Vec::new();
      for &name_id in arena.list_slice(clause.of_li) {
        let part_li = match arena.node(name_id) {
          Node::Ident(ident) => vec![ident.as_str()],
          Node::Name { part_li, .. } => name_text(arena, *part_li),
          _ => Vec::new(),
        };
        if part_li.is_empty() {
          continue;
        }
        let Ok(relation) = self.resolve_relation(&part_li) else {
          continue;
        };
        if let ResolvedRelation::Table(table) = self.relation_of(&relation)? {
          target_li.push(table.meta.table_id);
        }
      }
      for &scan_id in &scan_id_li {
        let Some(PlanNode::Scan(scan)) = self.plan.node(scan_id) else {
          continue;
        };
        if target_li.is_empty() || target_li.contains(&scan.table_id) {
          self.plan.push_lock(LockSpec {
            plan: scan_id,
            strength: clause.strength,
            wait: clause.wait,
          });
        }
      }
    }
    Ok(())
  }

  /// Collects the base-table scans reachable from `root` without looping
  /// through a recursive CTE reference.
  fn collect_scan_id_li(&self, root: PlanId, out: &mut Vec<PlanId>, seen: &mut Vec<PlanId>) {
    if seen.contains(&root) {
      return;
    }
    seen.push(root);
    let Some(node) = self.plan.node(root) else {
      return;
    };
    match node {
      PlanNode::Scan(_) => out.push(root),
      PlanNode::Filter { input, .. }
      | PlanNode::Project { input, .. }
      | PlanNode::Limit { input, .. }
      | PlanNode::Distinct { input, .. }
      | PlanNode::Sort { input, .. }
      | PlanNode::Lateral { input, .. }
      | PlanNode::CteRef(input) => self.collect_scan_id_li(*input, out, seen),
      PlanNode::Aggregate(agg) => self.collect_scan_id_li(agg.input, out, seen),
      PlanNode::Window(window) => self.collect_scan_id_li(window.input, out, seen),
      PlanNode::Join(join) => {
        self.collect_scan_id_li(join.left, out, seen);
        self.collect_scan_id_li(join.right, out, seen);
      }
      PlanNode::SetOp { left, right, .. } => {
        self.collect_scan_id_li(*left, out, seen);
        self.collect_scan_id_li(*right, out, seen);
      }
      _ => {}
    }
  }

  pub(crate) fn bind_with_clause(
    &mut self,
    arena: &AstArena<'_>,
    with: Option<&WithClause>,
  ) -> Result<bool> {
    let Some(with) = with else {
      return Ok(false);
    };
    self.cte_level_li.push(Vec::new());
    for &cte_id in arena.list_slice(with.cte_li) {
      let Node::Cte(cte) = arena.node(cte_id) else {
        continue;
      };
      self.bind_cte(arena, cte, with.recursive)?;
    }
    Ok(true)
  }

  fn bind_cte(&mut self, arena: &AstArena<'_>, cte: &Cte<'_>, recursive: bool) -> Result<()> {
    let name = String::from(cte.name.as_str());
    let alias_li = name_text(arena, cte.column_li);
    if recursive && is_union_body(arena, cte.query) {
      return self.bind_recursive_cte(arena, cte, &name, &alias_li);
    }
    let out = match arena.stmt(cte.query) {
      Stmt::Select(_) => self.bind_query_stmt(arena, cte.query)?,
      Stmt::Insert(insert) => {
        let (plan, col_li) = self.bind_insert(arena, insert)?;
        QueryOut {
          plan,
          col_li,
          uses_outer: false,
        }
      }
      Stmt::Update(update) => {
        let (plan, col_li) = self.bind_update(arena, update)?;
        QueryOut {
          plan,
          col_li,
          uses_outer: false,
        }
      }
      Stmt::Delete(delete) => {
        let (plan, col_li) = self.bind_delete(arena, delete)?;
        QueryOut {
          plan,
          col_li,
          uses_outer: false,
        }
      }
      Stmt::Merge(merge) => {
        let (plan, col_li) = self.bind_merge(arena, merge)?;
        QueryOut {
          plan,
          col_li,
          uses_outer: false,
        }
      }
      _ => return Err(Error::Unsupported("CTE statement")),
    };
    if !matches!(arena.stmt(cte.query), Stmt::Select(_)) {
      let ty_li = out.col_li.iter().map(|col| col.sql_type).collect();
      self.plan.dml_cte_li.push((out.plan, ty_li));
    }
    let mut col_li = out.col_li;
    if !alias_li.is_empty() {
      if alias_li.len() != col_li.len() {
        return Err(Error::ColumnCount {
          expected: alias_li.len(),
          found: col_li.len(),
        });
      }
      for (col, alias) in col_li.iter_mut().zip(alias_li.iter()) {
        col.name_id = self.make_name(alias)?;
      }
    }
    self.push_cte(CteBinding {
      name,
      plan: out.plan,
      col_li,
    });
    Ok(())
  }

  fn bind_recursive_cte(
    &mut self,
    arena: &AstArena<'_>,
    cte: &Cte<'_>,
    name: &str,
    alias_li: &[&str],
  ) -> Result<()> {
    let select = match arena.stmt(cte.query) {
      Stmt::Select(select) => select,
      _ => return Err(Error::Unsupported("recursive CTE body")),
    };
    if select.with.is_some()
      || !select.order_li.is_empty()
      || select.limit.is_some()
      || select.offset.is_some()
      || select.fetch.is_some()
      || !select.locking_li.is_empty()
    {
      return Err(Error::Unsupported("recursive CTE clause"));
    }
    let Node::SetExpr(SetExpr::SetOp {
      op: AstSetOp::Union,
      all,
      left,
      right,
      ..
    }) = arena.node(select.body)
    else {
      return Err(Error::Unsupported("recursive CTE without UNION"));
    };
    let BodyOut {
      plan: left_plan,
      col_li: mut left_col_li,
      ..
    } = self.bind_set_node(arena, *left)?;
    if !alias_li.is_empty() {
      if alias_li.len() != left_col_li.len() {
        return Err(Error::ColumnCount {
          expected: alias_li.len(),
          found: left_col_li.len(),
        });
      }
      for (col, alias) in left_col_li.iter_mut().zip(alias_li.iter()) {
        col.name_id = self.make_name(alias)?;
      }
    }
    let cte_ref = self.make_node(PlanNode::CteRef(PlanId(u32::MAX)))?;
    self.push_cte(CteBinding {
      name: String::from(name),
      plan: cte_ref,
      col_li: left_col_li.clone(),
    });
    let BodyOut {
      plan: right_plan,
      col_li: right_col_li,
      ..
    } = self.bind_set_node(arena, *right)?;
    if right_col_li.len() != left_col_li.len() {
      return Err(Error::ColumnCount {
        expected: left_col_li.len(),
        found: right_col_li.len(),
      });
    }
    let target_li: Vec<SqlType> = left_col_li
      .iter()
      .zip(right_col_li.iter())
      .map(|(left, right)| {
        if left.sql_type == SqlType::Unknown {
          right.sql_type
        } else {
          left.sql_type
        }
      })
      .collect();
    let left_plan = self.cast_body_output(left_plan, &left_col_li, &target_li)?;
    let right_plan = self.cast_body_output(right_plan, &right_col_li, &target_li)?;
    for (col, sql_type) in left_col_li.iter_mut().zip(target_li.iter()) {
      col.sql_type = *sql_type;
    }
    let plan = self.make_node(PlanNode::SetOp {
      op: SetOpKind::Union,
      all: *all,
      left: left_plan,
      right: right_plan,
    })?;
    if let Some(node) = self.plan.node_li.get_mut(cte_ref.index()) {
      *node = PlanNode::CteRef(plan);
    }
    self.plan.mark_recursive_cte(plan, cte_ref);
    for (col, right_col) in left_col_li.iter_mut().zip(right_col_li.iter()) {
      col.nullable = col.nullable || right_col.nullable;
    }
    if let Some(level) = self.cte_level_li.last_mut()
      && let Some(entry) = level.iter_mut().rev().find(|entry| entry.name == name)
    {
      entry.plan = plan;
      entry.col_li = left_col_li;
    }
    Ok(())
  }

  fn push_cte(&mut self, cte: CteBinding) {
    if let Some(level) = self.cte_level_li.last_mut() {
      level.push(cte);
    }
  }

  fn bind_set_node(&mut self, arena: &AstArena<'_>, node_id: NodeId) -> Result<BodyOut> {
    self.check_stack()?;
    match arena.node(node_id) {
      Node::SetExpr(SetExpr::Select(core)) => self.bind_select_core(arena, core, NodeList::EMPTY),
      Node::SetExpr(SetExpr::SetOp {
        op,
        all,
        left,
        right,
        ..
      }) => self.bind_set_op(arena, *op, *all, *left, *right),
      Node::SetExpr(SetExpr::Values { row_li, .. }) => self.bind_value_row(arena, *row_li),
      Node::SetExpr(SetExpr::Paren { query, .. }) => {
        let out = self.bind_query_stmt(arena, *query)?;
        Ok(BodyOut {
          plan: out.plan,
          col_li: out.col_li,
          uses_outer: out.uses_outer,
        })
      }
      _ => Err(Error::Internal("set expression node expected")),
    }
  }

  fn bind_set_op(
    &mut self,
    arena: &AstArena<'_>,
    op: AstSetOp,
    all: bool,
    left: NodeId,
    right: NodeId,
  ) -> Result<BodyOut> {
    let left = self.bind_set_node(arena, left)?;
    let right = self.bind_set_node(arena, right)?;
    if left.col_li.len() != right.col_li.len() {
      return Err(Error::ColumnCount {
        expected: left.col_li.len(),
        found: right.col_li.len(),
      });
    }
    let mut col_li = Vec::with_capacity(left.col_li.len());
    let mut common_li = Vec::with_capacity(left.col_li.len());
    for (left, right) in left.col_li.iter().zip(right.col_li.iter()) {
      let sql_type = common_type(left.sql_type, right.sql_type)?;
      common_li.push(sql_type);
      col_li.push(OutCol {
        name_id: left.name_id,
        sql_type,
        nullable: left.nullable || right.nullable,
      });
    }
    let left_plan = self.cast_body_output(left.plan, &left.col_li, &common_li)?;
    let right_plan = self.cast_body_output(right.plan, &right.col_li, &common_li)?;
    let op = match op {
      AstSetOp::Union => SetOpKind::Union,
      AstSetOp::Intersect => SetOpKind::Intersect,
      AstSetOp::Except => SetOpKind::Except,
    };
    let plan = self.make_node(PlanNode::SetOp {
      op,
      all,
      left: left_plan,
      right: right_plan,
    })?;
    Ok(BodyOut {
      plan,
      col_li,
      uses_outer: left.uses_outer || right.uses_outer,
    })
  }

  fn cast_body_output(
    &mut self,
    plan: PlanId,
    col_li: &[OutCol],
    common_li: &[SqlType],
  ) -> Result<PlanId> {
    if col_li
      .iter()
      .zip(common_li.iter())
      .all(|(col, common)| col.sql_type == *common)
    {
      return Ok(plan);
    }
    let start = self.plan.mark_project_item();
    for (index, col) in col_li.iter().enumerate() {
      let slot = u32::try_from(index).map_err(|_| Error::Internal("output slot exceeds u32"))?;
      let expr = self.make_expr(
        ExprNode::Column(slot),
        ExprTy {
          sql_type: col.sql_type,
          nullable: col.nullable,
        },
      )?;
      let to = common_li
        .get(index)
        .copied()
        .ok_or(Error::Internal("common type vanished"))?;
      let expr = self.cast_expr(expr, to, CastContext::Assignment)?;
      self.plan.push_project_item(ProjectItem {
        expr,
        name_id: col.name_id,
      })?;
    }
    let item_li = self.plan.project_range_tail(start)?;
    self.make_node(PlanNode::Project {
      input: plan,
      item_li,
    })
  }

  fn bind_select_core(
    &mut self,
    arena: &AstArena<'_>,
    core: &SelectCore,
    order_li: NodeList,
  ) -> Result<BodyOut> {
    if core.into.is_some() {
      return Err(Error::Unsupported("SELECT INTO"));
    }
    let outer_before = self.uses_outer;
    self.query_level = self.query_level.saturating_add(1);
    let from = self.bind_from_li(arena, core.from_li)?;
    let from_col_len = u32::try_from(from.col_li.len()).unwrap_or(u32::MAX);
    let mut plan = from.plan;
    let from_outer = from.uses_outer;
    self.uses_outer = false;
    self.push_scope(Scope {
      col_li: from.col_li,
      relation_li: from.relation_li,
      query_level: self.query_level,
    });
    if let Some(expr) = core.where_clause {
      let pred = self.bind_expr(arena, expr)?;
      let pred = self.coerce_bool(pred)?;
      plan = self.make_node(PlanNode::Filter { input: plan, pred })?;
    }
    self.push_agg_scope();
    self.push_window_scope();
    let (item_li, col_li, target_expr_li, target_name_li) =
      self.bind_target_li(arena, core.target_li)?;
    let target_agg_li = self.pop_agg_scope();
    let target_window_li = self.pop_window_scope();
    let visible_count = item_li.len();
    let (mut group_expr_li, mut group_col_li, grouping_set_li) = self.bind_group_li(
      arena,
      core.group_li,
      core.group_distinct,
      &target_expr_li,
      &target_name_li,
    )?;
    let dep_col_li = if grouping_set_li.is_empty() && !group_col_li.is_empty() {
      self.func_dep_col_li(&group_col_li)
    } else {
      Vec::new()
    };
    let valid_group_col_li = if dep_col_li.is_empty() {
      group_col_li.clone()
    } else {
      let mut merged = group_col_li.clone();
      merged.extend_from_slice(&dep_col_li);
      merged
    };
    self.push_agg_scope();
    self.push_window_scope();
    let having = match core.having {
      Some(expr) => {
        let pred = self.bind_expr(arena, expr)?;
        Some(self.coerce_bool(pred)?)
      }
      None => None,
    };
    let qualify = match core.qualify {
      Some(expr) => {
        let pred = self.bind_expr(arena, expr)?;
        Some(self.coerce_bool(pred)?)
      }
      None => None,
    };
    let grouped = !target_agg_li.is_empty()
      || self
        .agg_scope_li
        .last()
        .is_some_and(|level| !level.is_empty())
      || !group_expr_li.is_empty();
    let mut hidden_item_li = Vec::new();
    let mut distinct_expr_li = Vec::new();
    let mut sort_key_li = Vec::new();
    {
      let mut ctx = TargetCtx {
        target_expr_li: &target_expr_li,
        target_name_li: &target_name_li,
        col_li: &col_li,
        visible_count,
        hidden_item_li: &mut hidden_item_li,
        distinct: matches!(core.distinct, Distinct::Distinct),
      };
      if let Distinct::On(expr_li) = core.distinct {
        for &expr_id in arena.list_slice(expr_li) {
          if !matches!(arena.node(expr_id), Node::Expr(_)) {
            continue;
          }
          let (output, bound) = self.bind_distinct_expr(arena, ExprAstId(expr_id.0), &mut ctx)?;
          if grouped {
            self.validate_group(bound, &group_expr_li, &valid_group_col_li)?;
          }
          distinct_expr_li.push(output);
        }
      }
      for &node_id in arena.list_slice(order_li) {
        let Node::OrderBy(item) = arena.node(node_id) else {
          continue;
        };
        let (output, bound) = self.bind_order_expr(arena, item, &mut ctx)?;
        if grouped {
          self.validate_group(bound, &group_expr_li, &valid_group_col_li)?;
        }
        sort_key_li.push(SortKey {
          expr: output,
          dir: item.dir,
          null_order: item.nulls,
        });
      }
    }
    let mut agg_index_li = target_agg_li;
    agg_index_li.extend(self.pop_agg_scope());
    let mut window_index_li = target_window_li;
    window_index_li.extend(self.pop_window_scope());
    let has_agg = !agg_index_li.is_empty();
    let agg_col_cnt = agg_index_li.len();
    if has_agg || !group_expr_li.is_empty() {
      for expr in &target_expr_li {
        self.validate_group(*expr, &group_expr_li, &valid_group_col_li)?;
      }
      if let Some(having) = having {
        self.validate_group(having, &group_expr_li, &valid_group_col_li)?;
      }
    }
    let mut item_li = item_li;
    let is_grouped = has_agg || !group_expr_li.is_empty();
    if is_grouped && !dep_col_li.is_empty() {
      let mut needed_dep_li = Vec::new();
      for &expr in &target_expr_li {
        self.collect_dep_cols_in_expr(expr, &dep_col_li, &mut needed_dep_li);
      }
      for item in &hidden_item_li {
        self.collect_dep_cols_in_expr(item.expr, &dep_col_li, &mut needed_dep_li);
      }
      if let Some(having) = having {
        self.collect_dep_cols_in_expr(having, &dep_col_li, &mut needed_dep_li);
      }
      if let Some(qualify) = qualify {
        self.collect_dep_cols_in_expr(qualify, &dep_col_li, &mut needed_dep_li);
      }
      for &win_idx in &window_index_li {
        if let Some(win) = self.plan.window_item_li.get(win_idx as usize).cloned() {
          if let Some(arg) = win.arg {
            self.collect_dep_cols_in_expr(arg, &dep_col_li, &mut needed_dep_li);
          }
          for idx in win.partition_li.start..win.partition_li.end {
            if let Some(&expr) = self.plan.expr_ref_li.get(idx as usize) {
              self.collect_dep_cols_in_expr(expr, &dep_col_li, &mut needed_dep_li);
            }
          }
          for idx in win.order_li.start..win.order_li.end {
            if let Some(key) = self.plan.sort_key_li.get(idx as usize) {
              self.collect_dep_cols_in_expr(key.expr, &dep_col_li, &mut needed_dep_li);
            }
          }
        }
      }
      needed_dep_li.sort_unstable();
      for slot in needed_dep_li {
        if group_col_li.contains(&slot) {
          continue;
        }
        if let Some(col) = self
          .scope_li
          .last()
          .and_then(|scope| scope.col_li.get(slot as usize))
        {
          let expr = self.make_expr(
            ExprNode::Column(slot),
            ExprTy {
              sql_type: col.sql_type,
              nullable: col.nullable,
            },
          )?;
          group_expr_li.push(expr);
          group_col_li.push(slot);
        }
      }
    }
    let qualify = if is_grouped {
      qualify
        .map(|expr| self.rewrite_post_agg_expr(expr, &group_expr_li))
        .transpose()?
    } else {
      qualify
    };
    if is_grouped {
      let rewritten_having = having
        .map(|expr| self.rewrite_post_agg_expr(expr, &group_expr_li))
        .transpose()?;
      let group_start = self.plan.mark_expr_ref();
      for expr in &group_expr_li {
        self.plan.push_expr_ref(*expr)?;
      }
      let group_li = self.plan.range_tail(group_start)?;
      let agg_start = self.plan.mark_agg_ref();
      for index in agg_index_li {
        self.plan.push_agg_ref(index)?;
      }
      let agg_li = self.plan.agg_range_tail(agg_start)?;
      plan = self.make_node(PlanNode::Aggregate(AggregateNode {
        input: plan,
        group_li,
        agg_li,
        having: rewritten_having,
        grouping_set_li,
      }))?;
      for item in &mut item_li {
        item.expr = self.rewrite_post_agg_expr(item.expr, &group_expr_li)?;
      }
      for item in &mut hidden_item_li {
        item.expr = self.rewrite_post_agg_expr(item.expr, &group_expr_li)?;
      }
    } else if let Some(having) = having {
      plan = self.make_node(PlanNode::Filter {
        input: plan,
        pred: having,
      })?;
    }
    if !window_index_li.is_empty() || qualify.is_some() {
      if is_grouped {
        for &win_idx in &window_index_li {
          let Some(item) = self.plan.window_item_li.get(win_idx as usize).cloned() else {
            continue;
          };
          let new_arg = item
            .arg
            .map(|expr| self.rewrite_post_agg_expr(expr, &group_expr_li))
            .transpose()?;
          let part_slice = self
            .plan
            .expr_ref_li
            .get(item.partition_li.start as usize..item.partition_li.end as usize)
            .unwrap_or(&[])
            .to_vec();
          let part_start = self.plan.mark_expr_ref();
          for expr in part_slice {
            let rewritten = self.rewrite_post_agg_expr(expr, &group_expr_li)?;
            self.plan.push_expr_ref(rewritten)?;
          }
          let new_part_li = self.plan.range_tail(part_start)?;
          let order_slice = self
            .plan
            .sort_key_li
            .get(item.order_li.start as usize..item.order_li.end as usize)
            .unwrap_or(&[])
            .to_vec();
          let order_start = self.plan.mark_sort_key();
          for mut key in order_slice {
            key.expr = self.rewrite_post_agg_expr(key.expr, &group_expr_li)?;
            self.plan.push_sort_key(key)?;
          }
          let new_order_li = self.plan.sort_range_tail(order_start)?;
          if let Some(slot) = self.plan.window_item_li.get_mut(win_idx as usize) {
            slot.arg = new_arg;
            slot.partition_li = new_part_li;
            slot.order_li = new_order_li;
          }
        }
      }
      let window_start = self.plan.mark_window_ref();
      for index in window_index_li {
        self.plan.push_window_ref(index)?;
      }
      let window_li = self.plan.window_range_tail(window_start)?;
      // An aggregate between `FROM` and the window replaces the row with its
      // grouping columns followed by the aggregate results.
      let window_input_col_len = if is_grouped {
        u32::try_from(group_expr_li.len().saturating_add(agg_col_cnt)).unwrap_or(u32::MAX)
      } else {
        from_col_len
      };
      plan = self.make_node(PlanNode::Window(WindowNode {
        input: plan,
        window_li,
        input_col_len: window_input_col_len,
        qualify,
      }))?;
    }
    let item_start = self.plan.mark_project_item();
    for item in item_li {
      self.plan.push_project_item(item)?;
    }
    for item in hidden_item_li {
      self.plan.push_project_item(item)?;
    }
    let item_li = self.plan.project_range_tail(item_start)?;
    plan = self.make_node(PlanNode::Project {
      input: plan,
      item_li,
    })?;
    if matches!(core.distinct, Distinct::Distinct | Distinct::On(_)) {
      let on_start = self.plan.mark_expr_ref();
      for expr in &distinct_expr_li {
        self.plan.push_expr_ref(*expr)?;
      }
      let on_li = self.plan.range_tail(on_start)?;
      plan = self.make_node(PlanNode::Distinct { input: plan, on_li })?;
    }
    if !sort_key_li.is_empty() {
      let key_start = self.plan.mark_sort_key();
      for key in sort_key_li {
        self.plan.push_sort_key(key)?;
      }
      let key_li = self.plan.sort_range_tail(key_start)?;
      plan = self.make_node(PlanNode::Sort {
        input: plan,
        key_li,
      })?;
    }
    let uses_outer = self.uses_outer;
    self.pop_scope()?;
    self.query_level = self.query_level.saturating_sub(1);
    self.uses_outer = outer_before || uses_outer || from_outer;
    Ok(BodyOut {
      plan,
      col_li,
      uses_outer: from_outer || uses_outer,
    })
  }

  pub(crate) fn bind_target_li(
    &mut self,
    arena: &AstArena<'_>,
    target_li: NodeList,
  ) -> Result<TargetOut> {
    let mut item_li = Vec::new();
    let mut col_li = Vec::new();
    let mut expr_li = Vec::new();
    let mut name_li = Vec::new();
    for &target_id in arena.list_slice(target_li) {
      let Node::Target(target) = arena.node(target_id) else {
        continue;
      };
      if let Some(qualifier) = star_qualifier(arena, target.expr) {
        if self.deny_excluded && qualifier == Some("excluded") {
          return Err(Error::ExcludedInReturning);
        }
        for col in self.expand_star(qualifier)? {
          let name_id = self.make_name(col.name.as_str())?;
          let expr = self.make_expr(
            ExprNode::Column(col.slot),
            ExprTy {
              sql_type: col.sql_type,
              nullable: col.nullable,
            },
          )?;
          item_li.push(ProjectItem { expr, name_id });
          col_li.push(OutCol {
            name_id,
            sql_type: col.sql_type,
            nullable: col.nullable,
          });
          expr_li.push(expr);
          name_li.push(String::from(col.name.as_str()));
        }
        continue;
      }
      let expr = self.bind_expr(arena, target.expr)?;
      let ty = self.ty_of(expr);
      let name = target_name(arena, target);
      let name_id = self.make_name(&name)?;
      item_li.push(ProjectItem { expr, name_id });
      col_li.push(OutCol {
        name_id,
        sql_type: ty.sql_type,
        nullable: ty.nullable,
      });
      expr_li.push(expr);
      name_li.push(name);
    }
    Ok((item_li, col_li, expr_li, name_li))
  }

  /// Binds `GROUP BY [DISTINCT] ...`, including `ROLLUP`, `CUBE` and
  /// `GROUPING SETS`.
  ///
  /// Each top-level element contributes a list of alternative grouping sets;
  /// the alternatives of every element are cross-producted, matching
  /// PostgreSQL. `grouping_set_li` stores positions in `expr_li`, and is empty
  /// when a single implicit set groups by every expression.
  fn bind_group_li(
    &mut self,
    arena: &AstArena<'_>,
    group_li: NodeList,
    distinct: bool,
    target_expr_li: &[ExprId],
    target_name_li: &[String],
  ) -> Result<GroupOut> {
    let mut part_li: Vec<Vec<Vec<ExprId>>> = Vec::new();
    for &node_id in arena.list_slice(group_li) {
      match arena.node(node_id) {
        Node::Grouping(GroupingSet::Expr { expr, .. }) => {
          let expr = self.bind_group_ref(arena, *expr, target_expr_li, target_name_li)?;
          part_li.push(vec![vec![expr]]);
        }
        Node::Expr(_) => {
          let expr =
            self.bind_group_ref(arena, ExprAstId(node_id.0), target_expr_li, target_name_li)?;
          part_li.push(vec![vec![expr]]);
        }
        Node::Grouping(_) => {
          part_li.push(self.bind_set_item(arena, node_id, target_expr_li, target_name_li)?);
        }
        _ => {}
      }
    }
    let mut set_li = vec![Vec::<ExprId>::new()];
    for part in part_li {
      let capacity = set_li.len().saturating_mul(part.len());
      if capacity > MAX_GROUPING_SETS {
        return Err(Error::Unsupported(
          "GROUPING SETS expanded beyond the maximum of 4096 sets",
        ));
      }
      let mut next = Vec::with_capacity(capacity);
      for base in &set_li {
        for alt in &part {
          let mut set = base.clone();
          for expr in alt {
            if !set.contains(expr) {
              set.push(*expr);
            }
          }
          next.push(set);
        }
      }
      set_li = next;
    }
    let mut expr_li = Vec::new();
    for set in &set_li {
      for expr in set {
        if !expr_li.contains(expr) {
          expr_li.push(*expr);
        }
      }
    }
    let mut col_li = Vec::new();
    for expr in &expr_li {
      if let Some(slot) = self.bare_slot(*expr)
        && !col_li.contains(&slot)
      {
        col_li.push(slot);
      }
    }
    if expr_li.is_empty() {
      return Ok((expr_li, col_li, Vec::new()));
    }
    let mut grouping_set_li = Vec::new();
    let mut seen = HashSet::new();
    for set in &set_li {
      let mut positions = Vec::with_capacity(set.len());
      for expr in set {
        if let Some(index) = expr_li.iter().position(|item| item == expr) {
          let index = u32::try_from(index).unwrap_or(u32::MAX);
          if !positions.contains(&index) {
            positions.push(index);
          }
        }
      }
      // `((a, b), (b, a))` is one grouping set, so compare sorted positions.
      positions.sort_unstable();
      if distinct && !seen.insert(positions.clone()) {
        continue;
      }
      grouping_set_li.push(positions);
    }
    if grouping_set_li.len() == 1 && grouping_set_li[0].len() == expr_li.len() {
      grouping_set_li.clear();
    }
    Ok((expr_li, col_li, grouping_set_li))
  }

  /// Binds one grouping expression, resolving ordinals and output aliases.
  fn bind_group_ref(
    &mut self,
    arena: &AstArena<'_>,
    expr: ExprAstId,
    target_expr_li: &[ExprId],
    target_name_li: &[String],
  ) -> Result<ExprId> {
    if let Some(index) = self.group_target_index(arena, expr, target_name_li)? {
      return target_expr_li
        .get(index)
        .copied()
        .ok_or(Error::Internal("group target vanished"));
    }
    self.bind_expr(arena, expr)
  }

  /// Binds one `ROLLUP`/`CUBE`/`GROUPING SETS` element into alternatives.
  fn bind_set_item(
    &mut self,
    arena: &AstArena<'_>,
    node_id: NodeId,
    target_expr_li: &[ExprId],
    target_name_li: &[String],
  ) -> Result<Vec<Vec<ExprId>>> {
    match arena.node(node_id) {
      Node::Grouping(GroupingSet::Expr { expr, .. }) => Ok(vec![vec![self.bind_group_ref(
        arena,
        *expr,
        target_expr_li,
        target_name_li,
      )?]]),
      Node::Grouping(GroupingSet::Empty(_)) => Ok(vec![Vec::new()]),
      Node::Grouping(GroupingSet::SetList { item_li, .. }) => {
        // A `GROUPING SETS` node lists alternatives; a parenthesised
        // `(a, b)` child is one composite set instead.
        let mut out = Vec::with_capacity(arena.list_slice(*item_li).len());
        for &item_id in arena.list_slice(*item_li) {
          out.push(self.bind_set_alternative(arena, item_id, target_expr_li, target_name_li)?);
        }
        Ok(out)
      }
      Node::Grouping(GroupingSet::Rollup { item_li, .. }) => {
        let expr_li = self.bind_set_expr_li(arena, *item_li, target_expr_li, target_name_li)?;
        let mut out = Vec::with_capacity(expr_li.len() + 1);
        for len in (0..=expr_li.len()).rev() {
          out.push(expr_li[..len].to_vec());
        }
        Ok(out)
      }
      Node::Grouping(GroupingSet::Cube { item_li, .. }) => {
        let expr_li = self.bind_set_expr_li(arena, *item_li, target_expr_li, target_name_li)?;
        let mask_cnt = 1usize.checked_shl(u32::try_from(expr_li.len()).unwrap_or(u32::MAX));
        let Some(mask_cnt) = mask_cnt else {
          return Err(Error::Unsupported("CUBE with more than 63 elements"));
        };
        if mask_cnt > MAX_GROUPING_SETS {
          return Err(Error::Unsupported(
            "CUBE expanded beyond the maximum of 4096 grouping sets",
          ));
        }
        let mut out = Vec::with_capacity(mask_cnt);
        for mask in (0..mask_cnt).rev() {
          let mut set = Vec::new();
          for (index, expr) in expr_li.iter().enumerate() {
            if mask & (1 << index) != 0 {
              set.push(*expr);
            }
          }
          out.push(set);
        }
        Ok(out)
      }
      Node::Expr(_) => {
        let expr =
          self.bind_group_ref(arena, ExprAstId(node_id.0), target_expr_li, target_name_li)?;
        Ok(vec![vec![expr]])
      }
      _ => Ok(vec![Vec::new()]),
    }
  }

  /// Binds one alternative of `GROUPING SETS`, where parentheses group
  /// columns into a single set.
  fn bind_set_alternative(
    &mut self,
    arena: &AstArena<'_>,
    node_id: NodeId,
    target_expr_li: &[ExprId],
    target_name_li: &[String],
  ) -> Result<Vec<ExprId>> {
    match arena.node(node_id) {
      Node::Grouping(GroupingSet::Expr { expr, .. }) => Ok(vec![self.bind_group_ref(
        arena,
        *expr,
        target_expr_li,
        target_name_li,
      )?]),
      Node::Grouping(GroupingSet::Empty(_)) => Ok(Vec::new()),
      Node::Grouping(GroupingSet::SetList { item_li, .. }) => {
        let mut out = Vec::new();
        for &item_id in arena.list_slice(*item_li) {
          out.extend(self.bind_set_alternative(arena, item_id, target_expr_li, target_name_li)?);
        }
        Ok(out)
      }
      Node::Expr(_) => Ok(vec![self.bind_group_ref(
        arena,
        ExprAstId(node_id.0),
        target_expr_li,
        target_name_li,
      )?]),
      Node::Grouping(GroupingSet::Rollup { .. } | GroupingSet::Cube { .. }) => Err(
        Error::Unsupported("nested ROLLUP/CUBE inside GROUPING SETS"),
      ),
      _ => Ok(Vec::new()),
    }
  }

  /// Binds the plain expressions of one `ROLLUP` or `CUBE` list.
  fn bind_set_expr_li(
    &mut self,
    arena: &AstArena<'_>,
    item_li: NodeList,
    target_expr_li: &[ExprId],
    target_name_li: &[String],
  ) -> Result<Vec<ExprId>> {
    let mut out = Vec::new();
    for &item_id in arena.list_slice(item_li) {
      match arena.node(item_id) {
        Node::Grouping(GroupingSet::Expr { expr, .. }) => {
          out.push(self.bind_group_ref(arena, *expr, target_expr_li, target_name_li)?);
        }
        Node::Expr(_) => out.push(self.bind_group_ref(
          arena,
          ExprAstId(item_id.0),
          target_expr_li,
          target_name_li,
        )?),
        Node::Grouping(GroupingSet::Empty(_)) => {}
        _ => return Err(Error::Unsupported("nested grouping item")),
      }
    }
    Ok(out)
  }

  fn group_target_index(
    &mut self,
    arena: &AstArena<'_>,
    expr: ExprAstId,
    target_name_li: &[String],
  ) -> Result<Option<usize>> {
    if let Some(ordinal) = ordinal_of(arena, expr) {
      let index = ordinal
        .checked_sub(1)
        .ok_or(Error::InvalidOrdinal(ordinal as i64))?;
      if index >= target_name_li.len() {
        return Err(Error::InvalidOrdinal(ordinal as i64));
      }
      return Ok(Some(index));
    }
    if let Expr::ColumnRef { field_li, .. } = arena.expr(expr) {
      let name_li = name_text(arena, *field_li);
      if name_li.len() == 1
        && let Some(name) = name_li.first()
      {
        let mut hit_li: Vec<usize> = target_name_li
          .iter()
          .enumerate()
          .filter_map(|(index, item)| (item == name).then_some(index))
          .collect();
        if hit_li.len() > 1 {
          return Err(Error::AmbiguousColumn {
            name: String::from(*name),
          });
        }
        return Ok(hit_li.pop());
      }
    }
    Ok(None)
  }

  fn bind_order_li(
    &mut self,
    arena: &AstArena<'_>,
    order_li: NodeList,
    mut body: BodyOut,
  ) -> Result<BodyOut> {
    let mut key_li = Vec::new();
    for &node_id in arena.list_slice(order_li) {
      let Node::OrderBy(item) = arena.node(node_id) else {
        continue;
      };
      let expr = self.bind_set_order_expr(arena, item, &body)?;
      key_li.push(SortKey {
        expr,
        dir: item.dir,
        null_order: item.nulls,
      });
    }
    if !key_li.is_empty() {
      let start = self.plan.mark_sort_key();
      for key in key_li {
        self.plan.push_sort_key(key)?;
      }
      let key_li = self.plan.sort_range_tail(start)?;
      body.plan = self.make_node(PlanNode::Sort {
        input: body.plan,
        key_li,
      })?;
    }
    Ok(body)
  }

  fn bind_set_order_expr(
    &mut self,
    arena: &AstArena<'_>,
    item: &OrderByItem<'_>,
    body: &BodyOut,
  ) -> Result<ExprId> {
    let index = if let Some(ordinal) = ordinal_of(arena, item.expr) {
      let index = ordinal
        .checked_sub(1)
        .ok_or(Error::InvalidSortOrdinal(ordinal as i64))?;
      if index >= body.col_li.len() {
        return Err(Error::InvalidSortOrdinal(ordinal as i64));
      }
      index
    } else if let Expr::ColumnRef { field_li, .. } = arena.expr(item.expr) {
      let name_li = name_text(arena, *field_li);
      let name = name_li
        .first()
        .filter(|_| name_li.len() == 1)
        .ok_or(Error::Unsupported(
          "ORDER BY expression over a set operation",
        ))?;
      body
        .col_li
        .iter()
        .position(|col| self.name_of(col.name_id) == *name)
        .ok_or_else(|| Error::UndefinedColumn {
          name: String::from(*name),
        })?
    } else {
      return Err(Error::Unsupported(
        "ORDER BY expression over a set operation",
      ));
    };
    let col = body
      .col_li
      .get(index)
      .copied()
      .ok_or(Error::Internal("output column vanished"))?;
    self.output_expr_at(index, col)
  }

  fn bind_order_expr(
    &mut self,
    arena: &AstArena<'_>,
    item: &OrderByItem<'_>,
    ctx: &mut TargetCtx<'_>,
  ) -> Result<(ExprId, ExprId)> {
    if let Some(ordinal) = ordinal_of(arena, item.expr) {
      let index = ordinal
        .checked_sub(1)
        .ok_or(Error::InvalidSortOrdinal(ordinal as i64))?;
      let col = ctx
        .col_li
        .get(index)
        .copied()
        .ok_or(Error::InvalidSortOrdinal(ordinal as i64))?;
      let bound = ctx
        .target_expr_li
        .get(index)
        .copied()
        .ok_or(Error::Internal("output expression vanished"))?;
      return Ok((self.output_expr_at(index, col)?, bound));
    }
    if let Expr::ColumnRef { field_li, .. } = arena.expr(item.expr) {
      let name_li = name_text(arena, *field_li);
      if name_li.len() == 1
        && let Some(name) = name_li.first()
      {
        let mut hit_li: Vec<usize> = ctx
          .target_name_li
          .iter()
          .enumerate()
          .filter_map(|(index, item)| (item == name).then_some(index))
          .collect();
        if hit_li.is_empty() {
          hit_li = ctx
            .col_li
            .iter()
            .enumerate()
            .filter_map(|(index, col)| (self.name_of(col.name_id) == *name).then_some(index))
            .collect();
        }
        if hit_li.len() > 1 {
          return Err(Error::AmbiguousColumn {
            name: String::from(*name),
          });
        }
        if let Some(index) = hit_li.first().copied() {
          let col = ctx
            .col_li
            .get(index)
            .copied()
            .ok_or(Error::Internal("output column vanished"))?;
          let bound = ctx
            .target_expr_li
            .get(index)
            .copied()
            .ok_or(Error::Internal("output expression vanished"))?;
          return Ok((self.output_expr_at(index, col)?, bound));
        }
      }
    }
    let bound = self.bind_expr(arena, item.expr)?;
    let output = if let Some(index) = self.output_index_by_expr(bound, ctx.target_expr_li) {
      let col = ctx
        .col_li
        .get(index)
        .copied()
        .ok_or(Error::Internal("output column vanished"))?;
      self.output_expr_at(index, col)?
    } else {
      if ctx.distinct {
        return Err(Error::DistinctOrder);
      }
      self.hidden_output_expr(bound, ctx.visible_count, ctx.hidden_item_li)?
    };
    Ok((output, bound))
  }

  fn bind_distinct_expr(
    &mut self,
    arena: &AstArena<'_>,
    expr: ExprAstId,
    ctx: &mut TargetCtx<'_>,
  ) -> Result<(ExprId, ExprId)> {
    let bound = self.bind_expr(arena, expr)?;
    let output = if let Some(index) = self.output_index_by_expr(bound, ctx.target_expr_li) {
      let col = ctx
        .col_li
        .get(index)
        .copied()
        .ok_or(Error::Internal("output column vanished"))?;
      self.output_expr_at(index, col)?
    } else {
      self.hidden_output_expr(bound, ctx.visible_count, ctx.hidden_item_li)?
    };
    Ok((output, bound))
  }

  fn output_index_by_expr(&self, bound: ExprId, target_expr_li: &[ExprId]) -> Option<usize> {
    target_expr_li
      .iter()
      .position(|target| self.expr_eq(*target, bound))
  }

  fn hidden_output_expr(
    &mut self,
    bound: ExprId,
    visible_count: usize,
    hidden_item_li: &mut Vec<ProjectItem>,
  ) -> Result<ExprId> {
    let index = visible_count.saturating_add(hidden_item_li.len());
    let name_id = self.make_name("?column?")?;
    hidden_item_li.push(ProjectItem {
      expr: bound,
      name_id,
    });
    let ty = self.ty_of(bound);
    let slot = u32::try_from(index).map_err(|_| Error::Internal("output slot exceeds u32"))?;
    self.make_expr(ExprNode::Column(slot), ty)
  }

  fn output_expr_at(&mut self, index: usize, col: OutCol) -> Result<ExprId> {
    let slot = u32::try_from(index).map_err(|_| Error::Internal("output slot exceeds u32"))?;
    self.make_expr(
      ExprNode::Column(slot),
      ExprTy {
        sql_type: col.sql_type,
        nullable: col.nullable,
      },
    )
  }

  fn name_of(&self, name_id: u32) -> &str {
    self
      .plan
      .name_li
      .get(name_id as usize)
      .map(Name::as_str)
      .unwrap_or("")
  }

  fn bind_limit(
    &mut self,
    arena: &AstArena<'_>,
    limit: Option<Limit>,
    offset: Option<ExprAstId>,
    fetch: Option<FetchClause>,
    mut body: BodyOut,
  ) -> Result<BodyOut> {
    let mut limit_expr = match limit {
      Some(Limit::Expr(expr)) => Some(self.bind_count(arena, expr)?),
      _ => None,
    };
    if let Some(fetch) = fetch {
      let expr = match fetch.count {
        Some(expr) => self.bind_count(arena, expr)?,
        None => self.make_expr(
          ExprNode::Int8(1),
          ExprTy {
            sql_type: SqlType::Int8,
            nullable: false,
          },
        )?,
      };
      if limit_expr.is_none() {
        limit_expr = Some(expr);
      }
    }
    let offset_expr = match offset {
      Some(expr) => Some(self.bind_count(arena, expr)?),
      None => None,
    };
    if limit_expr.is_some() || offset_expr.is_some() {
      body.plan = self.make_node(PlanNode::Limit {
        input: body.plan,
        limit: limit_expr,
        offset: offset_expr,
      })?;
    }
    Ok(body)
  }

  fn bind_count(&mut self, arena: &AstArena<'_>, expr: ExprAstId) -> Result<ExprId> {
    let value = self.bind_expr(arena, expr)?;
    self.cast_expr(value, SqlType::Int8, CastContext::Assignment)
  }

  // --- FROM ---------------------------------------------------------------

  pub(crate) fn bind_from_li(
    &mut self,
    arena: &AstArena<'_>,
    from_li: NodeList,
  ) -> Result<FromOut> {
    let slice = arena.list_slice(from_li);
    let Some(&first) = slice.first() else {
      let plan = self.make_node(PlanNode::SingleRow)?;
      return Ok(FromOut {
        plan,
        col_li: Vec::new(),
        relation_li: Vec::new(),
        lateral: false,
        uses_outer: false,
      });
    };
    let mut out = self.bind_from_node(arena, first)?;
    for &node_id in &slice[1..] {
      let lateral = from_is_lateral(arena, node_id);
      if lateral {
        self.push_scope(Scope {
          col_li: out.col_li.clone(),
          relation_li: out.relation_li.clone(),
          query_level: self.query_level,
        });
      }
      let right = self.bind_from_node(arena, node_id)?;
      if lateral {
        self.pop_scope()?;
      }
      out = self.join_from(arena, out, right, JoinKind::Cross, None)?;
    }
    Ok(out)
  }

  pub(crate) fn bind_from_node(
    &mut self,
    arena: &AstArena<'_>,
    node_id: NodeId,
  ) -> Result<FromOut> {
    self.check_stack()?;
    match arena.node(node_id) {
      Node::From(item) => self.bind_from_item(arena, item),
      Node::Join(join) => self.bind_join(arena, join),
      _ => Err(Error::Internal("FROM item node expected")),
    }
  }

  fn bind_from_item(&mut self, arena: &AstArena<'_>, item: &FromItem<'_>) -> Result<FromOut> {
    let mut out = match &item.kind {
      FromKind::Relation(name_li) => self.bind_relation(arena, *name_li)?,
      FromKind::Subquery(stmt_id) => {
        let out = self.bind_query_stmt(arena, *stmt_id)?;
        let col_li = self.out_to_bound(&out.col_li);
        let col_len = u32::try_from(col_li.len()).unwrap_or(u32::MAX);
        FromOut {
          plan: out.plan,
          col_li,
          relation_li: vec![RelationBinding {
            alias: String::from("subquery"),
            table_name: None,
            col_start: 0,
            col_len,
            table_id: None,
          }],
          lateral: false,
          uses_outer: out.uses_outer,
        }
      }
      FromKind::Join(join_id) => {
        let Node::Join(join) = arena.node(*join_id) else {
          return Err(Error::Internal("join node expected"));
        };
        self.bind_join(arena, join)?
      }
      FromKind::Values(node_id) => self.bind_value_row_from(arena, *node_id)?,
      FromKind::Paren(inner) => self.bind_from_node(arena, *inner)?,
      FromKind::Function(expr) if item.with_ordinality => {
        self.bind_table_func_from(arena, *expr, true)?
      }
      FromKind::Function(expr) => self.bind_table_func_from(arena, *expr, false)?,
      FromKind::RowsFrom(list) => self.bind_rows_from(arena, *list, item.with_ordinality)?,
    };
    let single_unnamed_tf = matches!(item.kind, FromKind::Function(_))
      && !item.with_ordinality
      && out.col_li.len() == 1
      && out
        .relation_li
        .first()
        .is_some_and(|rel| rel.alias == out.col_li[0].name.as_str());
    self.apply_alias_with(&mut out, item.alias.as_ref(), arena);
    if single_unnamed_tf
      && let Some(alias) = item.alias.as_ref()
      && alias.column_li.is_empty()
      && let Some(col) = out.col_li.first_mut()
    {
      col.name = LocalHipStr::from(alias.name.as_str());
    }
    let lateral = item.lateral || out.uses_outer;
    if lateral {
      let depth = 1;
      out.plan = self.make_node(PlanNode::Lateral {
        input: out.plan,
        depth,
      })?;
      out.lateral = true;
    }
    Ok(out)
  }

  pub(crate) fn bind_relation(
    &mut self,
    arena: &AstArena<'_>,
    name_li: NodeList,
  ) -> Result<FromOut> {
    let part_li = name_text(arena, name_li);
    if part_li.is_empty() {
      return Err(Error::UndefinedTable {
        name: String::new(),
      });
    }
    if part_li.len() == 1 {
      let name = part_li.first().copied().unwrap_or_default();
      if let Some((plan, col_li)) = self.lookup_cte(name) {
        let col_li = self.out_to_bound(&col_li);
        let col_len = u32::try_from(col_li.len()).unwrap_or(u32::MAX);
        return Ok(FromOut {
          plan,
          col_li,
          relation_li: vec![RelationBinding {
            alias: String::from(name),
            table_name: None,
            col_start: 0,
            col_len,
            table_id: None,
          }],
          lateral: false,
          uses_outer: false,
        });
      }
    }
    let relation = self.resolve_relation(&part_li)?;
    match self.relation_of(&relation)? {
      ResolvedRelation::Table(table) => self.scan_table(table),
      ResolvedRelation::Virtual(table) => self.scan_sys_view(&table),
      ResolvedRelation::View(view) => self.scan_view(view),
    }
  }

  /// Name of a system or billing view a row-locking clause would lock.
  fn virtual_lock_target(
    &self,
    arena: &AstArena<'_>,
    body: NodeId,
  ) -> Result<Option<LocalHipStr<'static>>> {
    match arena.node(body) {
      Node::SetExpr(SetExpr::Select(core)) => {
        for &item_id in arena.list_slice(core.from_li) {
          if let Some(name) = self.virtual_lock_from(arena, item_id)? {
            return Ok(Some(name));
          }
        }
        Ok(None)
      }
      Node::SetExpr(SetExpr::SetOp { left, right, .. }) => {
        if let Some(name) = self.virtual_lock_target(arena, *left)? {
          return Ok(Some(name));
        }
        self.virtual_lock_target(arena, *right)
      }
      Node::SetExpr(SetExpr::Paren { query, .. }) => match arena.stmt(*query) {
        Stmt::Select(select) => self.virtual_lock_target(arena, select.body),
        _ => Ok(None),
      },
      _ => Ok(None),
    }
  }

  /// Recurses into one `FROM` item looking for a virtual relation.
  fn virtual_lock_from(
    &self,
    arena: &AstArena<'_>,
    node_id: NodeId,
  ) -> Result<Option<LocalHipStr<'static>>> {
    match arena.node(node_id) {
      Node::From(item) => match &item.kind {
        FromKind::Relation(name_li) => {
          let part_li = name_text(arena, *name_li);
          if part_li.is_empty() {
            return Ok(None);
          }
          // A CTE or another non-catalog source is not a virtual relation. The
          // locking check must not fail it before the main binder resolves it.
          let Ok(relation) = self.resolve_relation(&part_li) else {
            return Ok(None);
          };
          let Ok(resolved) = self.relation_of(&relation) else {
            return Ok(None);
          };
          match resolved {
            ResolvedRelation::Virtual(table) => Ok(Some(table.meta.name.clone())),
            ResolvedRelation::Table(_) | ResolvedRelation::View(_) => Ok(None),
          }
        }
        FromKind::Join(join_id) => {
          let Node::Join(join) = arena.node(*join_id) else {
            return Ok(None);
          };
          if let Some(name) = self.virtual_lock_from(arena, join.left)? {
            return Ok(Some(name));
          }
          self.virtual_lock_from(arena, join.right)
        }
        FromKind::Paren(inner) => self.virtual_lock_from(arena, *inner),
        FromKind::Subquery(stmt_id) => match arena.stmt(*stmt_id) {
          Stmt::Select(select) => self.virtual_lock_target(arena, select.body),
          _ => Ok(None),
        },
        FromKind::Function(_) | FromKind::Values(_) | FromKind::RowsFrom(_) => Ok(None),
      },
      Node::Join(join) => {
        if let Some(name) = self.virtual_lock_from(arena, join.left)? {
          return Ok(Some(name));
        }
        self.virtual_lock_from(arena, join.right)
      }
      _ => Ok(None),
    }
  }

  /// Rejects a tenant-wide metering view for a database-scoped role.
  fn check_view_scope(&self, table: &TableSnapshot) -> Result<()> {
    if is_tenant_scope_view(table.meta.pg_oid)
      && matches!(self.role.scope, RoleScope::DatabaseScoped)
    {
      return Err(Error::InsufficientPrivilege {
        relation: table.meta.name.clone(),
        reason: "tenant-wide metering requires tenant administrator scope",
      });
    }
    Ok(())
  }

  fn scan_table(&mut self, table: &TableSnapshot) -> Result<FromOut> {
    self.scan_relation(table, None)
  }

  fn scan_sys_view(&mut self, table: &TableSnapshot) -> Result<FromOut> {
    self.check_view_scope(table)?;
    self.scan_relation(table, Some(table.meta.pg_oid))
  }

  fn scan_relation(&mut self, table: &TableSnapshot, view_id: Option<u32>) -> Result<FromOut> {
    let mut col_li = Vec::with_capacity(table.meta.column_li.len() + 3);
    let mut slot = 0u32;
    for col in table.active_col_li() {
      col_li.push(BoundColumn {
        name: LocalHipStr::from(String::from(col.name.as_str())),
        sql_type: col.pg_type,
        nullable: !col.not_null,
        slot,
        hidden: false,
        system: false,
      });
      slot = slot.saturating_add(1);
    }
    let sys_col_li = if view_id.is_none() {
      vec![
        SystemColumn::TableOid,
        SystemColumn::Xmin,
        SystemColumn::Ctid,
      ]
    } else {
      Vec::new()
    };
    for sys in &sys_col_li {
      col_li.push(BoundColumn {
        name: LocalHipStr::from(String::from(sys.name())),
        sql_type: sys.sql_type(),
        nullable: false,
        slot,
        hidden: false,
        system: true,
      });
      slot = slot.saturating_add(1);
    }
    let col_start = self.plan.mark_col_ref();
    for col in table.active_col_li() {
      self.plan.push_col_ref(col.col_id)?;
    }
    let col_range = self.plan.col_range_tail(col_start)?;
    let key_slot = table_key_slot(table);
    let filter = self.rls_using_pred(table, &col_li, PolicyCommand::Select)?;
    let has_rls = filter.is_some();
    self.plan.push_source(SourceRef {
      table_id: table.meta.table_id,
      schema_sig: table.meta.table_version,
      scope_id: table.meta.scope_id,
    });
    let plan = match view_id {
      Some(view_id) => self.make_node(PlanNode::SysViewScan(SysViewScanNode {
        view_id,
        scope: self.role.scope,
        db_filter: matches!(self.role.scope, RoleScope::DatabaseScoped).then_some(self.ctx.db_id),
        bucket_time_range: None,
        filter,
      }))?,
      None => self.make_node(PlanNode::Scan(Box::new(ScanNode {
        table_id: table.meta.table_id,
        schema_sig: table.meta.table_version,
        scope_id: table.meta.scope_id,
        col_li: col_range,
        key_slot,
        sys_col_li,
        filter,
        tier_policy: table.meta.tier_policy,
      })))?,
    };
    if has_rls {
      self.plan.mark_rls_scan(plan);
    }
    let col_len = u32::try_from(col_li.len()).unwrap_or(u32::MAX);
    Ok(FromOut {
      plan,
      col_li,
      relation_li: vec![RelationBinding {
        alias: String::from(table.meta.name.as_str()),
        table_name: Some(String::from(table.meta.name.as_str())),
        col_start: 0,
        col_len,
        table_id: Some(table.meta.table_id),
      }],
      lateral: false,
      uses_outer: false,
    })
  }

  fn scan_view(&mut self, view: &ViewMeta) -> Result<FromOut> {
    let mut col_li = Vec::with_capacity(view.col_li.len());
    let mut slot = 0u32;
    for col in &view.col_li {
      col_li.push(BoundColumn {
        name: LocalHipStr::from(String::from(col.name.as_str())),
        sql_type: col.sql_type,
        nullable: col.nullable,
        slot,
        hidden: false,
        system: false,
      });
      slot = slot.saturating_add(1);
    }
    let plan = self.make_node(PlanNode::ViewScan(ViewScanNode {
      view_id: view.view_id,
      filter: None,
    }))?;
    let col_len = u32::try_from(col_li.len()).unwrap_or(u32::MAX);
    Ok(FromOut {
      plan,
      col_li,
      relation_li: vec![RelationBinding {
        alias: String::from(view.name.as_str()),
        table_name: Some(String::from(view.name.as_str())),
        col_start: 0,
        col_len,
        table_id: None,
      }],
      lateral: false,
      uses_outer: false,
    })
  }

  fn bind_table_func_from(
    &mut self,
    arena: &AstArena<'_>,
    expr: ExprAstId,
    ordinality: bool,
  ) -> Result<FromOut> {
    let (schema_opt, name, raw_arg_li) = match arena.expr(expr) {
      Expr::Func { name, arg_li, .. } => {
        let part_li = name_text(arena, *name);
        let schema_opt = if part_li.len() >= 2 {
          part_li
            .get(part_li.len() - 2)
            .map(|s| s.to_ascii_lowercase())
        } else {
          None
        };
        let fn_name = part_li
          .last()
          .map(|name| name.to_ascii_lowercase())
          .unwrap_or_default();
        (schema_opt, fn_name, *arg_li)
      }
      _ => return Err(Error::Unsupported("set-returning function")),
    };
    let builtin_tf = schema_opt
      .as_deref()
      .is_none_or(|s| s.eq_ignore_ascii_case("pg_catalog") || s.eq_ignore_ascii_case("public"));
    // PostgreSQL exposes the same rows through `pg_show_all_settings()` and
    // the `pg_settings` view; bind the function form as that view so both
    // introspection styles observe identical columns and values.
    if name == "pg_show_all_settings" && builtin_tf && arena.list_slice(raw_arg_li).is_empty() {
      let part_li = vec!["pg_settings"];
      let relation = self.resolve_relation(&part_li)?;
      return match self.relation_of(&relation)? {
        ResolvedRelation::Virtual(table) => self.scan_sys_view(&table),
        ResolvedRelation::View(view) => self.scan_view(view),
        ResolvedRelation::Table(_) => Err(Error::UndefinedTable {
          name: String::from("pg_settings"),
        }),
      };
    }
    let func = match name.as_str() {
      "unnest" if builtin_tf => TableFunc::Unnest,
      "generate_series" if builtin_tf => TableFunc::GenerateSeries,
      "jsonb_each" if builtin_tf => TableFunc::JsonbEach,
      "jsonb_each_text" if builtin_tf => TableFunc::JsonbEachText,
      "jsonb_array_elements" if builtin_tf => TableFunc::JsonbArrayElements,
      "jsonb_array_elements_text" if builtin_tf => TableFunc::JsonbArrayElementsText,
      "jsonb_object_keys" if builtin_tf => TableFunc::JsonbObjectKeys,
      _ => TableFunc::ExtSrf,
    };
    let mut arg_id_li = Vec::new();
    for &item_id in arena.list_slice(raw_arg_li) {
      if matches!(arena.node(item_id), Node::Expr(_)) {
        arg_id_li.push(self.bind_expr(arena, ExprAstId(item_id.0))?);
      }
    }
    let ext_def = if func == TableFunc::ExtSrf {
      let arg_ty_li: Vec<SqlType> = arg_id_li
        .iter()
        .map(|arg| self.ty_of(*arg).sql_type)
        .collect();
      let def = self
        .resolve_plugin_func(schema_opt.as_deref(), &name, &arg_ty_li)
        .filter(|d| d.returns_set())
        .ok_or(Error::Unsupported("set-returning function"))?;
      let fixed = def.arg_ty_li.len();
      if arg_id_li.len() < fixed || (!def.variadic && arg_id_li.len() > fixed) {
        return Err(Error::UndefinedFunction {
          name,
          arg_li: String::new(),
        });
      }
      for (index, &target) in def.arg_ty_li.iter().enumerate() {
        if let Some(arg) = arg_id_li.get_mut(index)
          && !matches!(
            target,
            SqlType::Any | SqlType::AnyArray | SqlType::AnyElement | SqlType::AnyNonArray
          )
        {
          *arg = self.cast_expr(*arg, target, CastContext::Implicit)?;
        }
      }
      Some(def)
    } else {
      None
    };
    let start = self.plan.mark_expr_ref();
    let arg_cnt = arg_id_li.len();
    for arg in arg_id_li {
      self.plan.push_expr_ref(arg)?;
    }
    let arg_li = self.plan.range_tail(start)?;
    let mut col_li = Vec::new();
    if let Some(def) = &ext_def {
      if !def.out_col_li.is_empty() {
        for (idx, (cname, cty)) in def.out_col_li.iter().enumerate() {
          col_li.push(BoundColumn {
            name: LocalHipStr::from(cname.as_str()),
            sql_type: *cty,
            nullable: true,
            slot: u32::try_from(idx).unwrap_or(u32::MAX),
            hidden: false,
            system: false,
          });
        }
      } else {
        col_li.push(BoundColumn {
          name: LocalHipStr::from(name.as_str()),
          sql_type: def.ret_ty,
          nullable: true,
          slot: 0,
          hidden: false,
          system: false,
        });
      }
    } else if matches!(func, TableFunc::JsonbEach | TableFunc::JsonbEachText) {
      let value_ty = if func == TableFunc::JsonbEachText {
        SqlType::Text
      } else {
        SqlType::Jsonb
      };
      col_li.push(BoundColumn {
        name: LocalHipStr::from("key"),
        sql_type: SqlType::Text,
        nullable: true,
        slot: 0,
        hidden: false,
        system: false,
      });
      col_li.push(BoundColumn {
        name: LocalHipStr::from("value"),
        sql_type: value_ty,
        nullable: true,
        slot: 1,
        hidden: false,
        system: false,
      });
    } else if matches!(
      func,
      TableFunc::JsonbArrayElements | TableFunc::JsonbArrayElementsText
    ) {
      let value_ty = if func == TableFunc::JsonbArrayElementsText {
        SqlType::Text
      } else {
        SqlType::Jsonb
      };
      col_li.push(BoundColumn {
        name: LocalHipStr::from("value"),
        sql_type: value_ty,
        nullable: true,
        slot: 0,
        hidden: false,
        system: false,
      });
    } else if func == TableFunc::JsonbObjectKeys {
      col_li.push(BoundColumn {
        name: LocalHipStr::from("jsonb_object_keys"),
        sql_type: SqlType::Text,
        nullable: true,
        slot: 0,
        hidden: false,
        system: false,
      });
    } else if func == TableFunc::GenerateSeries {
      col_li.push(BoundColumn {
        name: LocalHipStr::from("generate_series"),
        sql_type: SqlType::Int8,
        nullable: true,
        slot: 0,
        hidden: false,
        system: false,
      });
    } else {
      for index in 0..arg_cnt.max(1) {
        col_li.push(BoundColumn {
          name: LocalHipStr::from(if index == 0 {
            String::from(name.as_str())
          } else {
            format!("{name}{}", index + 1)
          }),
          sql_type: SqlType::Text,
          nullable: true,
          slot: u32::try_from(index).unwrap_or(u32::MAX),
          hidden: false,
          system: false,
        });
      }
    }
    if ordinality {
      let slot = u32::try_from(col_li.len()).unwrap_or(u32::MAX);
      col_li.push(BoundColumn {
        name: LocalHipStr::from(String::from("ordinality")),
        sql_type: SqlType::Int8,
        nullable: false,
        slot,
        hidden: false,
        system: false,
      });
    }
    let col_len = u32::try_from(col_li.len()).unwrap_or(u32::MAX);
    let plan = self.make_node(PlanNode::TableFunc(TableFuncNode {
      func,
      ext_func_name: ext_def.as_ref().map(|d| LocalHipStr::from(d.name.as_str())),
      arg_li,
      ordinality,
      col_len,
    }))?;
    Ok(FromOut {
      plan,
      col_li,
      relation_li: vec![RelationBinding {
        alias: String::from(name.as_str()),
        table_name: Some(String::from(name.as_str())),
        col_start: 0,
        col_len,
        table_id: None,
      }],
      lateral: false,
      uses_outer: false,
    })
  }

  fn bind_rows_from(
    &mut self,
    arena: &AstArena<'_>,
    list: NodeList,
    ordinality: bool,
  ) -> Result<FromOut> {
    let start = self.plan.mark_expr_ref();
    let mut arg_cnt = 0;
    for &item_id in arena.list_slice(list) {
      if matches!(arena.node(item_id), Node::Expr(_)) {
        let arg = self.bind_expr(arena, ExprAstId(item_id.0))?;
        self.plan.push_expr_ref(arg)?;
        arg_cnt += 1;
      }
    }
    let arg_li = self.plan.range_tail(start)?;
    let plan = self.make_node(PlanNode::TableFunc(TableFuncNode {
      func: TableFunc::RowsFrom,
      ext_func_name: None,
      arg_li,
      ordinality,
      col_len: arg_cnt + u32::from(ordinality),
    }))?;
    let mut col_li = Vec::new();
    for index in 0..arg_cnt.max(1) {
      col_li.push(BoundColumn {
        name: LocalHipStr::from(format!("column{}", index + 1)),
        sql_type: SqlType::Text,
        nullable: true,
        slot: index,
        hidden: false,
        system: false,
      });
    }
    if ordinality {
      let slot = u32::try_from(col_li.len()).unwrap_or(u32::MAX);
      col_li.push(BoundColumn {
        name: LocalHipStr::from(String::from("ordinality")),
        sql_type: SqlType::Int8,
        nullable: false,
        slot,
        hidden: false,
        system: false,
      });
    }
    let col_len = u32::try_from(col_li.len()).unwrap_or(u32::MAX);
    Ok(FromOut {
      plan,
      col_li,
      relation_li: vec![RelationBinding {
        alias: String::from("rows_from"),
        table_name: None,
        col_start: 0,
        col_len,
        table_id: None,
      }],
      lateral: false,
      uses_outer: false,
    })
  }

  fn bind_join(&mut self, arena: &AstArena<'_>, join: &Join) -> Result<FromOut> {
    let left = self.bind_from_node(arena, join.left)?;
    let left_len = u32::try_from(left.col_li.len()).unwrap_or(u32::MAX);
    let lateral = from_is_lateral(arena, join.right);
    if lateral {
      self.push_scope(Scope {
        col_li: left.col_li.clone(),
        relation_li: left.relation_li.clone(),
        query_level: self.query_level,
      });
    }
    let right = self.bind_from_node(arena, join.right)?;
    if lateral {
      self.pop_scope()?;
    }
    let mut using_name_li: Vec<String> = name_text(arena, join.using_li)
      .into_iter()
      .map(String::from)
      .collect();
    if join.natural {
      for col in &left.col_li {
        if col.hidden || col.system {
          continue;
        }
        let name = col.name.as_str();
        if right
          .col_li
          .iter()
          .any(|other| !other.hidden && !other.system && other.name.as_str() == name)
          && !using_name_li.iter().any(|item| item == name)
        {
          using_name_li.push(String::from(name));
        }
      }
    }
    let using_pred = self.using_pred(&left, &right, &using_name_li)?;
    let on_pred = match (using_pred, join.on) {
      (Some(pred), _) => Some(OnPred::Bound(pred)),
      (None, Some(expr)) => Some(OnPred::Ast(expr)),
      (None, None) => None,
    };
    let right_lateral = right.lateral;
    let right_outer = right.uses_outer;
    let mut out = self.join_from(arena, left, right, join.kind, on_pred)?;
    out.lateral = lateral || right_lateral;
    out.uses_outer |= right_outer;
    if !using_name_li.is_empty() {
      self.merge_using(&using_name_li, join.kind, left_len, &mut out)?;
    }
    Ok(out)
  }

  fn using_pred(
    &mut self,
    left: &FromOut,
    right: &FromOut,
    name_li: &[String],
  ) -> Result<Option<ExprId>> {
    let left_len = u32::try_from(left.col_li.len()).unwrap_or(u32::MAX);
    let mut pred = None;
    for name in name_li {
      let left_col = left
        .col_li
        .iter()
        .find(|col| !col.hidden && !col.system && col.name.as_str() == name)
        .ok_or_else(|| Error::UndefinedColumn { name: name.clone() })?;
      let right_col = right
        .col_li
        .iter()
        .find(|col| !col.hidden && !col.system && col.name.as_str() == name)
        .ok_or_else(|| Error::UndefinedColumn { name: name.clone() })?;
      let left_expr = self.make_expr(
        ExprNode::Column(left_col.slot),
        ExprTy {
          sql_type: left_col.sql_type,
          nullable: left_col.nullable,
        },
      )?;
      let right_expr = self.make_expr(
        ExprNode::Column(right_col.slot.saturating_add(left_len)),
        ExprTy {
          sql_type: right_col.sql_type,
          nullable: right_col.nullable,
        },
      )?;
      let (left_expr, right_expr, _) =
        self.unify_pair(left_expr, right_expr, CastContext::Implicit, None)?;
      let eq = self.make_expr(
        ExprNode::Binary {
          op: BinaryOp::Eq,
          left: left_expr,
          right: right_expr,
        },
        ExprTy {
          sql_type: SqlType::Bool,
          nullable: true,
        },
      )?;
      pred = Some(match pred {
        Some(prev) => self.make_expr(
          ExprNode::And(prev, eq),
          ExprTy {
            sql_type: SqlType::Bool,
            nullable: true,
          },
        )?,
        None => eq,
      });
    }
    Ok(pred)
  }

  fn join_from(
    &mut self,
    arena: &AstArena<'_>,
    left: FromOut,
    right: FromOut,
    kind: JoinKind,
    on: Option<OnPred>,
  ) -> Result<FromOut> {
    let left_len = u32::try_from(left.col_li.len()).unwrap_or(u32::MAX);
    let mut col_li = left.col_li;
    let mut relation_li = left.relation_li;
    let mut right_col_li = right.col_li;
    let mut right_relation_li = right.relation_li;
    let left_nullable = matches!(kind, JoinKind::Right | JoinKind::Full);
    let right_nullable = matches!(kind, JoinKind::Left | JoinKind::Full);
    if left_nullable {
      for col in &mut col_li {
        col.nullable = true;
      }
    }
    for col in &mut right_col_li {
      col.slot = col.slot.saturating_add(left_len);
      if right_nullable {
        col.nullable = true;
      }
    }
    for relation in &mut right_relation_li {
      relation.col_start = relation.col_start.saturating_add(left_len);
    }
    col_li.extend(right_col_li);
    relation_li.extend(right_relation_li);
    let mut out = FromOut {
      plan: left.plan,
      col_li,
      relation_li,
      lateral: left.lateral || right.lateral,
      uses_outer: left.uses_outer || right.uses_outer,
    };
    let on_expr = match on {
      Some(OnPred::Bound(pred)) => Some(pred),
      Some(OnPred::Ast(expr)) => {
        self.push_scope(Scope {
          col_li: out.col_li.clone(),
          relation_li: out.relation_li.clone(),
          query_level: self.query_level,
        });
        let bound = self.bind_expr(arena, expr)?;
        let bound = self.coerce_bool(bound)?;
        self.pop_scope()?;
        Some(bound)
      }
      None => None,
    };
    out.plan = self.make_node(PlanNode::Join(JoinNode {
      kind,
      left: left.plan,
      right: right.plan,
      on: on_expr,
    }))?;
    Ok(out)
  }

  /// Projects a `USING` join so the merged keys lead the output row.
  fn merge_using(
    &mut self,
    name_li: &[String],
    kind: JoinKind,
    left_len: u32,
    out: &mut FromOut,
  ) -> Result<()> {
    let orig_col_li = out.col_li.clone();
    let orig_relation_li = out.relation_li.clone();
    let left_len = left_len as usize;
    let mut hidden = vec![false; orig_col_li.len()];
    let mut merged_li = Vec::with_capacity(name_li.len());
    for name in name_li {
      let left_index = orig_col_li
        .iter()
        .enumerate()
        .find_map(|(index, col)| {
          (index < left_len && !col.hidden && !hidden[index] && col.name.as_str() == name)
            .then_some(index)
        })
        .ok_or_else(|| Error::UndefinedColumn { name: name.clone() })?;
      let right_index = orig_col_li
        .iter()
        .enumerate()
        .rev()
        .find_map(|(index, col)| {
          (index >= left_len && !col.hidden && !hidden[index] && col.name.as_str() == name)
            .then_some(index)
        })
        .ok_or_else(|| Error::UndefinedColumn { name: name.clone() })?;
      hidden[left_index] = true;
      hidden[right_index] = true;
      let left_col = orig_col_li[left_index].clone();
      let right_col = orig_col_li[right_index].clone();
      let sql_type = common_type(left_col.sql_type, right_col.sql_type)?;
      merged_li.push((name.clone(), left_col, right_col, sql_type));
    }
    let merged_n = merged_li.len();
    let mut new_col_li = Vec::with_capacity(merged_n + orig_col_li.len());
    let mut item_li = Vec::with_capacity(merged_n + orig_col_li.len());
    for (name, left_col, right_col, sql_type) in &merged_li {
      let slot = u32::try_from(new_col_li.len()).unwrap_or(u32::MAX);
      let expr = match kind {
        JoinKind::Full => self.make_coalesce(left_col, right_col, *sql_type)?,
        JoinKind::Right => {
          let expr = self.make_expr(
            ExprNode::Column(right_col.slot),
            ExprTy {
              sql_type: right_col.sql_type,
              nullable: right_col.nullable,
            },
          )?;
          self.cast_expr(expr, *sql_type, CastContext::Implicit)?
        }
        _ => {
          let expr = self.make_expr(
            ExprNode::Column(left_col.slot),
            ExprTy {
              sql_type: left_col.sql_type,
              nullable: left_col.nullable,
            },
          )?;
          self.cast_expr(expr, *sql_type, CastContext::Implicit)?
        }
      };
      item_li.push(ProjectItem {
        expr,
        name_id: self.make_name(name)?,
      });
      new_col_li.push(BoundColumn {
        name: left_col.name.clone(),
        sql_type: *sql_type,
        nullable: left_col.nullable || right_col.nullable,
        slot,
        hidden: false,
        system: false,
      });
    }
    for (index, col) in orig_col_li.iter().enumerate() {
      let slot = u32::try_from(new_col_li.len()).unwrap_or(u32::MAX);
      let expr = self.make_expr(
        ExprNode::Column(col.slot),
        ExprTy {
          sql_type: col.sql_type,
          nullable: col.nullable,
        },
      )?;
      item_li.push(ProjectItem {
        expr,
        name_id: self.make_name(col.name.as_str())?,
      });
      new_col_li.push(BoundColumn {
        name: col.name.clone(),
        sql_type: col.sql_type,
        nullable: col.nullable,
        slot,
        hidden: hidden[index] || col.hidden,
        system: col.system,
      });
    }
    let start = self.plan.mark_project_item();
    for item in item_li {
      self.plan.push_project_item(item)?;
    }
    let item_range = self.plan.project_range_tail(start)?;
    let plan = self.make_node(PlanNode::Project {
      input: out.plan,
      item_li: item_range,
    })?;
    let offset = u32::try_from(merged_n).unwrap_or(u32::MAX);
    let mut relation_li = orig_relation_li;
    for relation in &mut relation_li {
      relation.col_start = relation.col_start.saturating_add(offset);
    }
    out.plan = plan;
    out.col_li = new_col_li;
    out.relation_li = relation_li;
    Ok(())
  }

  fn make_coalesce(
    &mut self,
    left_col: &BoundColumn,
    right_col: &BoundColumn,
    sql_type: SqlType,
  ) -> Result<ExprId> {
    let left = self.make_expr(
      ExprNode::Column(left_col.slot),
      ExprTy {
        sql_type: left_col.sql_type,
        nullable: left_col.nullable,
      },
    )?;
    let left = self.cast_expr(left, sql_type, CastContext::Implicit)?;
    let right = self.make_expr(
      ExprNode::Column(right_col.slot),
      ExprTy {
        sql_type: right_col.sql_type,
        nullable: right_col.nullable,
      },
    )?;
    let right = self.cast_expr(right, sql_type, CastContext::Implicit)?;
    let start = self.plan.expr_arg_li.len();
    self.plan.expr_arg_li.push(left);
    self.plan.expr_arg_li.push(right);
    let range = self.plan.range_to(start, self.plan.expr_arg_li.len())?;
    self.make_expr(
      ExprNode::Coalesce(range),
      ExprTy {
        sql_type,
        nullable: left_col.nullable && right_col.nullable,
      },
    )
  }

  fn bind_value_row_from(&mut self, arena: &AstArena<'_>, node_id: NodeId) -> Result<FromOut> {
    let Node::SetExpr(SetExpr::Values { row_li, .. }) = arena.node(node_id) else {
      return Err(Error::Unsupported("VALUES row source"));
    };
    let body = self.bind_value_row(arena, *row_li)?;
    let col_li = self.out_to_bound(&body.col_li);
    let col_len = u32::try_from(col_li.len()).unwrap_or(u32::MAX);
    Ok(FromOut {
      plan: body.plan,
      col_li,
      relation_li: vec![RelationBinding {
        alias: String::from("value_source"),
        table_name: None,
        col_start: 0,
        col_len,
        table_id: None,
      }],
      lateral: false,
      uses_outer: body.uses_outer,
    })
  }

  fn bind_value_row(&mut self, arena: &AstArena<'_>, row_li: NodeList) -> Result<BodyOut> {
    let mut row_expr_li: Vec<Vec<ExprId>> = Vec::new();
    for &row_id in arena.list_slice(row_li) {
      let mut value_li = Vec::new();
      match arena.node(row_id) {
        Node::Expr(Expr::Row { element_li, .. }) => {
          for &element in arena.list_slice(*element_li) {
            if matches!(arena.node(element), Node::Expr(_)) {
              value_li.push(self.bind_expr(arena, ExprAstId(element.0))?);
            }
          }
        }
        Node::Expr(_) => value_li.push(self.bind_expr(arena, ExprAstId(row_id.0))?),
        _ => {}
      }
      row_expr_li.push(value_li);
    }
    let col_len = row_expr_li.first().map_or(0, Vec::len);
    for row in &row_expr_li {
      if row.len() != col_len {
        return Err(Error::ColumnCount {
          expected: col_len,
          found: row.len(),
        });
      }
    }
    let mut common_li = Vec::with_capacity(col_len);
    for index in 0..col_len {
      let mut sql_type = SqlType::Unknown;
      for row in &row_expr_li {
        if let Some(&expr) = row.get(index) {
          sql_type = common_type(sql_type, self.ty_of(expr).sql_type)?;
        }
      }
      common_li.push(sql_type);
    }
    for row in &mut row_expr_li {
      for (index, expr) in row.iter_mut().enumerate() {
        if let Some(&sql_type) = common_li.get(index) {
          *expr = self.cast_expr(*expr, sql_type, CastContext::Implicit)?;
        }
      }
    }
    let start = self.plan.mark_expr_ref();
    for row in &row_expr_li {
      for expr in row {
        self.plan.push_expr_ref(*expr)?;
      }
    }
    let item_li = self.plan.range_tail(start)?;
    let plan = self.make_node(PlanNode::Values(ValuesNode {
      item_li,
      col_len: u32::try_from(col_len).unwrap_or(u32::MAX),
    }))?;
    let mut col_li = Vec::with_capacity(col_len);
    for index in 0..col_len {
      let name_id = self.make_name(&format!("column{}", index + 1))?;
      col_li.push(OutCol {
        name_id,
        sql_type: common_li.get(index).copied().unwrap_or(SqlType::Text),
        nullable: true,
      });
    }
    Ok(BodyOut {
      plan,
      col_li,
      uses_outer: false,
    })
  }

  pub(crate) fn out_to_bound(&self, col_li: &[OutCol]) -> Vec<BoundColumn> {
    col_li
      .iter()
      .enumerate()
      .map(|(index, col)| BoundColumn {
        name: LocalHipStr::from(String::from(self.name_of(col.name_id))),
        sql_type: col.sql_type,
        nullable: col.nullable,
        slot: u32::try_from(index).unwrap_or(u32::MAX),
        hidden: false,
        system: false,
      })
      .collect()
  }
}

/// Whether a CTE body is a `UNION [ALL]` set expression.
/// Row slot of the leading primary-key column, or the first column.
fn table_key_slot(table: &TableSnapshot) -> Option<u32> {
  let pk_id = table
    .meta
    .constraint_li
    .iter()
    .find(|constraint| constraint.kind == ConstraintKind::PrimaryKey)
    .and_then(|constraint| constraint.col_li.first().copied());
  table
    .active_col_li()
    .enumerate()
    .find(|(_, col)| Some(col.col_id) == pk_id)
    .and_then(|(index, _)| u32::try_from(index).ok())
}

fn is_union_body(arena: &AstArena<'_>, stmt_id: StmtId) -> bool {
  let Stmt::Select(select) = arena.stmt(stmt_id) else {
    return false;
  };
  matches!(
    arena.node(select.body),
    Node::SetExpr(SetExpr::SetOp {
      op: AstSetOp::Union,
      ..
    })
  )
}

/// Whether a FROM subtree contains a `LATERAL` source.
///
/// The walk is iterative so a flat join chain cannot overflow the stack before
/// `bind_from_node` reaches its own recursion guard.
fn from_is_lateral(arena: &AstArena<'_>, node_id: NodeId) -> bool {
  let mut pending_li = vec![node_id];
  while let Some(id) = pending_li.pop() {
    match arena.node(id) {
      Node::From(item) => {
        if item.lateral {
          return true;
        }
      }
      Node::Join(join) => {
        pending_li.push(join.left);
        pending_li.push(join.right);
      }
      _ => {}
    }
  }
  false
}

fn star_qualifier<'p>(arena: &'p AstArena<'_>, expr: ExprAstId) -> Option<Option<&'p str>> {
  let Expr::ColumnRef { field_li, .. } = arena.expr(expr) else {
    return None;
  };
  let slice = arena.list_slice(*field_li);
  let last = slice.last()?;
  if !matches!(arena.node(*last), Node::Star(_)) {
    return None;
  }
  if slice.len() >= 2 {
    match arena.node(slice[slice.len() - 2]) {
      Node::Ident(ident) => Some(Some(ident.as_str())),
      _ => Some(None),
    }
  } else {
    Some(None)
  }
}

fn target_name(arena: &AstArena<'_>, target: &anydb_parser::SelectTarget<'_>) -> String {
  if let Some(alias) = &target.alias {
    return String::from(alias.as_str());
  }
  match arena.expr(target.expr) {
    Expr::ColumnRef { field_li, .. } => name_text(arena, *field_li)
      .into_iter()
      .last()
      .map(String::from)
      .unwrap_or_else(|| String::from("?column?")),
    Expr::Func { name, .. } => name_text(arena, *name)
      .into_iter()
      .last()
      .map(String::from)
      .unwrap_or_else(|| String::from("?column?")),
    _ => String::from("?column?"),
  }
}

fn ordinal_of(arena: &AstArena<'_>, expr: ExprAstId) -> Option<usize> {
  let Expr::Literal {
    lit: Literal::Number { text, kind },
    ..
  } = arena.expr(expr)
  else {
    return None;
  };
  if *kind == NumKind::Float {
    return None;
  }
  text.replace('_', "").parse::<usize>().ok()
}

pub(crate) fn common_type(left: SqlType, right: SqlType) -> Result<SqlType> {
  if left == right {
    return Ok(left);
  }
  if left == SqlType::Unknown {
    return Ok(right);
  }
  if right == SqlType::Unknown {
    return Ok(left);
  }
  if can_cast(left, right, CastContext::Implicit) {
    return Ok(right);
  }
  if can_cast(right, left, CastContext::Implicit) {
    return Ok(left);
  }
  if left.is_numeric() && right.is_numeric() {
    return Ok(numeric_common(left, right));
  }
  Err(Error::TypeMismatch {
    from: left.name(),
    to: right.name(),
  })
}
