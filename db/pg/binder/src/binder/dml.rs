//! `INSERT`, `UPDATE`, `DELETE`, `MERGE` and `COPY` binding.

use core::{ops::Range, slice, str::from_utf8};

use anydb_base::{ColId, OwnedDatum, PrivFlag, ScopeId, SqlType};
use anydb_catalog::{ConstraintKind, GeneratedKind};
use anydb_expr::{CastContext, ExprId, ExprNode};
use anydb_parser::{
  Assign, AstArena, ConflictAction as AstConflictAction, ConflictTarget, CopyDirection, CopyStmt,
  DeleteStmt, Expr, ExprAstId, IndexElem, InsertSource, InsertStmt, Literal, MergeAction,
  MergeSource, MergeStmt, Node, NodeList, OnConflict, Returning, SetExpr, Stmt, UpdateStmt, parse,
};
use anydb_plan::{
  Error, Result,
  catalog::{CatalogView, TableSnapshot},
  ir::{
    Assignment, BoundValue, ConflictAction, CopyNode, DeferredAutoIdCol, DeleteNode, ExprTy,
    FkScan, InsertNode, MergeActionPlan, MergeNode, MergeWhenPlan, OnConflictPlan, PlanId,
    PlanNode, ProjectItem, ReturningOldNew, Slot, SourceRef, UpdateNode,
  },
};
use anydb_sql_ir::{NullOrder, PolicyCommand, SortDir};

use super::{
  Binder, BoundColumn, OutCol, RelationBinding, ResolvedRelation, Scope, column_name_text,
  name_text,
};

/// Inputs for validating an `ON CONFLICT` arbiter against a table's unique constraints/indexes.
struct ArbiterSpec<'a> {
  target_col_li: &'a [ColId],
  target_attr_li: &'a [(ColId, String, String)],
  target_expr_li: &'a [String],
  has_expr: bool,
  arbiter_pred_li: &'a [String],
  action: &'static str,
}

/// Bound `RETURNING` clause and its resolved aliases.
struct ReturningOut {
  range: Range<u32>,
  col_li: Vec<OutCol>,
  old_new: Option<ReturningOldNew>,
}
type CombinedScope = (Vec<BoundColumn>, Vec<RelationBinding>, Vec<PlanId>);
/// Bound conflict plan and the generated columns deferred to the executor.
type ConflictOut = (Option<OnConflictPlan>, Vec<DeferredAutoIdCol>);

/// Canonical representation of one index or arbiter expression AST (ignoring collations/whitespace).
pub fn canonical_index_expr(arena: &AstArena<'_>, expr_id: ExprAstId) -> String {
  canonical_expr_node(arena, arena.expr(expr_id))
}

/// Extracts the lower-cased `(collation, opclass)` qualifier pair for an index element.
pub fn index_elem_attr(arena: &AstArena<'_>, elem: &IndexElem) -> (String, String) {
  let coll = if elem.collation.is_empty() {
    expr_collation(arena, elem.expr)
  } else {
    name_text(arena, elem.collation)
      .last()
      .map(|s| s.to_ascii_lowercase())
      .unwrap_or_default()
  };
  let opclass = name_text(arena, elem.opclass)
    .last()
    .map(|s| s.to_ascii_lowercase())
    .unwrap_or_default();
  (coll, opclass)
}

fn expr_collation(arena: &AstArena<'_>, mut expr_id: ExprAstId) -> String {
  while let Expr::Collate {
    expr, collation, ..
  } = arena.expr(expr_id)
  {
    if let Some(name) = name_text(arena, *collation).last() {
      return name.to_ascii_lowercase();
    }
    expr_id = *expr;
  }
  String::new()
}

/// Canonical representation of one index or arbiter element including collation and opclass.
pub fn canonical_index_elem(arena: &AstArena<'_>, elem: &IndexElem) -> String {
  let expr_key = canonical_index_expr(arena, elem.expr);
  let (coll, opclass) = index_elem_attr(arena, elem);
  format!("{expr_key}\x1f{coll}\x1f{opclass}")
}

fn plain_col_name<'a>(arena: &'a AstArena<'a>, mut expr_id: ExprAstId) -> Option<&'a str> {
  loop {
    match arena.expr(expr_id) {
      Expr::ColumnRef { field_li, .. } => return name_text(arena, *field_li).last().copied(),
      Expr::Collate { expr, .. } => expr_id = *expr,
      _ => return None,
    }
  }
}

fn canonical_pred_conjunct_li(arena: &AstArena<'_>, expr_id: ExprAstId) -> Vec<String> {
  let mut out = Vec::new();
  collect_pred_conjuncts(arena, expr_id, &mut out);
  out
}

fn collect_pred_conjuncts(arena: &AstArena<'_>, expr_id: ExprAstId, out: &mut Vec<String>) {
  if let Expr::Binary {
    op, left, right, ..
  } = arena.expr(expr_id)
    && op.as_str().eq_ignore_ascii_case("and")
  {
    collect_pred_conjuncts(arena, *left, out);
    collect_pred_conjuncts(arena, *right, out);
  } else {
    out.push(canonical_index_expr(arena, expr_id));
  }
}

fn split_elem(raw: &str) -> (&str, &str, &str) {
  let mut part_li = raw.split('\x1f');
  let expr = part_li.next().unwrap_or("");
  let coll = part_li.next().unwrap_or("");
  let opclass = part_li.next().unwrap_or("");
  (expr, coll, opclass)
}

fn elem_matches(idx: (&str, &str, &str), arb: (&str, &str, &str)) -> bool {
  idx.0 == arb.0 && (arb.1.is_empty() || arb.1 == idx.1) && (arb.2.is_empty() || arb.2 == idx.2)
}

fn canonical_expr_node(arena: &AstArena<'_>, expr: &Expr<'_>) -> String {
  match expr {
    Expr::ColumnRef { field_li, .. } => name_text(arena, *field_li)
      .last()
      .map_or_else(String::new, |name| {
        format!("col:{}", name.to_ascii_lowercase())
      }),
    Expr::Collate { expr, .. } | Expr::AtTimeZone { expr, .. } | Expr::Cast { expr, .. } => {
      canonical_index_expr(arena, *expr)
    }
    Expr::Func { name, arg_li, .. } => {
      let fname = name_text(arena, *name)
        .last()
        .map_or_else(String::new, |n| n.to_ascii_lowercase());
      let arg_li: Vec<String> = arena
        .list_slice(*arg_li)
        .iter()
        .map(|id| match arena.node(*id) {
          Node::Expr(inner) => canonical_expr_node(arena, inner),
          Node::Star(_) => String::from("*"),
          _ => String::from("_"),
        })
        .collect();
      format!("func:{fname}({})", arg_li.join(","))
    }
    Expr::Unary { op, expr, .. } => {
      format!("unary:{op:?}({})", canonical_index_expr(arena, *expr))
    }
    Expr::Binary {
      op, left, right, ..
    } => format!(
      "bin:{}({},{})",
      op.as_str(),
      canonical_index_expr(arena, *left),
      canonical_index_expr(arena, *right)
    ),
    Expr::Like {
      expr,
      pattern,
      negated,
      case_insensitive,
      escape,
      ..
    } => {
      let esc = escape
        .map(|id| canonical_index_expr(arena, id))
        .unwrap_or_default();
      format!(
        "like:{negated}:{case_insensitive}({},{},{esc})",
        canonical_index_expr(arena, *expr),
        canonical_index_expr(arena, *pattern)
      )
    }
    Expr::IsNull { expr, negated, .. } => {
      format!("isnull:{negated}({})", canonical_index_expr(arena, *expr))
    }
    Expr::IsBool {
      expr,
      value,
      negated,
      ..
    } => format!(
      "isbool:{value:?}:{negated}({})",
      canonical_index_expr(arena, *expr)
    ),
    Expr::IsDistinct {
      expr,
      other,
      negated,
      ..
    } => format!(
      "isdistinct:{negated}({},{})",
      canonical_index_expr(arena, *expr),
      canonical_index_expr(arena, *other)
    ),
    Expr::Between {
      expr,
      low,
      high,
      negated,
      symmetric,
      ..
    } => format!(
      "between:{negated}:{symmetric}({},{},{})",
      canonical_index_expr(arena, *expr),
      canonical_index_expr(arena, *low),
      canonical_index_expr(arena, *high)
    ),
    Expr::InList {
      expr,
      value_li,
      negated,
      ..
    } => {
      let val_li: Vec<String> = arena
        .list_slice(*value_li)
        .iter()
        .map(|id| match arena.node(*id) {
          Node::Expr(inner) => canonical_expr_node(arena, inner),
          _ => String::from("_"),
        })
        .collect();
      format!(
        "in:{negated}({},[{}])",
        canonical_index_expr(arena, *expr),
        val_li.join(",")
      )
    }
    Expr::Literal { lit, .. } => match lit {
      Literal::Number { text, .. } => format!("lit:{text}"),
      Literal::String { value, .. } => format!("str:{}", value.as_str()),
      Literal::Bool(b) => format!("bool:{b}"),
      Literal::Null => String::from("null"),
    },
    Expr::Param { id, .. } => format!("param:{id}"),
    _ => String::from("expr"),
  }
}

/// Encodes deduplicated sorted expression keys for `IndexMeta::expr_raw`.
pub fn encode_index_expr_raw(expr_li: &[String]) -> Vec<u8> {
  let mut sorted = expr_li.to_vec();
  sorted.sort();
  sorted.dedup();
  sorted.join("\0").into_bytes()
}

/// Visible columns and relations of one `RETURNING` clause.
struct ReturningScope<'a> {
  col_li: &'a [BoundColumn],
  relation_li: Vec<RelationBinding>,
  target_len: usize,
  /// Reject the pseudo-relation `excluded`, which `RETURNING` may not read.
  deny_excluded: bool,
}

impl<'c, C: CatalogView> Binder<'c, C> {
  fn resolve_dml_table(
    &self,
    arena: &AstArena<'_>,
    name_li: NodeList,
  ) -> Result<&'c TableSnapshot> {
    let part_li = name_text(arena, name_li);
    let relation = self.resolve_relation(&part_li)?;
    match self.relation_of(&relation)? {
      ResolvedRelation::Table(table) => Ok(table),
      ResolvedRelation::Virtual(table) => Err(Error::InsufficientPrivilege {
        relation: table.meta.name.clone(),
        reason: "system catalogs and billing views are read-only",
      }),
      ResolvedRelation::View(_) => Err(Error::Unsupported("write target is not a base table")),
    }
  }

  fn target_relation(table: &TableSnapshot, alias: &str) -> RelationBinding {
    RelationBinding {
      alias: String::from(alias),
      table_name: Some(String::from(table.meta.name.as_str())),
      col_start: 0,
      col_len: u32::try_from(table.active_col_li().count()).unwrap_or(u32::MAX),
      table_id: Some(table.meta.table_id),
    }
  }

  fn target_col_id(table: &TableSnapshot, name: &str) -> Result<ColId> {
    table
      .col_by_name(name)
      .map(|col| col.col_id)
      .ok_or_else(|| Error::UndefinedColumn {
        name: String::from(name),
      })
  }

  fn insert_target_col_li(
    &self,
    arena: &AstArena<'_>,
    insert: &InsertStmt<'_>,
    table: &TableSnapshot,
  ) -> Result<Vec<ColId>> {
    if insert.column_li.is_empty() {
      return Ok(
        table
          .active_col_li()
          .filter(|col| col.attgenerated == GeneratedKind::None)
          .map(|col| col.col_id)
          .collect(),
      );
    }
    let mut col_li = Vec::new();
    for name in column_name_text(arena, insert.column_li) {
      col_li.push(Self::target_col_id(table, name)?);
    }
    Ok(col_li)
  }

  fn bind_value_row_source(
    &mut self,
    arena: &AstArena<'_>,
    row_li: NodeList,
    table: &TableSnapshot,
    target_col_li: &[ColId],
  ) -> Result<()> {
    for &row_id in arena.list_slice(row_li) {
      let element_slice = match arena.node(row_id) {
        Node::Expr(Expr::Row { element_li, .. }) => arena.list_slice(*element_li),
        Node::Expr(_) => slice::from_ref(&row_id),
        _ => continue,
      };
      if element_slice.len() != target_col_li.len() {
        return Err(Error::ColumnCount {
          expected: target_col_li.len(),
          found: element_slice.len(),
        });
      }
      for (&element, &col_id) in element_slice.iter().zip(target_col_li.iter()) {
        let col = table
          .col_by_id(col_id)
          .ok_or(Error::Internal("target column vanished"))?;
        let value = match arena.node(element) {
          Node::Expr(Expr::Default { .. }) => {
            if let Some(default) = col.default_val.as_ref() {
              let raw = self.bind_default_datum(default, col.pg_type)?;
              self.cast_dml_value(raw, col.pg_type)?
            } else {
              self.make_expr(
                ExprNode::Null,
                ExprTy {
                  sql_type: col.pg_type,
                  nullable: true,
                },
              )?
            }
          }
          Node::Expr(_) => {
            let value = self.bind_expr(arena, ExprAstId(element.0))?;
            self.cast_dml_value(value, col.pg_type)?
          }
          _ => return Err(Error::InvalidParameter("unsupported DEFAULT value")),
        };
        self.plan.push_expr_ref(value)?;
      }
    }
    Ok(())
  }

  fn bind_default_datum(&mut self, datum: &OwnedDatum, sql_type: SqlType) -> Result<ExprId> {
    let ty = ExprTy {
      sql_type,
      nullable: datum.is_null(),
    };
    let node = match datum {
      OwnedDatum::Null => ExprNode::Null,
      OwnedDatum::Bool(v) => ExprNode::Bool(*v),
      OwnedDatum::Int1(v) => ExprNode::Int1(*v),
      OwnedDatum::Uint1(v) => ExprNode::Uint1(*v),
      OwnedDatum::Int2(v) => ExprNode::Int2(*v),
      OwnedDatum::Uint2(v) => ExprNode::Uint2(*v),
      OwnedDatum::Int4(v) => ExprNode::Int4(*v),
      OwnedDatum::Uint4(v) => ExprNode::Uint4(*v),
      OwnedDatum::Int8(v) => ExprNode::Int8(*v),
      OwnedDatum::Uint8(v) => ExprNode::Uint8(*v),
      OwnedDatum::Int128(v) => ExprNode::Int128((*v).into()),
      OwnedDatum::Uint128(v) => ExprNode::Uint128((*v).into()),
      OwnedDatum::Float4(v) => ExprNode::Float4(*v),
      OwnedDatum::Float8(v) => ExprNode::Float8(*v),
      OwnedDatum::Uuid(v) => ExprNode::Uuid(*v.as_bytes()),
      _ => return self.datum_param_expr(datum.clone(), sql_type),
    };
    self.make_expr(node, ty)
  }

  fn datum_param_expr(&mut self, datum: OwnedDatum, sql_type: SqlType) -> Result<ExprId> {
    let val = match &datum {
      OwnedDatum::Text(text) => BoundValue::Text(text.as_str().to_owned()),
      OwnedDatum::Bytea(raw) => BoundValue::Bytea(raw.as_slice().to_vec()),
      OwnedDatum::Numeric(num) => BoundValue::Numeric(num.to_string()),
      other => BoundValue::Text(format!("{other:?}")),
    };
    let id = self.plan.push_slot(Slot::Literal(val))?;
    self.make_expr(
      ExprNode::Param(id),
      ExprTy {
        sql_type,
        nullable: false,
      },
    )
  }

  fn cast_insert_source(
    &mut self,
    plan: PlanId,
    col_li: &[OutCol],
    table: &TableSnapshot,
    target_col_li: &[ColId],
  ) -> Result<PlanId> {
    let start = self.plan.mark_project_item();
    for (index, (col, &target_id)) in col_li.iter().zip(target_col_li.iter()).enumerate() {
      let target = table
        .col_by_id(target_id)
        .ok_or(Error::Internal("target column vanished"))?
        .pg_type;
      let slot = u32::try_from(index).map_err(|_| Error::Internal("output slot exceeds u32"))?;
      let expr =
        if col.sql_type == SqlType::Unknown && self.constrain_source_param(plan, index, target) {
          self.make_expr(
            ExprNode::Column(slot),
            ExprTy {
              sql_type: target,
              nullable: col.nullable,
            },
          )?
        } else if col.sql_type == SqlType::Text && target != SqlType::AnyArray {
          let mut source_li = Vec::new();
          self.collect_source_item(plan, index, &mut source_li);
          let expr = self.make_expr(
            ExprNode::Column(slot),
            ExprTy {
              sql_type: col.sql_type,
              nullable: col.nullable,
            },
          )?;
          if !source_li.is_empty() && source_li.iter().all(|&id| self.is_text_literal_or_null(id)) {
            self.cast_expr(expr, target, CastContext::Explicit)?
          } else {
            self.cast_dml_value(expr, target)?
          }
        } else {
          let expr = self.make_expr(
            ExprNode::Column(slot),
            ExprTy {
              sql_type: col.sql_type,
              nullable: col.nullable,
            },
          )?;
          self.cast_dml_value(expr, target)?
        };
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

  fn constrain_source_param(&mut self, plan: PlanId, index: usize, target: SqlType) -> bool {
    let mut source_li = Vec::new();
    self.collect_source_item(plan, index, &mut source_li);
    let mut constrained = false;
    for source in source_li {
      let Some(ExprNode::Param(slot)) = self.plan.expr_node_li.get(source.index()).cloned() else {
        continue;
      };
      let Some(Slot::Param(param)) = self.plan.slot_li.get(slot as usize).cloned() else {
        continue;
      };
      self.constrain_param(param, target);
      if let Some(ty) = self.plan.expr_ty_li.get_mut(source.index()) {
        ty.sql_type = target;
      }
      constrained = true;
    }
    constrained
  }

  fn collect_source_item(&self, plan: PlanId, index: usize, out: &mut Vec<ExprId>) {
    let Some(node) = self.plan.node_li.get(plan.index()) else {
      return;
    };
    match node {
      PlanNode::Project { item_li, .. } => {
        let Some(offset) = u32::try_from(index).ok() else {
          return;
        };
        let Some(item) = item_li.start.checked_add(offset) else {
          return;
        };
        if item < item_li.end
          && let Some(project) = self.plan.project_item_li.get(item as usize)
        {
          out.push(project.expr);
        }
      }
      PlanNode::Values(values) => {
        let col_len = values.col_len as usize;
        if col_len == 0 || index >= col_len {
          return;
        }
        let start = values.item_li.start as usize;
        let end = values.item_li.end as usize;
        let mut row_start = start;
        while row_start.saturating_add(index) < end {
          if let Some(&expr) = self.plan.expr_ref_li.get(row_start + index) {
            out.push(expr);
          }
          row_start = row_start.saturating_add(col_len);
        }
      }
      PlanNode::Sort { input, .. }
      | PlanNode::Limit { input, .. }
      | PlanNode::Distinct { input, .. } => self.collect_source_item(*input, index, out),
      PlanNode::SetOp { left, right, .. } => {
        self.collect_source_item(*left, index, out);
        self.collect_source_item(*right, index, out);
      }
      _ => {}
    }
  }

  /// Injects one validation scan per declared foreign key.
  fn collect_fk_scan(&mut self, table: &TableSnapshot) -> Result<Range<u32>> {
    let start = self.plan.mark_fk_scan();
    for fk in &table.fk_li {
      let ref_name = fk.ref_table.as_str();
      let mut part_li = Vec::new();
      if let Some(schema) = &fk.ref_schema {
        part_li.push(schema.as_str());
      }
      part_li.push(ref_name);
      let relation = self.resolve_relation(&part_li)?;
      let ResolvedRelation::Table(ref_table) = self.relation_of(&relation)? else {
        return Err(Error::Unsupported("foreign key target is not a base table"));
      };
      let col_start = self.plan.mark_col_ref();
      for col_id in &fk.col_li {
        self.plan.push_col_ref(*col_id)?;
      }
      let col_li = self.plan.col_range_tail(col_start)?;
      self.plan.push_fk_scan(FkScan {
        table_id: ref_table.meta.table_id,
        scope_id: ref_table.meta.scope_id,
        col_li,
      })?;
    }
    self.plan.fk_range_tail(start)
  }

  fn node_scope(table: &TableSnapshot) -> Option<ScopeId> {
    table.meta.scope_id
  }

  fn push_target_source(&mut self, table: &TableSnapshot) {
    self.plan.push_source(SourceRef {
      table_id: table.meta.table_id,
      schema_sig: table.meta.table_version,
      scope_id: table.meta.scope_id,
    });
  }

  pub(crate) fn bind_insert(
    &mut self,
    arena: &AstArena<'_>,
    insert: &InsertStmt<'_>,
  ) -> Result<(PlanId, Vec<OutCol>)> {
    let pushed = self.bind_with_clause(arena, insert.with.as_ref())?;
    let table = self.resolve_dml_table(arena, insert.relation)?;
    let alias = insert
      .alias
      .as_ref()
      .map(|alias| String::from(alias.name.as_str()))
      .unwrap_or_else(|| String::from(table.meta.name.as_str()));
    let target_col_li = self.insert_target_col_li(arena, insert, table)?;
    let target_bound_li = Self::table_col_li(table);
    self.push_target_source(table);
    let mut source_plan = None;
    let mut row_len = u32::try_from(target_col_li.len()).unwrap_or(u32::MAX);
    let source_start = self.plan.mark_expr_ref();
    match &insert.source {
      InsertSource::Values(row_li) => {
        self.bind_value_row_source(arena, *row_li, table, &target_col_li)?;
      }
      InsertSource::Query(stmt_id) => {
        let out = self.bind_query_stmt(arena, *stmt_id)?;
        if out.col_li.len() != target_col_li.len() {
          return Err(Error::ColumnCount {
            expected: target_col_li.len(),
            found: out.col_li.len(),
          });
        }
        row_len = u32::try_from(out.col_li.len()).unwrap_or(u32::MAX);
        source_plan =
          Some(self.cast_insert_source(out.plan, &out.col_li, table, &target_col_li)?);
      }
      InsertSource::DefaultValues => {
        row_len = 0;
      }
    }
    let source_li = self.plan.range_tail(source_start)?;
    let check = self.rls_check_pred(table, &target_bound_li, PolicyCommand::Insert)?;
    let fk_li = self.collect_fk_scan(table)?;
    let relation_li = vec![Self::target_relation(table, &alias)];
    let deny_excluded = insert.on_conflict.is_some()
      && !relation_li.iter().any(|relation| {
        relation.alias.eq_ignore_ascii_case("excluded")
          || relation
            .table_name
            .as_deref()
            .is_some_and(|name| name.eq_ignore_ascii_case("excluded"))
      });
    let returning = self.bind_returning(
      arena,
      insert.returning_li,
      ReturningScope {
        col_li: &target_bound_li,
        relation_li,
        target_len: target_bound_li.len(),
        deny_excluded,
      },
      insert.returning.as_ref(),
      // PostgreSQL 18 exposes `OLD`/`NEW` in the RETURNING clause of an
      // upsert; plain inserts keep the older restriction.
      insert.on_conflict.is_some(),
    )?;
    let supplied_col_li: &[ColId] = if matches!(&insert.source, InsertSource::DefaultValues) {
      &[]
    } else {
      &target_col_li
    };
    let (on_conflict, deferred_auto_id_li) = self.bind_on_conflict(
      arena,
      insert.on_conflict.as_ref(),
      table,
      &alias,
      supplied_col_li,
    )?;
    // PostgreSQL 19 only allows `ON CONFLICT ... DO SELECT` when the command
    // returns the conflicting rows.
    if on_conflict
      .as_ref()
      .is_some_and(|plan| matches!(plan.action, ConflictAction::Select { .. }))
      && returning.range.start == returning.range.end
    {
      return Err(Error::OnConflictSelectWithoutReturning);
    }
    let col_start = self.plan.mark_col_ref();
    for col_id in &target_col_li {
      self.plan.push_col_ref(*col_id)?;
    }
    let target_col_range = self.plan.col_range_tail(col_start)?;
    let plan = self.make_node(PlanNode::Insert(Box::new(InsertNode {
      table_id: table.meta.table_id,
      schema_sig: table.meta.table_version,
      scope_id: Self::node_scope(table),
      col_li: target_col_range,
      source_plan,
      source_li,
      row_len,
      check,
      returning_li: returning.range,
      returning_old_new: returning.old_new,
      deferred_auto_id_li,
      on_conflict,
      fk_li,
    })))?;
    if pushed {
      self.cte_level_li.pop();
    }
    Ok((plan, returning.col_li))
  }

  fn bind_returning(
    &mut self,
    arena: &AstArena<'_>,
    returning_li: NodeList,
    mut scope_in: ReturningScope<'_>,
    returning: Option<&Returning<'_>>,
    allow_old_new: bool,
  ) -> Result<ReturningOut> {
    let empty = returning_li.is_empty();
    let old_ident = returning.and_then(|item| item.old_alias.as_ref());
    let new_ident = returning.and_then(|item| item.new_alias.as_ref());
    let old_alias = old_ident.map_or("old", |ident| ident.as_str());
    let new_alias = new_ident.map_or("new", |ident| ident.as_str());
    if !empty {
      for (alias, explicit) in [
        (old_alias, old_ident.is_some()),
        (new_alias, new_ident.is_some()),
      ] {
        if explicit
          && scope_in.relation_li.iter().any(|relation| {
            relation.alias == alias || relation.table_name.as_deref() == Some(alias)
          })
        {
          return Err(Error::DuplicateAlias {
            name: String::from(alias),
          });
        }
      }
    }
    let alias_len = u32::try_from(scope_in.target_len).unwrap_or(u32::MAX);
    // `RETURNING WITH (OLD AS ..., NEW AS ...)` keeps the pre-statement row in
    // the first slot block and the post-statement row in the second.
    // PostgreSQL 18 also exposes the implicit `old` and `new` aliases on every
    // DML `RETURNING`, which River uses to detect unique conflicts.
    let with_old_new = !empty && (returning.is_some() || allow_old_new);
    if with_old_new && scope_in.col_li.len() != scope_in.target_len {
      return Err(Error::Unsupported(
        "RETURNING WITH (OLD, NEW) together with FROM or USING columns",
      ));
    }
    let mut scope_col_li = scope_in.col_li.to_vec();
    let new_start = if with_old_new {
      // Unqualified names and `*` follow PostgreSQL's NEW side; the OLD block
      // stays reachable only through its alias.
      for col in &mut scope_col_li {
        col.hidden = true;
      }
      let mut new_col_li = scope_col_li.clone();
      for col in &mut new_col_li {
        col.slot = col.slot.saturating_add(alias_len);
        col.hidden = false;
      }
      scope_col_li.extend(new_col_li);
      // The table's own alias addresses the post-statement row; `old` is only
      // reachable through the pseudo-relation below.
      for relation in &mut scope_in.relation_li {
        relation.col_start = relation.col_start.saturating_add(alias_len);
      }
      alias_len
    } else {
      0
    };
    self.push_scope(Scope {
      col_li: scope_col_li,
      relation_li: scope_in.relation_li,
      query_level: self.query_level,
    });
    if !empty && let Some(scope) = self.scope_li.last_mut() {
      // The pseudo-relations only exist when `RETURNING WITH (...)` was
      // present; an implicit `old`/`new` would expose the sole row block under
      // the wrong side of the statement. A side without an `AS` keeps its
      // default name once the clause itself is present.
      for (alias, start) in [(old_alias, 0), (new_alias, new_start)] {
        if !with_old_new {
          continue;
        }
        // PostgreSQL keeps a real relation visible and skips the default
        // pseudo-alias when its name is already taken.
        if scope
          .relation_li
          .iter()
          .any(|relation| relation.alias == alias || relation.table_name.as_deref() == Some(alias))
        {
          continue;
        }
        scope.relation_li.push(RelationBinding {
          alias: String::from(alias),
          table_name: Some(String::from(alias)),
          col_start: start,
          col_len: alias_len,
          table_id: None,
        });
      }
    }
    let saved = self.deny_excluded;
    self.deny_excluded = scope_in.deny_excluded;
    let bound = self.bind_target_li(arena, returning_li);
    self.deny_excluded = saved;
    let (item_li, out_col_li, ..) = bound?;
    // `RETURNING` items are evaluated by the DML executor from
    // [`PlanRef::expr_ref_li`], so the node stores an expression range rather
    // than the projection range used by a `SELECT` target list.
    let start = self.plan.mark_expr_ref();
    for item in item_li {
      self.plan.push_expr_ref(item.expr)?;
    }
    let range = self.plan.range_tail(start)?;
    self.pop_scope()?;
    let old_new = (!empty).then(|| ReturningOldNew {
      old_alias: old_alias.into(),
      new_alias: new_alias.into(),
      explicit: with_old_new,
    });
    Ok(ReturningOut {
      range,
      col_li: out_col_li,
      old_new,
    })
  }

  fn bind_on_conflict(
    &mut self,
    arena: &AstArena<'_>,
    on_conflict: Option<&OnConflict>,
    table: &TableSnapshot,
    alias: &str,
    insert_col_li: &[ColId],
  ) -> Result<ConflictOut> {
    let Some(on_conflict) = on_conflict else {
      return Ok((None, Vec::new()));
    };
    let action_name = match &on_conflict.action {
      AstConflictAction::Update { .. } => "UPDATE",
      AstConflictAction::Select { .. } => "SELECT",
      AstConflictAction::Nothing => "NOTHING",
    };
    let mut target_col_attr_li: Vec<(String, String, String)> = Vec::new();
    let mut target_expr_li = Vec::new();
    let mut constraint_col_li = None;
    let mut has_expr = false;
    match &on_conflict.target {
      ConflictTarget::Column(list) => {
        for &node_id in arena.list_slice(*list) {
          match arena.node(node_id) {
            Node::Expr(Expr::ColumnRef { field_li, .. }) => {
              if let Some(name) = name_text(arena, *field_li).last() {
                target_col_attr_li.push((String::from(*name), String::new(), String::new()));
              }
            }
            Node::Expr(Expr::Collate { expr, .. }) => {
              let coll = match arena.node(node_id) {
                Node::Expr(Expr::Collate { collation, .. }) => {
                  let direct = name_text(arena, *collation)
                    .last()
                    .map(|s| s.to_ascii_lowercase())
                    .unwrap_or_default();
                  if direct.is_empty() {
                    expr_collation(arena, *expr)
                  } else {
                    direct
                  }
                }
                _ => String::new(),
              };
              if let Some(name) = plain_col_name(arena, *expr) {
                target_col_attr_li.push((String::from(name), coll, String::new()));
              } else {
                has_expr = true;
                target_expr_li.push(format!(
                  "{}\x1f{coll}\x1f",
                  canonical_index_expr(arena, *expr)
                ));
              }
            }
            Node::Expr(expr) => {
              has_expr = true;
              target_expr_li.push(format!("{}\x1f\x1f", canonical_expr_node(arena, expr)));
            }
            Node::Ident(ident) => {
              target_col_attr_li.push((String::from(ident.as_str()), String::new(), String::new()));
            }
            Node::IndexElem(element) => {
              if element.dir != SortDir::Default {
                return Err(Error::OnConflictOrderNotAllowed);
              }
              if element.nulls != NullOrder::Default {
                return Err(Error::OnConflictNullsNotAllowed);
              }
              let (coll, opclass) = index_elem_attr(arena, element);
              if let Some(name) = plain_col_name(arena, element.expr) {
                target_col_attr_li.push((String::from(name), coll, opclass));
              } else {
                has_expr = true;
                target_expr_li.push(canonical_index_elem(arena, element));
              }
            }
            _ => {}
          }
        }
      }
      ConflictTarget::Constraint(list) => {
        let name = name_text(arena, *list).last().copied().unwrap_or_default();
        let constraint = table
          .meta
          .constraint_li
          .iter()
          .find(|item| item.name.as_str() == name)
          .ok_or_else(|| Error::ConstraintNotFound {
            name: String::from(name),
            table: String::from(table.meta.name.as_str()),
          })?;
        if constraint.kind == ConstraintKind::Exclusion
          && matches!(
            &on_conflict.action,
            AstConflictAction::Update { .. } | AstConflictAction::Select { .. }
          )
        {
          return Err(Error::OnConflictExclusion {
            action: action_name,
          });
        }
        if !matches!(
          constraint.kind,
          ConstraintKind::PrimaryKey | ConstraintKind::Unique | ConstraintKind::Exclusion
        ) {
          return Err(Error::OnConflictNoMatchingConstraint);
        }
        constraint_col_li = Some(constraint.col_li.clone());
      }
      ConflictTarget::None => {
        if matches!(
          &on_conflict.action,
          AstConflictAction::Update { .. } | AstConflictAction::Select { .. }
        ) {
          return Err(Error::OnConflictMissingArbiter {
            action: action_name,
          });
        }
      }
    }
    let mut resolved_attr_li = Vec::with_capacity(target_col_attr_li.len());
    let mut target_index_li = if let Some(col_li) = constraint_col_li {
      col_li
    } else {
      let mut col_li = Vec::with_capacity(target_col_attr_li.len());
      for (name, coll, opclass) in target_col_attr_li {
        let col = table
          .col_by_name(&name)
          .ok_or_else(|| Error::UndefinedColumn { name })?;
        col_li.push(col.col_id);
        resolved_attr_li.push((col.col_id, coll, opclass));
      }
      col_li
    };
    let has_target = !matches!(on_conflict.target, ConflictTarget::None);
    let arbiter_pred_li = on_conflict
      .where_clause
      .map(|expr| canonical_pred_conjunct_li(arena, expr))
      .unwrap_or_default();
    if has_target {
      self.check_arbiter(
        table,
        &ArbiterSpec {
          target_col_li: &target_index_li,
          target_attr_li: &resolved_attr_li,
          target_expr_li: &target_expr_li,
          has_expr,
          arbiter_pred_li: &arbiter_pred_li,
          action: action_name,
        },
      )?;
    }
    for col_id in &target_index_li {
      if table.col_by_id(*col_id).is_none() {
        return Err(Error::Internal("arbiter column vanished"));
      }
    }
    // PostgreSQL's inference allows repeated arbiter columns; plan keys stay
    // deduplicated while the deparsed target keeps the user's spelling.
    target_index_li.sort_unstable();
    target_index_li.dedup();
    let target_start = self.plan.mark_col_ref();
    for col_id in &target_index_li {
      self.plan.push_col_ref(*col_id)?;
    }
    let target_li = self.plan.col_range_tail(target_start)?;
    let deferred_auto_id_li = if !has_target {
      Vec::new()
    } else {
      table
        .auto_id_col_li
        .iter()
        .filter(|col_id| !insert_col_li.contains(col_id) && !target_index_li.contains(col_id))
        .map(|col_id| DeferredAutoIdCol { col_id: *col_id })
        .collect()
    };
    let target_bound_li = Self::table_col_li(table);
    let col_len = u32::try_from(target_bound_li.len()).unwrap_or(u32::MAX);
    let mut excluded_li = target_bound_li.clone();
    for col in &mut excluded_li {
      col.slot = col.slot.saturating_add(col_len);
      // PostgreSQL resolves unqualified `ON CONFLICT` references against the
      // target row; `excluded` is only reachable through its qualifier.
      col.hidden = true;
    }
    let mut scope_col_li = target_bound_li;
    scope_col_li.extend(excluded_li);
    let relation_li = vec![
      Self::target_relation(table, alias),
      RelationBinding {
        alias: String::from("excluded"),
        table_name: Some(String::from("excluded")),
        col_start: col_len,
        col_len,
        table_id: None,
      },
    ];
    self.push_scope(Scope {
      col_li: scope_col_li,
      relation_li,
      query_level: self.query_level,
    });
    let where_clause = match on_conflict.where_clause {
      Some(expr) => {
        let pred = self.bind_expr(arena, expr)?;
        Some(self.coerce_bool(pred)?)
      }
      None => None,
    };
    let action = match &on_conflict.action {
      AstConflictAction::Nothing => ConflictAction::Nothing,
      AstConflictAction::Update {
        set_li,
        where_clause,
      } => {
        let start = self.plan.mark_assignment();
        for &node_id in arena.list_slice(*set_li) {
          let Node::Assign(assign) = arena.node(node_id) else {
            continue;
          };
          self.bind_assignment(arena, assign, table)?;
        }
        let set_li = self.plan.assignment_range_tail(start)?;
        let where_clause = match where_clause {
          Some(expr) => {
            let pred = self.bind_expr(arena, *expr)?;
            Some(self.coerce_bool(pred)?)
          }
          None => None,
        };
        ConflictAction::Update {
          set_li,
          where_clause,
        }
      }
      AstConflictAction::Select {
        lock_mode,
        where_clause,
      } => {
        let where_clause = match where_clause {
          Some(expr) => {
            let pred = self.bind_expr(arena, *expr)?;
            Some(self.coerce_bool(pred)?)
          }
          None => None,
        };
        ConflictAction::Select {
          lock_mode: *lock_mode,
          where_clause,
        }
      }
    };
    let (using_filter, check) = match action {
      ConflictAction::Update { .. } => (
        self.rls_using_pred(table, &Self::table_col_li(table), PolicyCommand::Update)?,
        self.rls_check_pred(table, &Self::table_col_li(table), PolicyCommand::Update)?,
      ),
      ConflictAction::Select { .. } => (
        self.rls_using_pred(table, &Self::table_col_li(table), PolicyCommand::Select)?,
        None,
      ),
      ConflictAction::Nothing => (None, None),
    };
    let required_priv = conflict_priv(&action);
    self.pop_scope()?;
    Ok((
      Some(OnConflictPlan {
        target_li,
        where_clause,
        using_filter,
        check,
        action,
        required_priv,
      }),
      deferred_auto_id_li,
    ))
  }

  /// Rejects an arbiter that no unique or exclusion object can enforce.
  fn check_arbiter(&self, table: &TableSnapshot, spec: &ArbiterSpec<'_>) -> Result<()> {
    let ArbiterSpec {
      target_col_li,
      target_attr_li,
      target_expr_li,
      has_expr,
      arbiter_pred_li,
      action,
    } = spec;
    let has_expr = *has_expr;
    let has_custom_attr = target_attr_li
      .iter()
      .any(|(_, coll, opclass)| !coll.is_empty() || !opclass.is_empty());
    let action = *action;
    let mut target_li = target_col_li.to_vec();
    target_li.sort_unstable();
    target_li.dedup();
    let arb_elem_li: Vec<(&str, &str, &str)> =
      target_expr_li.iter().map(|s| split_elem(s)).collect();
    let mut found = false;
    // A plain column arbiter can never infer an expression index, and bare
    // table constraints never carry an explicit custom collation or operator class.
    if !has_expr && !has_custom_attr {
      for constraint in &table.meta.constraint_li {
        if !matches!(
          constraint.kind,
          ConstraintKind::PrimaryKey | ConstraintKind::Unique | ConstraintKind::Exclusion
        ) {
          continue;
        }
        if !same_col_li(&constraint.col_li, &target_li) {
          continue;
        }
        if constraint.kind == ConstraintKind::Exclusion {
          if action != "NOTHING" {
            return Err(Error::OnConflictExclusion { action });
          }
          found = true;
          continue;
        }
        found = true;
      }
    }
    for index in &table.meta.index_li {
      if !index.unique || !index.state.is_public() {
        continue;
      }
      if let Some(pred_bytes) = &index.pred_raw {
        if arbiter_pred_li.is_empty() {
          continue;
        }
        let pred_sql = format!("SELECT 1 WHERE {}", String::from_utf8_lossy(pred_bytes));
        let Ok(parsed) = parse(&pred_sql) else {
          continue;
        };
        let Some(&stmt_id) = parsed.stmt_li.first() else {
          continue;
        };
        let Stmt::Select(sel) = parsed.arena.stmt(stmt_id) else {
          continue;
        };
        let Node::SetExpr(SetExpr::Select(core)) = parsed.arena.node(sel.body) else {
          continue;
        };
        let Some(pred_expr) = core.where_clause else {
          continue;
        };
        let idx_conjunct_li = canonical_pred_conjunct_li(&parsed.arena, pred_expr);
        if idx_conjunct_li.is_empty()
          || !idx_conjunct_li
            .iter()
            .all(|conj| arbiter_pred_li.contains(conj))
        {
          continue;
        }
      }
      if !has_expr && index.expr_raw.is_some() {
        continue;
      }
      if has_expr && index.expr_raw.is_none() {
        continue;
      }
      if has_expr && let Some(raw) = &index.expr_raw {
        let Ok(raw_str) = from_utf8(raw) else {
          continue;
        };
        let idx_elem_li: Vec<(&str, &str, &str)> = raw_str.split('\0').map(split_elem).collect();
        let all_idx_matched = idx_elem_li
          .iter()
          .all(|idx_e| arb_elem_li.iter().any(|arb_e| elem_matches(*idx_e, *arb_e)));
        let all_arb_matched = arb_elem_li
          .iter()
          .all(|arb_e| idx_elem_li.iter().any(|idx_e| elem_matches(*idx_e, *arb_e)));
        if !all_idx_matched || !all_arb_matched {
          continue;
        }
      }
      let attr_match = target_attr_li
        .iter()
        .all(|(arb_col, arb_coll, arb_opclass)| {
          if arb_coll.is_empty() && arb_opclass.is_empty() {
            return true;
          }
          index.key_col_li.iter().enumerate().any(|(pos, col_id)| {
            if *col_id != *arb_col {
              return false;
            }
            let (idx_coll, idx_opclass) = index.key_attr_li.get(pos).map_or(("", ""), |attr| {
              (attr.collation.as_str(), attr.opclass.as_str())
            });
            (arb_coll.is_empty() || idx_coll == arb_coll.as_str())
              && (arb_opclass.is_empty() || idx_opclass == arb_opclass.as_str())
          })
        });
      if attr_match && same_col_li(&index.key_col_li, &target_li) {
        found = true;
      }
    }
    if found {
      Ok(())
    } else {
      Err(Error::OnConflictNoMatchingConstraint)
    }
  }

  fn is_text_literal_or_null(&self, expr: ExprId) -> bool {
    let Some(node) = self.plan.expr_node_li.get(expr.index()) else {
      return false;
    };
    match node {
      ExprNode::Null => true,
      ExprNode::Param(slot) => matches!(
        self.plan.slot_li.get(*slot as usize),
        Some(Slot::Literal(BoundValue::Text(_)))
      ),
      ExprNode::Cast {
        arg,
        to: SqlType::Text,
      } => self.is_text_literal_or_null(*arg),
      _ => false,
    }
  }

  fn cast_dml_value(&mut self, value: ExprId, target: SqlType) -> Result<ExprId> {
    let from_ty = self.ty_of(value).sql_type;
    if target == SqlType::AnyArray
      && self.param_of(value).is_none()
      && matches!(from_ty, SqlType::Unknown | SqlType::Text)
    {
      // Array text literals are parsed against `col.elem_type` during DML row coercion.
      return self.cast_expr(value, SqlType::Text, CastContext::Assignment);
    }
    if from_ty == SqlType::Text
      && target != SqlType::AnyArray
      && self.is_text_literal_or_null(value)
    {
      return self.cast_expr(value, target, CastContext::Explicit);
    }
    self.cast_expr(value, target, CastContext::Assignment)
  }

  fn bind_assignment(
    &mut self,
    arena: &AstArena<'_>,
    assign: &Assign,
    table: &TableSnapshot,
  ) -> Result<()> {
    let name = assignment_target_name(arena, assign.target)?;
    let col = table
      .col_by_name(&name)
      .ok_or_else(|| Error::UndefinedColumn { name: name.clone() })?;
    let value = self.bind_expr(arena, assign.value)?;
    let value = self.cast_dml_value(value, col.pg_type)?;
    self.plan.push_assignment(Assignment {
      col_id: col.col_id,
      value,
    })?;
    Ok(())
  }

  fn combine_scope(
    target_col_li: Vec<BoundColumn>,
    target_relation: RelationBinding,
    from: Option<super::FromOut>,
  ) -> CombinedScope {
    let mut col_li = target_col_li;
    let mut relation_li = vec![target_relation];
    let mut plan_li = Vec::new();
    if let Some(from) = from {
      let offset = u32::try_from(col_li.len()).unwrap_or(u32::MAX);
      let mut from_col_li = from.col_li;
      for col in &mut from_col_li {
        col.slot = col.slot.saturating_add(offset);
      }
      for relation in from.relation_li {
        let mut relation = relation;
        relation.col_start = relation.col_start.saturating_add(offset);
        relation_li.push(relation);
      }
      col_li.extend(from_col_li);
      plan_li.push(from.plan);
    }
    (col_li, relation_li, plan_li)
  }

  pub(crate) fn bind_update(
    &mut self,
    arena: &AstArena<'_>,
    update: &UpdateStmt<'_>,
  ) -> Result<(PlanId, Vec<OutCol>)> {
    let pushed = self.bind_with_clause(arena, update.with.as_ref())?;
    let table = self.resolve_dml_table(arena, update.relation)?;
    let alias = update
      .alias
      .as_ref()
      .map(|alias| String::from(alias.name.as_str()))
      .unwrap_or_else(|| String::from(table.meta.name.as_str()));
    let target_bound_li = Self::table_col_li(table);
    let from = if update.from_li.is_empty() {
      None
    } else {
      Some(self.bind_from_li(arena, update.from_li)?)
    };
    let target_relation = Self::target_relation(table, &alias);
    let (col_li, relation_li, from_plan_li) =
      Self::combine_scope(target_bound_li.clone(), target_relation, from);
    self.push_target_source(table);
    let from_start = self.plan.mark_plan_ref();
    for plan in from_plan_li {
      self.plan.push_plan_ref(plan)?;
    }
    let from_plan_li = self.plan.plan_range_tail(from_start)?;
    self.push_scope(Scope {
      col_li: col_li.clone(),
      relation_li: relation_li.clone(),
      query_level: self.query_level,
    });
    let mut filter = match update.where_clause {
      Some(expr) => {
        let pred = self.bind_expr(arena, expr)?;
        Some(self.coerce_bool(pred)?)
      }
      None => None,
    };
    if let Some(pred) = self.rls_using_pred(table, &target_bound_li, PolicyCommand::Update)? {
      filter = Some(self.combine_and(filter, pred)?);
    }
    // UPDATE reads every candidate row, so the SELECT policy also applies.
    if let Some(pred) = self.rls_using_pred(table, &target_bound_li, PolicyCommand::Select)? {
      filter = Some(self.combine_and(filter, pred)?);
    }
    let start = self.plan.mark_assignment();
    for &node_id in arena.list_slice(update.set_li) {
      let Node::Assign(assign) = arena.node(node_id) else {
        continue;
      };
      self.bind_assignment(arena, assign, table)?;
    }
    let assignment_li = self.plan.assignment_range_tail(start)?;
    let check = self.rls_check_pred(table, &target_bound_li, PolicyCommand::Update)?;
    self.pop_scope()?;
    let fk_li = self.collect_fk_scan(table)?;
    let returning = self.bind_returning(
      arena,
      update.returning_li,
      ReturningScope {
        col_li: &col_li,
        relation_li,
        target_len: target_bound_li.len(),
        deny_excluded: false,
      },
      update.returning.as_ref(),
      false,
    )?;
    let plan = self.make_node(PlanNode::Update(Box::new(UpdateNode {
      table_id: table.meta.table_id,
      schema_sig: table.meta.table_version,
      scope_id: Self::node_scope(table),
      assignment_li,
      from_plan_li,
      filter,
      check,
      returning_li: returning.range,
      returning_old_new: returning.old_new,
      fk_li,
    })))?;
    if pushed {
      self.cte_level_li.pop();
    }
    Ok((plan, returning.col_li))
  }

  pub(crate) fn bind_delete(
    &mut self,
    arena: &AstArena<'_>,
    delete: &DeleteStmt<'_>,
  ) -> Result<(PlanId, Vec<OutCol>)> {
    let pushed = self.bind_with_clause(arena, delete.with.as_ref())?;
    let table = self.resolve_dml_table(arena, delete.relation)?;
    let alias = delete
      .alias
      .as_ref()
      .map(|alias| String::from(alias.name.as_str()))
      .unwrap_or_else(|| String::from(table.meta.name.as_str()));
    let target_bound_li = Self::table_col_li(table);
    let using = if delete.using_li.is_empty() {
      None
    } else {
      Some(self.bind_from_li(arena, delete.using_li)?)
    };
    let target_relation = Self::target_relation(table, &alias);
    let (col_li, relation_li, using_plan_li) =
      Self::combine_scope(target_bound_li.clone(), target_relation, using);
    self.push_target_source(table);
    let using_start = self.plan.mark_plan_ref();
    for plan in using_plan_li {
      self.plan.push_plan_ref(plan)?;
    }
    let using_plan_li = self.plan.plan_range_tail(using_start)?;
    self.push_scope(Scope {
      col_li: col_li.clone(),
      relation_li: relation_li.clone(),
      query_level: self.query_level,
    });
    let mut filter = match delete.where_clause {
      Some(expr) => {
        let pred = self.bind_expr(arena, expr)?;
        Some(self.coerce_bool(pred)?)
      }
      None => None,
    };
    if let Some(pred) = self.rls_using_pred(table, &target_bound_li, PolicyCommand::Delete)? {
      filter = Some(self.combine_and(filter, pred)?);
    }
    // DELETE reads every candidate row, so the SELECT policy also applies.
    if let Some(pred) = self.rls_using_pred(table, &target_bound_li, PolicyCommand::Select)? {
      filter = Some(self.combine_and(filter, pred)?);
    }
    self.pop_scope()?;
    let fk_li = self.collect_fk_scan(table)?;
    let returning = self.bind_returning(
      arena,
      delete.returning_li,
      ReturningScope {
        col_li: &col_li,
        relation_li,
        target_len: target_bound_li.len(),
        deny_excluded: false,
      },
      delete.returning.as_ref(),
      false,
    )?;
    let plan = self.make_node(PlanNode::Delete(Box::new(DeleteNode {
      table_id: table.meta.table_id,
      schema_sig: table.meta.table_version,
      scope_id: Self::node_scope(table),
      using_plan_li,
      filter,
      returning_li: returning.range,
      returning_old_new: returning.old_new,
      fk_li,
    })))?;
    if pushed {
      self.cte_level_li.pop();
    }
    Ok((plan, returning.col_li))
  }

  pub(crate) fn bind_merge(
    &mut self,
    arena: &AstArena<'_>,
    merge: &MergeStmt<'_>,
  ) -> Result<(PlanId, Vec<OutCol>)> {
    let pushed = self.bind_with_clause(arena, merge.with.as_ref())?;
    let table = self.resolve_dml_table(arena, merge.target)?;
    let alias = merge
      .target_alias
      .as_ref()
      .map(|alias| String::from(alias.name.as_str()))
      .unwrap_or_else(|| String::from(table.meta.name.as_str()));
    let target_bound_li = Self::table_col_li(table);
    let mut source = match &merge.source {
      MergeSource::Relation(name_li) => self.bind_relation(arena, *name_li)?,
      MergeSource::Item(node_id) => self.bind_from_node(arena, *node_id)?,
      MergeSource::Query(stmt_id) => {
        let out = self.bind_query_stmt(arena, *stmt_id)?;
        let col_li = self.out_to_bound(&out.col_li);
        let col_len = u32::try_from(col_li.len()).unwrap_or(u32::MAX);
        super::FromOut {
          plan: out.plan,
          col_li,
          relation_li: vec![RelationBinding {
            alias: String::from("source"),
            table_name: None,
            col_start: 0,
            col_len,
            table_id: None,
          }],
          lateral: false,
          uses_outer: out.uses_outer,
        }
      }
    };
    self.apply_alias_with(&mut source, merge.source_alias.as_ref(), arena);
    let source_plan = source.plan;
    let (col_li, relation_li, _) = Self::combine_scope(
      target_bound_li.clone(),
      Self::target_relation(table, &alias),
      Some(source),
    );
    self.push_target_source(table);
    self.push_scope(Scope {
      col_li: col_li.clone(),
      relation_li: relation_li.clone(),
      query_level: self.query_level,
    });
    let on = self.bind_expr(arena, merge.on)?;
    let on = self.coerce_bool(on)?;
    // Scan-level RLS visibility for MERGE target rows follows `SELECT` policies;
    // branch-specific `UPDATE`/`DELETE` `USING` checks live on each `MergeWhenPlan`.
    let using_filter = self.rls_using_pred(table, &target_bound_li, PolicyCommand::Select)?;
    let start = self.plan.mark_merge_when();
    for &when_id in arena.list_slice(merge.when_li) {
      let Node::MergeWhen(when) = arena.node(when_id) else {
        continue;
      };
      let condition = match when.condition {
        Some(expr) => {
          let pred = self.bind_expr(arena, expr)?;
          Some(self.coerce_bool(pred)?)
        }
        None => None,
      };
      let action = match &when.action {
        MergeAction::DoNothing => MergeActionPlan::Nothing,
        MergeAction::Delete => MergeActionPlan::Delete,
        MergeAction::Update(set_li) => {
          let assignment_start = self.plan.mark_assignment();
          for &node_id in arena.list_slice(*set_li) {
            let Node::Assign(assign) = arena.node(node_id) else {
              continue;
            };
            self.bind_assignment(arena, assign, table)?;
          }
          MergeActionPlan::Update {
            assignment_li: self.plan.assignment_range_tail(assignment_start)?,
          }
        }
        MergeAction::Insert {
          column_li,
          value_li,
          default_values,
        } => {
          let target_col_li = if column_li.is_empty() {
            table.active_col_li().map(|col| col.col_id).collect()
          } else {
            let mut col_li = Vec::new();
            for name in column_name_text(arena, *column_li) {
              col_li.push(Self::target_col_id(table, name)?);
            }
            col_li
          };
          let col_start = self.plan.mark_col_ref();
          for col_id in &target_col_li {
            self.plan.push_col_ref(*col_id)?;
          }
          let col_range = self.plan.col_range_tail(col_start)?;
          let value_start = self.plan.mark_expr_ref();
          if !default_values {
            let expr_id_li: Vec<ExprAstId> = arena
              .list_slice(*value_li)
              .iter()
              .filter(|id| matches!(arena.node(**id), Node::Expr(_)))
              .map(|id| ExprAstId(id.0))
              .collect();
            if expr_id_li.len() != target_col_li.len() {
              return Err(Error::ColumnCount {
                expected: target_col_li.len(),
                found: expr_id_li.len(),
              });
            }
            for (&value_id, &col_id) in expr_id_li.iter().zip(target_col_li.iter()) {
              let col = table
                .col_by_id(col_id)
                .ok_or(Error::Internal("MERGE target column vanished"))?;
              let value = self.bind_expr(arena, value_id)?;
              let value = self.cast_dml_value(value, col.pg_type)?;
              self.plan.push_expr_ref(value)?;
            }
          }
          let value_range = self.plan.range_tail(value_start)?;
          MergeActionPlan::Insert {
            col_li: col_range,
            value_li: value_range,
          }
        }
      };
      let using_filter = match &when.action {
        MergeAction::Update(_) => {
          self.rls_using_pred(table, &target_bound_li, PolicyCommand::Update)?
        }
        MergeAction::Delete => {
          self.rls_using_pred(table, &target_bound_li, PolicyCommand::Delete)?
        }
        MergeAction::Insert { .. } | MergeAction::DoNothing => None,
      };
      let check = match &when.action {
        MergeAction::Update(_) => {
          self.rls_check_pred(table, &target_bound_li, PolicyCommand::Update)?
        }
        MergeAction::Insert { .. } => {
          self.rls_check_pred(table, &target_bound_li, PolicyCommand::Insert)?
        }
        MergeAction::Delete | MergeAction::DoNothing => None,
      };
      self.plan.push_merge_when(MergeWhenPlan {
        matched: when.matched,
        condition,
        using_filter,
        check,
        action,
      })?;
    }
    let when_li = self.plan.merge_range_tail(start)?;
    self.pop_scope()?;
    let fk_li = self.collect_fk_scan(table)?;
    let returning = self.bind_returning(
      arena,
      merge.returning_li,
      ReturningScope {
        col_li: &col_li,
        relation_li,
        target_len: target_bound_li.len(),
        deny_excluded: false,
      },
      merge.returning.as_ref(),
      false,
    )?;
    let plan = self.make_node(PlanNode::Merge(Box::new(MergeNode {
      table_id: table.meta.table_id,
      schema_sig: table.meta.table_version,
      scope_id: Self::node_scope(table),
      source: source_plan,
      on,
      using_filter,
      when_li,
      returning_li: returning.range,
      returning_old_new: returning.old_new,
      fk_li,
    })))?;
    if pushed {
      self.cte_level_li.pop();
    }
    Ok((plan, returning.col_li))
  }

  pub(crate) fn bind_copy(
    &mut self,
    arena: &AstArena<'_>,
    copy: &CopyStmt,
  ) -> Result<(PlanId, Vec<OutCol>)> {
    let mut table_id = None;
    let mut schema_sig = 0;
    let mut scope_id = None;
    let mut col_range = 0..0;
    if let Some(name_li) = copy.relation {
      let part_li = name_text(arena, name_li);
      let relation = self.resolve_relation(&part_li)?;
      match self.relation_of(&relation)? {
        ResolvedRelation::Table(table) => {
          if self.role_subject_to_rls(table) {
            return Err(Error::Unsupported(
              "COPY of a table protected by row-level security",
            ));
          }
          table_id = Some(table.meta.table_id);
          schema_sig = table.meta.table_version;
          scope_id = table.meta.scope_id;
          self.push_target_source(table);
          let col_start = self.plan.mark_col_ref();
          if copy.column_li.is_empty() {
            for col in table.active_col_li() {
              self.plan.push_col_ref(col.col_id)?;
            }
          } else {
            for name in column_name_text(arena, copy.column_li) {
              self.plan.push_col_ref(Self::target_col_id(table, name)?)?;
            }
          }
          col_range = self.plan.col_range_tail(col_start)?;
        }
        ResolvedRelation::Virtual(table) => {
          return Err(Error::InsufficientPrivilege {
            relation: table.meta.name.clone(),
            reason: "COPY may not target a system or billing view",
          });
        }
        ResolvedRelation::View(_) => {
          return Err(Error::Unsupported("COPY of a non-table relation"));
        }
      }
    }
    let query = match copy.query {
      Some(stmt_id) => Some(self.bind_query_stmt(arena, stmt_id)?.plan),
      None => None,
    };
    let plan = self.make_node(PlanNode::Copy(CopyNode {
      table_id,
      schema_sig,
      scope_id,
      col_li: col_range,
      query,
      from_stdin: matches!(copy.direction, CopyDirection::From),
    }))?;
    Ok((plan, Vec::new()))
  }

  fn combine_and(&mut self, left: Option<ExprId>, right: ExprId) -> Result<ExprId> {
    match left {
      Some(left) => self.make_expr(
        ExprNode::And(left, right),
        ExprTy {
          sql_type: SqlType::Bool,
          nullable: true,
        },
      ),
      None => Ok(right),
    }
  }
}

/// Privileges PostgreSQL requires on the target table for a conflict action.
fn conflict_priv(action: &ConflictAction) -> PrivFlag {
  match action {
    ConflictAction::Nothing => PrivFlag::INSERT,
    ConflictAction::Update { .. } => PrivFlag::INSERT
      .union(PrivFlag::SELECT)
      .union(PrivFlag::UPDATE),
    ConflictAction::Select { lock_mode, .. } => {
      let base = PrivFlag::INSERT.union(PrivFlag::SELECT);
      if lock_mode.is_some() {
        base.union(PrivFlag::UPDATE)
      } else {
        base
      }
    }
  }
}

/// Whether `left` and the sorted, deduplicated `right` name the same columns.
fn same_col_li(left: &[ColId], right: &[ColId]) -> bool {
  let mut left = left.to_vec();
  left.sort_unstable();
  left.dedup();
  left == right
}

fn assignment_target_name(arena: &AstArena<'_>, target: ExprAstId) -> Result<String> {
  match arena.expr(target) {
    Expr::ColumnRef { field_li, .. } => name_text(arena, *field_li)
      .last()
      .map(|name| String::from(*name))
      .ok_or_else(|| Error::UndefinedColumn {
        name: String::from("?"),
      }),
    Expr::Field { field, .. } => Ok(String::from(field.as_str())),
    _ => Err(Error::Unsupported("assignment target")),
  }
}
