//! Semantic binder: four-level namespace, query scopes and type inference.

use core::ptr::addr_of;

use anydb_expr::TypeClass;
use anydb_parser::Stmt;
mod ddl;
mod dml;
mod expr;
mod rls;
mod select;
mod sys_func;

use core::ops::Range;

use anydb_base::{DatabaseId, SchemaId, SqlDiag, SqlType, TableId};
use anydb_catalog::ConstraintKind;
use anydb_expr::{CastContext, ExprId, ExprNode, UnaryOp, can_cast, type_class};
use anydb_parser::{Alias, AstArena, Expr, Node, NodeList, StmtId};
use anydb_plan::{
  BindContext, Error, Result, RoleContext,
  catalog::{CatalogView, TableSnapshot, ViewMeta},
  ir::{BoundValue, ExprTy, OutputCol, ParamInfo, PlanId, PlanIr, PlanNode, Slot, StmtKind},
};
use anydb_sql_dialect::PgDialect;
use anydb_sysview::{
  INFORMATION_SCHEMA, INFORMATION_SCHEMA_ID, PG_CATALOG, PG_CATALOG_SCHEMA_ID, is_system_schema,
  virtual_relation,
};
pub use dml::{canonical_index_elem, canonical_index_expr, encode_index_expr_raw, index_elem_attr};
use hipstr::LocalHipStr;
use ihash::{HashMap, HashMapExt};
pub use sys_func::is_sys_func_name;

/// One visible column of a query scope.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct BoundColumn {
  pub name: LocalHipStr<'static>,
  pub sql_type: SqlType,
  pub nullable: bool,
  pub slot: u32,
  /// Hidden from `*` expansion and unqualified lookup (merged `USING` key).
  pub hidden: bool,
  /// Implicit system column such as `tableoid`.
  pub system: bool,
}

/// One relation contributing columns to a scope.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct RelationBinding {
  pub alias: String,
  pub table_name: Option<String>,
  pub col_start: u32,
  pub col_len: u32,
  pub table_id: Option<TableId>,
}

/// One query scope.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Scope {
  pub col_li: Vec<BoundColumn>,
  pub relation_li: Vec<RelationBinding>,
  /// Query nesting level; helper scopes of one query share its level.
  pub query_level: u32,
}

/// Bound `FROM` subtree.
#[derive(Debug, Clone)]
pub(crate) struct FromOut {
  pub plan: PlanId,
  pub col_li: Vec<BoundColumn>,
  pub relation_li: Vec<RelationBinding>,
  /// Whether this subtree is a `LATERAL` source.
  pub lateral: bool,
  /// Whether this subtree reads an enclosing scope.
  pub uses_outer: bool,
}

/// One output column used inside the binder.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct OutCol {
  pub name_id: u32,
  pub sql_type: SqlType,
  pub nullable: bool,
}

/// Bound query statement.
#[derive(Debug, Clone)]
pub(crate) struct QueryOut {
  pub plan: PlanId,
  pub col_li: Vec<OutCol>,
  /// Whether the query reads an enclosing scope.
  pub uses_outer: bool,
}

/// Bound set-expression body.
#[derive(Debug, Clone)]
pub(crate) struct BodyOut {
  pub plan: PlanId,
  pub col_li: Vec<OutCol>,
  pub uses_outer: bool,
}

/// One bound common table expression.
#[derive(Debug, Clone)]
pub(crate) struct CteBinding {
  pub name: String,
  pub plan: PlanId,
  pub col_li: Vec<OutCol>,
}

/// One resolved column reference.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ResolvedColumn {
  pub name: LocalHipStr<'static>,
  pub sql_type: SqlType,
  pub nullable: bool,
  pub slot: u32,
  pub depth: u16,
  pub system: bool,
}

/// A resolved relation of the four-level namespace.
pub(crate) enum ResolvedRelation<'a> {
  /// Base table from the catalog.
  Table(&'a TableSnapshot),
  /// Shared virtual system catalog.
  Virtual(Box<TableSnapshot>),
  /// View metadata.
  View(&'a ViewMeta),
}

/// A catalog relation located by the namespace resolver.
pub(crate) struct RelationRef {
  pub db_id: DatabaseId,
  pub schema_id: SchemaId,
  pub name: String,
}

/// Upper bound on parameter slots, matching PostgreSQL's protocol limit.
const MAX_PARAM: u32 = 65_535;

/// Stack bytes a single binding may consume below its entry frame.
///
/// Recursive binding of expressions, subqueries and set operations grows with
/// the AST rather than the parser's syntactic depth, so a flat statement can
/// still nest thousands of operator nodes. PostgreSQL guards this with
/// `max_stack_depth`; the binder mirrors it with a fixed budget that leaves
/// half of the default 2 MiB session stack for diagnostics and unwinding.
const MAX_BIND_STACK: usize = 1024 * 1024;

/// Semantic binder over one catalog view.
pub struct Binder<'c, C: CatalogView> {
  catalog: &'c C,
  ctx: BindContext<PgDialect>,
  role: RoleContext,
  plan: PlanIr,
  scope_li: Vec<Scope>,
  cte_level_li: Vec<Vec<CteBinding>>,
  agg_scope_li: Vec<Vec<u32>>,
  window_scope_li: Vec<Vec<u32>>,
  param_name: HashMap<String, u32>,
  next_param: u32,
  stmt_kind: StmtKind,
  /// Nesting level of the query currently being bound.
  query_level: u32,
  /// Whether the query currently being bound reads an outer scope.
  uses_outer: bool,
  /// Reject `excluded.*` references, which `RETURNING` may not use.
  deny_excluded: bool,
  /// Approximate address of the caller's stack frame at binder entry.
  stack_base: usize,
}

impl<'c, C: CatalogView> Binder<'c, C> {
  /// Creates a binder pinned to one catalog, database and role.
  pub fn new(catalog: &'c C, ctx: BindContext<PgDialect>, role: RoleContext) -> Self {
    let anchor = 0u8;
    let stack_base = addr_of!(anchor) as usize;
    Self {
      catalog,
      ctx,
      role,
      plan: PlanIr::new(),
      scope_li: Vec::new(),
      cte_level_li: Vec::new(),
      agg_scope_li: Vec::new(),
      window_scope_li: Vec::new(),
      param_name: HashMap::new(),
      next_param: 0,
      stmt_kind: StmtKind::Select,
      query_level: 0,
      uses_outer: false,
      deny_excluded: false,
      stack_base,
    }
  }

  /// Rejects recursion that would exhaust the reserved binder stack budget.
  #[inline]
  fn check_stack(&self) -> Result<()> {
    let anchor = 0u8;
    let here = addr_of!(anchor) as usize;
    if self.stack_base.abs_diff(here) > MAX_BIND_STACK {
      return Err(Error::StackDepthExceeded);
    }
    Ok(())
  }

  /// Binds one statement and returns the owned flat plan.
  pub fn bind(mut self, arena: &AstArena<'_>, stmt: StmtId) -> Result<PlanIr> {
    let node = arena.stmt(stmt);
    let (root, col_li) = match node {
      Stmt::Select(select) => {
        self.stmt_kind = StmtKind::Select;
        let out = self.bind_select_stmt(arena, select)?;
        (out.plan, out.col_li)
      }
      Stmt::Insert(insert) => {
        self.stmt_kind = StmtKind::Insert;
        self.bind_insert(arena, insert)?
      }
      Stmt::Update(update) => {
        self.stmt_kind = StmtKind::Update;
        self.bind_update(arena, update)?
      }
      Stmt::Delete(delete) => {
        self.stmt_kind = StmtKind::Delete;
        self.bind_delete(arena, delete)?
      }
      Stmt::Merge(merge) => {
        self.stmt_kind = StmtKind::Merge;
        self.bind_merge(arena, merge)?
      }
      Stmt::Copy(copy) => {
        self.stmt_kind = StmtKind::Copy;
        self.bind_copy(arena, copy)?
      }
      Stmt::Create(create) => {
        self.stmt_kind = StmtKind::Ddl;
        self.bind_create(arena, create)?
      }
      Stmt::Alter(alter) => {
        self.stmt_kind = StmtKind::Ddl;
        self.bind_alter(arena, alter)?
      }
      Stmt::Drop(drop) => {
        self.stmt_kind = StmtKind::Ddl;
        self.bind_drop(arena, drop)?
      }
      Stmt::Truncate(truncate) => {
        self.stmt_kind = StmtKind::Ddl;
        self.bind_truncate(arena, truncate)?
      }
      Stmt::Explain(explain) => {
        self.stmt_kind = StmtKind::Explain;
        self.bind_explain(arena, explain)?
      }
      _ => return Err(Error::Unsupported("statement family")),
    };
    self.plan.root = root;
    self.plan.stmt_kind = self.stmt_kind;
    for col in col_li {
      self.plan.push_output(OutputCol {
        name_id: col.name_id,
        sql_type: if col.sql_type == SqlType::Unknown {
          SqlType::Text
        } else {
          col.sql_type
        },
        nullable: col.nullable,
        hidden: false,
      });
    }
    for info in &mut self.plan.param_li {
      if info.sql_type == SqlType::Unknown {
        info.sql_type = SqlType::Text;
      }
    }
    Ok(self.plan)
  }

  // --- catalog helpers ----------------------------------------------------

  /// Session context.
  #[inline]
  pub(crate) const fn context(&self) -> &BindContext<PgDialect> {
    &self.ctx
  }

  fn schema_id_in(&self, db_id: DatabaseId, name: &str) -> Result<SchemaId> {
    let catalog = self.catalog;
    catalog
      .schema_by_name(db_id, name)
      .map(|schema| schema.schema_id)
      .ok_or_else(|| Error::UndefinedSchema {
        schema: String::from(name),
      })
  }

  /// Locates a catalog relation through the four-level namespace rules.
  pub(crate) fn resolve_relation(&self, part_li: &[&str]) -> Result<RelationRef> {
    if part_li.is_empty() {
      return Err(Error::UndefinedTable {
        name: String::new(),
      });
    }
    let (db_id, schema_name, name) = match part_li {
      [name] => {
        if let Some(schema_id) = self.pg_catalog_relation(name) {
          return Ok(RelationRef {
            db_id: self.ctx.db_id,
            schema_id,
            name: String::from(*name),
          });
        }
        if let Some((schema_id, name)) = self.search_path_relation(name) {
          return Ok(RelationRef {
            db_id: self.ctx.db_id,
            schema_id,
            name,
          });
        }
        return Err(Error::UndefinedTable {
          name: String::from(*name),
        });
      }
      [schema, name] => (self.ctx.db_id, *schema, *name),
      [db_name, schema, name] => {
        // The database qualifier is validated before the schema is inspected,
        // so `missing_db.pg_catalog.pg_class` reports `3D000` instead of
        // silently resolving against the current database.
        let db_id = if db_name.eq_ignore_ascii_case(self.ctx.current_db_name.as_str()) {
          self.ctx.db_id
        } else {
          if !self.ctx.allow_cross_db {
            return Err(Error::CrossDatabase {
              name: part_li.join("."),
            });
          }
          self
            .catalog
            .database_by_name(db_name)
            .ok_or_else(|| Error::UndefinedDatabase {
              name: String::from(*db_name),
            })?
            .db_id
        };
        (db_id, *schema, *name)
      }
      _ => {
        return Err(Error::Unsupported(
          "qualified name with more than three parts",
        ));
      }
    };
    if is_system_schema(schema_name) {
      if virtual_relation(schema_name, name).is_some() {
        let schema_id = if schema_name.eq_ignore_ascii_case(PG_CATALOG) {
          PG_CATALOG_SCHEMA_ID
        } else {
          INFORMATION_SCHEMA_ID
        };
        return Ok(RelationRef {
          db_id,
          schema_id,
          name: String::from(name),
        });
      }
      return Err(Error::UndefinedTable {
        name: String::from(name),
      });
    }
    let schema_id = self.schema_id_in(db_id, schema_name)?;
    Ok(RelationRef {
      db_id,
      schema_id,
      name: String::from(name),
    })
  }

  /// Resolves one relation reference to a table, virtual catalog or view.
  pub(crate) fn relation_of(&self, relation: &RelationRef) -> Result<ResolvedRelation<'c>> {
    if relation.schema_id == PG_CATALOG_SCHEMA_ID
      || relation.schema_id == INFORMATION_SCHEMA_ID
      || is_system_schema(
        self
          .catalog
          .schema_by_id(relation.schema_id)
          .map(|schema| schema.name.as_str())
          .unwrap_or_default(),
      )
    {
      let schema_name = if relation.schema_id == PG_CATALOG_SCHEMA_ID {
        PG_CATALOG
      } else {
        INFORMATION_SCHEMA
      };
      let table =
        virtual_relation(schema_name, &relation.name).ok_or_else(|| Error::UndefinedTable {
          name: relation.name.clone(),
        })?;
      return Ok(ResolvedRelation::Virtual(Box::new(table)));
    }
    if let Some(schema) = self.catalog.schema_by_id(relation.schema_id)
      && schema.db_id != relation.db_id
    {
      return Err(Error::UndefinedTable {
        name: relation.name.clone(),
      });
    }
    if let Some(table) = self
      .catalog
      .table_by_name(relation.schema_id, &relation.name)
    {
      return Ok(ResolvedRelation::Table(table));
    }
    if let Some(view) = self
      .catalog
      .view_by_name(relation.schema_id, &relation.name)
    {
      return Ok(ResolvedRelation::View(view));
    }
    Err(Error::UndefinedTable {
      name: relation.name.clone(),
    })
  }

  /// Implicit `pg_catalog` lookup for a one-part name.
  fn pg_catalog_relation(&self, name: &str) -> Option<SchemaId> {
    if virtual_relation(PG_CATALOG, name).is_some() {
      Some(PG_CATALOG_SCHEMA_ID)
    } else {
      None
    }
  }

  /// Walks the effective `search_path` for a one-part name.
  fn search_path_relation(&self, name: &str) -> Option<(SchemaId, String)> {
    for entry in &self.ctx.search_path {
      let raw = entry.as_str();
      let schema_name = if raw == "\"$user\"" || raw == "$user" {
        self.ctx.user_name.as_str()
      } else {
        raw
      };
      let Some(schema) = self.catalog.schema_by_name(self.ctx.db_id, schema_name) else {
        continue;
      };
      if self.catalog.table_by_name(schema.schema_id, name).is_some()
        || self.catalog.view_by_name(schema.schema_id, name).is_some()
      {
        return Some((schema.schema_id, String::from(name)));
      }
    }
    None
  }

  fn lookup_cte(&self, name: &str) -> Option<(PlanId, Vec<OutCol>)> {
    for level in self.cte_level_li.iter().rev() {
      if let Some(cte) = level.iter().rev().find(|cte| cte.name == name) {
        return Some((cte.plan, cte.col_li.clone()));
      }
    }
    None
  }

  // --- scopes -------------------------------------------------------------

  fn push_scope(&mut self, scope: Scope) {
    self.scope_li.push(scope);
  }

  fn pop_scope(&mut self) -> Result<Scope> {
    self
      .scope_li
      .pop()
      .ok_or(Error::Internal("scope stack underflow"))
  }

  fn current_scope(&self) -> Option<&Scope> {
    self.scope_li.last()
  }

  /// Resolves a column reference through the current scope and its parents.
  pub(crate) fn resolve_column(
    &self,
    arena: &AstArena<'_>,
    field_li: NodeList,
  ) -> Result<ResolvedColumn> {
    let text_li = name_text(arena, field_li);
    if text_li.is_empty() || text_li.iter().any(|text| text.is_empty()) {
      return Err(Error::UndefinedColumn {
        name: String::from("?"),
      });
    }
    let col_name = *text_li.last().unwrap_or(&"");
    let qualifier = if text_li.len() >= 2 {
      Some(*text_li.get(text_li.len() - 2).unwrap_or(&""))
    } else {
      None
    };
    let mut qualifier_seen = false;
    for scope in self.scope_li.iter().rev() {
      let mut hit_li = Vec::new();
      if let Some(qualifier) = qualifier {
        for relation in &scope.relation_li {
          if relation.alias != qualifier && relation.table_name.as_deref() != Some(qualifier) {
            continue;
          }
          qualifier_seen = true;
          let start = relation.col_start as usize;
          let end = start.saturating_add(relation.col_len as usize);
          for col in scope.col_li.get(start..end).unwrap_or(&[]) {
            if col.name.as_str() == col_name {
              hit_li.push(col.clone());
            }
          }
        }
      } else {
        for col in &scope.col_li {
          if !col.hidden && col.name.as_str() == col_name {
            hit_li.push(col.clone());
          }
        }
      }
      match hit_li.len() {
        0 => continue,
        1 => {
          let col = hit_li.pop().ok_or(Error::Internal("column hit vanished"))?;
          // Scopes of one query share a level; every enclosing query adds one.
          let depth = self.query_level.saturating_sub(scope.query_level);
          return Ok(ResolvedColumn {
            name: col.name,
            sql_type: col.sql_type,
            nullable: col.nullable,
            slot: col.slot,
            depth: u16::try_from(depth).map_err(|_| Error::Internal("scope depth exceeds u16"))?,
            system: col.system,
          });
        }
        _ => {
          return Err(Error::AmbiguousColumn {
            name: String::from(col_name),
          });
        }
      }
    }
    if let Some(qualifier) = qualifier
      && !qualifier_seen
    {
      return Err(Error::MissingFromEntry {
        table: String::from(qualifier),
      });
    }
    Err(Error::UndefinedColumn {
      name: String::from(col_name),
    })
  }

  fn column_name(&self, slot: u32) -> String {
    for scope in self.scope_li.iter().rev() {
      if let Some(col) = scope.col_li.iter().find(|col| col.slot == slot) {
        return String::from(col.name.as_str());
      }
    }
    String::from("column")
  }

  /// Expands `*` or `alias.*` against the current scope.
  pub(crate) fn expand_star(&self, qualifier: Option<&str>) -> Result<Vec<BoundColumn>> {
    let Some(scope) = self.current_scope() else {
      return Err(Error::Unsupported("star expansion without a FROM clause"));
    };
    let mut out = Vec::new();
    if let Some(qualifier) = qualifier {
      let mut found = None;
      for relation in &scope.relation_li {
        if relation.alias == qualifier || relation.table_name.as_deref() == Some(qualifier) {
          if found.is_some() {
            return Err(Error::AmbiguousColumn {
              name: String::from(qualifier),
            });
          }
          found = Some(relation);
        }
      }
      let relation = found.ok_or_else(|| Error::UndefinedTable {
        name: String::from(qualifier),
      })?;
      let start = relation.col_start as usize;
      let end = start.saturating_add(relation.col_len as usize);
      for col in scope.col_li.get(start..end).unwrap_or(&[]) {
        if !col.system {
          out.push(col.clone());
        }
      }
    } else {
      for col in &scope.col_li {
        if !col.hidden && !col.system {
          out.push(col.clone());
        }
      }
    }
    Ok(out)
  }

  // --- plans --------------------------------------------------------------

  pub(crate) fn make_node(&mut self, node: PlanNode) -> Result<PlanId> {
    self.plan.push_node(node)
  }

  pub(crate) fn make_expr(&mut self, node: ExprNode, ty: ExprTy) -> Result<ExprId> {
    self.plan.push_expr(node, ty)
  }

  pub(crate) fn make_slot(&mut self, slot: Slot) -> Result<u32> {
    self.plan.push_slot(slot)
  }

  pub(crate) fn make_name(&mut self, text: &str) -> Result<u32> {
    self.plan.push_name(text)
  }

  pub(crate) fn ty_of(&self, id: ExprId) -> ExprTy {
    self.plan.expr_ty(id)
  }

  // --- parameters ---------------------------------------------------------

  fn ensure_param(&mut self, index: u32, name: Option<&str>) -> Result<()> {
    while self.plan.param_li.len() <= index as usize {
      let id = self.plan.param_li.len() as u32;
      self.plan.param_li.push(ParamInfo {
        id,
        name_id: None,
        sql_type: SqlType::Unknown,
        nullable: true,
      });
    }
    if let Some(name) = name {
      let needs_name = self
        .plan
        .param_li
        .get(index as usize)
        .is_some_and(|info| info.name_id.is_none());
      if needs_name {
        let name_id = self.plan.push_name(name)?;
        let info = self
          .plan
          .param_li
          .get_mut(index as usize)
          .ok_or(Error::Internal("parameter slot vanished"))?;
        info.name_id = Some(name_id);
      }
    }
    Ok(())
  }

  pub(crate) fn positional_param(&mut self, id: u32) -> Result<u32> {
    let index = id
      .checked_sub(1)
      .ok_or(Error::InvalidParameter("parameter number starts at one"))?;
    if index > MAX_PARAM {
      return Err(Error::InvalidParameter(
        "parameter number exceeds the protocol limit",
      ));
    }
    self.ensure_param(index, None)?;
    self.next_param = self.next_param.max(index.saturating_add(1));
    self.make_slot(Slot::Param(index))
  }

  pub(crate) fn named_param(&mut self, name: &str) -> Result<u32> {
    let index = if let Some(&index) = self.param_name.get(name) {
      index
    } else {
      let index = self.next_param;
      if index > MAX_PARAM {
        return Err(Error::InvalidParameter(
          "parameter number exceeds the protocol limit",
        ));
      }
      self.next_param = self.next_param.saturating_add(1);
      self.param_name.insert(String::from(name), index);
      self.ensure_param(index, Some(name))?;
      index
    };
    self.make_slot(Slot::Param(index))
  }

  pub(crate) fn constrain_param(&mut self, index: u32, sql_type: SqlType) {
    let Some(info) = self.plan.param_li.get_mut(index as usize) else {
      return;
    };
    if info.sql_type == SqlType::Unknown
      || info.sql_type == sql_type
      || can_cast(info.sql_type, sql_type, CastContext::Implicit)
    {
      info.sql_type = sql_type;
    }
  }

  // --- type coercion ------------------------------------------------------

  fn is_float_literal(&self, expr: ExprId) -> bool {
    match self.plan.expr_node_li.get(expr.index()) {
      Some(ExprNode::Float8(_)) => true,
      Some(ExprNode::Unary {
        op: UnaryOp::Neg,
        arg,
      }) => matches!(
        self.plan.expr_node_li.get(arg.index()),
        Some(ExprNode::Float8(_))
      ),
      _ => false,
    }
  }

  pub(crate) fn cast_expr(
    &mut self,
    expr: ExprId,
    to: SqlType,
    context: CastContext,
  ) -> Result<ExprId> {
    let from = self.ty_of(expr);
    if from.sql_type == to {
      return Ok(expr);
    }
    if from.sql_type == SqlType::Unknown {
      let param = self.param_of(expr);
      if let Some(index) = param {
        self.constrain_param(index, to);
        if let Some(ty) = self.plan.expr_ty_li.get_mut(expr.index()) {
          ty.sql_type = to;
        }
        return Ok(expr);
      }
      return self.make_expr(
        ExprNode::Cast { arg: expr, to },
        ExprTy {
          sql_type: to,
          nullable: from.nullable,
        },
      );
    }
    // A polymorphic slot carries a value whose concrete type is resolved from
    // the surrounding expression, so coercion only retags it.
    if is_polymorphic(from.sql_type) || is_polymorphic(to) {
      if let Some(ty) = self.plan.expr_ty_li.get_mut(expr.index()) {
        ty.sql_type = to;
      }
      return Ok(expr);
    }
    if can_cast(from.sql_type, to, context)
      || (matches!(to, SqlType::Bit | SqlType::VarBit) && matches!(context, CastContext::Explicit))
      || (from.sql_type == SqlType::Float8 && to == SqlType::Float4 && self.is_float_literal(expr))
    {
      return self.make_expr(
        ExprNode::Cast { arg: expr, to },
        ExprTy {
          sql_type: to,
          nullable: from.nullable,
        },
      );
    }
    Err(Error::TypeMismatch {
      from: from.sql_type.name(),
      to: to.name(),
    })
  }

  pub(crate) fn param_of(&self, expr: ExprId) -> Option<u32> {
    let node = self.plan.expr_node_li.get(expr.index())?;
    let ExprNode::Param(slot) = node else {
      return None;
    };
    match self.plan.slot_li.get(*slot as usize)? {
      Slot::Param(index) => Some(*index),
      _ => None,
    }
  }

  pub(crate) fn coerce_bool(&mut self, expr: ExprId) -> Result<ExprId> {
    self.cast_expr(expr, SqlType::Bool, CastContext::Implicit)
  }

  pub(crate) fn unify_pair(
    &mut self,
    left: ExprId,
    right: ExprId,
    context: CastContext,
    fallback: Option<SqlType>,
  ) -> Result<(ExprId, ExprId, SqlType)> {
    let left_ty = self.ty_of(left);
    let right_ty = self.ty_of(right);
    if left_ty.sql_type == right_ty.sql_type {
      let result = if left_ty.sql_type == SqlType::Unknown {
        fallback.unwrap_or(SqlType::Unknown)
      } else {
        left_ty.sql_type
      };
      return Ok((left, right, result));
    }
    if left_ty.sql_type == SqlType::Unknown {
      let left = self.cast_expr(left, right_ty.sql_type, context)?;
      return Ok((left, right, right_ty.sql_type));
    }
    if right_ty.sql_type == SqlType::Unknown {
      let right = self.cast_expr(right, left_ty.sql_type, context)?;
      return Ok((left, right, left_ty.sql_type));
    }
    // Polymorphic slots adopt the concrete side's type, mirroring how
    // PostgreSQL resolves `anyelement` operands to the other input.
    let left_poly = is_polymorphic(left_ty.sql_type);
    let right_poly = is_polymorphic(right_ty.sql_type);
    if left_poly || right_poly {
      let result = if left_poly && right_poly {
        SqlType::Text
      } else if left_poly {
        right_ty.sql_type
      } else {
        left_ty.sql_type
      };
      if let Some(ty) = self.plan.expr_ty_li.get_mut(left.index()) {
        ty.sql_type = result;
      }
      if let Some(ty) = self.plan.expr_ty_li.get_mut(right.index()) {
        ty.sql_type = result;
      }
      return Ok((left, right, result));
    }
    if can_cast(left_ty.sql_type, right_ty.sql_type, CastContext::Implicit) {
      let left = self.cast_expr(left, right_ty.sql_type, CastContext::Implicit)?;
      return Ok((left, right, right_ty.sql_type));
    }
    if can_cast(right_ty.sql_type, left_ty.sql_type, CastContext::Implicit) {
      let right = self.cast_expr(right, left_ty.sql_type, CastContext::Implicit)?;
      return Ok((left, right, left_ty.sql_type));
    }
    if left_ty.sql_type.is_numeric() && right_ty.sql_type.is_numeric() {
      let common = numeric_common(left_ty.sql_type, right_ty.sql_type);
      let left = self.cast_expr(left, common, CastContext::Assignment)?;
      let right = self.cast_expr(right, common, CastContext::Assignment)?;
      return Ok((left, right, common));
    }
    if self.is_text_literal(left)
      && can_cast(SqlType::Text, right_ty.sql_type, CastContext::Explicit)
    {
      let left = self.cast_expr(left, right_ty.sql_type, CastContext::Explicit)?;
      return Ok((left, right, right_ty.sql_type));
    }
    if self.is_text_literal(right)
      && can_cast(SqlType::Text, left_ty.sql_type, CastContext::Explicit)
    {
      let right = self.cast_expr(right, left_ty.sql_type, CastContext::Explicit)?;
      return Ok((left, right, left_ty.sql_type));
    }
    Err(Error::TypeMismatch {
      from: left_ty.sql_type.name(),
      to: right_ty.sql_type.name(),
    })
  }

  fn is_text_literal(&self, expr: ExprId) -> bool {
    match self.plan.expr_node_li.get(expr.index()) {
      Some(ExprNode::Text(_)) => true,
      Some(ExprNode::Param(slot)) => {
        matches!(
          self.plan.slot_li.get(*slot as usize),
          Some(Slot::Literal(BoundValue::Text(_)))
        )
      }
      _ => false,
    }
  }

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
      let Some(rel_cols) = scope.col_li.get(start..end) else {
        continue;
      };
      let all_pk_grouped = pk_constraint.col_li.iter().all(|pk_cid| {
        let Some(pk_col_meta) = table.meta.column(*pk_cid) else {
          return false;
        };
        if pk_col_meta.dropped {
          return false;
        }
        rel_cols
          .iter()
          .find(|bound| bound.name.as_str() == pk_col_meta.name.as_str())
          .is_some_and(|bound| group_col_li.contains(&bound.slot))
      });
      if !all_pk_grouped {
        continue;
      }
      for bound in rel_cols {
        if !group_col_li.contains(&bound.slot) && !dep_li.contains(&bound.slot) {
          dep_li.push(bound.slot);
        }
      }
    }
    dep_li
  }

  /// Collects column slots from `dep_col_li` referenced in `id`.
  pub(crate) fn collect_dep_cols_in_expr(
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
        self.collect_dep_cols_in_expr(*arg, dep_col_li, out);
      }
      ExprNode::Binary { left, right, .. }
      | ExprNode::And(left, right)
      | ExprNode::Or(left, right)
      | ExprNode::IsDistinct { left, right, .. }
      | ExprNode::NullIf(left, right) => {
        self.collect_dep_cols_in_expr(*left, dep_col_li, out);
        self.collect_dep_cols_in_expr(*right, dep_col_li, out);
      }
      ExprNode::Case { when_li, default } => {
        for index in when_li.start..when_li.end {
          if let Some(&arg) = self.plan.expr_arg_li.get(index as usize) {
            self.collect_dep_cols_in_expr(arg, dep_col_li, out);
          }
        }
        self.collect_dep_cols_in_expr(*default, dep_col_li, out);
      }
      ExprNode::Coalesce(range) | ExprNode::FuncCall { arg_li: range, .. } => {
        for index in range.start..range.end {
          if let Some(&arg) = self.plan.expr_arg_li.get(index as usize) {
            self.collect_dep_cols_in_expr(arg, dep_col_li, out);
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

  fn validate_group_expr(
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

  fn validate_subquery_group(&self, plan: PlanId, group_col_li: &[u32]) -> Result<()> {
    let mut visited_li = Vec::new();
    self.walk_group_plan(plan, group_col_li, &mut visited_li)
  }

  fn walk_group_plan(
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
      PlanNode::Values(values) => {
        self.walk_group_range(values.item_li.start, values.item_li.end, group_col_li)?;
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

  fn walk_group_range(&self, start: u32, end: u32, group_col_li: &[u32]) -> Result<()> {
    for index in start..end {
      if let Some(expr) = self.plan.expr_ref_li.get(index as usize) {
        self.walk_group_expr(*expr, group_col_li)?;
      }
    }
    Ok(())
  }

  fn walk_group_expr(&self, id: ExprId, group_col_li: &[u32]) -> Result<()> {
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

  /// Structural equality of two bound expressions.
  pub(crate) fn expr_eq(&self, left: ExprId, right: ExprId) -> bool {
    if left == right {
      return true;
    }
    let (Some(a), Some(b)) = (
      self.plan.expr_node_li.get(left.index()),
      self.plan.expr_node_li.get(right.index()),
    ) else {
      return false;
    };
    self.node_eq(a, b)
  }

  fn node_eq(&self, a: &ExprNode, b: &ExprNode) -> bool {
    match (a, b) {
      (ExprNode::Unary { op: ao, arg: aa }, ExprNode::Unary { op: bo, arg: ba }) => {
        ao == bo && self.expr_eq(*aa, *ba)
      }
      (
        ExprNode::Binary {
          op: ao,
          left: al,
          right: ar,
        },
        ExprNode::Binary {
          op: bo,
          left: bl,
          right: br,
        },
      ) => ao == bo && self.expr_eq(*al, *bl) && self.expr_eq(*ar, *br),
      (ExprNode::And(al, ar), ExprNode::And(bl, br))
      | (ExprNode::Or(al, ar), ExprNode::Or(bl, br)) => {
        self.expr_eq(*al, *bl) && self.expr_eq(*ar, *br)
      }
      (ExprNode::Not(a), ExprNode::Not(b)) => self.expr_eq(*a, *b),
      (
        ExprNode::IsDistinct {
          left: al,
          right: ar,
          negated: an,
        },
        ExprNode::IsDistinct {
          left: bl,
          right: br,
          negated: bn,
        },
      ) => an == bn && self.expr_eq(*al, *bl) && self.expr_eq(*ar, *br),
      (
        ExprNode::Case {
          when_li: aw,
          default: ad,
        },
        ExprNode::Case {
          when_li: bw,
          default: bd,
        },
      ) => self.arg_range_eq(aw, bw) && self.expr_eq(*ad, *bd),
      (ExprNode::Coalesce(ar), ExprNode::Coalesce(br)) => self.arg_range_eq(ar, br),
      (ExprNode::NullIf(al, ar), ExprNode::NullIf(bl, br)) => {
        self.expr_eq(*al, *bl) && self.expr_eq(*ar, *br)
      }
      (ExprNode::Cast { arg: aa, to: at }, ExprNode::Cast { arg: ba, to: bt }) => {
        at == bt && self.expr_eq(*aa, *ba)
      }
      (ExprNode::FuncCall { id: ai, arg_li: ar }, ExprNode::FuncCall { id: bi, arg_li: br }) => {
        ai == bi && self.arg_range_eq(ar, br)
      }
      (ExprNode::Param(sa), ExprNode::Param(sb)) => {
        match (
          self.plan.slot_li.get(*sa as usize),
          self.plan.slot_li.get(*sb as usize),
        ) {
          (Some(a), Some(b)) => self.slot_eq(a, b),
          _ => sa == sb,
        }
      }
      _ => a == b,
    }
  }

  fn arg_range_eq(&self, left: &Range<u32>, right: &Range<u32>) -> bool {
    if left.end.saturating_sub(left.start) != right.end.saturating_sub(right.start) {
      return false;
    }
    let count = left.end.saturating_sub(left.start);
    (0..count).all(|offset| {
      let left = self
        .plan
        .expr_arg_li
        .get(left.start.saturating_add(offset) as usize);
      let right = self
        .plan
        .expr_arg_li
        .get(right.start.saturating_add(offset) as usize);
      match (left, right) {
        (Some(left), Some(right)) => self.expr_eq(*left, *right),
        _ => false,
      }
    })
  }

  fn slot_eq(&self, left: &Slot, right: &Slot) -> bool {
    match (left, right) {
      (Slot::Literal(a), Slot::Literal(b)) => a == b,
      (Slot::Param(a), Slot::Param(b)) => a == b,
      (Slot::OuterRef(a), Slot::OuterRef(b)) => a == b,
      (Slot::Aggregate(a), Slot::Aggregate(b)) => a == b,
      (Slot::Window(a), Slot::Window(b)) => a == b,
      (Slot::Subquery(a), Slot::Subquery(b)) => a == b,
      _ => false,
    }
  }

  /// Returns the slot of a bare column expression.
  pub(crate) fn bare_slot(&self, id: ExprId) -> Option<u32> {
    match self.plan.expr_node_li.get(id.index())? {
      ExprNode::Column(slot) => Some(*slot),
      _ => None,
    }
  }

  /// Rewrites a post-`Aggregate` expression so grouping keys read from the
  /// `[group_0, ..., group_{g-1}]` columns emitted by `AggregateExec`.
  pub(crate) fn rewrite_post_agg_expr(
    &mut self,
    id: ExprId,
    group_expr_li: &[ExprId],
  ) -> Result<ExprId> {
    if let Some(pos) = group_expr_li
      .iter()
      .position(|group| self.expr_eq(*group, id))
    {
      let slot = u32::try_from(pos).map_err(|_| Error::Internal("group slot exceeds u32"))?;
      return self.make_expr(ExprNode::Column(slot), self.ty_of(id));
    }
    let Some(node) = self.plan.expr_node_li.get(id.index()).cloned() else {
      return Ok(id);
    };
    let ty = self.ty_of(id);
    match node {
      ExprNode::Unary { op, arg } => {
        let new_arg = self.rewrite_post_agg_expr(arg, group_expr_li)?;
        if new_arg == arg {
          return Ok(id);
        }
        self.make_expr(ExprNode::Unary { op, arg: new_arg }, ty)
      }
      ExprNode::Not(arg) => {
        let new_arg = self.rewrite_post_agg_expr(arg, group_expr_li)?;
        if new_arg == arg {
          return Ok(id);
        }
        self.make_expr(ExprNode::Not(new_arg), ty)
      }
      ExprNode::Cast { arg, to } => {
        let new_arg = self.rewrite_post_agg_expr(arg, group_expr_li)?;
        if new_arg == arg {
          return Ok(id);
        }
        self.make_expr(ExprNode::Cast { arg: new_arg, to }, ty)
      }
      ExprNode::Binary { op, left, right } => {
        let new_left = self.rewrite_post_agg_expr(left, group_expr_li)?;
        let new_right = self.rewrite_post_agg_expr(right, group_expr_li)?;
        if new_left == left && new_right == right {
          return Ok(id);
        }
        self.make_expr(
          ExprNode::Binary {
            op,
            left: new_left,
            right: new_right,
          },
          ty,
        )
      }
      ExprNode::And(left, right) => {
        let new_left = self.rewrite_post_agg_expr(left, group_expr_li)?;
        let new_right = self.rewrite_post_agg_expr(right, group_expr_li)?;
        if new_left == left && new_right == right {
          return Ok(id);
        }
        self.make_expr(ExprNode::And(new_left, new_right), ty)
      }
      ExprNode::Or(left, right) => {
        let new_left = self.rewrite_post_agg_expr(left, group_expr_li)?;
        let new_right = self.rewrite_post_agg_expr(right, group_expr_li)?;
        if new_left == left && new_right == right {
          return Ok(id);
        }
        self.make_expr(ExprNode::Or(new_left, new_right), ty)
      }
      ExprNode::IsDistinct {
        left,
        right,
        negated,
      } => {
        let new_left = self.rewrite_post_agg_expr(left, group_expr_li)?;
        let new_right = self.rewrite_post_agg_expr(right, group_expr_li)?;
        if new_left == left && new_right == right {
          return Ok(id);
        }
        self.make_expr(
          ExprNode::IsDistinct {
            left: new_left,
            right: new_right,
            negated,
          },
          ty,
        )
      }
      ExprNode::NullIf(left, right) => {
        let new_left = self.rewrite_post_agg_expr(left, group_expr_li)?;
        let new_right = self.rewrite_post_agg_expr(right, group_expr_li)?;
        if new_left == left && new_right == right {
          return Ok(id);
        }
        self.make_expr(ExprNode::NullIf(new_left, new_right), ty)
      }
      ExprNode::Case { when_li, default } => {
        let arg_li = self
          .plan
          .expr_arg_li
          .get(when_li.start as usize..when_li.end as usize)
          .unwrap_or(&[])
          .to_vec();
        let mut new_arg_li = Vec::with_capacity(arg_li.len());
        let mut changed = false;
        for arg in arg_li {
          let rewritten = self.rewrite_post_agg_expr(arg, group_expr_li)?;
          changed |= rewritten != arg;
          new_arg_li.push(rewritten);
        }
        let new_default = self.rewrite_post_agg_expr(default, group_expr_li)?;
        changed |= new_default != default;
        if !changed {
          return Ok(id);
        }
        let start = self.plan.expr_arg_li.len();
        self.plan.expr_arg_li.extend(new_arg_li);
        let new_when_li = self.plan.range_to(start, self.plan.expr_arg_li.len())?;
        self.make_expr(
          ExprNode::Case {
            when_li: new_when_li,
            default: new_default,
          },
          ty,
        )
      }
      ExprNode::Coalesce(range) => {
        let arg_li = self
          .plan
          .expr_arg_li
          .get(range.start as usize..range.end as usize)
          .unwrap_or(&[])
          .to_vec();
        let mut new_arg_li = Vec::with_capacity(arg_li.len());
        let mut changed = false;
        for arg in arg_li {
          let rewritten = self.rewrite_post_agg_expr(arg, group_expr_li)?;
          changed |= rewritten != arg;
          new_arg_li.push(rewritten);
        }
        if !changed {
          return Ok(id);
        }
        let start = self.plan.expr_arg_li.len();
        self.plan.expr_arg_li.extend(new_arg_li);
        let new_range = self.plan.range_to(start, self.plan.expr_arg_li.len())?;
        self.make_expr(ExprNode::Coalesce(new_range), ty)
      }
      ExprNode::FuncCall {
        id: func_id,
        arg_li,
      } => {
        let arg_slice = self
          .plan
          .expr_arg_li
          .get(arg_li.start as usize..arg_li.end as usize)
          .unwrap_or(&[])
          .to_vec();
        let mut new_arg_li = Vec::with_capacity(arg_slice.len());
        let mut changed = false;
        for arg in arg_slice {
          let rewritten = self.rewrite_post_agg_expr(arg, group_expr_li)?;
          changed |= rewritten != arg;
          new_arg_li.push(rewritten);
        }
        if !changed {
          return Ok(id);
        }
        let start = self.plan.expr_arg_li.len();
        self.plan.expr_arg_li.extend(new_arg_li);
        let new_range = self.plan.range_to(start, self.plan.expr_arg_li.len())?;
        let new_id = self.make_expr(
          ExprNode::FuncCall {
            id: func_id,
            arg_li: new_range,
          },
          ty,
        )?;
        if let Some(name) = self.plan.func_name(id).map(str::to_owned) {
          self.plan.set_func_name(new_id, &name)?;
        }
        Ok(new_id)
      }
      _ => Ok(id),
    }
  }

  // --- aggregate and window scopes ---------------------------------------

  pub(crate) fn push_agg_scope(&mut self) {
    self.agg_scope_li.push(Vec::new());
  }

  pub(crate) fn pop_agg_scope(&mut self) -> Vec<u32> {
    self.agg_scope_li.pop().unwrap_or_default()
  }

  pub(crate) fn record_agg(&mut self, index: u32) -> Result<()> {
    let level = self.agg_scope_li.last_mut().ok_or(Error::Grouping {
      name: String::from("aggregate"),
    })?;
    level.push(index);
    Ok(())
  }

  pub(crate) fn push_window_scope(&mut self) {
    self.window_scope_li.push(Vec::new());
  }

  pub(crate) fn pop_window_scope(&mut self) -> Vec<u32> {
    self.window_scope_li.pop().unwrap_or_default()
  }

  pub(crate) fn record_window(&mut self, index: u32) -> Result<()> {
    let level = self.window_scope_li.last_mut().ok_or(Error::Grouping {
      name: String::from("window"),
    })?;
    level.push(index);
    Ok(())
  }

  // --- aliases ------------------------------------------------------------

  pub(crate) fn apply_alias_with(
    &mut self,
    out: &mut FromOut,
    alias: Option<&Alias<'_>>,
    arena: &AstArena<'_>,
  ) {
    let Some(alias) = alias else {
      return;
    };
    let alias_name = String::from(alias.name.as_str());
    let name_li = name_text(arena, alias.column_li);
    let mut name_iter = name_li.iter();
    for col in out
      .col_li
      .iter_mut()
      .filter(|col| !col.hidden && !col.system)
    {
      if let Some(name) = name_iter.next() {
        col.name = LocalHipStr::from(String::from(*name));
      }
    }
    out.relation_li.clear();
    out.relation_li.push(RelationBinding {
      alias: alias_name.clone(),
      table_name: Some(alias_name),
      col_start: 0,
      col_len: u32::try_from(out.col_li.len()).unwrap_or(u32::MAX),
      table_id: None,
    });
  }
}

pub(crate) fn name_text<'p>(arena: &'p AstArena<'_>, list: NodeList) -> Vec<&'p str> {
  arena
    .list_slice(list)
    .iter()
    .filter_map(|&id| match arena.node(id) {
      Node::Ident(ident) => Some(ident.as_str()),
      _ => None,
    })
    .collect()
}

/// Extracts bare column names from identifier or column-reference nodes.
pub(crate) fn column_name_text<'p>(arena: &'p AstArena<'_>, list: NodeList) -> Vec<&'p str> {
  arena
    .list_slice(list)
    .iter()
    .filter_map(|&id| match arena.node(id) {
      Node::Ident(ident) => Some(ident.as_str()),
      Node::Expr(Expr::ColumnRef { field_li, .. }) => {
        name_text(arena, *field_li).into_iter().last()
      }
      _ => None,
    })
    .collect()
}

/// Chooses a common numeric type.
pub(crate) fn numeric_common(left: SqlType, right: SqlType) -> SqlType {
  if matches!(left, SqlType::Float8) || matches!(right, SqlType::Float8) {
    return SqlType::Float8;
  }
  if matches!(left, SqlType::Float4) || matches!(right, SqlType::Float4) {
    return SqlType::Float8;
  }
  if matches!(left, SqlType::Numeric) || matches!(right, SqlType::Numeric) {
    return SqlType::Numeric;
  }
  let left_width = int_width(left);
  let right_width = int_width(right);
  let width = left_width.max(right_width);
  let mixed_signed = int_signed(left) != int_signed(right);
  let signed = int_signed(left) || int_signed(right);
  match (width, signed, mixed_signed) {
    (_, _, true) if width <= 32 => SqlType::Int8,
    // A signed and an unsigned 64-bit value may exceed `int8`.
    (_, _, true) if width <= 64 => SqlType::Int128,
    (_, _, true) => SqlType::Numeric,
    (0..=8, false, _) => SqlType::Uint1,
    (0..=8, true, _) => SqlType::Int1,
    (9..=16, false, _) => SqlType::Uint2,
    (9..=16, true, _) => SqlType::Int2,
    (17..=32, false, _) => SqlType::Uint4,
    (17..=32, true, _) => SqlType::Int4,
    (33..=64, false, _) => SqlType::Uint8,
    (33..=64, true, _) => SqlType::Int8,
    (_, false, _) => SqlType::Uint128,
    (_, true, _) => SqlType::Int128,
  }
}

fn int_width(ty: SqlType) -> u8 {
  match type_class(ty) {
    TypeClass::Int1 | TypeClass::Uint1 => 8,
    TypeClass::Int2 | TypeClass::Uint2 => 16,
    TypeClass::Int4 | TypeClass::Uint4 => 32,
    TypeClass::Int8 | TypeClass::Uint8 => 64,
    TypeClass::Int128 | TypeClass::Uint128 => 128,
    _ => 0,
  }
}

/// Whether `ty` is a polymorphic pseudo-type resolved from its counterpart.
fn is_polymorphic(ty: SqlType) -> bool {
  matches!(
    ty,
    SqlType::Any
      | SqlType::AnyElement
      | SqlType::AnyNonArray
      | SqlType::AnyCompatible
      | SqlType::AnyCompatibleNonArray
  )
}

fn int_signed(ty: SqlType) -> bool {
  matches!(
    type_class(ty),
    TypeClass::Int1 | TypeClass::Int2 | TypeClass::Int4 | TypeClass::Int8 | TypeClass::Int128
  )
}

/// Binds the first statement of a SQL text.
pub fn bind_sql<C: CatalogView>(
  catalog: &C,
  ctx: BindContext<PgDialect>,
  role: RoleContext,
  sql: &str,
) -> Result<PlanIr> {
  let parsed = anydb_parser::parse(sql).map_err(parse_error)?;
  let stmt = *parsed
    .stmt_li
    .first()
    .ok_or(Error::InvalidParameter("empty SQL text"))?;
  Binder::new(catalog, ctx, role).bind(&parsed.arena, stmt)
}

/// Converts a PostgreSQL parser diagnostic into the shared planner error.
pub(crate) fn parse_error(err: anydb_parser::Error) -> Error {
  Error::Parse(Box::new(
    SqlDiag::new(err.sqlstate(), err.message.clone()).with_position(err.char_pos),
  ))
}
