//! Semantic binder: four-level namespace, query scopes and type inference.

use core::ptr::addr_of;

use anydb_base::{DatabaseId, SchemaId, SqlDiag, SqlType, TableId};
use anydb_expr::{ExprId, ExprNode, TypeClass, type_class};
use anydb_parser::{AstArena, Expr, Node, NodeList, Stmt, StmtId};
use anydb_plan::{
  BindContext, Error, Result, RoleContext,
  catalog::{CatalogView, TableSnapshot, ViewMeta},
  ir::{ExprTy, OutputCol, PlanId, PlanIr, PlanNode, Slot, StmtKind},
};
use anydb_sql_dialect::PgDialect;
use hipstr::LocalHipStr;
use ihash::{HashMap, HashMapExt};

mod agg_scope;
mod catalog;
mod coerce;
mod ddl;
mod dml;
mod expr;
mod expr_eq;
mod group;
mod param;
mod rewrite;
mod rls;
mod scope;
mod select;
mod sys_func;
mod sys_func_arg;
mod sys_func_name;

pub use dml::{canonical_index_elem, canonical_index_expr, encode_index_expr_raw, index_elem_attr};
pub use scope::find_col_by_slot;
pub use sys_func::is_sys_func_name;

/// One visible column of a query scope.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BoundColumn {
  pub name: LocalHipStr<'static>,
  pub sql_type: SqlType,
  /// Type modifier such as `bit(8)`, or `-1` when unspecified.
  pub typmod: i32,
  pub nullable: bool,
  pub slot: u32,
  /// Hidden from `*` expansion and unqualified lookup (merged `USING` key).
  pub hidden: bool,
  /// Implicit system column such as `tableoid`.
  pub system: bool,
  /// Composite field description, or `0` when the column is not a record.
  pub record_key: u32,
}

/// One relation contributing columns to a scope.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RelationBinding {
  pub alias: String,
  pub table_name: Option<String>,
  pub col_start: u32,
  pub col_len: u32,
  pub table_id: Option<TableId>,
}

/// One field of a composite value known at binding time.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct RecordField {
  /// Field name used by `(record).field`.
  pub name: LocalHipStr<'static>,
  /// Declared field type.
  pub sql_type: SqlType,
  /// Whether the field may be SQL `NULL`.
  pub nullable: bool,
}

/// One query scope.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Scope {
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
  /// Type modifier such as `bit(8)`, or `-1` when unspecified.
  pub typmod: i32,
  pub nullable: bool,
  /// Composite field description, or `0` when the column is not a record.
  pub record_key: u32,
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
  pub typmod: i32,
  pub nullable: bool,
  pub slot: u32,
  pub depth: u16,
  pub system: bool,
  /// Composite field description, or `0` when the column is not a record.
  pub record_key: u32,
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
  /// `WINDOW name AS (...)` definitions visible to the current `SELECT`.
  window_def_level_li: Vec<NodeList>,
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
  /// Composite field lists referenced by [`BoundColumn::record_key`].
  record_field_li: Vec<Vec<RecordField>>,
  /// Composite field key of every expression, indexed by [`ExprId::index`].
  expr_record_li: Vec<u32>,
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
      window_def_level_li: Vec::new(),
      param_name: HashMap::new(),
      next_param: 0,
      stmt_kind: StmtKind::Select,
      query_level: 0,
      uses_outer: false,
      deny_excluded: false,
      stack_base,
      record_field_li: Vec::new(),
      expr_record_li: Vec::new(),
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
        let out = self.bind_select_stmt(arena, select, true)?;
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
        type_mod: col.typmod,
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
}

impl<C: CatalogView> Binder<'_, C> {
  // --- plans --------------------------------------------------------------

  pub(crate) fn make_node(&mut self, node: PlanNode) -> Result<PlanId> {
    self.plan.push_node(node)
  }

  pub(crate) fn make_expr(&mut self, node: ExprNode, ty: ExprTy) -> Result<ExprId> {
    let expr = self.plan.push_expr(node, ty)?;
    self.expr_record_li.push(0);
    Ok(expr)
  }

  /// Registers one composite field list and returns its non-zero key.
  pub(crate) fn register_record_field_li(&mut self, field_li: Vec<RecordField>) -> Result<u32> {
    self.record_field_li.push(field_li);
    u32::try_from(self.record_field_li.len())
      .map_err(|_| Error::Internal("composite field list overflow"))
  }

  /// Composite field list of one record key.
  pub(crate) fn record_field_li(&self, key: u32) -> Option<&[RecordField]> {
    let index = key.checked_sub(1)?;
    self
      .record_field_li
      .get(usize::try_from(index).ok()?)
      .map(Vec::as_slice)
  }

  /// Composite field key attached to one expression.
  pub(crate) fn expr_record_key(&self, expr: ExprId) -> u32 {
    self.expr_record_li.get(expr.index()).copied().unwrap_or(0)
  }

  /// Attaches one composite field list to an expression.
  pub(crate) fn set_expr_record(&mut self, expr: ExprId, key: u32) {
    if let Some(slot) = self.expr_record_li.get_mut(expr.index()) {
      *slot = key;
    }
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

/// Whether `ty` is an unsigned object identifier or one of its aliases.
fn is_oid_like(ty: SqlType) -> bool {
  matches!(
    ty,
    SqlType::Oid
      | SqlType::Regclass
      | SqlType::Regproc
      | SqlType::Regtype
      | SqlType::Regnamespace
      | SqlType::Regrole
      | SqlType::Regconfig
  )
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
