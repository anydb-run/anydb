//! Dialect-generic lowering from the shared IR to the flat plan IR.
//!
//! The PostgreSQL AST binder lives in `anydb_pg_binder`; this binder consumes
//! [`anydb_sql_ir::IrStmt`], so MariaDB and Oracle front ends reuse the same
//! name resolution and plan construction. Dialect differences are compile-time
//! constants: identifier folding, the namespace model and the default null
//! placement of `ORDER BY`.

use core::{iter, marker::PhantomData, ops::Range};

use anydb_base::{ColId, DatabaseId, EngineKind, PrivFlag, SchemaId, SqlType, TableId, TierPolicy};
use anydb_catalog::{ColumnMeta, ConstraintKind, ReplicaIdentity};
use anydb_expr::{BinaryOp as PlanBinaryOp, ExprId, ExprNode, FuncId, UnaryOp as PlanUnaryOp};
use anydb_sql_dialect::{NamespaceModel, NoSysView, SqlDialect};
use anydb_sql_ir::{
  BinaryOp, ConflictAction as IrConflictAction, ConflictClause as IrConflictClause,
  ConflictTarget as IrConflictTarget, DeleteStmt, FromItem, FuncCall, Ident, InsertSource,
  InsertStmt, IrExpr, IrStmt, JoinCondition, JoinKind, MergeAction, MergeSource, MergeStmt,
  MergeWhen, ObjectName, OrderByItem, ParamRef, QueryStmt, SelectCore, SelectItem, SetExpr,
  SetOpKind, TableRef, UnaryOp, UpdateStmt, WhenClause,
};
use hipstr::LocalHipStr;

use crate::{
  BindContext, CatalogView, ConstraintNotFoundError, Error, InsufficientPrivilegeError, Result,
  RoleContext,
  catalog::{SequenceMeta, SysCatalogProvider, TableSnapshot, ViewMeta},
  context::resolve_null_order,
  ir::{
    Assignment, BoundValue, ConflictAction as PlanConflictAction, DeleteNode, DmlSequencePlan,
    ExprTy, FkScan, HierarchyPath, HierarchyPlan, InsertNode, JoinNode, MergeActionPlan, MergeNode,
    MergeWhenPlan, OnConflictPlan, OuterRef, OutputCol, ParamInfo, PlanId, PlanIr, PlanNode,
    ProjectItem, ScanNode, SequenceCall, SequenceCallKind, SequencePlan, Slot, SortKey, SourceRef,
    StmtKind, SubqueryKind, SubqueryRef, SysViewScanNode, SystemColumn, UpdateNode, ViewScanNode,
    WindowFunc, WindowItem, WindowNode,
  },
};

/// Maximum nesting depth of queries and expressions handled by the binder.
const MAX_DEPTH: u16 = 1_000;
/// Maximum positional parameter number accepted from a client.
const MAX_PARAM_POSITION: u32 = 65_535;

/// Compares two folded identifiers under the dialect's column case rule.
fn ident_eq(case_sensitive: bool, left: &str, right: &str) -> bool {
  if case_sensitive {
    left == right
  } else {
    left.eq_ignore_ascii_case(right)
  }
}

/// Looks up one live column under the dialect's column case rule.
fn col_by_name<'a, D: SqlDialect>(table: &'a TableSnapshot, name: &str) -> Option<&'a ColumnMeta> {
  if D::COLUMN_CASE_SENSITIVE {
    table.col_by_name(name)
  } else {
    table
      .active_col_li()
      .find(|col| col.name.as_str().eq_ignore_ascii_case(name))
  }
}

/// Looks up one catalog table under the dialect's table case rule.
fn catalog_table<'a, C: CatalogView, D: SqlDialect>(
  catalog: &'a C,
  schema_id: SchemaId,
  name: &str,
) -> Option<&'a TableSnapshot> {
  if D::TABLE_CASE_SENSITIVE {
    catalog.table_by_name(schema_id, name)
  } else {
    catalog.table_by_name_fold(schema_id, name)
  }
}

/// Looks up one catalog view under the dialect's table case rule.
fn catalog_view<'a, C: CatalogView, D: SqlDialect>(
  catalog: &'a C,
  schema_id: SchemaId,
  name: &str,
) -> Option<&'a ViewMeta> {
  if D::TABLE_CASE_SENSITIVE {
    catalog.view_by_name(schema_id, name)
  } else {
    catalog.view_by_name_fold(schema_id, name)
  }
}

/// Row source of one resolved relation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum RelationKind {
  /// Ordinary base table.
  Table,
  /// View, scanned through [`PlanNode::ViewScan`].
  View {
    /// Stable view identifier.
    view_id: u32,
  },
  /// Synthesized system catalog, scanned through [`PlanNode::SysViewScan`].
  SysView,
}

/// One relation resolved from the catalog or the dialect system-catalog SPI.
struct BoundRelation {
  table: TableSnapshot,
  kind: RelationKind,
}

/// One target-list projection request.
struct OutSpec {
  expr: ExprId,
  sql_type: SqlType,
  type_mod: i32,
  nullable: bool,
  name: String,
}

/// Projection items and output metadata of one target list.
type TargetOut = (Vec<ProjectItem>, Vec<OutputCol>);

/// `RETURNING` item range and its output metadata.
type ReturningOut = (Range<u32>, Vec<OutputCol>);

/// Bound query body.
struct SelectOut {
  plan: PlanId,
  col_li: Vec<OutputCol>,
}

/// Output pseudo column slots of one hierarchical query.
#[derive(Clone)]
pub(super) struct HierarchyOut {
  /// Number of base columns before the pseudo columns.
  pub(super) base_width: u32,
  /// `CONNECT_BY_ISLEAF` slot.
  pub(super) isleaf: u32,
  /// `CONNECT_BY_ISCYCLE` slot.
  pub(super) iscycle: u32,
  /// One slot per `SYS_CONNECT_BY_PATH` projection.
  pub(super) path_li: Vec<u32>,
}

/// Pending sequence pseudocolumn slots of one target list.
pub(super) struct SequenceSlot {
  /// First appended column.
  pub(super) base: u32,
  /// Occurrences in binding order.
  pub(super) call_li: Vec<SequenceCall>,
  /// Next occurrence to hand out.
  pub(super) cursor: usize,
}

/// One lowered `GROUP BY` expression mapped to its output slot on `AggregateNode`.
#[derive(Clone)]
struct GroupKey {
  expr: IrExpr,
  slot: u32,
  ty: ExprTy,
}

/// Active grouping / aggregate binding context for one `SELECT`.
#[derive(Clone)]
struct AggState {
  input_scope: Scope,
  group_li: Vec<GroupKey>,
  group_cnt: u32,
  agg_cnt: u32,
}

/// Shared IR binder parameterized over the dialect policy and system catalog.
pub struct IrBinder<'c, C: CatalogView, D: SqlDialect, S: SysCatalogProvider = NoSysView> {
  catalog: &'c C,
  ctx: BindContext<D>,
  role: RoleContext,
  plan: PlanIr,
  query_depth: u16,
  sys: PhantomData<S>,
  /// Pseudo column slots visible inside a hierarchical query.
  hier_out: Option<HierarchyOut>,
  /// Column offset applied to every `PRIOR` operand of the current predicate.
  prior_offset: Option<u32>,
  /// `SYS_CONNECT_BY_PATH` projections known to the current query.
  path_li: Vec<HierarchyPath>,
  /// One slot per sequence pseudocolumn of the current target list.
  seq_slot: Option<SequenceSlot>,
  /// Active grouping and aggregate slots of the current `SELECT`.
  agg_ctx: Option<AggState>,
  /// Enclosing query scopes, nearest last. Correlated columns resolve here.
  outer_scope_li: Vec<Scope>,
}

impl<'c, C: CatalogView, D: SqlDialect, S: SysCatalogProvider> IrBinder<'c, C, D, S> {
  /// Creates a binder pinned to one catalog, session and role.
  pub fn new(catalog: &'c C, ctx: BindContext<D>, role: RoleContext) -> Self {
    Self {
      catalog,
      ctx,
      role,
      plan: PlanIr::new(),
      query_depth: 0,
      sys: PhantomData,
      hier_out: None,
      prior_offset: None,
      path_li: Vec::new(),
      seq_slot: None,
      agg_ctx: None,
      outer_scope_li: Vec::new(),
    }
  }

  /// Resolves the catalog policy of every sequence occurrence.
  ///
  /// `None` marks a name the binder snapshot does not hold; the executor then
  /// applies its own default policy instead of a fabricated catalog row.
  pub(super) fn sequence_meta_li(&self, call_li: &[SequenceCall]) -> Vec<Option<SequenceMeta>> {
    call_li
      .iter()
      .map(|call| self.sequence_meta_of(&call.name))
      .collect()
  }

  /// Resolves one sequence name against the effective search path.
  fn sequence_meta_of(&self, name: &str) -> Option<SequenceMeta> {
    for schema_name in self
      .ctx
      .search_path
      .iter()
      .map(LocalHipStr::as_str)
      .chain(iter::once(self.ctx.user_name.as_str()))
    {
      let Some(schema) = self.catalog.schema_by_name(self.ctx.db_id, schema_name) else {
        continue;
      };
      if let Some(meta) = self.catalog.sequence_by_name(schema.schema_id, name) {
        return Some(meta.clone());
      }
    }
    None
  }

  /// Lowers one shared IR statement into a flat plan.
  pub fn bind(mut self, stmt: &IrStmt) -> Result<PlanIr> {
    let (root, col_li, kind) = match stmt {
      IrStmt::Select(select) => {
        let out = self.bind_select(select)?;
        (out.plan, out.col_li, StmtKind::Select)
      }
      IrStmt::Insert(insert) => {
        let out = self.bind_insert(insert)?;
        (out.plan, out.col_li, StmtKind::Insert)
      }
      IrStmt::Update(update) => {
        let out = self.bind_update(update)?;
        (out.plan, out.col_li, StmtKind::Update)
      }
      IrStmt::Delete(delete) => {
        let out = self.bind_delete(delete)?;
        (out.plan, out.col_li, StmtKind::Delete)
      }
      IrStmt::Merge(merge) => {
        let out = self.bind_merge(merge)?;
        (out.plan, out.col_li, StmtKind::Merge)
      }
      IrStmt::Ddl(_)
      | IrStmt::Comment(_)
      | IrStmt::Synonym(_)
      | IrStmt::Show(_)
      | IrStmt::Set(_)
      | IrStmt::Use(_)
      | IrStmt::Transaction(_)
      | IrStmt::CreateRoutine(_)
      | IrStmt::DropRoutine { .. }
      | IrStmt::Call(_)
      | IrStmt::CreateTrigger(_)
      | IrStmt::DropTrigger { .. } => {
        return Err(Error::Unsupported(
          "shared IR statement family over the generic binder",
        ));
      }
    };
    self.plan.root = root;
    self.plan.stmt_kind = kind;
    for mut col in col_li {
      if col.sql_type == SqlType::Unknown {
        col.sql_type = SqlType::Text;
      }
      self.plan.push_output(col);
    }
    for info in &mut self.plan.param_li {
      if info.sql_type == SqlType::Unknown {
        info.sql_type = SqlType::Text;
      }
    }
    Ok(self.plan)
  }
}

/// Result type of an arithmetic operator over two operand types.
fn common_binary_type(left: SqlType, right: SqlType) -> SqlType {
  if left == right {
    return left;
  }
  if left == SqlType::Unknown {
    return right;
  }
  if right == SqlType::Unknown {
    return left;
  }
  let left_float = is_float_kind(left);
  let right_float = is_float_kind(right);
  if left_float || right_float {
    // A float operand keeps `float8`; `numeric` mixed with a float also
    // promotes to `float8` under PostgreSQL operator resolution.
    return SqlType::Float8;
  }
  if left == SqlType::Numeric || right == SqlType::Numeric {
    return SqlType::Numeric;
  }
  let (left_rank, left_signed) = integer_kind(left);
  let (right_rank, right_signed) = integer_kind(right);
  match (left_rank, right_rank) {
    (Some(left_rank), Some(right_rank)) => {
      mixed_integer_type(left_rank, left_signed, right_rank, right_signed)
    }
    _ => {
      if numeric_rank(left) >= numeric_rank(right) {
        left
      } else {
        right
      }
    }
  }
}

/// Picks an integer type wide enough for both operand domains.
///
/// A mixed signed/unsigned operand needs one extra bit for the unsigned
/// side, so `int4 + uint4` widens to `int8`, `int4 + uint8` widens to
/// `int128`, and `int128 + uint128` falls back to `numeric`.
fn mixed_integer_type(
  left_rank: u8,
  left_signed: bool,
  right_rank: u8,
  right_signed: bool,
) -> SqlType {
  let left_bit = rank_bit(left_rank);
  let right_bit = rank_bit(right_rank);
  if left_signed && right_signed {
    return signed_type(left_bit.max(right_bit));
  }
  if !left_signed && !right_signed {
    return unsigned_type(left_bit.max(right_bit));
  }
  let (signed_bits, unsigned_bits) = if left_signed {
    (left_bit, right_bit)
  } else {
    (right_bit, left_bit)
  };
  signed_type(signed_bits.max(unsigned_bits.saturating_add(1)))
}

/// Bit width of one integer width rank.
const fn rank_bit(rank: u8) -> u16 {
  match rank {
    1 => 8,
    2 => 16,
    3 => 32,
    4 => 64,
    5 => 128,
    _ => 0,
  }
}

/// Smallest signed integer type holding `bits` value bits.
const fn signed_type(bits: u16) -> SqlType {
  match bits {
    0..=8 => SqlType::Int1,
    9..=16 => SqlType::Int2,
    17..=32 => SqlType::Int4,
    33..=64 => SqlType::Int8,
    65..=128 => SqlType::Int128,
    _ => SqlType::Numeric,
  }
}

/// Smallest unsigned integer type holding `bits` value bits.
const fn unsigned_type(bits: u16) -> SqlType {
  match bits {
    0..=8 => SqlType::Uint1,
    9..=16 => SqlType::Uint2,
    17..=32 => SqlType::Uint4,
    33..=64 => SqlType::Uint8,
    65..=128 => SqlType::Uint128,
    _ => SqlType::Numeric,
  }
}

/// Width rank and signedness of an integer type.
const fn integer_kind(ty: SqlType) -> (Option<u8>, bool) {
  match ty {
    SqlType::Int1 => (Some(1), true),
    SqlType::Uint1 => (Some(1), false),
    SqlType::Int2 => (Some(2), true),
    SqlType::Uint2 => (Some(2), false),
    SqlType::Int4 => (Some(3), true),
    SqlType::Uint4 | SqlType::Oid => (Some(3), false),
    SqlType::Int8 => (Some(4), true),
    SqlType::Uint8 => (Some(4), false),
    SqlType::Int128 => (Some(5), true),
    SqlType::Uint128 => (Some(5), false),
    _ => (None, false),
  }
}

/// Whether a type belongs to the floating-point family.
const fn is_float_kind(ty: SqlType) -> bool {
  matches!(ty, SqlType::Float4 | SqlType::Float8)
}

/// Width ordering of the integer families, used to widen mixed arithmetic.
const fn numeric_rank(ty: SqlType) -> u8 {
  match ty {
    SqlType::Int1 | SqlType::Uint1 => 1,
    SqlType::Int2 | SqlType::Uint2 => 2,
    SqlType::Int4 | SqlType::Uint4 | SqlType::Oid => 3,
    SqlType::Int8 | SqlType::Uint8 => 4,
    SqlType::Int128 | SqlType::Uint128 => 5,
    _ => 0,
  }
}

/// Implicit system columns exposed by a base-table scan in `D`.
fn system_col_li<D: SqlDialect>(table: &TableSnapshot) -> Vec<SystemColumn> {
  D::IMPLICIT_SYS_COL_LI
    .iter()
    .filter_map(|name| {
      let sys = match *name {
        "tableoid" => SystemColumn::TableOid,
        "xmin" => SystemColumn::Xmin,
        "xmax" => SystemColumn::Xmax,
        "cmin" => SystemColumn::Cmin,
        "cmax" => SystemColumn::Cmax,
        "ctid" => SystemColumn::Ctid,
        _ => return None,
      };
      let folded = fold_name::<D>(sys.name());
      (!table
        .active_col_li()
        .any(|col| fold_name::<D>(col.name.as_str()) == folded))
      .then_some(sys)
    })
    .collect()
}

/// Primary-key columns that back an internal row identifier but stay hidden
/// from `*` expansion.
///
/// MariaDB stores a table declared without an explicit `PRIMARY KEY` under an
/// implicit `_rowid` column whose lifecycle state is `Absent`. Data-modification
/// statements still need to read and project that slot, so the binder exposes
/// it as a star-hidden column while leaving user-visible queries unchanged.
fn hidden_pk_col_li<D: SqlDialect>(table: &TableSnapshot) -> Vec<&ColumnMeta> {
  if !D::HAS_HIDDEN_ROWID_PK {
    return Vec::new();
  }
  table
    .meta
    .constraint_li
    .iter()
    .find(|constraint| constraint.kind == ConstraintKind::PrimaryKey)
    .map(|constraint| {
      constraint
        .col_li
        .iter()
        .filter_map(|col_id| table.meta.column(*col_id))
        .filter(|col| !col.dropped && !col.state.is_public())
        .collect()
    })
    .unwrap_or_default()
}

/// Row slot of the leading primary-key column, or `None` without a primary key.
fn primary_key_slot(table: &TableSnapshot) -> Option<u32> {
  for constraint in &table.meta.constraint_li {
    if constraint.kind != ConstraintKind::PrimaryKey {
      continue;
    }
    let Some(first) = constraint.col_li.first() else {
      continue;
    };
    if let Some(slot) = table.active_col_li().position(|col| col.col_id == *first) {
      return u32::try_from(slot).ok();
    }
  }
  None
}

/// Folds one identifier with the dialect rules.
fn fold<D: SqlDialect>(ident: &anydb_sql_ir::Ident) -> String {
  let mut out = String::new();
  D::fold_ident(ident.as_str(), ident.quoted, &mut out);
  out
}

/// Expands one search-path entry and folds it with the dialect rules.
fn fold_path_entry<D: SqlDialect>(raw: &str, user_name: &str) -> String {
  if raw == "$user" || raw == "\"$user\"" {
    fold_name::<D>(user_name)
  } else {
    fold_name::<D>(raw)
  }
}

/// Folds a catalog or path spelling that was never quoted.
fn fold_name<D: SqlDialect>(name: &str) -> String {
  let mut out = String::new();
  D::fold_ident(name, false, &mut out);
  out
}

/// Alias used by a table source, defaulting to the relation name.
fn alias_of<D: SqlDialect>(alias: Option<&anydb_sql_ir::Ident>, table: &TableSnapshot) -> String {
  alias.map_or_else(|| fold_name::<D>(table.meta.name.as_str()), fold::<D>)
}

/// Output name derived from an expression when no alias is present.
fn output_name<D: SqlDialect>(expr: &IrExpr) -> String {
  match expr {
    IrExpr::Column { name, .. } => fold::<D>(name),
    IrExpr::FuncCall(call) => call
      .name
      .last()
      .map_or_else(|| String::from("?column?"), fold::<D>),
    _ => String::from("?column?"),
  }
}

/// Whether the shared infix operator yields a boolean predicate.
const fn is_predicate(op: BinaryOp) -> bool {
  matches!(
    op,
    BinaryOp::Eq
      | BinaryOp::NotEq
      | BinaryOp::Lt
      | BinaryOp::LtEq
      | BinaryOp::Gt
      | BinaryOp::GtEq
      | BinaryOp::IsDistinctFrom
      | BinaryOp::IsNotDistinctFrom
  )
}

/// Maps a shared infix operator to the executor operator.
const fn lower_binary_op(op: BinaryOp) -> PlanBinaryOp {
  match op {
    BinaryOp::Add => PlanBinaryOp::Add,
    BinaryOp::Sub => PlanBinaryOp::Sub,
    BinaryOp::Mul => PlanBinaryOp::Mul,
    BinaryOp::Div => PlanBinaryOp::Div,
    BinaryOp::Rem => PlanBinaryOp::Mod,
    BinaryOp::Concat => PlanBinaryOp::Concat,
    BinaryOp::Eq => PlanBinaryOp::Eq,
    BinaryOp::NotEq => PlanBinaryOp::Ne,
    BinaryOp::Lt => PlanBinaryOp::Lt,
    BinaryOp::LtEq => PlanBinaryOp::Le,
    BinaryOp::Gt => PlanBinaryOp::Gt,
    BinaryOp::GtEq => PlanBinaryOp::Ge,
    BinaryOp::BitAnd => PlanBinaryOp::BitAnd,
    BinaryOp::BitOr => PlanBinaryOp::BitOr,
    BinaryOp::BitXor => PlanBinaryOp::BitXor,
    BinaryOp::IsDistinctFrom | BinaryOp::IsNotDistinctFrom => PlanBinaryOp::Eq,
    BinaryOp::And | BinaryOp::Or => PlanBinaryOp::Eq,
  }
}

mod agg;
mod catalog;
mod conflict;
mod dml;
mod expr;
mod expr_ops;
mod oracle;
mod oracle_func;
mod scope;
mod select;

use scope::Scope;
