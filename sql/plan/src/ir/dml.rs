//! Data-modifying plan nodes: INSERT, UPDATE, DELETE, MERGE, COPY and DDL.

use core::{mem::size_of, ops::Range};

use anydb_base::{ColId, IndexId, LockStrength, LockWait, PrivFlag, ScopeId, TableId};
use anydb_expr::ExprId;
use anydb_sql_ir::ParamRef;
use hipstr::LocalHipStr;

use super::{node::SystemColumn, slot::PlanId, vec_heap_bytes};

/// One `SET column = value` assignment.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Assignment {
  /// Assigned column.
  pub col_id: ColId,
  /// Bound value.
  pub value: ExprId,
}

/// Conflict action of `ON CONFLICT`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ConflictAction {
  /// `DO NOTHING`.
  Nothing,
  /// `DO UPDATE SET ... [WHERE ...]`.
  Update {
    /// Index into [`PlanRef::assignment_li`].
    set_li: Range<u32>,
    /// Optional conflict `WHERE`.
    where_clause: Option<ExprId>,
  },
  /// `DO SELECT [FOR ...] [WHERE ...]`.
  Select {
    /// Row-locking strength taken on the conflicting row.
    lock_mode: Option<LockStrength>,
    /// Optional conflict `WHERE`.
    where_clause: Option<ExprId>,
  },
}

/// Bound `ON CONFLICT` clause.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OnConflictPlan {
  /// Index into [`PlanRef::col_ref_li`].
  pub target_li: Range<u32>,
  /// Unique indexes that can enforce an expression arbiter.
  ///
  /// A plain column arbiter is described by `target_li`; an expression arbiter
  /// has no columns, so the binder records the exact indexes it inferred here.
  pub arbiter_index_li: Vec<IndexId>,
  /// Conflict target predicate.
  pub where_clause: Option<ExprId>,
  /// Row-security filter applied to the existing conflicting row.
  pub using_filter: Option<ExprId>,
  /// Row-security `WITH CHECK` predicate applied to the replacement row.
  pub check: Option<ExprId>,
  /// Conflict action.
  pub action: ConflictAction,
  /// Target-table privileges the executor must require.
  pub required_priv: PrivFlag,
}

/// One generated column whose allocation can wait for the arbiter probe.
///
/// PostgreSQL `GENERATED ... AS IDENTITY` and `SERIAL` columns allocate a
/// value before the insert reaches the table. When every such column is
/// absent from the explicit insert list and from the arbiter key, the executor
/// can probe the arbiter index first and allocate only on the insert path,
/// keeping `ON CONFLICT` conflict paths free of ID gaps.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DeferredAutoIdCol {
  /// Generated column left to the executor.
  pub col_id: ColId,
}

/// Row-locking request attached to one base-table scan.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LockSpec {
  /// Scanned plan node.
  pub plan: PlanId,
  /// Lock strength.
  pub strength: LockStrength,
  /// Wait policy.
  pub wait: LockWait,
}

/// Resolved aliases of the `RETURNING WITH (OLD AS ..., NEW AS ...)` clause.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReturningOldNew {
  /// Alias exposing the pre-statement row.
  pub old_alias: LocalHipStr<'static>,
  /// Alias exposing the post-statement row.
  pub new_alias: LocalHipStr<'static>,
  /// Whether the `WITH (OLD AS ..., NEW AS ...)` form made both sides
  /// addressable; otherwise both aliases read the new row.
  pub explicit: bool,
}

/// Heap bytes behind one resolved alias pair.
///
/// The struct sits inline inside its DML node, so only the heap payload of
/// each alias is charged.
fn alias_heap_bytes(old_new: &ReturningOldNew) -> usize {
  old_new.old_alias.capacity() + old_new.new_alias.capacity()
}

/// Heap bytes behind one `RETURNING ... INTO` bind target list.
fn returning_into_heap_bytes(bind_li: &[ParamRef]) -> usize {
  bind_li
    .iter()
    .map(|bind| match bind {
      ParamRef::Named(name) => name.capacity(),
      ParamRef::Positional(_) => 0,
    })
    .sum()
}

/// `INSERT` node.
#[derive(Debug, Clone, PartialEq)]
pub struct InsertNode {
  /// Target table.
  pub table_id: TableId,
  /// Pinned schema signature.
  pub schema_sig: u64,
  /// Mode A isolation scope.
  pub scope_id: Option<ScopeId>,
  /// Target columns in [`PlanRef::col_ref_li`].
  pub col_li: Range<u32>,
  /// Source plan for `INSERT ... SELECT`.
  pub source_plan: Option<PlanId>,
  /// Source expressions in [`PlanRef::expr_ref_li`] for `VALUES`.
  pub source_li: Range<u32>,
  /// Columns per source row.
  pub row_len: u32,
  /// Row-security validation predicate.
  pub check: Option<ExprId>,
  /// `RETURNING` items.
  pub returning_li: Range<u32>,
  /// `RETURNING ... INTO` bind targets in item order.
  pub returning_into_li: Vec<ParamRef>,
  /// Resolved `OLD`/`NEW` aliases of `RETURNING WITH`.
  pub returning_old_new: Option<ReturningOldNew>,
  /// Generated columns whose allocation waits for the arbiter probe.
  pub deferred_auto_id_li: Vec<DeferredAutoIdCol>,
  /// Bound conflict clause.
  pub on_conflict: Option<OnConflictPlan>,
  /// Requested implicit system columns for `RETURNING`.
  pub sys_col_li: Vec<SystemColumn>,
  /// Foreign-key validation scans.
  pub fk_li: Range<u32>,
}

impl InsertNode {
  /// Heap bytes behind the boxed insert payload.
  ///
  /// The conflict clause and the alias pair sit inline inside the payload, so
  /// only their vector buffer and alias heap text are charged beside it.
  pub fn heap_bytes(&self) -> usize {
    size_of::<Self>()
      + vec_heap_bytes(&self.deferred_auto_id_li)
      + vec_heap_bytes(&self.sys_col_li)
      + vec_heap_bytes(&self.returning_into_li)
      + returning_into_heap_bytes(&self.returning_into_li)
      + self
        .on_conflict
        .as_ref()
        .map_or(0, |conflict| vec_heap_bytes(&conflict.arbiter_index_li))
      + self.returning_old_new.as_ref().map_or(0, alias_heap_bytes)
  }
}

/// `UPDATE` node.
#[derive(Debug, Clone, PartialEq)]
pub struct UpdateNode {
  /// Target table.
  pub table_id: TableId,
  /// Pinned schema signature.
  pub schema_sig: u64,
  /// Mode A isolation scope.
  pub scope_id: Option<ScopeId>,
  /// Assignments.
  pub assignment_li: Range<u32>,
  /// `FROM` plans.
  pub from_plan_li: Range<u32>,
  /// Row filter, including row security.
  pub filter: Option<ExprId>,
  /// Row-security validation predicate.
  pub check: Option<ExprId>,
  /// `RETURNING` items.
  pub returning_li: Range<u32>,
  /// `RETURNING ... INTO` bind targets in item order.
  pub returning_into_li: Vec<ParamRef>,
  /// Resolved `OLD`/`NEW` aliases of `RETURNING WITH`.
  pub returning_old_new: Option<ReturningOldNew>,
  /// Requested implicit system columns for `RETURNING`.
  pub sys_col_li: Vec<SystemColumn>,
  /// Foreign-key validation scans.
  pub fk_li: Range<u32>,
}

impl UpdateNode {
  /// Heap bytes behind the boxed update payload.
  pub fn heap_bytes(&self) -> usize {
    size_of::<Self>()
      + vec_heap_bytes(&self.sys_col_li)
      + vec_heap_bytes(&self.returning_into_li)
      + returning_into_heap_bytes(&self.returning_into_li)
      + self.returning_old_new.as_ref().map_or(0, alias_heap_bytes)
  }
}

/// `DELETE` node.
#[derive(Debug, Clone, PartialEq)]
pub struct DeleteNode {
  /// Target table.
  pub table_id: TableId,
  /// Pinned schema signature.
  pub schema_sig: u64,
  /// Mode A isolation scope.
  pub scope_id: Option<ScopeId>,
  /// `USING` plans.
  pub using_plan_li: Range<u32>,
  /// Row filter, including row security.
  pub filter: Option<ExprId>,
  /// `RETURNING` items.
  pub returning_li: Range<u32>,
  /// `RETURNING ... INTO` bind targets in item order.
  pub returning_into_li: Vec<ParamRef>,
  /// Resolved `OLD`/`NEW` aliases of `RETURNING WITH`.
  pub returning_old_new: Option<ReturningOldNew>,
  /// Requested implicit system columns for `RETURNING`.
  pub sys_col_li: Vec<SystemColumn>,
  /// Foreign-key validation scans.
  pub fk_li: Range<u32>,
}

impl DeleteNode {
  /// Heap bytes behind the boxed delete payload.
  pub fn heap_bytes(&self) -> usize {
    size_of::<Self>()
      + vec_heap_bytes(&self.sys_col_li)
      + vec_heap_bytes(&self.returning_into_li)
      + returning_into_heap_bytes(&self.returning_into_li)
      + self.returning_old_new.as_ref().map_or(0, alias_heap_bytes)
  }
}

/// One `MERGE` action.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MergeActionPlan {
  /// `DO NOTHING`.
  Nothing,
  /// `UPDATE SET ...`.
  Update {
    /// Index into [`PlanRef::assignment_li`].
    assignment_li: Range<u32>,
  },
  /// `INSERT (...) VALUES (...)`.
  Insert {
    /// Target columns in [`PlanRef::col_ref_li`].
    col_li: Range<u32>,
    /// Values in [`PlanRef::expr_ref_li`].
    value_li: Range<u32>,
  },
  /// `DELETE`.
  Delete,
}

/// One bound `MERGE` `WHEN` clause.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MergeWhenPlan {
  /// Match side.
  pub matched: anydb_sql_ir::MergeMatch,
  /// Optional `AND` condition.
  pub condition: Option<ExprId>,
  /// Per-action row-security `USING` predicate for matched `UPDATE`/`DELETE`.
  pub using_filter: Option<ExprId>,
  /// Row-security `WITH CHECK` predicate for this action.
  pub check: Option<ExprId>,
  /// Action taken.
  pub action: MergeActionPlan,
}

/// `MERGE` node.
#[derive(Debug, Clone, PartialEq)]
pub struct MergeNode {
  /// Target table.
  pub table_id: TableId,
  /// Pinned schema signature.
  pub schema_sig: u64,
  /// Mode A isolation scope.
  pub scope_id: Option<ScopeId>,
  /// Source rows.
  pub source: PlanId,
  /// `ON` join condition.
  pub on: ExprId,
  /// Row-security `USING` predicate over target rows.
  pub using_filter: Option<ExprId>,
  /// Index into [`PlanRef::merge_when_li`].
  pub when_li: Range<u32>,
  /// `RETURNING` items.
  pub returning_li: Range<u32>,
  /// `RETURNING ... INTO` bind targets in item order.
  pub returning_into_li: Vec<ParamRef>,
  /// Resolved `OLD`/`NEW` aliases of `RETURNING WITH`.
  pub returning_old_new: Option<ReturningOldNew>,
  /// Requested implicit system columns for `RETURNING`.
  pub sys_col_li: Vec<SystemColumn>,
  /// Foreign-key validation scans.
  pub fk_li: Range<u32>,
}

impl MergeNode {
  /// Heap bytes behind the boxed merge payload.
  pub fn heap_bytes(&self) -> usize {
    size_of::<Self>()
      + vec_heap_bytes(&self.sys_col_li)
      + vec_heap_bytes(&self.returning_into_li)
      + returning_into_heap_bytes(&self.returning_into_li)
      + self.returning_old_new.as_ref().map_or(0, alias_heap_bytes)
  }
}

/// Wire format of one `COPY` stream.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CopyFormat {
  /// PostgreSQL text format.
  Text,
  /// Comma-separated values.
  Csv,
  /// PostgreSQL binary format.
  Binary,
}

impl CopyFormat {
  /// Default field delimiter of this wire format.
  const fn delimiter(self) -> u8 {
    match self {
      Self::Csv => b',',
      Self::Text | Self::Binary => b'\t',
    }
  }

  /// Default SQL `NULL` token of this wire format.
  const fn null_str(self) -> &'static str {
    match self {
      Self::Csv => "",
      Self::Text | Self::Binary => "\\N",
    }
  }

  /// Default CSV quote byte; text and binary formats do not quote.
  const fn quote(self) -> u8 {
    match self {
      Self::Csv => b'"',
      Self::Text | Self::Binary => 0,
    }
  }

  /// Default escape byte of this wire format.
  const fn escape(self) -> u8 {
    match self {
      Self::Csv => b'"',
      Self::Text => b'\\',
      Self::Binary => 0,
    }
  }
}

/// Normalized options of one `COPY` statement.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CopyConfig {
  /// Wire format selected by the statement.
  pub format: CopyFormat,
  /// Field delimiter byte.
  pub delimiter: u8,
  /// Token that represents one SQL `NULL`.
  pub null_str: LocalHipStr<'static>,
  /// CSV quote byte.
  pub quote: u8,
  /// CSV escape byte.
  pub escape: u8,
  /// Whether the first record is a header line.
  pub header: bool,
  /// Zero-based input columns treated as `NULL` when quoted (`FORCE_NULL`).
  pub force_null_idx_li: Vec<u32>,
  /// Zero-based input columns whose `NULL` token stays data
  /// (`FORCE_NOT_NULL`).
  pub force_not_null_idx_li: Vec<u32>,
}

impl CopyConfig {
  /// Builds the default options of one wire format.
  pub fn new(format: CopyFormat) -> Self {
    Self {
      format,
      delimiter: format.delimiter(),
      null_str: format.null_str().into(),
      quote: format.quote(),
      escape: format.escape(),
      header: false,
      force_null_idx_li: Vec::new(),
      force_not_null_idx_li: Vec::new(),
    }
  }
}

/// `COPY` node.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CopyNode {
  /// Copied relation, or `None` for `COPY (query) TO`.
  pub table_id: Option<TableId>,
  /// Pinned schema signature.
  pub schema_sig: u64,
  /// Mode A isolation scope.
  pub scope_id: Option<ScopeId>,
  /// Copied columns in [`PlanRef::col_ref_li`].
  pub col_li: Range<u32>,
  /// Copied query.
  pub query: Option<PlanId>,
  /// Whether data flows into the relation.
  pub from_stdin: bool,
  /// Normalized `COPY` options.
  pub config: CopyConfig,
  /// Output column names used by `COPY TO ... HEADER`.
  pub header_name_li: Vec<Box<str>>,
}

/// DDL family validated by the binder.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DdlKind {
  /// `CREATE ORG`.
  CreateOrg,
  /// `ALTER ORG`.
  AlterOrg,
  /// `DROP ORG`.
  DropOrg,
  /// `CREATE PUBLICATION`.
  CreatePublication,
  /// `ALTER PUBLICATION`.
  AlterPublication,
  /// `DROP PUBLICATION`.
  DropPublication,
  /// `CREATE SUBSCRIPTION`.
  CreateSubscription,
  /// `ALTER SUBSCRIPTION`.
  AlterSubscription,
  /// `DROP SUBSCRIPTION`.
  DropSubscription,
  /// `CREATE EXTENSION`.
  CreateExtension,
  /// `ALTER EXTENSION`.
  AlterExtension,
  /// `DROP EXTENSION`.
  DropExtension,
}

/// Validated DDL node.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DdlNode {
  /// DDL family.
  pub kind: DdlKind,
  /// Object name.
  pub name: Box<str>,
  /// Referenced relation names.
  pub relation_name_li: Vec<Box<str>>,
}

impl DdlNode {
  /// Heap bytes behind the boxed DDL payload.
  ///
  /// A `Box<str>` allocates exactly its text, so each owned name charges its
  /// length beside the name-vector buffer.
  pub fn heap_bytes(&self) -> usize {
    size_of::<Self>()
      + self.name.len()
      + vec_heap_bytes(&self.relation_name_li)
      + self
        .relation_name_li
        .iter()
        .map(|name| name.len())
        .sum::<usize>()
  }
}

/// One `EXPLAIN` option key and value.
pub type ExplainOption = (Box<str>, Box<str>);

/// `EXPLAIN` node.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExplainNode {
  /// Explained plan.
  pub input: PlanId,
  /// Requested options such as `analyze`, `format`.
  pub option_li: Vec<ExplainOption>,
}

impl ExplainNode {
  /// Heap bytes behind the boxed explain payload.
  ///
  /// Every option pair owns two `Box<str>` allocations, charged at their
  /// exact text length beside the option-vector buffer.
  pub fn heap_bytes(&self) -> usize {
    size_of::<Self>()
      + vec_heap_bytes(&self.option_li)
      + self
        .option_li
        .iter()
        .map(|(key, value)| key.len() + value.len())
        .sum::<usize>()
  }
}
