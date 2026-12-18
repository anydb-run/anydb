use anydb_base::{LockStrength, LockWait};

use crate::{
  ddl::{CallStmt, DdlStmt, RoutineDef, RoutineKind, TriggerDef},
  expr::{IrExpr, ParamRef},
  ident::{Ident, ObjectName},
  oracle::HierarchyQuery,
  session::{CommentStmt, SetStmt, SynonymStmt, UseStmt},
  shared::{JoinKind, MergeMatch, NullOrder, SetOpKind, SortDir},
};

/// One common table expression.
#[derive(Debug, Clone, PartialEq)]
pub struct Cte {
  /// Name visible to the main query.
  pub name: Ident,
  /// Optional column name list.
  pub column_li: Vec<Ident>,
  /// Query that produces the rows; PostgreSQL also allows DML with `RETURNING`.
  pub query: Box<IrStmt>,
  /// `None` leaves the materialization decision to the planner.
  pub materialized: Option<bool>,
}

/// `WITH [RECURSIVE] ...` clause shared by query and DML statements.
#[derive(Debug, Clone, PartialEq)]
pub struct WithClause {
  /// Whether `RECURSIVE` was present.
  pub recursive: bool,
  /// Common table expressions in declaration order.
  pub cte_li: Vec<Cte>,
}

/// One item of a `SELECT` target list.
#[derive(Debug, Clone, PartialEq)]
pub struct SelectItem {
  /// Produced expression.
  pub expr: IrExpr,
  /// Optional output alias.
  pub alias: Option<Ident>,
}

/// Join condition, encoded so mutually exclusive clauses cannot coexist.
#[derive(Debug, Clone, PartialEq)]
pub enum JoinCondition {
  /// No condition (`CROSS JOIN`).
  None,
  /// `ON <predicate>`.
  On(Box<IrExpr>),
  /// `USING (column, ...)`.
  Using(Vec<Ident>),
  /// `NATURAL JOIN`.
  Natural,
}

/// One item of a `FROM` clause.
#[derive(Debug, Clone, PartialEq)]
pub enum FromItem {
  /// Base table.
  Table {
    /// Table name.
    name: ObjectName,
    /// Optional alias.
    alias: Option<Ident>,
  },
  /// Derived table.
  Subquery {
    /// Subquery body.
    query: Box<QueryStmt>,
    /// Required alias for the derived table.
    alias: Option<Ident>,
  },
  /// Table function such as `generate_series`.
  FuncCall {
    /// Function name.
    name: ObjectName,
    /// Argument list.
    arg_li: Vec<IrExpr>,
    /// Optional alias.
    alias: Option<Ident>,
  },
  /// Join between two items.
  Join {
    /// Join flavour.
    kind: JoinKind,
    /// Left input.
    left: Box<FromItem>,
    /// Right input.
    right: Box<FromItem>,
    /// Join condition.
    condition: JoinCondition,
  },
}

/// One `ORDER BY` item.
#[derive(Debug, Clone, PartialEq)]
pub struct OrderByItem {
  /// Sort key.
  pub expr: IrExpr,
  /// Sort direction.
  pub direction: SortDir,
  /// Explicit or engine-default null placement.
  pub null_order: NullOrder,
}

/// One `SELECT` body without its outer clauses.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct SelectCore {
  /// Whether the target list is `DISTINCT`.
  pub distinct: bool,
  /// Target expressions.
  pub item_li: Vec<SelectItem>,
  /// From items; empty means a dialect-provided implicit source such as
  /// Oracle `DUAL`.
  pub from_li: Vec<FromItem>,
  /// Optional `WHERE` predicate.
  pub where_clause: Option<Box<IrExpr>>,
  /// `GROUP BY` expressions.
  pub group_by_li: Vec<IrExpr>,
  /// Optional `HAVING` predicate.
  pub having: Option<Box<IrExpr>>,
}

/// Recursive query body, matching PostgreSQL's `SetExpr`.
#[derive(Debug, Clone, PartialEq)]
pub enum SetExpr {
  /// A plain `SELECT` core.
  Select(Box<SelectCore>),
  /// A left-associative set operation.
  SetOp {
    /// Operator.
    op: SetOpKind,
    /// Whether duplicates are preserved.
    all: bool,
    /// Left input.
    left: Box<SetExpr>,
    /// Right input.
    right: Box<SetExpr>,
  },
  /// A `VALUES (...), (...)` body.
  Values(Vec<Vec<IrExpr>>),
}

impl Default for SetExpr {
  fn default() -> Self {
    Self::Select(Box::default())
  }
}

/// Row-locking clause of a query.
#[derive(Debug, Clone, PartialEq)]
pub struct LockingClause {
  /// Lock strength.
  pub strength: LockStrength,
  /// `OF table, ...` restrictions.
  pub of_li: Vec<ObjectName>,
  /// Wait policy.
  pub wait: LockWait,
}

/// Outer query: `WITH`, a recursive body and the clauses that apply after the
/// body, matching PostgreSQL's `Query` node.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct QueryStmt {
  /// Common table expressions.
  pub with: Option<Box<WithClause>>,
  /// Query body.
  pub body: SetExpr,
  /// Oracle `START WITH ... CONNECT BY` clause.
  pub hierarchy: Option<Box<HierarchyQuery>>,
  /// Whether `ORDER BY` was spelled `ORDER SIBLINGS BY`.
  pub sibling_order: bool,
  /// `ORDER BY` items.
  pub order_by_li: Vec<OrderByItem>,
  /// Optional `LIMIT` expression.
  pub limit: Option<Box<IrExpr>>,
  /// Optional `OFFSET` expression.
  pub offset: Option<Box<IrExpr>>,
  /// Row-locking clauses.
  pub locking_li: Vec<LockingClause>,
}

/// Transaction isolation level requested by `BEGIN`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
pub enum IsolationLevel {
  /// Server default.
  #[default]
  Default,
  /// `READ UNCOMMITTED`.
  ReadUncommitted,
  /// `READ COMMITTED`.
  ReadCommitted,
  /// `REPEATABLE READ`.
  RepeatableRead,
  /// `SERIALIZABLE`.
  Serializable,
}

/// Transaction-control statement.
#[derive(Debug, Clone, PartialEq)]
pub enum TxnStmt {
  /// `BEGIN` / `START TRANSACTION`.
  Begin {
    /// Requested isolation level.
    isolation: IsolationLevel,
    /// Whether the transaction is read-only.
    read_only: bool,
  },
  /// `COMMIT`.
  Commit,
  /// `ROLLBACK`.
  Rollback,
  /// `SAVEPOINT name`.
  Savepoint(Ident),
  /// `RELEASE SAVEPOINT name`.
  ReleaseSavepoint(Ident),
  /// `ROLLBACK TO SAVEPOINT name`.
  RollbackToSavepoint(Ident),
}

/// One `SET column = value` assignment.
#[derive(Debug, Clone, PartialEq)]
pub struct Assignment {
  /// Assigned column.
  pub target: Ident,
  /// New value.
  pub value: IrExpr,
}

/// Conflict action of `INSERT ... ON CONFLICT`.
#[derive(Debug, Clone, PartialEq)]
pub enum ConflictAction {
  /// `DO NOTHING`.
  DoNothing,
  /// `DO UPDATE SET ...`.
  DoUpdate {
    /// Assignments in source order.
    set_li: Vec<Assignment>,
    /// Optional predicate guarding the update.
    where_clause: Option<Box<IrExpr>>,
  },
}

/// Conflict target of `INSERT ... ON CONFLICT`.
#[derive(Debug, Clone, PartialEq)]
pub enum ConflictTarget {
  /// No explicit target.
  Any,
  /// Infer the arbiter from these columns and an optional partial predicate.
  ColumnList {
    /// Arbiter columns.
    column_li: Vec<Ident>,
    /// Optional partial-index predicate.
    where_clause: Option<Box<IrExpr>>,
  },
  /// Name an explicit constraint.
  Constraint(Ident),
}

/// Conflict clause of `INSERT ... ON CONFLICT`.
#[derive(Debug, Clone, PartialEq)]
pub struct ConflictClause {
  /// Conflict target.
  pub target: ConflictTarget,
  /// Action taken when a conflict occurs.
  pub action: ConflictAction,
}

/// Row source of an `INSERT`.
#[derive(Debug, Clone, PartialEq)]
pub enum InsertSource {
  /// `VALUES (...), (...)`; each inner vector is one row.
  RowList(Vec<Vec<IrExpr>>),
  /// `INSERT ... SELECT`.
  Query(Box<QueryStmt>),
  /// `DEFAULT VALUES`.
  DefaultRow,
}

/// Dialect-neutral `INSERT` statement.
#[derive(Debug, Clone, PartialEq)]
pub struct InsertStmt {
  /// Common table expressions.
  pub with: Option<Box<WithClause>>,
  /// Target table.
  pub table: ObjectName,
  /// Optional target alias.
  pub alias: Option<Ident>,
  /// Optional target column list.
  pub column_li: Vec<Ident>,
  /// Row source.
  pub source: InsertSource,
  /// Optional conflict clause.
  pub on_conflict: Option<ConflictClause>,
  /// `RETURNING` items.
  pub returning_li: Vec<SelectItem>,
  /// `RETURNING ... INTO` bind targets in [`Self::returning_li`] order.
  ///
  /// Empty when the statement has no output bind list.
  pub returning_into_li: Vec<ParamRef>,
}

/// Dialect-neutral `UPDATE` statement.
#[derive(Debug, Clone, PartialEq)]
pub struct UpdateStmt {
  /// Common table expressions.
  pub with: Option<Box<WithClause>>,
  /// Target table.
  pub table: ObjectName,
  /// Optional target alias.
  pub alias: Option<Ident>,
  /// Assignments in source order.
  pub set_li: Vec<Assignment>,
  /// Additional `FROM` items.
  pub from_li: Vec<FromItem>,
  /// Optional `WHERE` predicate.
  pub where_clause: Option<Box<IrExpr>>,
  /// `RETURNING` items.
  pub returning_li: Vec<SelectItem>,
  /// `RETURNING ... INTO` bind targets in [`Self::returning_li`] order.
  pub returning_into_li: Vec<ParamRef>,
}

/// Dialect-neutral `DELETE` statement.
#[derive(Debug, Clone, PartialEq)]
pub struct DeleteStmt {
  /// Common table expressions.
  pub with: Option<Box<WithClause>>,
  /// Target table.
  pub table: ObjectName,
  /// Optional target alias.
  pub alias: Option<Ident>,
  /// `USING` items.
  pub using_li: Vec<FromItem>,
  /// Optional `WHERE` predicate.
  pub where_clause: Option<Box<IrExpr>>,
  /// `RETURNING` items.
  pub returning_li: Vec<SelectItem>,
  /// `RETURNING ... INTO` bind targets in [`Self::returning_li`] order.
  pub returning_into_li: Vec<ParamRef>,
}

/// A table reference with an optional alias.
#[derive(Debug, Clone, PartialEq)]
pub struct TableRef {
  /// Table name.
  pub name: ObjectName,
  /// Optional alias.
  pub alias: Option<Ident>,
}

/// Source of a `MERGE` statement.
#[derive(Debug, Clone, PartialEq)]
pub enum MergeSource {
  /// Base table.
  Table(TableRef),
  /// Derived table.
  Subquery {
    /// Subquery body.
    query: Box<QueryStmt>,
    /// Alias required by the merge clauses.
    alias: Ident,
  },
}

/// Action of one `MERGE` arm.
#[derive(Debug, Clone, PartialEq)]
pub enum MergeAction {
  /// Update the matched target row.
  Update {
    /// Assignments in source order.
    set_li: Vec<Assignment>,
    /// Oracle `DELETE WHERE` evaluated on the updated target row.
    delete_where: Option<Box<IrExpr>>,
  },
  /// Delete the matched target row.
  Delete,
  /// Insert a new target row.
  Insert {
    /// Optional target column list.
    column_li: Vec<Ident>,
    /// Source expressions for one row.
    value_li: Vec<IrExpr>,
  },
  /// Leave the target untouched.
  DoNothing,
}

/// One `WHEN ... THEN ...` arm of a `MERGE`.
#[derive(Debug, Clone, PartialEq)]
pub struct MergeWhen {
  /// Match class.
  pub match_kind: MergeMatch,
  /// Optional additional predicate.
  pub condition: Option<Box<IrExpr>>,
  /// Action performed by the arm.
  pub action: MergeAction,
}

/// Dialect-neutral `MERGE` statement.
#[derive(Debug, Clone, PartialEq)]
pub struct MergeStmt {
  /// Common table expressions.
  pub with: Option<Box<WithClause>>,
  /// Target table.
  pub target: TableRef,
  /// Row source.
  pub source: MergeSource,
  /// `ON` join predicate.
  pub on: IrExpr,
  /// `WHEN` arms in source order.
  pub when_li: Vec<MergeWhen>,
  /// `RETURNING` items.
  pub returning_li: Vec<SelectItem>,
  /// `RETURNING ... INTO` bind targets in [`Self::returning_li`] order.
  pub returning_into_li: Vec<ParamRef>,
}

/// Scope of one `SHOW VARIABLES` or `SHOW STATUS` statement.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum ShowScope {
  /// Session-scoped values (the default).
  #[default]
  Session,
  /// Server-wide values.
  Global,
}

/// Target of a `SHOW` statement.
#[derive(Debug, Clone, PartialEq)]
pub enum ShowTarget {
  /// One configuration variable.
  Variable(Ident),
  /// All configuration variables of one scope.
  VariableList {
    /// Requested scope.
    scope: ShowScope,
  },
  /// All server status counters of one scope.
  StatusList {
    /// Requested scope.
    scope: ShowScope,
  },
  /// All databases.
  DatabaseList,
  /// All schemas.
  SchemaList,
  /// All tables, optionally filtered by schema.
  TableList {
    /// Optional schema restriction.
    schema: Option<Ident>,
    /// Whether `FULL` asked for the table type column.
    full: bool,
  },
  /// Columns of one relation.
  ColumnList {
    /// Inspected relation.
    table: ObjectName,
    /// Optional schema restriction.
    schema: Option<Ident>,
    /// Whether `FULL` asked for collation and comment columns.
    full: bool,
  },
  /// Indexes of one relation.
  IndexList {
    /// Inspected relation.
    table: ObjectName,
    /// Optional schema restriction.
    schema: Option<Ident>,
  },
  /// Table status rows, optionally filtered by schema.
  TableStatus {
    /// Optional schema restriction.
    schema: Option<Ident>,
  },
  /// The `CREATE TABLE` text of one relation.
  CreateTable(ObjectName),
  /// The `CREATE DATABASE` text of one database.
  CreateDatabase(Ident),
  /// Supported storage engines.
  EngineList,
  /// Supported character sets.
  CharsetList {
    /// Optional `LIKE` pattern.
    pattern: Option<String>,
  },
  /// Supported collations.
  CollationList {
    /// Optional `LIKE` pattern.
    pattern: Option<String>,
  },
  /// Triggers of one schema.
  TriggerList {
    /// Optional schema restriction.
    schema: Option<Ident>,
  },
  /// Stored procedure definitions (`SHOW PROCEDURE STATUS`).
  ProcedureStatus,
  /// Stored function definitions (`SHOW FUNCTION STATUS`).
  FunctionStatus,
  /// Scheduled events of one schema (`SHOW EVENTS`).
  EventList {
    /// Optional schema restriction.
    schema: Option<Ident>,
  },
  /// Connected session list.
  ProcessList {
    /// Whether `FULL` was present.
    full: bool,
  },
  /// Grants of one account, or of the current session.
  GrantList {
    /// Optional account name.
    user: Option<Ident>,
    /// Optional account host.
    host: Option<String>,
  },
  /// Diagnostics of the previous statement.
  WarningList,
  /// Error diagnostics of the previous statement.
  ErrorList,
  /// `SHOW MASTER STATUS`.
  MasterStatus,
  /// `SHOW SLAVE STATUS`.
  SlaveStatus,
  /// `SHOW BINARY LOGS`.
  BinaryLogs,
  /// `SHOW BINLOG EVENTS` with its optional file and position filters.
  BinlogEvents {
    /// Binlog file selected by `IN`.
    log_name: Option<String>,
    /// First event position selected by `FROM`.
    from_pos: Option<u64>,
    /// Optional `LIMIT` row count.
    limit: Option<u64>,
    /// Optional `LIMIT` offset.
    offset: Option<u64>,
  },
}

/// Dialect-neutral `SHOW` statement.
#[derive(Debug, Clone, PartialEq)]
pub struct ShowStmt {
  /// Requested object class.
  pub target: ShowTarget,
  /// Optional `LIKE` filter.
  pub filter: Option<String>,
  /// Optional `WHERE` predicate over the rendered result columns.
  pub where_clause: Option<Box<IrExpr>>,
}

/// One parsed statement in the shared representation.
#[derive(Debug, Clone, PartialEq)]
pub enum IrStmt {
  /// Query statement.
  Select(Box<QueryStmt>),
  /// Insert statement.
  Insert(Box<InsertStmt>),
  /// Update statement.
  Update(Box<UpdateStmt>),
  /// Delete statement.
  Delete(Box<DeleteStmt>),
  /// Merge statement.
  Merge(Box<MergeStmt>),
  /// DDL statement.
  Ddl(Box<DdlStmt>),
  /// Show statement.
  Show(Box<ShowStmt>),
  /// Session variable assignment statement.
  Set(SetStmt),
  /// `COMMENT ON ... IS ...` statement.
  Comment(Box<CommentStmt>),
  /// `CREATE SYNONYM` or `DROP SYNONYM` statement.
  Synonym(Box<SynonymStmt>),
  /// Database selection statement.
  Use(UseStmt),
  /// Transaction-control statement.
  Transaction(TxnStmt),
  /// Stored procedure or function definition.
  CreateRoutine(Box<RoutineDef>),
  /// `DROP PROCEDURE` or `DROP FUNCTION`.
  DropRoutine {
    /// Dropped object class.
    kind: RoutineKind,
    /// Dropped routine names.
    name_li: Vec<ObjectName>,
    /// Whether `IF EXISTS` was present.
    if_exists: bool,
  },
  /// `CALL` of a stored procedure.
  Call(Box<CallStmt>),
  /// Trigger definition.
  CreateTrigger(Box<TriggerDef>),
  /// `DROP TRIGGER`.
  DropTrigger {
    /// Dropped trigger names.
    name_li: Vec<ObjectName>,
    /// Whether `IF EXISTS` was present.
    if_exists: bool,
  },
}
