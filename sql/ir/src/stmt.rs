use crate::{
  ddl::DdlStmt,
  expr::IrExpr,
  ident::{Ident, ObjectName},
};

/// Null placement for an `ORDER BY` item.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum NullOrder {
  /// `NULLS FIRST`.
  First,
  /// `NULLS LAST`.
  Last,
}

/// Sort direction for an `ORDER BY` item or an index column.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum SortDirection {
  /// Ascending order.
  Ascending,
  /// Descending order.
  Descending,
}

/// One common table expression.
#[derive(Debug, Clone, PartialEq)]
pub struct Cte {
  /// Name visible to the main query.
  pub name: Ident,
  /// Optional column name list.
  pub column_li: Vec<Ident>,
  /// Query that produces the rows.
  pub query: Box<SelectStmt>,
  /// `None` leaves the materialization decision to the planner.
  pub materialized: Option<bool>,
}

/// One item of a `SELECT` target list.
#[derive(Debug, Clone, PartialEq)]
pub struct SelectItem {
  /// Produced expression.
  pub expr: IrExpr,
  /// Optional output alias.
  pub alias: Option<Ident>,
}

/// Join flavour.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum JoinKind {
  /// `INNER JOIN`.
  Inner,
  /// `LEFT [OUTER] JOIN`.
  Left,
  /// `RIGHT [OUTER] JOIN`.
  Right,
  /// `FULL [OUTER] JOIN`.
  Full,
  /// `CROSS JOIN`.
  Cross,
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
    query: Box<SelectStmt>,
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
    /// Optional `ON` predicate.
    on: Option<IrExpr>,
    /// Optional `USING` column list.
    using_li: Vec<Ident>,
  },
}

/// One `ORDER BY` item.
#[derive(Debug, Clone, PartialEq)]
pub struct OrderByItem {
  /// Sort key.
  pub expr: IrExpr,
  /// Sort direction.
  pub direction: SortDirection,
  /// Optional explicit null placement.
  pub nulls: Option<NullOrder>,
}

/// Set operator that combines two queries.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum SetOperator {
  /// `UNION`.
  Union,
  /// `INTERSECT`.
  Intersect,
  /// `EXCEPT`.
  Except,
}

/// Set operation appended to a query body.
#[derive(Debug, Clone, PartialEq)]
pub struct SetOpClause {
  /// Operator.
  pub op: SetOperator,
  /// Whether duplicates are preserved.
  pub all: bool,
  /// Right-hand query.
  pub query: Box<SelectStmt>,
}

/// Dialect-neutral `SELECT` statement.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct SelectStmt {
  /// Common table expressions, in declaration order.
  pub with_li: Vec<Cte>,
  /// Whether the target list is `DISTINCT`.
  pub distinct: bool,
  /// Target expressions.
  pub item_li: Vec<SelectItem>,
  /// From items; empty means a dialect-provided implicit source such as
  /// Oracle `DUAL`.
  pub from_li: Vec<FromItem>,
  /// Optional `WHERE` predicate.
  pub where_clause: Option<IrExpr>,
  /// `GROUP BY` expressions.
  pub group_by_li: Vec<IrExpr>,
  /// Optional `HAVING` predicate.
  pub having: Option<IrExpr>,
  /// `ORDER BY` items.
  pub order_by_li: Vec<OrderByItem>,
  /// Optional `LIMIT` expression.
  pub limit: Option<IrExpr>,
  /// Optional `OFFSET` expression.
  pub offset: Option<IrExpr>,
  /// Optional set operation applied to the main query.
  pub set_op: Option<SetOpClause>,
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
    where_clause: Option<IrExpr>,
  },
}

/// Conflict target of `INSERT ... ON CONFLICT`.
#[derive(Debug, Clone, PartialEq)]
pub struct ConflictClause {
  /// Infer the arbiter from these columns.
  pub column_li: Vec<Ident>,
  /// Or name an explicit constraint.
  pub constraint: Option<Ident>,
  /// Action taken when a conflict occurs.
  pub action: ConflictAction,
}

/// Row source of an `INSERT`.
#[derive(Debug, Clone, PartialEq)]
pub enum InsertSource {
  /// `VALUES (...), (...)`; each inner vector is one row.
  RowList(Vec<Vec<IrExpr>>),
  /// `INSERT ... SELECT`.
  Query(Box<SelectStmt>),
  /// `DEFAULT VALUES`.
  DefaultRow,
}

/// Dialect-neutral `INSERT` statement.
#[derive(Debug, Clone, PartialEq)]
pub struct InsertStmt {
  /// Common table expressions.
  pub with_li: Vec<Cte>,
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
}

/// Dialect-neutral `UPDATE` statement.
#[derive(Debug, Clone, PartialEq)]
pub struct UpdateStmt {
  /// Common table expressions.
  pub with_li: Vec<Cte>,
  /// Target table.
  pub table: ObjectName,
  /// Optional target alias.
  pub alias: Option<Ident>,
  /// Assignments in source order.
  pub set_li: Vec<Assignment>,
  /// Additional `FROM` items.
  pub from_li: Vec<FromItem>,
  /// Optional `WHERE` predicate.
  pub where_clause: Option<IrExpr>,
  /// `RETURNING` items.
  pub returning_li: Vec<SelectItem>,
}

/// Dialect-neutral `DELETE` statement.
#[derive(Debug, Clone, PartialEq)]
pub struct DeleteStmt {
  /// Common table expressions.
  pub with_li: Vec<Cte>,
  /// Target table.
  pub table: ObjectName,
  /// Optional target alias.
  pub alias: Option<Ident>,
  /// `USING` items.
  pub using_li: Vec<FromItem>,
  /// Optional `WHERE` predicate.
  pub where_clause: Option<IrExpr>,
  /// `RETURNING` items.
  pub returning_li: Vec<SelectItem>,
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
    query: Box<SelectStmt>,
    /// Alias required by the merge clauses.
    alias: Ident,
  },
}

/// Whether a `MERGE` arm matches a target row.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum MergeMatch {
  /// `WHEN MATCHED`.
  Matched,
  /// `WHEN NOT MATCHED`.
  NotMatched,
  /// `WHEN NOT MATCHED BY SOURCE`.
  NotMatchedBySource,
}

/// Action of one `MERGE` arm.
#[derive(Debug, Clone, PartialEq)]
pub enum MergeAction {
  /// Update the matched target row.
  Update {
    /// Assignments in source order.
    set_li: Vec<Assignment>,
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
  pub condition: Option<IrExpr>,
  /// Action performed by the arm.
  pub action: MergeAction,
}

/// Dialect-neutral `MERGE` statement.
#[derive(Debug, Clone, PartialEq)]
pub struct MergeStmt {
  /// Common table expressions.
  pub with_li: Vec<Cte>,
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
}

/// Target of a `SHOW` statement.
#[derive(Debug, Clone, PartialEq)]
pub enum ShowTarget {
  /// One configuration variable.
  Variable(Ident),
  /// All configuration variables.
  VariableList,
  /// All databases.
  DatabaseList,
  /// All schemas.
  SchemaList,
  /// All tables, optionally filtered by schema.
  TableList {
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
}

/// Dialect-neutral `SHOW` statement.
#[derive(Debug, Clone, PartialEq)]
pub struct ShowStmt {
  /// Requested object class.
  pub target: ShowTarget,
  /// Optional `LIKE` filter.
  pub filter: Option<String>,
}

/// One parsed statement in the shared representation.
#[derive(Debug, Clone, PartialEq)]
pub enum IrStmt {
  /// Query statement.
  Select(Box<SelectStmt>),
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
  Show(ShowStmt),
}
