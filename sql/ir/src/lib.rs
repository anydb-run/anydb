//! Engine-neutral SQL intermediate representation shared by the PostgreSQL,
//! MariaDB and Oracle front ends.
//!
//! A dialect parser folds its own catalog rules and produces the same
//! [`IrStmt`] tree. The shared binder, optimizer and executor then work on one
//! node set instead of three ASTs. The crate has no dependency on `db/*` or
//! `pg/*`; it only uses the scalar [`anydb_base::SqlType`] table so that
//! multi-dialect types survive the boundary.

#![cfg_attr(docsrs, feature(doc_cfg))]

mod ddl;
mod error;
mod expr;
mod ident;
mod oracle;
mod parse_guard;
mod parser;
mod session;
mod setof;
mod shared;
mod stmt;
mod storage;

pub use ddl::{
  AlterTableAction, ColumnDef, ConstraintKind, DdlAction, DdlStmt, GrantScope, IndexColumn,
  IndexDef, ReferentialAction, SequenceDef, TableConstraint, TableDef, UserIdent, UserSpec,
  ViewDef,
};
pub use error::{Error, Result};
pub use expr::{
  BinaryOp, FuncCall, IrExpr, ParamRef, TypeMod, TypeName, UnaryOp, WhenClause, WindowFrameBound,
  WindowSpec,
};
pub use ident::{Ident, ObjectName};
pub use oracle::{
  ConnectByClause, HierarchyQuery, HierarchySplit, MARK_CONNECT_BY, MARK_CONNECT_BY_NOCYCLE,
  MARK_ORDER_SIBLINGS, MARK_OUTER, MARK_PRIOR, MARK_START_WITH, OracleMarker, OuterJoinMark,
  PriorOperand,
};
pub use parse_guard::{DEFAULT_MAX_DEPTH, DEFAULT_MAX_NODE_CNT, ParseGuard, TokenCursor};
pub use parser::{SqlParserSpi, parse_sql, parse_sql_with};
pub use session::{
  CommentStmt, CommentTarget, SetScope, SetStmt, SetValue, SynonymStmt, UseStmt, VarAssignment,
};
pub use setof::{SetofColumn, SetofShape, TableFunction};
pub use shared::{
  FrameExclusion, FrameUnit, JoinKind, MergeMatch, NullOrder, PolicyCommand, SetOpKind, SortDir,
};
pub use stmt::{
  Assignment, ConflictAction, ConflictClause, ConflictTarget, Cte, DeleteStmt, FromItem,
  InsertSource, InsertStmt, IrStmt, IsolationLevel, JoinCondition, LockingClause, MergeAction,
  MergeSource, MergeStmt, MergeWhen, OrderByItem, QueryStmt, SelectCore, SelectItem, SetExpr,
  ShowScope, ShowStmt, ShowTarget, TableRef, TxnStmt, UpdateStmt, WithClause,
};
pub use storage::{AutoIncrement, StorageOption};
