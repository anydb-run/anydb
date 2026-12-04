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
mod parser;
mod shared;
mod stmt;

pub use ddl::{
  AlterTableAction, ColumnDef, DdlAction, DdlStmt, IndexColumn, IndexDef, ReferentialAction,
  SequenceDef, TableConstraint, TableDef, ViewDef,
};
pub use error::{Error, Result};
pub use expr::{BinaryOp, IrExpr, TypeName, UnaryOp, WhenClause};
pub use ident::{Ident, ObjectName};
pub use parser::{SqlParserSpi, parse_sql};
pub use shared::{
  FrameExclusion, FrameUnit, JoinKind, LockStrength, LockWait, MergeMatch, NullOrder,
  PolicyCommand, SortDir,
};
pub use stmt::{
  Assignment, ConflictAction, ConflictClause, Cte, DeleteStmt, FromItem, InsertSource, InsertStmt,
  IrStmt, MergeAction, MergeSource, MergeStmt, MergeWhen, OrderByItem, SelectItem, SelectStmt,
  SetOpClause, SetOperator, ShowStmt, ShowTarget, TableRef, UpdateStmt,
};
