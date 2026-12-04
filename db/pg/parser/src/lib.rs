//! PostgreSQL 19 SQL front end: a single-pass DFA lexer, a flat `AstArena`
//! and a recursive-descent parser covering queries, DML, DDL, privileges,
//! transactions and diagnostic statements.
//!
//! The lexer borrows identifiers and literals from the source, probes a
//! compile-time `phf` keyword table, and never backtracks. Expressions and
//! statements live in one contiguous node pool addressed by [`ExprAstId`] and
//! [`StmtId`], so parsing allocates no per-node `Box` or nested `Vec`.
//! Statement families outside the modelled grammar are validated token by
//! token and kept as [`Stmt::Generic`].
//!
//! Native types `i8`, `u8`, `u16`, `u32`, `u64`, `i128`, `u128` and the
//! aliases `i16`, `i32`, `i64`, `f32`, `f64` resolve to [`anydb_base::SqlType`],
//! and `:name` named parameters are accepted beside PostgreSQL `$n`.

mod ast;
mod error;
mod ir;
mod keyword;
mod keyword_table;
mod lexer;
mod parser;
mod repl;
mod span;
mod token;

pub use ast::{
  Alias, AlterAction, AlterActionKind, AlterExtensionAction, AlterExtensionDef, AlterObject,
  AlterPublication, AlterStmt, AlterSubscription, AlterTable, AlterTenant, AnalyzeStmt, Assign,
  AstArena, CallStmt, ColumnDef, CommentStmt, ConflictAction, ConflictTarget, Constraint,
  CopyDirection, CopyOption, CopyStmt, CopyTarget, CopyValue, CreateExtensionDef, CreateObject,
  CreateStmt, Cte, DatabaseDef, DeallocateStmt, DeleteStmt, DiscardKind, DiscardStmt, Distinct,
  DoStmt, DropBehavior, DropKind, DropStmt, ExecuteStmt, ExplainOption, ExplainStmt, Expr,
  ExprAstId, FetchClause, FrameBound, FrameClause, FrameExclusion, FrameUnit, FromItem, FromKind,
  FunctionArg, FunctionDef, GenericDef, GenericStmt, GrantObject, GrantStmt, GroupingSet, Ident,
  IndexDef, IndexElem, InsertSource, InsertStmt, Join, JoinKind, Limit, ListenStmt, Literal,
  LockStrength, LockWait, LockingClause, MergeAction, MergeMatch, MergeSource, MergeStmt,
  MergeWhen, Node, NodeId, NodeList, NotifyStmt, NullOrder, OnConflict, OrderByItem, Parsed,
  PolicyCommand, PolicyDef, PrepareStmt, PublicationAction, PublicationDef, PublicationTable,
  RefreshMatViewStmt, ResetStmt, Returning, RoleDef, SchemaDef, SelectCore, SelectStmt,
  SelectTarget, SequenceDef, SetExpr, SetOp, SetStmt, ShowStmt, SortDir, Stmt, StmtId, StmtOption,
  StmtOptionValue, SubscriptionAction, SubscriptionDef, TableConstraint, TableDef, TenantAction,
  TenantDef, TransactionKind, TransactionStmt, TriggerDef, TriggerTiming, TruncateStmt, TypeDef,
  TypeDefKind, TypeName, UnaryOp, UnlistenStmt, UpdateStmt, UseTenantStmt, VacuumStmt, ViewDef,
  WhenClause, WindowDef, WithClause,
};
pub use error::{
  Error, ErrorKind, Result, SQLSTATE_INVALID_ESCAPE, SQLSTATE_PROGRAM_LIMIT_EXCEEDED,
  SQLSTATE_SYNTAX_ERROR,
};
pub use ir::{PgParser, parse_ir};
pub use keyword::{KeywordCategory, KeywordInfo, lookup, word::*};
pub use lexer::Lexer;
pub use parser::{parse, parse_expression};
pub use repl::{
  CreateReplicationSlot, DropReplicationSlot, ReplicationCmd, ReplicationKind, ReplicationOption,
  StartReplication, parse_replication_cmd,
};
pub use span::Span;
pub use token::{NumKind, StrKind, Tag, Token, TokenKind};
