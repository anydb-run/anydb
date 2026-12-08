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
  AstArena, ExprAstId, Ident, NamedArg, Node, NodeId, NodeList, Parsed, StmtId,
  alter::{
    AlterAction, AlterActionKind, AlterExtensionAction, AlterExtensionDef, AlterObject,
    AlterPublication, AlterStmt, AlterSubscription, AlterTable, AlterTenant, DropBehavior,
    DropKind, DropStmt, PublicationAction, SubscriptionAction, TenantAction,
  },
  ddl::{
    ColumnDef, Constraint, CreateExtensionDef, CreateObject, CreateStmt, DatabaseDef, FunctionArg,
    FunctionDef, IndexDef, IndexElem, PolicyDef, PublicationDef, PublicationTable, RoleDef,
    SchemaDef, SequenceDef, SubscriptionDef, TableConstraint, TableDef, TenantDef, TriggerDef,
    TriggerTiming, TypeDef, TypeDefKind, ViewDef,
  },
  dml::{
    Assign, ConflictAction, ConflictTarget, CopyDirection, CopyOption, CopyStmt, CopyTarget,
    CopyValue, DeleteStmt, InsertSource, InsertStmt, MergeAction, MergeSource, MergeStmt,
    MergeWhen, OnConflict, Returning, UpdateStmt,
  },
  expr::{Expr, Literal, UnaryOp},
  select::{
    Alias, Cte, Distinct, FetchClause, FrameBound, FrameClause, FromItem, FromKind, GroupingSet,
    Join, Limit, LockingClause, OrderByItem, SelectCore, SelectStmt, SelectTarget, SetExpr, SetOp,
    TypeName, WhenClause, WindowDef, WithClause,
  },
  stmt::{
    AnalyzeStmt, CallStmt, CommentStmt, DeallocateStmt, DiscardKind, DiscardStmt, DoStmt,
    ExecuteStmt, ExplainOption, ExplainStmt, GenericDef, GenericStmt, GrantObject, GrantStmt,
    ListenStmt, NotifyStmt, PrepareStmt, RefreshMatViewStmt, ResetStmt, SetStmt, ShowStmt, Stmt,
    StmtOption, StmtOptionValue, TransactionKind, TransactionStmt, TruncateStmt, UnlistenStmt,
    UseTenantStmt, VacuumStmt,
  },
};
pub use error::{Error, ErrorKind, Result};
pub use ir::{PgParser, parse_ir};
pub use keyword::{KeywordCategory, KeywordInfo, lookup, word::*};
pub use lexer::Lexer;
pub use parser::{
  DEFAULT_MAX_DEPTH, ParseOpt, parse, parse_expression, parse_expression_with, parse_with,
};
pub use repl::{
  CreateReplicationSlot, DropReplicationSlot, ReplicationCmd, ReplicationKind, ReplicationOption,
  StartReplication, parse_replication_cmd,
};
pub use span::Span;
pub use token::{NumKind, StrKind, Tag, Token, TokenKind};
