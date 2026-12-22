//! SQL statement classification and parser SPI contracts.

use crate::error::{SqlErr, SqlResult};

/// Coarse category of a parsed SQL statement.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum StmtKind {
  /// `SELECT` or `WITH ... SELECT` query.
  Select,
  /// `INSERT` statement.
  Insert,
  /// `UPDATE` statement.
  Update,
  /// `DELETE` statement.
  Delete,
  /// `MERGE` statement.
  Merge,
  /// `CREATE TABLE` statement.
  CreateTable,
  /// `ALTER TABLE` statement.
  AlterTable,
  /// `DROP TABLE` statement.
  DropTable,
  /// `CREATE INDEX` statement.
  CreateIndex,
  /// `DROP INDEX` statement.
  DropIndex,
  /// `CREATE TRIGGER` statement.
  CreateTrigger,
  /// `DROP TRIGGER` statement.
  DropTrigger,
  /// `CREATE FUNCTION` / `CREATE PROCEDURE` statement.
  CreateRoutine,
  /// `CALL` stored procedure invocation.
  Call,
  /// `TRUNCATE` statement.
  Truncate,
  /// `BEGIN` / `START TRANSACTION`.
  Begin,
  /// `COMMIT`.
  Commit,
  /// `ROLLBACK`.
  Rollback,
  /// `SET` session variable statement.
  Set,
  /// `EXPLAIN` plan inspection statement.
  Explain,
  /// Any other SQL command not classified above.
  Other,
}

impl StmtKind {
  /// Whether this statement modifies table rows as DML.
  #[inline]
  pub const fn is_dml(self) -> bool {
    matches!(
      self,
      Self::Insert | Self::Update | Self::Delete | Self::Merge
    )
  }

  /// Whether this statement alters catalog schema objects as DDL.
  #[inline]
  pub const fn is_ddl(self) -> bool {
    matches!(
      self,
      Self::CreateTable
        | Self::AlterTable
        | Self::DropTable
        | Self::CreateIndex
        | Self::DropIndex
        | Self::CreateTrigger
        | Self::DropTrigger
        | Self::CreateRoutine
        | Self::Truncate
    )
  }

  /// Whether this statement controls transaction boundaries.
  #[inline]
  pub const fn is_txn(self) -> bool {
    matches!(self, Self::Begin | Self::Commit | Self::Rollback)
  }

  /// Canonical uppercase keyword label.
  #[inline]
  pub const fn keyword(self) -> &'static str {
    match self {
      Self::Select => "SELECT",
      Self::Insert => "INSERT",
      Self::Update => "UPDATE",
      Self::Delete => "DELETE",
      Self::Merge => "MERGE",
      Self::CreateTable => "CREATE TABLE",
      Self::AlterTable => "ALTER TABLE",
      Self::DropTable => "DROP TABLE",
      Self::CreateIndex => "CREATE INDEX",
      Self::DropIndex => "DROP INDEX",
      Self::CreateTrigger => "CREATE TRIGGER",
      Self::DropTrigger => "DROP TRIGGER",
      Self::CreateRoutine => "CREATE ROUTINE",
      Self::Call => "CALL",
      Self::Truncate => "TRUNCATE",
      Self::Begin => "BEGIN",
      Self::Commit => "COMMIT",
      Self::Rollback => "ROLLBACK",
      Self::Set => "SET",
      Self::Explain => "EXPLAIN",
      Self::Other => "OTHER",
    }
  }
}

/// Summary descriptor produced for one parsed SQL statement.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ParsedStmt {
  /// Statement category.
  pub kind: StmtKind,
  /// Trimmed SQL text for this statement.
  pub sql: Box<str>,
  /// Primary target table name when identifiable from the statement head.
  pub target_table: Option<Box<str>>,
  /// Number of positional parameter placeholders observed.
  pub param_cnt: u16,
  /// Whether the statement performs no write side effects.
  pub read_only: bool,
  /// Inclusive start byte offset in the original batch text.
  pub span_start: u32,
  /// Exclusive end byte offset in the original batch text.
  pub span_end: u32,
}

impl ParsedStmt {
  /// Builds a minimal descriptor from kind, SQL text, and byte span.
  pub fn new(kind: StmtKind, sql: impl Into<Box<str>>, span_start: u32, span_end: u32) -> Self {
    let read_only = matches!(kind, StmtKind::Select | StmtKind::Explain);
    Self {
      kind,
      sql: sql.into(),
      target_table: None,
      param_cnt: 0,
      read_only,
      span_start,
      span_end,
    }
  }
}

/// Stateless SQL parser SPI turning raw SQL text into classified statements or dialect ASTs.
pub trait SqlParserSpi {
  /// Dialect-native AST type produced by [`Self::parse_ast`].
  type Ast;

  /// Parses a SQL batch into one or more [`ParsedStmt`] summaries.
  fn parse(&self, sql: &str) -> SqlResult<Vec<ParsedStmt>>;

  /// Parses a single SQL statement, rejecting empty or multi-statement input.
  fn parse_one(&self, sql: &str) -> SqlResult<ParsedStmt> {
    let mut stmt_li = self.parse(sql)?;
    match stmt_li.len() {
      1 => match stmt_li.pop() {
        Some(stmt) => Ok(stmt),
        None => Err(SqlErr::syntax("empty sql statement", Some(0))),
      },
      0 => Err(SqlErr::syntax("empty sql statement", Some(0))),
      _ => Err(SqlErr::syntax("expected a single sql statement", None)),
    }
  }

  /// Parses a SQL batch into dialect-native AST nodes.
  fn parse_ast(&self, sql: &str) -> SqlResult<Vec<Self::Ast>>;

  /// Quickly classifies the leading statement kind without full AST allocation.
  fn classify(&self, sql: &str) -> StmtKind;
}
