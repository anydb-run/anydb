use crate::{Result, stmt::IrStmt};

/// Static parser contract implemented by every dialect front end.
///
/// PostgreSQL, MariaDB and Oracle each parse their own wire dialect and emit
/// the same [`IrStmt`] list, so the planner and executor never branch on the
/// source syntax. `ParseOpt` carries per-session lexer modes such as MariaDB
/// `sql_mode` and PostgreSQL `standard_conforming_strings`; a ZST parser keeps
/// the default with `type ParseOpt = ()`.
pub trait SqlParserSpi {
  /// Per-session parser options.
  type ParseOpt: Default;

  /// Parses one or more statements from `sql` under `opt`.
  fn parse_sql_with(sql: &str, opt: &Self::ParseOpt) -> Result<Vec<IrStmt>>;

  /// Parses with default options.
  fn parse_sql(sql: &str) -> Result<Vec<IrStmt>> {
    Self::parse_sql_with(sql, &Self::ParseOpt::default())
  }
}

/// Dispatches to the parser selected at compile time.
pub fn parse_sql<P: SqlParserSpi>(sql: &str) -> Result<Vec<IrStmt>> {
  P::parse_sql(sql)
}

/// Dispatches to the parser selected at compile time with explicit options.
pub fn parse_sql_with<P: SqlParserSpi>(sql: &str, opt: &P::ParseOpt) -> Result<Vec<IrStmt>> {
  P::parse_sql_with(sql, opt)
}
