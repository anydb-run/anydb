use crate::{Result, stmt::IrStmt};

/// Static parser contract implemented by every dialect front end.
///
/// PostgreSQL, MariaDB and Oracle each parse their own wire dialect and emit
/// the same [`IrStmt`] list, so the planner and executor never branch on the
/// source syntax. The trait deliberately has no `&self` receiver: a parser is
/// a pure compile-time strategy, not a runtime object.
pub trait SqlParserSpi {
  /// Parses one or more statements from `sql`.
  fn parse_sql(sql: &str) -> Result<Vec<IrStmt>>;
}

/// Dispatches to the parser selected at compile time.
pub fn parse_sql<P: SqlParserSpi>(sql: &str) -> Result<Vec<IrStmt>> {
  P::parse_sql(sql)
}
