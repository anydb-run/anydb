use anydb_base::EngineKind;
use anydb_sql_dialect::{MariaDbDialect, QuoteStyle, SqlDialect};
use anydb_sql_ir::{Error as IrError, IrStmt, Result as IrResult, SqlParserSpi};

use crate::Result;

/// Engine served by this front end.
pub const ENGINE: EngineKind = EngineKind::MariaDb;

/// Quoting style the MariaDB lexer must apply.
pub const QUOTE_STYLE: QuoteStyle = <MariaDbDialect as SqlDialect>::QUOTE_STYLE;

/// Per-session MariaDB parser options.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ParseOpt {
  /// Whether backslash escapes are honored in string literals.
  pub backslash_escape: bool,
  /// Whether `"` may quote identifiers as well as strings (`ANSI_QUOTES`).
  pub ansi_quote: bool,
}

impl Default for ParseOpt {
  fn default() -> Self {
    Self {
      backslash_escape: true,
      ansi_quote: false,
    }
  }
}

/// MariaDB 13 SQL parser front end.
#[derive(Debug, Clone, Copy, Default)]
pub struct MariaDbParser;

impl SqlParserSpi for MariaDbParser {
  type ParseOpt = ParseOpt;

  fn parse_sql_with(sql: &str, _opt: &Self::ParseOpt) -> IrResult<Vec<IrStmt>> {
    if sql.trim().is_empty() {
      return Err(IrError::EmptyInput);
    }
    Err(IrError::Unsupported(
      "MariaDB SQL parser lands with the MariaDB parser wave".into(),
    ))
  }
}

/// Parses `sql` and reports failures on the native MariaDB diagnostic surface.
///
/// # Errors
///
/// Returns [`crate::ParseError`] for empty, unsupported or malformed input.
pub fn parse_native(sql: &str) -> Result<Vec<IrStmt>> {
  MariaDbParser::parse_sql(sql).map_err(Into::into)
}
