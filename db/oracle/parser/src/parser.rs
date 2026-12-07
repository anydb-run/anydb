//! Oracle parser marker and dialect binding.

use anydb_base::EngineKind;
use anydb_sql_dialect::{OracleDialect, QuoteStyle, SqlDialect};
use anydb_sql_ir::{Error as IrError, IrStmt, Result as IrResult, SqlParserSpi};

use crate::Result;

/// Engine owning this front end.
pub const ENGINE: EngineKind = <OracleDialect as SqlDialect>::KIND;

/// Quote style the lexer applies to identifiers.
pub const QUOTE_STYLE: QuoteStyle = <OracleDialect as SqlDialect>::QUOTE_STYLE;

/// Per-session Oracle parser options.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct ParseOpt {
  /// Whether a `PL/SQL` block may follow the SQL statement.
  pub plsql: bool,
}

/// Oracle SQL front-end marker.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct OracleParser;

impl SqlParserSpi for OracleParser {
  type ParseOpt = ParseOpt;

  fn parse_sql_with(sql: &str, _opt: &Self::ParseOpt) -> IrResult<Vec<IrStmt>> {
    if sql.trim().is_empty() {
      return Ok(Vec::new());
    }
    Err(IrError::Unsupported(
      "Oracle SQL front end lands with the parser wave".into(),
    ))
  }
}

/// Parses Oracle SQL with the default session options.
///
/// # Errors
///
/// The scaffold reports [`ParseError::NotImplemented`] for every non-empty
/// statement until the grammar wave lands.
pub fn parse_native(sql: &str) -> Result<Vec<IrStmt>> {
  OracleParser::parse_sql(sql).map_err(Into::into)
}
