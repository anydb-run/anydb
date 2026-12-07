use anydb_mariadb_parser::MariaDbParser;
use anydb_sql_ir::{IrStmt, SqlParserSpi};

/// Parses with default options and panics on failure.
pub fn parse(sql: &str) -> Vec<IrStmt> {
  MariaDbParser::parse_sql(sql).expect("statement should parse")
}
