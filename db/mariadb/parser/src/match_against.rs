//! `MATCH(col, ...) AGAINST(expr [search_modifier])` lowering.
//!
//! The operator becomes a `match_against(column..., query, mode)` function
//! call. The mode travels as a trailing text literal so the shared IR stays
//! free of a MariaDB-only expression variant and the evaluator can dispatch on
//! one plain function identity.

use anydb_sql_ir::{FuncCall, IrExpr, ObjectName, Result as IrResult};

use crate::{
  expr::{parse_bp, parse_expr_li},
  stmt::Parser,
};

/// Binding power above comparison, so the query stops before a modifier `IN`.
const QUERY_MIN_BP: u8 = 6;

/// Natural language mode name.
pub(crate) const MODE_NATURAL: &str = "natural";
/// Boolean mode name.
pub(crate) const MODE_BOOLEAN: &str = "boolean";
/// Natural language mode with query expansion.
pub(crate) const MODE_EXPANSION: &str = "natural_expansion";

/// Parses one `MATCH ... AGAINST` expression.
pub(crate) fn parse_match_against(parser: &mut Parser<'_>) -> IrResult<IrExpr> {
  parser.expect_word("MATCH")?;
  parser.expect_symbol("(")?;
  if parser.at_symbol(")") {
    return parser.error("MATCH requires at least one column");
  }
  let mut arg_li = parse_expr_li(parser)?;
  parser.expect_symbol(")")?;
  parser.expect_word("AGAINST")?;
  parser.expect_symbol("(")?;
  // A full expression parse would consume the modifier `IN` as the comparison
  // operator; parenthesised queries still parse their inner `IN` normally.
  let query = parse_bp(parser, QUERY_MIN_BP)?;
  let mode = parse_search_modifier(parser)?;
  parser.expect_symbol(")")?;
  arg_li.push(query);
  arg_li.push(IrExpr::Text(mode.to_owned().into()));
  Ok(IrExpr::FuncCall(Box::new(FuncCall {
    name: ObjectName::simple("match_against"),
    arg_li,
    distinct: false,
    filter: None,
    order_by_li: Vec::new(),
    over: None,
  })))
}

/// Parses the optional `IN ... MODE [WITH QUERY EXPANSION]` modifier.
fn parse_search_modifier(parser: &mut Parser<'_>) -> IrResult<&'static str> {
  if parser.eat_word("WITH") {
    parser.expect_word("QUERY")?;
    parser.expect_word("EXPANSION")?;
    return Ok(MODE_EXPANSION);
  }
  if !parser.eat_word("IN") {
    return Ok(MODE_NATURAL);
  }
  if parser.eat_word("BOOLEAN") {
    parser.expect_word("MODE")?;
    return Ok(MODE_BOOLEAN);
  }
  if parser.eat_word("NATURAL") {
    parser.expect_word("LANGUAGE")?;
    parser.expect_word("MODE")?;
    if parser.eat_word("WITH") {
      parser.expect_word("QUERY")?;
      parser.expect_word("EXPANSION")?;
      return Ok(MODE_EXPANSION);
    }
    return Ok(MODE_NATURAL);
  }
  parser.error("expected BOOLEAN or NATURAL LANGUAGE after IN")
}
