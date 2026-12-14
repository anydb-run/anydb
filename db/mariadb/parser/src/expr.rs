//! MariaDB expression parser lowering onto [`anydb_sql_ir::IrExpr`].

use core::num::NonZeroU32;

use anydb_base::SqlType;
use anydb_sql_ir::{
  BinaryOp, Error as IrError, FuncCall, Ident, IrExpr, NullOrder, ObjectName, OrderByItem,
  ParamRef, Result as IrResult, SortDir, TypeName, UnaryOp, WhenClause, WindowSpec,
  lex_util::decode_string,
};

use crate::{
  lexer::TokenKind, match_against::parse_match_against, sql_type::parse_type, stmt::Parser,
  var::parse_variable_expr,
};

const BP_OR: u8 = 1;
const BP_AND: u8 = 3;
const BP_NOT: u8 = 4;
const BP_CMP: u8 = 5;
const BP_BITOR: u8 = 6;
const BP_BITAND: u8 = 7;
const BP_ADD: u8 = 8;
const BP_MUL: u8 = 9;
const BP_BITXOR: u8 = 10;
const BP_UNARY: u8 = 11;

/// Parses one expression.
pub(crate) fn parse_expr(parser: &mut Parser<'_>) -> IrResult<IrExpr> {
  parse_bp(parser, 0)
}

/// Parses a comma-separated expression list.
pub(crate) fn parse_expr_li(parser: &mut Parser<'_>) -> IrResult<Vec<IrExpr>> {
  let mut expr_li = vec![parse_expr(parser)?];
  while parser.eat_symbol(",") {
    expr_li.push(parse_expr(parser)?);
  }
  Ok(expr_li)
}

/// Parses `ORDER BY` items used by queries and aggregate calls.
pub(crate) fn parse_order_li(parser: &mut Parser<'_>) -> IrResult<Vec<OrderByItem>> {
  let mut item_li = Vec::new();
  loop {
    let expr = parse_expr(parser)?;
    let direction = if parser.eat_word("ASC") {
      SortDir::Asc
    } else if parser.eat_word("DESC") {
      SortDir::Desc
    } else {
      SortDir::Default
    };
    let null_order = if parser.eat_word("NULLS") {
      if parser.eat_word("FIRST") {
        NullOrder::First
      } else if parser.eat_word("LAST") {
        NullOrder::Last
      } else {
        NullOrder::Default
      }
    } else {
      NullOrder::Default
    };
    item_li.push(OrderByItem {
      expr,
      direction,
      null_order,
    });
    if !parser.eat_symbol(",") {
      break;
    }
  }
  Ok(item_li)
}

/// Parses one expression with the given minimum binding power.
///
/// The recursion budget is charged here, so a deeply nested parenthesised or
/// subquery expression is rejected before it can exhaust the stack.
pub(crate) fn parse_bp(parser: &mut Parser<'_>, min_bp: u8) -> IrResult<IrExpr> {
  parser.enter()?;
  let expr = parse_bp_inner(parser, min_bp);
  parser.leave();
  expr
}

/// Parses one expression inside an already guarded recursion level.
fn parse_bp_inner(parser: &mut Parser<'_>, min_bp: u8) -> IrResult<IrExpr> {
  let mut lhs = parse_prefix(parser)?;
  loop {
    if parser.eat_word("COLLATE") {
      let _ = parser.ident()?;
      continue;
    }
    if parser.at_word("IS") {
      if BP_CMP < min_bp {
        break;
      }
      lhs = parse_is(parser, lhs)?;
      continue;
    }
    let (negated, special) = special_kind(parser);
    if let Some(kind) = special {
      if BP_CMP < min_bp {
        break;
      }
      if negated {
        parser.advance();
      }
      lhs = parse_special(parser, lhs, kind, negated)?;
      continue;
    }
    let Some((op, bp)) = binary_op(parser) else {
      break;
    };
    if bp < min_bp {
      break;
    }
    parser.advance();
    let rhs = parse_bp(parser, bp + 1)?;
    lhs = IrExpr::Binary {
      op,
      left: Box::new(lhs),
      right: Box::new(rhs),
    };
  }
  Ok(lhs)
}

/// Comparison words that need dedicated right-hand parsing.
#[derive(Clone, Copy)]
enum Special {
  Like,
  In,
  Between,
  Regexp,
}

/// Returns whether `NOT` precedes a special comparison and which one.
fn special_kind(parser: &Parser<'_>) -> (bool, Option<Special>) {
  if let Some(kind) = word_special(parser) {
    return (false, Some(kind));
  }
  if parser.at_word("NOT") {
    let next = parser.peek_at(1);
    if next.kind == TokenKind::Word {
      let kind = match next.text.to_ascii_lowercase().as_str() {
        "like" => Some(Special::Like),
        "in" => Some(Special::In),
        "between" => Some(Special::Between),
        "regexp" | "rlike" => Some(Special::Regexp),
        _ => None,
      };
      return (kind.is_some(), kind);
    }
  }
  (false, None)
}

/// Returns the special comparison starting at the cursor.
fn word_special(parser: &Parser<'_>) -> Option<Special> {
  if parser.at_word("LIKE") {
    Some(Special::Like)
  } else if parser.at_word("IN") {
    Some(Special::In)
  } else if parser.at_word("BETWEEN") {
    Some(Special::Between)
  } else if parser.at_word("REGEXP") || parser.at_word("RLIKE") {
    Some(Special::Regexp)
  } else {
    None
  }
}

/// Parses the right side of a special comparison.
fn parse_special(
  parser: &mut Parser<'_>,
  lhs: IrExpr,
  kind: Special,
  negated: bool,
) -> IrResult<IrExpr> {
  match kind {
    Special::Like => {
      parser.expect_word("LIKE")?;
      let pattern = parse_bp(parser, BP_CMP + 1)?;
      let escape = if parser.eat_word("ESCAPE") {
        Some(Box::new(parse_bp(parser, BP_CMP + 1)?))
      } else {
        None
      };
      Ok(IrExpr::Like {
        expr: Box::new(lhs),
        pattern: Box::new(pattern),
        escape,
        negated,
        case_insensitive: false,
      })
    }
    Special::In => {
      parser.expect_word("IN")?;
      parser.expect_symbol("(")?;
      if parser.at_word("SELECT") || parser.at_word("WITH") {
        let query = parser.parse_query()?;
        parser.expect_symbol(")")?;
        return Ok(IrExpr::InSubquery {
          expr: Box::new(lhs),
          query: Box::new(query),
          negated,
        });
      }
      let item_li = parse_expr_li(parser)?;
      parser.expect_symbol(")")?;
      Ok(IrExpr::InList {
        expr: Box::new(lhs),
        item_li,
        negated,
      })
    }
    Special::Between => {
      parser.expect_word("BETWEEN")?;
      let symmetric = if parser.eat_word("SYMMETRIC") {
        true
      } else {
        parser.eat_word("ASYMMETRIC");
        false
      };
      let low = parse_bp(parser, BP_CMP + 1)?;
      parser.expect_word("AND")?;
      let high = parse_bp(parser, BP_CMP + 1)?;
      Ok(IrExpr::Between {
        expr: Box::new(lhs),
        low: Box::new(low),
        high: Box::new(high),
        negated,
        symmetric,
      })
    }
    Special::Regexp => {
      parser.advance();
      let pattern = parse_bp(parser, BP_CMP + 1)?;
      let call = FuncCall {
        name: ObjectName::simple("regexp"),
        arg_li: vec![lhs, pattern],
        distinct: false,
        filter: None,
        order_by_li: Vec::new(),
        over: None,
      };
      let expr = IrExpr::FuncCall(Box::new(call));
      if negated {
        Ok(IrExpr::Unary {
          op: UnaryOp::Not,
          expr: Box::new(expr),
        })
      } else {
        Ok(expr)
      }
    }
  }
}

/// Returns the infix operator at the cursor and its binding power.
fn binary_op(parser: &Parser<'_>) -> Option<(BinaryOp, u8)> {
  let token = parser.peek();
  if token.kind == TokenKind::Symbol {
    let mapped = match token.text {
      "=" => (BinaryOp::Eq, BP_CMP),
      "<=>" => (BinaryOp::IsNotDistinctFrom, BP_CMP),
      "<>" | "!=" => (BinaryOp::NotEq, BP_CMP),
      "<" => (BinaryOp::Lt, BP_CMP),
      "<=" => (BinaryOp::LtEq, BP_CMP),
      ">" => (BinaryOp::Gt, BP_CMP),
      ">=" => (BinaryOp::GtEq, BP_CMP),
      "|" => (BinaryOp::BitOr, BP_BITOR),
      "&" => (BinaryOp::BitAnd, BP_BITAND),
      "^" => (BinaryOp::BitXor, BP_BITXOR),
      "+" => (BinaryOp::Add, BP_ADD),
      "-" => (BinaryOp::Sub, BP_ADD),
      "*" => (BinaryOp::Mul, BP_MUL),
      "/" => (BinaryOp::Div, BP_MUL),
      "%" => (BinaryOp::Rem, BP_MUL),
      "||" => (BinaryOp::Or, BP_OR),
      "&&" => (BinaryOp::And, BP_AND),
      _ => return None,
    };
    return Some(mapped);
  }
  if token.kind != TokenKind::Word {
    return None;
  }
  let mapped = match token.text.to_ascii_lowercase().as_str() {
    "or" => (BinaryOp::Or, BP_OR),
    "and" => (BinaryOp::And, BP_AND),
    "div" => (BinaryOp::Div, BP_MUL),
    "mod" => (BinaryOp::Rem, BP_MUL),
    _ => return None,
  };
  Some(mapped)
}

/// Parses `IS [NOT] NULL`, `IS [NOT] TRUE/FALSE` and `IS [NOT] DISTINCT FROM`.
fn parse_is(parser: &mut Parser<'_>, lhs: IrExpr) -> IrResult<IrExpr> {
  parser.expect_word("IS")?;
  let negated = parser.eat_word("NOT");
  if parser.eat_word("NULL") || parser.eat_word("UNKNOWN") {
    return Ok(IrExpr::IsNull {
      expr: Box::new(lhs),
      negated,
    });
  }
  let bool_value = if parser.eat_word("TRUE") {
    Some(true)
  } else if parser.eat_word("FALSE") {
    Some(false)
  } else {
    None
  };
  if let Some(value) = bool_value {
    let binary = IrExpr::Binary {
      op: BinaryOp::Eq,
      left: Box::new(lhs),
      right: Box::new(IrExpr::Bool(value)),
    };
    return Ok(if negated {
      IrExpr::Unary {
        op: UnaryOp::Not,
        expr: Box::new(binary),
      }
    } else {
      binary
    });
  }
  if parser.eat_word("DISTINCT") {
    parser.expect_word("FROM")?;
    let rhs = parse_bp(parser, BP_CMP + 1)?;
    let op = if negated {
      BinaryOp::IsNotDistinctFrom
    } else {
      BinaryOp::IsDistinctFrom
    };
    return Ok(IrExpr::Binary {
      op,
      left: Box::new(lhs),
      right: Box::new(rhs),
    });
  }
  parser.error("expected NULL, TRUE, FALSE or DISTINCT after IS")
}

/// Parses a prefix expression.
fn parse_prefix(parser: &mut Parser<'_>) -> IrResult<IrExpr> {
  let token = parser.peek();
  parser.tick(token.pos)?;
  match token.kind {
    TokenKind::Number => {
      parser.advance();
      number_expr(token.text)
    }
    TokenKind::Str => {
      parser.advance();
      let quote = parser.string_quote(token.pos);
      Ok(IrExpr::Text(
        decode_string(token.text, quote, parser.opt.backslash_escape).into(),
      ))
    }
    TokenKind::Param => {
      parser.advance();
      parser.param_idx = parser.param_idx.saturating_add(1);
      let Some(position) = NonZeroU32::new(parser.param_idx) else {
        return parser.error("parameter index overflow");
      };
      Ok(IrExpr::Param(ParamRef::Positional(position)))
    }
    TokenKind::Variable => {
      parser.advance();
      parse_variable_expr(parser, token.text)
    }
    TokenKind::Quoted => parse_column_chain(parser),
    TokenKind::Symbol => parse_symbol_prefix(parser),
    TokenKind::Word => parse_word_prefix(parser),
    TokenKind::Eof => parser.error("expected expression"),
  }
}

/// Parses a prefix symbol such as a unary operator or a parenthesised form.
fn parse_symbol_prefix(parser: &mut Parser<'_>) -> IrResult<IrExpr> {
  let token = parser.advance();
  match token.text {
    "(" => {
      if parser.at_word("SELECT") || parser.at_word("WITH") {
        let query = parser.parse_query()?;
        parser.expect_symbol(")")?;
        return Ok(IrExpr::Subquery(Box::new(query)));
      }
      let first = parse_expr(parser)?;
      if parser.eat_symbol(",") {
        let mut field_li = vec![first];
        loop {
          field_li.push(parse_expr(parser)?);
          if !parser.eat_symbol(",") {
            break;
          }
        }
        parser.expect_symbol(")")?;
        return Ok(IrExpr::Row { field_li });
      }
      parser.expect_symbol(")")?;
      Ok(first)
    }
    "*" => Ok(IrExpr::Star),
    "-" => {
      let expr = parse_bp(parser, BP_UNARY)?;
      Ok(IrExpr::Unary {
        op: UnaryOp::Minus,
        expr: Box::new(expr),
      })
    }
    "+" => {
      let expr = parse_bp(parser, BP_UNARY)?;
      Ok(IrExpr::Unary {
        op: UnaryOp::Plus,
        expr: Box::new(expr),
      })
    }
    "~" => {
      let expr = parse_bp(parser, BP_UNARY)?;
      Ok(IrExpr::Unary {
        op: UnaryOp::BitNot,
        expr: Box::new(expr),
      })
    }
    "!" => {
      let expr = parse_bp(parser, BP_UNARY)?;
      Ok(IrExpr::Unary {
        op: UnaryOp::Not,
        expr: Box::new(expr),
      })
    }
    _ => parser.error("unexpected operator"),
  }
}

/// Parses a word-led prefix: literal, function, case or column reference.
fn parse_word_prefix(parser: &mut Parser<'_>) -> IrResult<IrExpr> {
  if parser.at_word("MATCH") {
    return parse_match_against(parser);
  }
  if parser.peek_at(1).kind == TokenKind::Str {
    let word = parser.peek().text;
    if word.eq_ignore_ascii_case("n") {
      parser.advance();
      return Ok(IrExpr::Text(parser.string()?.into()));
    }
    if word.eq_ignore_ascii_case("x") {
      parser.advance();
      return Ok(IrExpr::Bytea(hex_byte_li(&parser.string()?)?));
    }
    if word.eq_ignore_ascii_case("b") {
      parser.advance();
      return Ok(IrExpr::Bytea(bit_byte_li(&parser.string()?)?));
    }
    if let Some(charset) = word.strip_prefix('_') {
      parser.advance();
      let text = parser.string()?;
      return Ok(if charset.eq_ignore_ascii_case("binary") {
        IrExpr::Bytea(text.into_bytes())
      } else {
        IrExpr::Text(text.into())
      });
    }
  }
  if parser.eat_word("NULL") || parser.eat_word("UNKNOWN") {
    return Ok(IrExpr::Null);
  }
  if parser.eat_word("TRUE") {
    return Ok(IrExpr::Bool(true));
  }
  if parser.eat_word("FALSE") {
    return Ok(IrExpr::Bool(false));
  }
  if parser.eat_word("DEFAULT") {
    return Ok(IrExpr::FuncCall(Box::new(nullary_call("default"))));
  }
  if parser.at_word("CASE") {
    return parse_case(parser);
  }
  if parser.at_word("EXISTS") {
    parser.advance();
    parser.expect_symbol("(")?;
    let query = parser.parse_query()?;
    parser.expect_symbol(")")?;
    return Ok(IrExpr::Exists {
      query: Box::new(query),
      negated: false,
    });
  }
  if parser.at_word("NOT") {
    parser.advance();
    let expr = parse_bp(parser, BP_NOT)?;
    return Ok(IrExpr::Unary {
      op: UnaryOp::Not,
      expr: Box::new(expr),
    });
  }
  if parser.at_word("BINARY") {
    parser.advance();
    let expr = parse_bp(parser, BP_UNARY)?;
    return Ok(IrExpr::Cast {
      expr: Box::new(expr),
      to: Box::new(TypeName::new(SqlType::Bytea)),
      implicit: false,
    });
  }
  if parser.at_word("INTERVAL") {
    parser.advance();
    let value = parse_bp(parser, BP_MUL)?;
    let unit = parser.ident()?;
    return Ok(IrExpr::FuncCall(Box::new(FuncCall {
      name: ObjectName::simple("interval"),
      arg_li: vec![value, IrExpr::Text(unit.as_str().to_owned().into())],
      distinct: false,
      filter: None,
      order_by_li: Vec::new(),
      over: None,
    })));
  }
  if parser.at_word("CAST") {
    return parse_cast(parser);
  }
  if parser.at_word("CONVERT") {
    return parse_convert(parser);
  }
  if is_niladic(parser) {
    let name = parser.ident()?;
    return Ok(IrExpr::FuncCall(Box::new(nullary_call(name.as_str()))));
  }
  parse_column_or_call(parser)
}

/// Returns whether the current word is a function callable without parentheses.
fn is_niladic(parser: &Parser<'_>) -> bool {
  if parser.symbol_at(1, "(") {
    return false;
  }
  let word = parser.peek().text;
  matches!(
    word.to_ascii_lowercase().as_str(),
    "current_timestamp"
      | "current_date"
      | "current_time"
      | "localtime"
      | "localtimestamp"
      | "utc_timestamp"
      | "utc_date"
      | "utc_time"
      | "current_user"
  )
}

/// Builds a zero-argument function call.
fn nullary_call(name: &str) -> FuncCall {
  FuncCall {
    name: ObjectName::simple(name),
    arg_li: Vec::new(),
    distinct: false,
    filter: None,
    order_by_li: Vec::new(),
    over: None,
  }
}

/// Parses `CASE` in either searched or simple form.
fn parse_case(parser: &mut Parser<'_>) -> IrResult<IrExpr> {
  parser.expect_word("CASE")?;
  let operand = if parser.at_word("WHEN") {
    None
  } else {
    Some(Box::new(parse_expr(parser)?))
  };
  let mut when_li = Vec::new();
  while parser.eat_word("WHEN") {
    let when = parse_expr(parser)?;
    parser.expect_word("THEN")?;
    let then = parse_expr(parser)?;
    when_li.push(WhenClause { when, then });
  }
  let else_expr = if parser.eat_word("ELSE") {
    Some(Box::new(parse_expr(parser)?))
  } else {
    None
  };
  parser.expect_word("END")?;
  Ok(IrExpr::Case {
    operand,
    when_li,
    else_expr,
  })
}

/// Parses `CAST(expr AS type)`.
fn parse_cast(parser: &mut Parser<'_>) -> IrResult<IrExpr> {
  parser.expect_word("CAST")?;
  parser.expect_symbol("(")?;
  let expr = parse_expr(parser)?;
  parser.expect_word("AS")?;
  let to = parse_type(parser)?;
  parser.expect_symbol(")")?;
  Ok(IrExpr::Cast {
    expr: Box::new(expr),
    to: Box::new(to),
    implicit: false,
  })
}

/// Parses `CONVERT(expr, type)` and `CONVERT(expr USING charset)`.
fn parse_convert(parser: &mut Parser<'_>) -> IrResult<IrExpr> {
  parser.expect_word("CONVERT")?;
  parser.expect_symbol("(")?;
  let expr = parse_expr(parser)?;
  let to = if parser.eat_word("USING") {
    let _ = parser.ident()?;
    TypeName::new(SqlType::Varchar)
  } else {
    parser.expect_symbol(",")?;
    parse_type(parser)?
  };
  parser.expect_symbol(")")?;
  Ok(IrExpr::Cast {
    expr: Box::new(expr),
    to: Box::new(to),
    implicit: false,
  })
}

/// Parses a column reference or a function call.
fn parse_column_or_call(parser: &mut Parser<'_>) -> IrResult<IrExpr> {
  let mut part_li = vec![parser.ident()?];
  loop {
    if !parser.eat_symbol(".") {
      break;
    }
    if parser.eat_symbol("*") {
      return Ok(IrExpr::QualifiedStar {
        qualifier_li: part_li,
      });
    }
    part_li.push(parser.ident()?);
  }
  if parser.eat_symbol("(") {
    return parse_call_after_open(parser, part_li);
  }
  match part_li.pop() {
    Some(name) => Ok(IrExpr::Column {
      qualifier_li: part_li,
      name,
    }),
    None => parser.error("expected column reference"),
  }
}

/// Parses a function argument list after its opening parenthesis.
fn parse_call_after_open(parser: &mut Parser<'_>, part_li: Vec<Ident>) -> IrResult<IrExpr> {
  let distinct = parser.eat_word("DISTINCT");
  let mut arg_li = Vec::new();
  if !parser.at_symbol(")") {
    arg_li.push(parse_expr(parser)?);
    while parser.eat_symbol(",") {
      arg_li.push(parse_expr(parser)?);
    }
  }
  let order_by_li = if parser.eat_word("ORDER") {
    parser.expect_word("BY")?;
    parse_order_li(parser)?
  } else {
    Vec::new()
  };
  if parser.eat_word("SEPARATOR") {
    let separator = parser.string()?;
    arg_li.push(IrExpr::Text(separator.into()));
  }
  parser.expect_symbol(")")?;
  let over = if parser.eat_word("OVER") {
    parser.expect_symbol("(")?;
    let mut spec = WindowSpec::default();
    if parser.eat_word("PARTITION") {
      parser.expect_word("BY")?;
      spec.partition_by_li = parse_expr_li(parser)?;
    }
    if parser.eat_word("ORDER") {
      parser.expect_word("BY")?;
      spec.order_by_li = parse_order_li(parser)?;
    }
    parser.expect_symbol(")")?;
    Some(Box::new(spec))
  } else {
    None
  };
  let call = FuncCall {
    name: ObjectName::new(part_li),
    arg_li,
    distinct,
    filter: None,
    order_by_li,
    over,
  };
  Ok(IrExpr::FuncCall(Box::new(call)))
}

/// Parses a column chain that starts with a quoted identifier.
fn parse_column_chain(parser: &mut Parser<'_>) -> IrResult<IrExpr> {
  parse_column_or_call(parser)
}

/// Converts a numeric literal token into an IR literal.
fn number_expr(text: &str) -> IrResult<IrExpr> {
  if let Some(hex) = text.strip_prefix("0x").or_else(|| text.strip_prefix("0X")) {
    return radix_expr(hex, 16, text);
  }
  if let Some(bin) = text.strip_prefix("0b").or_else(|| text.strip_prefix("0B")) {
    return radix_expr(bin, 2, text);
  }
  if text.contains('.') || text.contains('e') || text.contains('E') {
    return Ok(IrExpr::Numeric(text.to_owned().into()));
  }
  if let Ok(value) = text.parse::<i128>() {
    return Ok(IrExpr::Int(value));
  }
  match text.parse::<u128>() {
    Ok(value) => Ok(IrExpr::Uint(value)),
    Err(_) => Err(IrError::InvalidLiteral(text.to_owned())),
  }
}

/// Decodes an `X'...'` hexadecimal literal.
fn hex_byte_li(raw: &str) -> IrResult<Vec<u8>> {
  let byte_li = raw.as_bytes();
  if !byte_li.len().is_multiple_of(2) {
    return Err(IrError::InvalidLiteral(raw.to_owned()));
  }
  let mut out = Vec::with_capacity(byte_li.len() / 2);
  for pair in byte_li.as_chunks::<2>().0 {
    let high = hex_nibble(pair[0]).ok_or_else(|| IrError::InvalidLiteral(raw.to_owned()))?;
    let low = hex_nibble(pair[1]).ok_or_else(|| IrError::InvalidLiteral(raw.to_owned()))?;
    out.push((high << 4) | low);
  }
  Ok(out)
}

/// Decodes one hexadecimal digit.
fn hex_nibble(byte: u8) -> Option<u8> {
  match byte {
    b'0'..=b'9' => Some(byte - b'0'),
    b'a'..=b'f' => Some(byte - b'a' + 10),
    b'A'..=b'F' => Some(byte - b'A' + 10),
    _ => None,
  }
}

/// Decodes a `B'...'` bit literal, padding the final byte on the right.
fn bit_byte_li(raw: &str) -> IrResult<Vec<u8>> {
  let mut out = Vec::new();
  let mut byte = 0u8;
  let mut bit_count = 0u32;
  for raw_byte in raw.bytes() {
    let bit = match raw_byte {
      b'0' => 0,
      b'1' => 1,
      _ => return Err(IrError::InvalidLiteral(raw.to_owned())),
    };
    byte = (byte << 1) | bit;
    bit_count += 1;
    if bit_count == 8 {
      out.push(byte);
      byte = 0;
      bit_count = 0;
    }
  }
  if bit_count > 0 {
    out.push(byte << (8 - bit_count));
  }
  Ok(out)
}

/// Converts a radix-prefixed literal into an integer or unsigned literal.
fn radix_expr(digits: &str, radix: u32, text: &str) -> IrResult<IrExpr> {
  if let Ok(value) = i128::from_str_radix(digits, radix) {
    return Ok(IrExpr::Int(value));
  }
  match u128::from_str_radix(digits, radix) {
    Ok(value) => Ok(IrExpr::Uint(value)),
    Err(_) => Err(IrError::InvalidLiteral(text.to_owned())),
  }
}
