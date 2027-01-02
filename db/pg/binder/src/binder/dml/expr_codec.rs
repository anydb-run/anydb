//! Versioned, length-prefixed binary canonical AST codec for `IndexMeta::expr_raw` (`GV6_05`).
//!
//! Replaces delimiter-joined strings (`\0`, `\x1f`, `,`) and lossy semantic
//! stripping (`Cast`, `Collate`, `AtTimeZone`, `_ => "expr"`) with a bijective
//! node-tagged binary representation validated by [`decode_index_expr_raw_exact`].

use core::result::Result as CoreResult;

use anydb_pg_parser::{
  AstArena, Expr, ExprAstId, IndexElem, JsonEncoding, Literal, Node, NodeId, NodeList, OrderByItem,
  TypeName, UnaryOp,
};
use anydb_sql_ir::{NullOrder, SortDir};

mod validate;

use self::validate::{read_bytes, read_str, read_u32, validate_expr_bytes};
use super::super::name_text;

const CANONICAL_MAGIC: [u8; 3] = [0x41, 0x45, 0x01];
const MAX_AST_DEPTH: usize = 64;

const TAG_COLUMN_REF: u8 = 0x01;
const TAG_LITERAL: u8 = 0x02;
const TAG_PARAM: u8 = 0x03;
const TAG_NAMED_PARAM: u8 = 0x04;
const TAG_UNARY: u8 = 0x05;
const TAG_BINARY: u8 = 0x06;
const TAG_IS_NULL: u8 = 0x07;
const TAG_IS_BOOL: u8 = 0x08;
const TAG_IS_DISTINCT: u8 = 0x09;
const TAG_BETWEEN: u8 = 0x0A;
const TAG_IN_LIST: u8 = 0x0B;
const TAG_IS_PREDICATE: u8 = 0x0C;
const TAG_QUANTIFIED: u8 = 0x0D;
const TAG_LIKE: u8 = 0x0E;
const TAG_SIMILAR: u8 = 0x0F;
const TAG_CAST: u8 = 0x10;
const TAG_SUBSCRIPT: u8 = 0x11;
const TAG_FIELD: u8 = 0x12;
const TAG_FUNC: u8 = 0x13;
const TAG_CASE: u8 = 0x14;
const TAG_ARRAY: u8 = 0x15;
const TAG_ROW: u8 = 0x16;
const TAG_COLLATE: u8 = 0x17;
const TAG_AT_TIME_ZONE: u8 = 0x18;
const TAG_DEFAULT: u8 = 0x19;
const TAG_IN_SUBQUERY: u8 = 0x1A;
const TAG_SUBQUERY: u8 = 0x1B;
const TAG_EXISTS: u8 = 0x1C;

/// Structured canonical key for one expression index or `ON CONFLICT` arbiter element.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub struct CanonicalIndexElem {
  /// Binary canonical AST bytes (bijective, preserves `Cast`/`Collate`/`AtTimeZone`).
  pub expr: Vec<u8>,
  /// Lower-cased collation name (or empty).
  pub collation: String,
  /// Lower-cased operator class name (or empty).
  pub opclass: String,
}

/// Canonical binary AST encoding of one index, predicate conjunct, or arbiter expression.
pub fn canonical_index_expr(arena: &AstArena<'_>, expr_id: ExprAstId) -> Vec<u8> {
  let mut buf = Vec::new();
  encode_expr_node(arena, arena.expr(expr_id), &mut buf);
  buf
}

/// Canonical binary representation of one expression AST node.
pub(crate) fn canonical_expr_bytes(arena: &AstArena<'_>, expr: &Expr<'_>) -> Vec<u8> {
  let mut buf = Vec::new();
  encode_expr_node(arena, expr, &mut buf);
  buf
}

/// Canonical representation of one index or arbiter element including collation and opclass.
pub fn canonical_index_elem(arena: &AstArena<'_>, elem: &IndexElem) -> CanonicalIndexElem {
  let (collation, opclass) = super::index_elem_attr(arena, elem);
  CanonicalIndexElem {
    expr: canonical_index_expr(arena, elem.expr),
    collation,
    opclass,
  }
}

/// Whether `idx` and arbiter `arb` match structurally and on optional qualifiers.
pub(super) fn elem_matches(idx: &CanonicalIndexElem, arb: &CanonicalIndexElem) -> bool {
  idx.expr == arb.expr
    && (arb.collation.is_empty() || arb.collation == idx.collation)
    && (arb.opclass.is_empty() || arb.opclass == idx.opclass)
}

/// Encodes deduplicated sorted expression elements for `IndexMeta::expr_raw`.
pub fn encode_index_expr_raw(elem_li: &[CanonicalIndexElem]) -> Vec<u8> {
  let mut sorted = elem_li.to_vec();
  sorted.sort();
  sorted.dedup();
  let mut out = Vec::with_capacity(32);
  out.extend_from_slice(&CANONICAL_MAGIC);
  push_len(&mut out, sorted.len());
  for elem in &sorted {
    push_bytes(&mut out, &elem.expr);
    push_str(&mut out, &elem.collation);
    push_str(&mut out, &elem.opclass);
  }
  out
}

/// Decodes and validates a canonical `IndexMeta::expr_raw` payload with exact trailing-byte rejection.
pub(crate) fn decode_index_expr_raw_exact(
  raw: &[u8],
) -> CoreResult<Vec<CanonicalIndexElem>, &'static str> {
  if raw.get(..CANONICAL_MAGIC.len()) != Some(&CANONICAL_MAGIC) {
    return Err("invalid canonical index expression header");
  }
  let mut cursor = CANONICAL_MAGIC.len();
  let count = usize::try_from(read_u32(raw, &mut cursor)?)
    .map_err(|_| "canonical index expression element count overflow")?;
  let mut out = Vec::with_capacity(count.min(64));
  for _ in 0..count {
    let expr = read_bytes(raw, &mut cursor)?;
    validate_expr_bytes(expr)?;
    let collation = read_str(raw, &mut cursor)?;
    let opclass = read_str(raw, &mut cursor)?;
    out.push(CanonicalIndexElem {
      expr: expr.to_vec(),
      collation: collation.to_owned(),
      opclass: opclass.to_owned(),
    });
  }
  if cursor != raw.len() {
    return Err("trailing bytes in canonical index expression payload");
  }
  Ok(out)
}

fn push_len(buf: &mut Vec<u8>, len: usize) {
  let mut raw = u32::MAX;
  if let Ok(v) = u32::try_from(len) {
    raw = v;
  }
  buf.extend_from_slice(&raw.to_le_bytes());
}

fn push_bytes(buf: &mut Vec<u8>, bytes: &[u8]) {
  push_len(buf, bytes.len());
  buf.extend_from_slice(bytes);
}

fn push_str(buf: &mut Vec<u8>, text: &str) {
  push_bytes(buf, text.as_bytes());
}

fn push_lower_str(buf: &mut Vec<u8>, text: &str) {
  if text.bytes().any(|b| b.is_ascii_uppercase()) {
    push_str(buf, &text.to_ascii_lowercase());
  } else {
    push_str(buf, text);
  }
}

fn encode_ident_chain(arena: &AstArena<'_>, list: NodeList, buf: &mut Vec<u8>) {
  let part_li = name_text(arena, list);
  push_len(buf, part_li.len());
  for part in part_li {
    push_lower_str(buf, part);
  }
}

fn encode_opt_expr(arena: &AstArena<'_>, opt: Option<ExprAstId>, buf: &mut Vec<u8>) {
  match opt {
    Some(id) => {
      buf.push(1);
      encode_expr_node(arena, arena.expr(id), buf);
    }
    None => buf.push(0),
  }
}

fn encode_type_name(arena: &AstArena<'_>, tn: &TypeName, buf: &mut Vec<u8>) {
  match tn.builtin {
    Some(sql_ty) => {
      buf.push(1);
      buf.extend_from_slice(&sql_ty.type_id().to_le_bytes());
    }
    None => {
      buf.push(0);
      encode_ident_chain(arena, tn.name, buf);
    }
  }
  buf.extend_from_slice(&tn.array_dim.to_le_bytes());
  let mod_li = arena.list_slice(tn.typmod_li);
  push_len(buf, mod_li.len());
  for &node_id in mod_li {
    encode_node_item(arena, node_id, buf);
  }
}

fn encode_node_item(arena: &AstArena<'_>, node_id: NodeId, buf: &mut Vec<u8>) {
  match arena.node(node_id) {
    Node::Expr(inner) => {
      buf.push(0);
      encode_expr_node(arena, inner, buf);
    }
    Node::NamedArg(arg) => {
      buf.push(1);
      push_lower_str(buf, arg.name.as_str());
      encode_expr_node(arena, arena.expr(arg.value), buf);
    }
    Node::Star(_) => buf.push(2),
    Node::Ident(ident) => {
      buf.push(3);
      push_lower_str(buf, ident.as_str());
    }
    Node::Type(tn) => {
      buf.push(4);
      encode_type_name(arena, tn, buf);
    }
    Node::OrderBy(item) => {
      buf.push(5);
      encode_order_by(arena, item, buf);
    }
    Node::When(when) => {
      buf.push(6);
      encode_expr_node(arena, arena.expr(when.when), buf);
      encode_expr_node(arena, arena.expr(when.then), buf);
    }
    _ => buf.push(7),
  }
}

fn encode_order_by(arena: &AstArena<'_>, item: &OrderByItem<'_>, buf: &mut Vec<u8>) {
  encode_expr_node(arena, arena.expr(item.expr), buf);
  let dir = match item.dir {
    SortDir::Default => 0,
    SortDir::Asc => 1,
    SortDir::Desc => 2,
  };
  let nulls = match item.null_order {
    NullOrder::Default => 0,
    NullOrder::First => 1,
    NullOrder::Last => 2,
  };
  buf.push(dir);
  buf.push(nulls);
  match &item.using_op {
    Some(op) => {
      buf.push(1);
      push_lower_str(buf, op.as_str());
    }
    None => buf.push(0),
  }
}

fn encode_expr_node(arena: &AstArena<'_>, expr: &Expr<'_>, buf: &mut Vec<u8>) {
  match expr {
    Expr::ColumnRef { field_li, .. } => {
      buf.push(TAG_COLUMN_REF);
      let slice = arena.list_slice(*field_li);
      push_len(buf, slice.len());
      for &node_id in slice {
        match arena.node(node_id) {
          Node::Ident(ident) => {
            buf.push(0);
            push_lower_str(buf, ident.as_str());
          }
          Node::Star(_) => buf.push(1),
          _ => buf.push(2),
        }
      }
    }
    Expr::Literal { lit, .. } => {
      buf.push(TAG_LITERAL);
      match lit {
        Literal::Number { text, .. } => {
          buf.push(1);
          push_str(buf, text);
        }
        Literal::String { value, .. } => {
          buf.push(2);
          push_str(buf, value.as_str());
        }
        Literal::Bool(flag) => {
          buf.push(3);
          buf.push(u8::from(*flag));
        }
        Literal::Null => buf.push(4),
      }
    }
    Expr::Param { id, .. } => {
      buf.push(TAG_PARAM);
      buf.extend_from_slice(&id.to_le_bytes());
    }
    Expr::NamedParam { name, .. } => {
      buf.push(TAG_NAMED_PARAM);
      push_lower_str(buf, name.as_str());
    }
    Expr::Unary { op, expr, .. } => {
      buf.push(TAG_UNARY);
      match op {
        UnaryOp::Plus => buf.push(0),
        UnaryOp::Minus => buf.push(1),
        UnaryOp::Not => buf.push(2),
        UnaryOp::BitNot => buf.push(3),
        UnaryOp::Other(raw) => {
          buf.push(4);
          push_lower_str(buf, raw.as_str());
        }
      }
      encode_expr_node(arena, arena.expr(*expr), buf);
    }
    Expr::Binary {
      op, left, right, ..
    } => {
      buf.push(TAG_BINARY);
      push_lower_str(buf, op.as_str());
      encode_expr_node(arena, arena.expr(*left), buf);
      encode_expr_node(arena, arena.expr(*right), buf);
    }
    Expr::IsNull { expr, negated, .. } => {
      buf.push(TAG_IS_NULL);
      buf.push(u8::from(*negated));
      encode_expr_node(arena, arena.expr(*expr), buf);
    }
    Expr::IsBool {
      expr,
      value,
      negated,
      ..
    } => {
      buf.push(TAG_IS_BOOL);
      buf.push(match value {
        None => 0,
        Some(false) => 1,
        Some(true) => 2,
      });
      buf.push(u8::from(*negated));
      encode_expr_node(arena, arena.expr(*expr), buf);
    }
    Expr::IsDistinct {
      expr,
      other,
      negated,
      ..
    } => {
      buf.push(TAG_IS_DISTINCT);
      buf.push(u8::from(*negated));
      encode_expr_node(arena, arena.expr(*expr), buf);
      encode_expr_node(arena, arena.expr(*other), buf);
    }
    Expr::Between {
      expr,
      low,
      high,
      negated,
      symmetric,
      ..
    } => {
      buf.push(TAG_BETWEEN);
      buf.push(u8::from(*negated));
      buf.push(u8::from(*symmetric));
      encode_expr_node(arena, arena.expr(*expr), buf);
      encode_expr_node(arena, arena.expr(*low), buf);
      encode_expr_node(arena, arena.expr(*high), buf);
    }
    Expr::InList {
      expr,
      value_li,
      negated,
      ..
    } => {
      buf.push(TAG_IN_LIST);
      buf.push(u8::from(*negated));
      encode_expr_node(arena, arena.expr(*expr), buf);
      let slice = arena.list_slice(*value_li);
      push_len(buf, slice.len());
      for &node_id in slice {
        encode_node_item(arena, node_id, buf);
      }
    }
    Expr::IsPredicate {
      expr,
      negated,
      kind,
      ..
    } => {
      buf.push(TAG_IS_PREDICATE);
      buf.push(u8::from(*negated));
      push_lower_str(buf, kind.as_str());
      encode_expr_node(arena, arena.expr(*expr), buf);
    }
    Expr::Quantified {
      expr,
      op,
      all,
      negated,
      array,
      ..
    } => {
      buf.push(TAG_QUANTIFIED);
      buf.push(u8::from(*all));
      buf.push(u8::from(*negated));
      push_lower_str(buf, op.as_str());
      encode_expr_node(arena, arena.expr(*expr), buf);
      encode_expr_node(arena, arena.expr(*array), buf);
    }
    Expr::Like {
      expr,
      pattern,
      negated,
      case_insensitive,
      escape,
      ..
    } => {
      buf.push(TAG_LIKE);
      buf.push(u8::from(*negated));
      buf.push(u8::from(*case_insensitive));
      encode_expr_node(arena, arena.expr(*expr), buf);
      encode_expr_node(arena, arena.expr(*pattern), buf);
      encode_opt_expr(arena, *escape, buf);
    }
    Expr::Similar {
      expr,
      pattern,
      negated,
      escape,
      ..
    } => {
      buf.push(TAG_SIMILAR);
      buf.push(u8::from(*negated));
      encode_expr_node(arena, arena.expr(*expr), buf);
      encode_expr_node(arena, arena.expr(*pattern), buf);
      encode_opt_expr(arena, *escape, buf);
    }
    Expr::Cast {
      expr, type_name, ..
    } => {
      buf.push(TAG_CAST);
      encode_node_item(arena, *type_name, buf);
      encode_expr_node(arena, arena.expr(*expr), buf);
    }
    Expr::Subscript {
      expr,
      lower,
      upper,
      is_slice,
      ..
    } => {
      buf.push(TAG_SUBSCRIPT);
      buf.push(u8::from(*is_slice));
      encode_expr_node(arena, arena.expr(*expr), buf);
      encode_opt_expr(arena, *lower, buf);
      encode_opt_expr(arena, *upper, buf);
    }
    Expr::Field {
      expr, field, star, ..
    } => {
      buf.push(TAG_FIELD);
      buf.push(u8::from(*star));
      push_lower_str(buf, field.as_str());
      encode_expr_node(arena, arena.expr(*expr), buf);
    }
    Expr::Func {
      name,
      arg_li,
      json_parse,
      distinct,
      variadic,
      order_li,
      filter,
      over,
      ..
    } => {
      buf.push(TAG_FUNC);
      encode_ident_chain(arena, *name, buf);
      buf.push(u8::from(*distinct));
      buf.push(u8::from(*variadic));
      match json_parse {
        Some(opts) => {
          buf.push(1);
          buf.push(u8::from(opts.format_json));
          buf.push(match opts.encoding {
            None => 0,
            Some(JsonEncoding::Utf8) => 1,
            Some(JsonEncoding::Utf16) => 2,
            Some(JsonEncoding::Utf32) => 3,
          });
          buf.push(match opts.unique_keys {
            None => 0,
            Some(false) => 1,
            Some(true) => 2,
          });
        }
        None => buf.push(0),
      }
      let args = arena.list_slice(*arg_li);
      push_len(buf, args.len());
      for &node_id in args {
        encode_node_item(arena, node_id, buf);
      }
      let orders = arena.list_slice(*order_li);
      push_len(buf, orders.len());
      for &node_id in orders {
        encode_node_item(arena, node_id, buf);
      }
      encode_opt_expr(arena, *filter, buf);
      buf.push(u8::from(over.is_some()));
    }
    Expr::Case {
      operand,
      when_li,
      else_expr,
      ..
    } => {
      buf.push(TAG_CASE);
      encode_opt_expr(arena, *operand, buf);
      let arms = arena.list_slice(*when_li);
      push_len(buf, arms.len());
      for &node_id in arms {
        encode_node_item(arena, node_id, buf);
      }
      encode_opt_expr(arena, *else_expr, buf);
    }
    Expr::Array {
      element_li, query, ..
    } => {
      buf.push(TAG_ARRAY);
      buf.push(u8::from(query.is_some()));
      let elems = arena.list_slice(*element_li);
      push_len(buf, elems.len());
      for &node_id in elems {
        encode_node_item(arena, node_id, buf);
      }
    }
    Expr::Row { element_li, .. } => {
      buf.push(TAG_ROW);
      let elems = arena.list_slice(*element_li);
      push_len(buf, elems.len());
      for &node_id in elems {
        encode_node_item(arena, node_id, buf);
      }
    }
    Expr::Collate {
      expr, collation, ..
    } => {
      buf.push(TAG_COLLATE);
      encode_ident_chain(arena, *collation, buf);
      encode_expr_node(arena, arena.expr(*expr), buf);
    }
    Expr::AtTimeZone { expr, zone, .. } => {
      buf.push(TAG_AT_TIME_ZONE);
      encode_expr_node(arena, arena.expr(*expr), buf);
      encode_opt_expr(arena, *zone, buf);
    }
    Expr::Default { .. } => buf.push(TAG_DEFAULT),
    Expr::InSubquery {
      expr,
      query,
      negated,
      ..
    } => {
      buf.push(TAG_IN_SUBQUERY);
      buf.push(u8::from(*negated));
      buf.extend_from_slice(&query.0.to_le_bytes());
      encode_expr_node(arena, arena.expr(*expr), buf);
    }
    Expr::Subquery { query, .. } => {
      buf.push(TAG_SUBQUERY);
      buf.extend_from_slice(&query.0.to_le_bytes());
    }
    Expr::Exists { query, negated, .. } => {
      buf.push(TAG_EXISTS);
      buf.push(u8::from(*negated));
      buf.extend_from_slice(&query.0.to_le_bytes());
    }
  }
}
