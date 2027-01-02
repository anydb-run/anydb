//! Deterministic SQL rendering and partition-column remapping for
//! serialized [`ExprPlan`](crate::ExprPlan) payloads.

use core::fmt::{Display, Write as _};

use anydb_base::{ColId, OwnedDatum};
use anydb_expr::{BinaryOp, ExprId, ExprNode, UnaryOp};
use anydb_spi_type::SqlType;
use uuid::Uuid;

use crate::{
  error::{Error, Result},
  expr::{ExprPlan, compile_expr},
};

/// Remaps serialized expression bytes from a parent table's column layout
/// into a child partition's column layout.
pub fn remap_expr_slots(
  raw: &[u8],
  src_col_id_li: &[ColId],
  src_to_dst: &[(ColId, ColId)],
  dst_col_id_li: &[ColId],
) -> Result<Vec<u8>> {
  let plan = compile_expr(raw, src_col_id_li.to_vec())?;
  let mut node_li = plan.node_li().to_vec();
  let ref_li = plan.referenced_col_li();
  for node in &mut node_li {
    let ExprNode::Column(slot) = node else {
      continue;
    };
    let &src_col = ref_li
      .get(*slot as usize)
      .ok_or(Error::InvalidSpec("column slot is out of range"))?;
    let dst_col = src_to_dst
      .iter()
      .find(|(s, _)| *s == src_col)
      .map(|(_, d)| *d)
      .ok_or(Error::InvalidSpec("partition column mapping missing"))?;
    if !dst_col_id_li.contains(&dst_col) {
      return Err(Error::InvalidSpec("partition destination column missing"));
    }
    *slot = dst_col.get();
  }
  plan.encode_node_li(&node_li)
}

/// Renders a compiled [`ExprPlan`] back into SQL text using `col_name` to
/// resolve each referenced [`ColId`].
pub fn deparse_expr<F>(plan: &ExprPlan, col_name: F) -> Result<String>
where
  F: Fn(ColId) -> Option<String>,
{
  let mut out = String::with_capacity(64);
  write_node(plan, plan.root(), &col_name, &mut out)?;
  Ok(out)
}

fn write_node<F>(plan: &ExprPlan, id: ExprId, col_name: &F, out: &mut String) -> Result<()>
where
  F: Fn(ColId) -> Option<String>,
{
  let node = plan
    .node_li()
    .get(id.0 as usize)
    .ok_or(Error::InvalidSpec("expression node out of range"))?;
  match node {
    ExprNode::SqlUdf(_) => {
      return Err(Error::InvalidSpec(
        "SQL UDF expressions cannot be rendered back to SQL",
      ));
    }
    ExprNode::Null => out.push_str("NULL"),
    ExprNode::Bool(v) => out.push_str(if *v { "true" } else { "false" }),
    ExprNode::Int1(v) => push_fmt(v, out),
    ExprNode::Uint1(v) => push_fmt(v, out),
    ExprNode::Int2(v) => push_fmt(v, out),
    ExprNode::Uint2(v) => push_fmt(v, out),
    ExprNode::Int4(v) => push_fmt(v, out),
    ExprNode::Uint4(v) => push_fmt(v, out),
    ExprNode::Int8(v) => push_fmt(v, out),
    ExprNode::Uint8(v) => push_fmt(v, out),
    ExprNode::Int128(v) => push_fmt(&v.get(), out),
    ExprNode::Uint128(v) => push_fmt(&v.get(), out),
    ExprNode::Float4(v) => write_float4(*v, out),
    ExprNode::Float8(v) => write_float8(*v, out),
    ExprNode::Text(text) => write_sql_str(text, out),
    ExprNode::Bytea(raw) => write_bytea(raw, out),
    ExprNode::Uuid(bytes) => write_uuid(bytes, out),
    ExprNode::Column(slot) => write_column_ref(plan, *slot, col_name, out)?,
    ExprNode::Param(slot) => write_param_slot(plan, *slot, out)?,
    ExprNode::Unary { op, arg } => write_unary(plan, *op, *arg, col_name, out)?,
    ExprNode::Binary { op, left, right } => write_binary(plan, *op, *left, *right, col_name, out)?,
    ExprNode::And(left, right) => write_infix(plan, *left, " AND ", *right, col_name, out)?,
    ExprNode::Or(left, right) => write_infix(plan, *left, " OR ", *right, col_name, out)?,
    ExprNode::Not(arg) => {
      out.push_str("(NOT ");
      write_node(plan, *arg, col_name, out)?;
      out.push(')');
    }
    ExprNode::IsDistinct {
      left,
      right,
      negated,
    } => {
      let sep = if *negated {
        " IS NOT DISTINCT FROM "
      } else {
        " IS DISTINCT FROM "
      };
      write_infix(plan, *left, sep, *right, col_name, out)?;
    }
    ExprNode::Case { when_li, default } => {
      write_case_expr(plan, when_li.start, when_li.end, *default, col_name, out)?;
    }
    ExprNode::Coalesce(range) => {
      let args = arg_slice(plan, range.start, range.end)?;
      out.push_str("COALESCE(");
      write_arg_li(plan, args, col_name, out)?;
      out.push(')');
    }
    ExprNode::NullIf(left, right) => {
      out.push_str("NULLIF(");
      write_node(plan, *left, col_name, out)?;
      out.push_str(", ");
      write_node(plan, *right, col_name, out)?;
      out.push(')');
    }
    ExprNode::Cast { arg, to, .. } => {
      out.push_str("CAST(");
      write_node(plan, *arg, col_name, out)?;
      out.push_str(" AS ");
      out.push_str(sql_cast_type(*to));
      out.push(')');
    }
    ExprNode::FuncCall { id, arg_li } => {
      write_func_call(plan, *id, arg_li.start, arg_li.end, col_name, out)?;
    }
  }
  Ok(())
}

#[inline]
fn push_fmt<T: Display>(value: &T, out: &mut String) {
  // reason: fmt::Write for String is infallible
  let _ = write!(out, "{value}");
}

fn write_infix<F>(
  plan: &ExprPlan,
  left: ExprId,
  sep: &str,
  right: ExprId,
  col_name: &F,
  out: &mut String,
) -> Result<()>
where
  F: Fn(ColId) -> Option<String>,
{
  out.push('(');
  write_node(plan, left, col_name, out)?;
  out.push_str(sep);
  write_node(plan, right, col_name, out)?;
  out.push(')');
  Ok(())
}

fn write_column_ref<F>(plan: &ExprPlan, slot: u32, col_name: &F, out: &mut String) -> Result<()>
where
  F: Fn(ColId) -> Option<String>,
{
  let col_id = plan
    .referenced_col_li()
    .get(slot as usize)
    .copied()
    .ok_or(Error::InvalidSpec("column slot out of range"))?;
  match col_name(col_id) {
    Some(name) => {
      // Always quote: the index layer has no dialect keyword table, so a
      // bare identifier could be a reserved word and fail to reparse.
      out.push('"');
      for ch in name.chars() {
        if ch == '"' {
          out.push('"');
        }
        out.push(ch);
      }
      out.push('"');
    }
    None => {
      // reason: fmt::Write for String is infallible
      let _ = write!(out, "att{}", col_id.get());
    }
  }
  Ok(())
}

fn write_param_slot(plan: &ExprPlan, slot: u32, out: &mut String) -> Result<()> {
  match plan.param_li().get(slot as usize) {
    Some(OwnedDatum::Text(text)) => write_sql_str(text.as_str(), out),
    Some(OwnedDatum::Bytea(raw)) => write_bytea(raw, out),
    Some(OwnedDatum::MacAddr(bytes)) => write_mac_sql(bytes, "macaddr", out),
    Some(OwnedDatum::MacAddr8(bytes)) => write_mac_sql(bytes, "macaddr8", out),
    Some(OwnedDatum::Hash16(hash)) => write_hash(hash.as_slice(), "hash16", out),
    Some(OwnedDatum::Hash32(hash)) => write_hash(hash.as_slice(), "hash32", out),
    Some(OwnedDatum::Bit(bit)) => {
      let view = bit.as_view();
      out.push_str("B'");
      for idx in 0..view.bit_len() {
        out.push(if view.bit_at(idx) == Some(true) {
          '1'
        } else {
          '0'
        });
      }
      out.push('\'');
    }
    Some(OwnedDatum::TsVector(_)) => {
      return Err(Error::InvalidSpec(
        "tsvector parameter cannot be rendered as SQL",
      ));
    }
    Some(OwnedDatum::TsQuery(_)) => {
      return Err(Error::InvalidSpec(
        "tsquery parameter cannot be rendered as SQL",
      ));
    }
    _ => return Err(Error::InvalidSpec("unexpected parameter slot")),
  }
  Ok(())
}

fn write_case_expr<F>(
  plan: &ExprPlan,
  start: u32,
  end: u32,
  default: ExprId,
  col_name: &F,
  out: &mut String,
) -> Result<()>
where
  F: Fn(ColId) -> Option<String>,
{
  let args = arg_slice(plan, start, end)?;
  out.push_str("CASE");
  for pair in args.as_chunks::<2>().0 {
    out.push_str(" WHEN ");
    write_node(plan, pair[0], col_name, out)?;
    out.push_str(" THEN ");
    write_node(plan, pair[1], col_name, out)?;
  }
  if !matches!(plan.node_li().get(default.0 as usize), Some(ExprNode::Null)) {
    out.push_str(" ELSE ");
    write_node(plan, default, col_name, out)?;
  }
  out.push_str(" END");
  Ok(())
}

fn write_func_call<F>(
  plan: &ExprPlan,
  id: anydb_expr::FuncId,
  start: u32,
  end: u32,
  col_name: &F,
  out: &mut String,
) -> Result<()>
where
  F: Fn(ColId) -> Option<String>,
{
  let args = arg_slice(plan, start, end)?;
  if let Some(op) = id.row_cmp_op() {
    // Stored predicates and expression keys keep the internal `__row_*`
    // kernel id, but SQL text must use the row-comparison syntax so
    // `pg_get_indexdef` and the `ON CONFLICT` arbiter can parse it back.
    if args.len() < 2 || !args.len().is_multiple_of(2) {
      return Err(Error::InvalidSpec("row comparison requires operand pairs"));
    }
    write_row_cmp(plan, args, op, col_name, out)?;
  } else {
    out.push_str(id.sql_name());
    out.push('(');
    write_arg_li(plan, args, col_name, out)?;
    out.push(')');
  }
  Ok(())
}

fn write_arg_li<F>(plan: &ExprPlan, args: &[ExprId], col_name: &F, out: &mut String) -> Result<()>
where
  F: Fn(ColId) -> Option<String>,
{
  for (i, arg) in args.iter().enumerate() {
    if i > 0 {
      out.push_str(", ");
    }
    write_node(plan, *arg, col_name, out)?;
  }
  Ok(())
}

/// Renders one lexicographic row comparison as `((l0, l1, ...) op (r0, ...))`.
fn write_row_cmp<F>(
  plan: &ExprPlan,
  args: &[ExprId],
  op: BinaryOp,
  col_name: &F,
  out: &mut String,
) -> Result<()>
where
  F: Fn(ColId) -> Option<String>,
{
  let pair_li = args.as_chunks::<2>().0;
  out.push_str("((");
  for (i, pair) in pair_li.iter().enumerate() {
    if i > 0 {
      out.push_str(", ");
    }
    write_node(plan, pair[0], col_name, out)?;
  }
  out.push_str(") ");
  out.push_str(binary_symbol(op));
  out.push_str(" (");
  for (i, pair) in pair_li.iter().enumerate() {
    if i > 0 {
      out.push_str(", ");
    }
    write_node(plan, pair[1], col_name, out)?;
  }
  out.push_str("))");
  Ok(())
}

fn arg_slice(plan: &ExprPlan, start: u32, end: u32) -> Result<&[ExprId]> {
  plan
    .arg_li()
    .get(start as usize..end as usize)
    .ok_or(Error::InvalidSpec("argument range out of bounds"))
}

fn write_unary<F>(
  plan: &ExprPlan,
  op: UnaryOp,
  arg: ExprId,
  col_name: &F,
  out: &mut String,
) -> Result<()>
where
  F: Fn(ColId) -> Option<String>,
{
  match op {
    UnaryOp::Neg => {
      out.push_str("(-");
      write_node(plan, arg, col_name, out)?;
      out.push(')');
    }
    UnaryOp::Not => {
      out.push_str("(NOT ");
      write_node(plan, arg, col_name, out)?;
      out.push(')');
    }
    UnaryOp::BitNot => {
      out.push_str("(~");
      write_node(plan, arg, col_name, out)?;
      out.push(')');
    }
    UnaryOp::Abs => {
      out.push_str("abs(");
      write_node(plan, arg, col_name, out)?;
      out.push(')');
    }
    UnaryOp::IsNull => write_postfix(plan, arg, " IS NULL", col_name, out)?,
    UnaryOp::IsNotNull => write_postfix(plan, arg, " IS NOT NULL", col_name, out)?,
    UnaryOp::IsTrue => write_postfix(plan, arg, " IS TRUE", col_name, out)?,
    UnaryOp::IsFalse => write_postfix(plan, arg, " IS FALSE", col_name, out)?,
    UnaryOp::IsUnknown => write_postfix(plan, arg, " IS UNKNOWN", col_name, out)?,
  }
  Ok(())
}

fn write_postfix<F>(
  plan: &ExprPlan,
  arg: ExprId,
  suffix: &str,
  col_name: &F,
  out: &mut String,
) -> Result<()>
where
  F: Fn(ColId) -> Option<String>,
{
  out.push('(');
  write_node(plan, arg, col_name, out)?;
  out.push_str(suffix);
  out.push(')');
  Ok(())
}

fn write_binary<F>(
  plan: &ExprPlan,
  op: BinaryOp,
  left: ExprId,
  right: ExprId,
  col_name: &F,
  out: &mut String,
) -> Result<()>
where
  F: Fn(ColId) -> Option<String>,
{
  out.push('(');
  write_node(plan, left, col_name, out)?;
  out.push(' ');
  out.push_str(binary_symbol(op));
  out.push(' ');
  write_node(plan, right, col_name, out)?;
  out.push(')');
  Ok(())
}

fn binary_symbol(op: BinaryOp) -> &'static str {
  match op {
    BinaryOp::Add => "+",
    BinaryOp::Sub => "-",
    BinaryOp::Mul => "*",
    BinaryOp::Div => "/",
    BinaryOp::Mod => "%",
    BinaryOp::BitAnd => "&",
    BinaryOp::BitOr => "|",
    BinaryOp::BitXor => "#",
    BinaryOp::Shl => "<<",
    BinaryOp::Shr => ">>",
    BinaryOp::Concat => "||",
    BinaryOp::Eq => "=",
    BinaryOp::Ne => "<>",
    BinaryOp::Lt => "<",
    BinaryOp::Le => "<=",
    BinaryOp::Gt => ">",
    BinaryOp::Ge => ">=",
    BinaryOp::Like => "LIKE",
    BinaryOp::LikeInsensitive => "ILIKE",
    BinaryOp::SimilarTo => "SIMILAR TO",
    BinaryOp::RegexMatch => "~",
    BinaryOp::RegexMatchInsensitive => "~*",
  }
}

fn write_float4(v: f32, out: &mut String) {
  if v.is_nan() {
    out.push_str("'NaN'::float4");
  } else if v.is_infinite() {
    out.push_str(if v.is_sign_negative() {
      "'-Infinity'::float4"
    } else {
      "'Infinity'::float4"
    });
  } else {
    let start = out.len();
    // reason: fmt::Write to String is infallible for f32
    let _ = write!(out, "{v}");
    if !out[start..]
      .bytes()
      .any(|b| matches!(b, b'.' | b'e' | b'E'))
    {
      out.push_str(".0");
    }
    out.push_str("::float4");
  }
}

fn write_float8(v: f64, out: &mut String) {
  if v.is_nan() {
    out.push_str("'NaN'::float8");
  } else if v.is_infinite() {
    out.push_str(if v.is_sign_negative() {
      "'-Infinity'::float8"
    } else {
      "'Infinity'::float8"
    });
  } else {
    let start = out.len();
    // reason: fmt::Write to String is infallible for f64
    let _ = write!(out, "{v}");
    if !out[start..]
      .bytes()
      .any(|b| matches!(b, b'.' | b'e' | b'E'))
    {
      out.push_str(".0");
    }
    out.push_str("::float8");
  }
}

fn write_sql_str(text: &str, out: &mut String) {
  out.push('\'');
  for ch in text.chars() {
    if ch == '\'' {
      out.push_str("''");
    } else {
      out.push(ch);
    }
  }
  out.push('\'');
}

fn write_bytea(raw: &[u8], out: &mut String) {
  out.push_str("'\\x");
  pg_bytea::append_hex(raw, out);
  out.push_str("'::bytea");
}

fn write_mac_sql(bytes: &[u8], ty_name: &str, out: &mut String) {
  out.push('\'');
  let _ = anydb_base::write_mac(out, bytes);
  out.push_str("'::");
  out.push_str(ty_name);
}

fn write_hash(bytes: &[u8], ty_name: &str, out: &mut String) {
  out.push_str("'\\x");
  pg_bytea::append_hex(bytes, out);
  out.push_str("'::");
  out.push_str(ty_name);
}

fn write_uuid(bytes: &[u8; 16], out: &mut String) {
  out.push('\'');
  out.push_str(
    Uuid::from_bytes(*bytes)
      .as_hyphenated()
      .encode_lower(&mut Uuid::encode_buffer()),
  );
  out.push_str("'::uuid");
}

fn sql_cast_type(ty: SqlType) -> &'static str {
  match ty {
    SqlType::Int1 => "smallint",
    SqlType::Uint1 => "smallint",
    SqlType::Uint2 => "integer",
    SqlType::Uint4 => "bigint",
    SqlType::Uint8 | SqlType::Int128 | SqlType::Uint128 => "numeric",
    other => other.name(),
  }
}
