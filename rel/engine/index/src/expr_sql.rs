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

/// Maximum AST node expansions permitted when deparsing shared DAG plans to SQL.
const MAX_DEPARSE_STEPS: usize = 65_536;
/// Maximum SQL text output length permitted when deparsing an expression plan (4 MiB).
const MAX_DEPARSE_BYTES: usize = 4 * 1024 * 1024;

#[inline]
fn ensure_deparse_budget(cur_len: usize, extra_bytes: usize) -> Result<()> {
  if cur_len > MAX_DEPARSE_BYTES || cur_len.saturating_add(extra_bytes) > MAX_DEPARSE_BYTES {
    return Err(Error::InvalidSpec(
      "expression exceeds SQL render byte budget",
    ));
  }
  Ok(())
}

struct DeparseCtx<'a, F> {
  plan: &'a ExprPlan,
  col_name: &'a F,
  out: String,
  steps: usize,
}

/// Renders a compiled [`ExprPlan`] back into SQL text using `col_name` to
/// resolve each referenced [`ColId`].
pub fn deparse_expr<F>(plan: &ExprPlan, col_name: F) -> Result<String>
where
  F: Fn(ColId) -> Option<String>,
{
  let mut ctx = DeparseCtx {
    plan,
    col_name: &col_name,
    out: String::with_capacity(64),
    steps: 0,
  };
  write_node(&mut ctx, plan.root())?;
  Ok(ctx.out)
}

fn write_node<F>(ctx: &mut DeparseCtx<'_, F>, id: ExprId) -> Result<()>
where
  F: Fn(ColId) -> Option<String>,
{
  ctx.steps = ctx.steps.saturating_add(1);
  if ctx.steps > MAX_DEPARSE_STEPS {
    return Err(Error::InvalidSpec(
      "expression exceeds SQL render step budget",
    ));
  }
  ensure_deparse_budget(ctx.out.len(), 0)?;
  let node = ctx
    .plan
    .node_li()
    .get(id.0 as usize)
    .ok_or(Error::InvalidSpec("expression node out of range"))?;
  match node {
    ExprNode::SqlUdf(_) => {
      return Err(Error::InvalidSpec(
        "SQL UDF expressions cannot be rendered back to SQL",
      ));
    }
    ExprNode::Null => ctx.out.push_str("NULL"),
    ExprNode::Bool(v) => ctx.out.push_str(if *v { "true" } else { "false" }),
    ExprNode::Int1(v) => push_fmt(v, &mut ctx.out),
    ExprNode::Uint1(v) => push_fmt(v, &mut ctx.out),
    ExprNode::Int2(v) => push_fmt(v, &mut ctx.out),
    ExprNode::Uint2(v) => push_fmt(v, &mut ctx.out),
    ExprNode::Int4(v) => push_fmt(v, &mut ctx.out),
    ExprNode::Uint4(v) => push_fmt(v, &mut ctx.out),
    ExprNode::Int8(v) => push_fmt(v, &mut ctx.out),
    ExprNode::Uint8(v) => push_fmt(v, &mut ctx.out),
    ExprNode::Int128(v) => push_fmt(&v.get(), &mut ctx.out),
    ExprNode::Uint128(v) => push_fmt(&v.get(), &mut ctx.out),
    ExprNode::Float4(v) => write_float4(*v, &mut ctx.out),
    ExprNode::Float8(v) => write_float8(*v, &mut ctx.out),
    ExprNode::Text(text) => write_sql_str(text, &mut ctx.out)?,
    ExprNode::Bytea(raw) => write_bytea(raw, &mut ctx.out)?,
    ExprNode::Uuid(bytes) => write_uuid(bytes, &mut ctx.out),
    ExprNode::Column(slot) => write_column_ref(ctx.plan, *slot, ctx.col_name, &mut ctx.out)?,
    ExprNode::Param(slot) => write_param_slot(ctx.plan, *slot, &mut ctx.out)?,
    ExprNode::Unary { op, arg } => write_unary(ctx, *op, *arg)?,
    ExprNode::Binary { op, left, right } => write_binary(ctx, *op, *left, *right)?,
    ExprNode::And(left, right) => write_infix(ctx, *left, " AND ", *right)?,
    ExprNode::Or(left, right) => write_infix(ctx, *left, " OR ", *right)?,
    ExprNode::Not(arg) => {
      ctx.out.push_str("(NOT ");
      write_node(ctx, *arg)?;
      ctx.out.push(')');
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
      write_infix(ctx, *left, sep, *right)?;
    }
    ExprNode::Case { when_li, default } => {
      write_case_expr(ctx, when_li.start, when_li.end, *default)?;
    }
    ExprNode::Coalesce(range) => {
      let args = arg_slice(ctx.plan, range.start, range.end)?;
      ctx.out.push_str("COALESCE(");
      write_arg_li(ctx, args)?;
      ctx.out.push(')');
    }
    ExprNode::NullIf(left, right) => {
      ctx.out.push_str("NULLIF(");
      write_node(ctx, *left)?;
      ctx.out.push_str(", ");
      write_node(ctx, *right)?;
      ctx.out.push(')');
    }
    ExprNode::Cast { arg, to, .. } => {
      ctx.out.push_str("CAST(");
      write_node(ctx, *arg)?;
      ctx.out.push_str(" AS ");
      ctx.out.push_str(sql_cast_type(*to));
      ctx.out.push(')');
    }
    ExprNode::FuncCall { id, arg_li } => {
      write_func_call(ctx, *id, arg_li.start, arg_li.end)?;
    }
  }
  ensure_deparse_budget(ctx.out.len(), 0)?;
  Ok(())
}

#[inline]
fn push_fmt<T: Display>(value: &T, out: &mut String) {
  // reason: fmt::Write for String is infallible
  let _ = write!(out, "{value}");
}

fn write_infix<F>(ctx: &mut DeparseCtx<'_, F>, left: ExprId, sep: &str, right: ExprId) -> Result<()>
where
  F: Fn(ColId) -> Option<String>,
{
  ctx.out.push('(');
  write_node(ctx, left)?;
  ctx.out.push_str(sep);
  write_node(ctx, right)?;
  ctx.out.push(')');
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
    Some(OwnedDatum::Text(text)) => write_sql_str(text.as_str(), out)?,
    Some(OwnedDatum::Bytea(raw)) => write_bytea(raw, out)?,
    Some(OwnedDatum::MacAddr(bytes)) => write_mac_sql(bytes, "macaddr", out),
    Some(OwnedDatum::MacAddr8(bytes)) => write_mac_sql(bytes, "macaddr8", out),
    Some(OwnedDatum::Hash16(hash)) => write_hash(hash.as_slice(), "hash16", out),
    Some(OwnedDatum::Hash32(hash)) => write_hash(hash.as_slice(), "hash32", out),
    Some(OwnedDatum::Bit(bit)) => {
      let view = bit.as_view();
      let bit_bytes = usize::try_from(view.bit_len())
        .map_err(|_| Error::InvalidSpec("expression exceeds SQL render byte budget"))?
        .saturating_add(3);
      ensure_deparse_budget(out.len(), bit_bytes)?;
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
  ctx: &mut DeparseCtx<'_, F>,
  start: u32,
  end: u32,
  default: ExprId,
) -> Result<()>
where
  F: Fn(ColId) -> Option<String>,
{
  let args = arg_slice(ctx.plan, start, end)?;
  ctx.out.push_str("CASE");
  for pair in args.as_chunks::<2>().0 {
    ctx.out.push_str(" WHEN ");
    write_node(ctx, pair[0])?;
    ctx.out.push_str(" THEN ");
    write_node(ctx, pair[1])?;
  }
  if !matches!(
    ctx.plan.node_li().get(default.0 as usize),
    Some(ExprNode::Null)
  ) {
    ctx.out.push_str(" ELSE ");
    write_node(ctx, default)?;
  }
  ctx.out.push_str(" END");
  Ok(())
}

fn write_func_call<F>(
  ctx: &mut DeparseCtx<'_, F>,
  id: anydb_expr::FuncId,
  start: u32,
  end: u32,
) -> Result<()>
where
  F: Fn(ColId) -> Option<String>,
{
  let args = arg_slice(ctx.plan, start, end)?;
  if let Some(op) = id.row_cmp_op() {
    // Stored predicates and expression keys keep the internal `__row_*`
    // kernel id, but SQL text must use the row-comparison syntax so
    // `pg_get_indexdef` and the `ON CONFLICT` arbiter can parse it back.
    if args.len() < 2 || !args.len().is_multiple_of(2) {
      return Err(Error::InvalidSpec("row comparison requires operand pairs"));
    }
    write_row_cmp(ctx, args, op)?;
  } else {
    ctx.out.push_str(id.sql_name());
    ctx.out.push('(');
    write_arg_li(ctx, args)?;
    ctx.out.push(')');
  }
  Ok(())
}

fn write_arg_li<F>(ctx: &mut DeparseCtx<'_, F>, args: &[ExprId]) -> Result<()>
where
  F: Fn(ColId) -> Option<String>,
{
  for (i, arg) in args.iter().enumerate() {
    if i > 0 {
      ctx.out.push_str(", ");
    }
    write_node(ctx, *arg)?;
  }
  Ok(())
}

/// Renders one lexicographic row comparison as `((l0, l1, ...) op (r0, ...))`.
fn write_row_cmp<F>(ctx: &mut DeparseCtx<'_, F>, args: &[ExprId], op: BinaryOp) -> Result<()>
where
  F: Fn(ColId) -> Option<String>,
{
  let pair_li = args.as_chunks::<2>().0;
  ctx.out.push_str("((");
  for (i, pair) in pair_li.iter().enumerate() {
    if i > 0 {
      ctx.out.push_str(", ");
    }
    write_node(ctx, pair[0])?;
  }
  ctx.out.push_str(") ");
  ctx.out.push_str(binary_symbol(op));
  ctx.out.push_str(" (");
  for (i, pair) in pair_li.iter().enumerate() {
    if i > 0 {
      ctx.out.push_str(", ");
    }
    write_node(ctx, pair[1])?;
  }
  ctx.out.push_str("))");
  Ok(())
}

fn arg_slice(plan: &ExprPlan, start: u32, end: u32) -> Result<&[ExprId]> {
  plan
    .arg_li()
    .get(start as usize..end as usize)
    .ok_or(Error::InvalidSpec("argument range out of bounds"))
}

fn write_unary<F>(ctx: &mut DeparseCtx<'_, F>, op: UnaryOp, arg: ExprId) -> Result<()>
where
  F: Fn(ColId) -> Option<String>,
{
  match op {
    UnaryOp::Neg => {
      ctx.out.push_str("(-");
      write_node(ctx, arg)?;
      ctx.out.push(')');
    }
    UnaryOp::Not => {
      ctx.out.push_str("(NOT ");
      write_node(ctx, arg)?;
      ctx.out.push(')');
    }
    UnaryOp::BitNot => {
      ctx.out.push_str("(~");
      write_node(ctx, arg)?;
      ctx.out.push(')');
    }
    UnaryOp::Abs => {
      ctx.out.push_str("abs(");
      write_node(ctx, arg)?;
      ctx.out.push(')');
    }
    UnaryOp::IsNull => write_postfix(ctx, arg, " IS NULL")?,
    UnaryOp::IsNotNull => write_postfix(ctx, arg, " IS NOT NULL")?,
    UnaryOp::IsTrue => write_postfix(ctx, arg, " IS TRUE")?,
    UnaryOp::IsFalse => write_postfix(ctx, arg, " IS FALSE")?,
    UnaryOp::IsUnknown => write_postfix(ctx, arg, " IS UNKNOWN")?,
  }
  Ok(())
}

fn write_postfix<F>(ctx: &mut DeparseCtx<'_, F>, arg: ExprId, suffix: &str) -> Result<()>
where
  F: Fn(ColId) -> Option<String>,
{
  ctx.out.push('(');
  write_node(ctx, arg)?;
  ctx.out.push_str(suffix);
  ctx.out.push(')');
  Ok(())
}

fn write_binary<F>(
  ctx: &mut DeparseCtx<'_, F>,
  op: BinaryOp,
  left: ExprId,
  right: ExprId,
) -> Result<()>
where
  F: Fn(ColId) -> Option<String>,
{
  ctx.out.push('(');
  write_node(ctx, left)?;
  ctx.out.push(' ');
  ctx.out.push_str(binary_symbol(op));
  ctx.out.push(' ');
  write_node(ctx, right)?;
  ctx.out.push(')');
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

fn write_sql_str(text: &str, out: &mut String) -> Result<()> {
  ensure_deparse_budget(out.len(), text.len().saturating_add(2))?;
  out.push('\'');
  for ch in text.chars() {
    if ch == '\'' {
      ensure_deparse_budget(out.len(), 2)?;
      out.push_str("''");
    } else {
      ensure_deparse_budget(out.len(), ch.len_utf8())?;
      out.push(ch);
    }
  }
  ensure_deparse_budget(out.len(), 1)?;
  out.push('\'');
  Ok(())
}

fn write_bytea(raw: &[u8], out: &mut String) -> Result<()> {
  let encoded_len = raw.len().saturating_mul(2).saturating_add(10);
  ensure_deparse_budget(out.len(), encoded_len)?;
  out.push_str("'\\x");
  pg_bytea::append_hex(raw, out);
  out.push_str("'::bytea");
  Ok(())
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
