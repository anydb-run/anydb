//! Compiled partial predicates and expression keys.
//!
//! The catalog stores opaque expression bytes so it never depends on the
//! expression kernel. This module compiles those bytes into the flat
//! [`anydb_expr::ExprIr`] once per index and evaluates them with the shared
//! zero-allocation row kernel. Text and byte-string literals live in owned
//! arenas inside the plan; evaluation borrows them for the duration of one
//! call and never leaks memory.
//!
//! Operators use an explicit stable wire code instead of a Rust enum
//! discriminant, so a future variant insertion upstream cannot reinterpret
//! bytes already persisted in the TiKV catalog.

use core::{ops::Range, str};

use anydb_base::{ColId, Datum, OwnedDatum, SqlType};
use anydb_expr::{
  BinaryOp, EvalCtx, EvalPolicy, ExprId, ExprIr, ExprNode, FuncId, UnaryOp, eval_row,
};
use hipstr::{LocalHipByt, LocalHipStr};
use smallvec::SmallVec;

use crate::{
  error::{Error, Result},
  row::RowView,
};

/// Magic prefix of the serialized expression format.
pub const EXPR_MAGIC: u16 = 0x4558;
/// Version understood by this decoder.
pub const EXPR_VERSION: u8 = 1;

/// Inline capacity for expression column slots.
const SLOT_INLINE: usize = 8;

/// Node tags of the serialized format.
mod tag {
  pub const NULL: u8 = 0;
  pub const BOOL: u8 = 1;
  pub const INT1: u8 = 2;
  pub const UINT1: u8 = 3;
  pub const INT2: u8 = 4;
  pub const UINT2: u8 = 5;
  pub const INT4: u8 = 6;
  pub const UINT4: u8 = 7;
  pub const INT8: u8 = 8;
  pub const UINT8: u8 = 9;
  pub const INT128: u8 = 10;
  pub const UINT128: u8 = 11;
  pub const FLOAT4: u8 = 12;
  pub const FLOAT8: u8 = 13;
  pub const TEXT: u8 = 14;
  pub const BYTEA: u8 = 15;
  pub const UUID: u8 = 16;
  pub const COLUMN: u8 = 17;
  pub const PARAM: u8 = 18;
  pub const UNARY: u8 = 19;
  pub const BINARY: u8 = 20;
  pub const AND: u8 = 21;
  pub const OR: u8 = 22;
  pub const NOT: u8 = 23;
  pub const IS_DISTINCT: u8 = 24;
  pub const CASE: u8 = 25;
  pub const COALESCE: u8 = 26;
  pub const NULL_IF: u8 = 27;
  pub const CAST: u8 = 28;
  pub const FUNC_CALL: u8 = 29;
}

/// Owned expression plan used by a predicate or a key expression.
///
/// Text and byte-string literals are stored in `param_li` and referenced by
/// `ExprNode::Param`, so evaluation borrows owned values from the plan and
/// never leaks or rebuilds a node slice.
#[derive(Debug, Clone, PartialEq)]
pub struct ExprPlan {
  node_li: Vec<ExprNode>,
  arg_li: Vec<ExprId>,
  root: ExprId,
  slot_col_li: Vec<ColId>,
  param_li: Vec<OwnedDatum>,
  policy: EvalPolicy,
}

impl ExprPlan {
  /// Number of nodes.
  #[inline]
  pub fn node_li(&self) -> &[ExprNode] {
    &self.node_li
  }

  /// Extra argument slice addressed by node ranges.
  #[inline]
  pub fn arg_li(&self) -> &[ExprId] {
    &self.arg_li
  }

  /// Root node producing the result.
  #[inline]
  pub const fn root(&self) -> ExprId {
    self.root
  }

  /// Columns the compiled expression actually references, deduplicated in
  /// first-use order.
  #[inline]
  pub fn referenced_col_li(&self) -> &[ColId] {
    &self.slot_col_li
  }

  /// Literal parameter values (`Text` / `Bytea`) referenced by `ExprNode::Param`.
  #[inline]
  pub fn param_li(&self) -> &[OwnedDatum] {
    &self.param_li
  }

  /// Dialect policy attached to evaluation.
  #[inline]
  pub const fn policy(&self) -> EvalPolicy {
    self.policy
  }

  /// Installs a dialect expression policy.
  #[must_use]
  #[inline]
  pub const fn with_policy(mut self, policy: EvalPolicy) -> Self {
    self.policy = policy;
    self
  }

  /// Serializes `node_li` using this plan's arguments, root, and owned literals.
  pub fn encode_nodes(&self, node_li: &[ExprNode]) -> Result<Vec<u8>> {
    encode_expr_impl(node_li, &self.arg_li, self.root, &self.param_li)
  }

  /// Rejects a plan with out-of-range node, argument or literal indices.
  pub fn validate(&self) -> Result<()> {
    if !self.root.is_valid(self.node_li.len()) {
      return Err(Error::InvalidSpec("expression root is out of range"));
    }
    for node in &self.node_li {
      match node {
        ExprNode::Unary { arg, .. } | ExprNode::Cast { arg, .. } | ExprNode::Not(arg) => {
          require_node(*arg, self.node_li.len())?;
        }
        ExprNode::Binary { left, right, .. }
        | ExprNode::And(left, right)
        | ExprNode::Or(left, right)
        | ExprNode::NullIf(left, right)
        | ExprNode::IsDistinct { left, right, .. } => {
          require_node(*left, self.node_li.len())?;
          require_node(*right, self.node_li.len())?;
        }
        ExprNode::Case { when_li, default } => {
          require_range(when_li, self.arg_li.len())?;
          // `when_li` interleaves condition and result ids, so an odd count
          // makes the evaluator read past the end of its own range.
          if !(when_li.end - when_li.start).is_multiple_of(2) {
            return Err(Error::InvalidSpec("CASE branch count is odd"));
          }
          require_node(*default, self.node_li.len())?;
        }
        ExprNode::Coalesce(range) => require_range(range, self.arg_li.len())?,
        ExprNode::FuncCall { arg_li, .. } => require_range(arg_li, self.arg_li.len())?,
        ExprNode::Column(slot) if *slot as usize >= self.slot_col_li.len() => {
          return Err(Error::InvalidSpec("column slot is out of range"));
        }
        ExprNode::Param(slot) if *slot as usize >= self.param_li.len() => {
          return Err(Error::InvalidSpec("parameter slot is out of range"));
        }
        _ => {}
      }
    }
    for arg in &self.arg_li {
      require_node(*arg, self.node_li.len())?;
    }
    Ok(())
  }

  /// Evaluates the plan for `row` and owns the result.
  pub fn eval(&self, row: &impl RowView) -> Result<OwnedDatum> {
    self.eval_with(row, |value| Ok(value.into_owned()))
  }

  /// Evaluates the plan for `row`, passing the borrowed result to `consume`
  /// before the evaluation arena is dropped.
  pub fn eval_with<R>(
    &self,
    row: &impl RowView,
    consume: impl FnOnce(Datum<'_>) -> Result<R>,
  ) -> Result<R> {
    let slot_li: SmallVec<[Datum<'_>; SLOT_INLINE]> = self
      .slot_col_li
      .iter()
      .map(|&col_id| {
        row
          .get(col_id)
          .map(OwnedDatum::as_datum)
          .ok_or(Error::MissingColumn(col_id))
      })
      .collect::<Result<_>>()?;
    let param_li: SmallVec<[Datum<'_>; SLOT_INLINE]> =
      self.param_li.iter().map(OwnedDatum::as_datum).collect();
    let ir = ExprIr::new(&self.node_li, &self.arg_li);
    let ctx = EvalCtx::new(&slot_li, &param_li).with_policy(self.policy);
    let value = eval_row(&ir, self.root, &ctx)?;
    consume(value)
  }

  /// Evaluates a `WHERE` predicate; `NULL` and `false` both exclude the row.
  pub fn matches(&self, row: &impl RowView) -> Result<bool> {
    self.eval_with(row, |value| match value {
      Datum::Bool(value) => Ok(value),
      Datum::Null => Ok(false),
      _ => Err(Error::PredicateType),
    })
  }
}

/// Converts an arena index into a parameter slot.
fn param_slot(index: usize) -> Result<u32> {
  u32::try_from(index).map_err(|_| Error::IdOverflow)
}

/// Rejects one child index that does not address a node.
fn require_node(id: ExprId, len: usize) -> Result<()> {
  if id.is_valid(len) {
    Ok(())
  } else {
    Err(Error::InvalidSpec("expression node is out of range"))
  }
}

/// Rejects one argument range that does not address the argument slice.
fn require_range(range: &Range<u32>, len: usize) -> Result<()> {
  if range.start <= range.end && range.end as usize <= len {
    Ok(())
  } else {
    Err(Error::InvalidSpec(
      "expression argument range is out of range",
    ))
  }
}

/// Remaps column slots onto the subset the expression references.
///
/// The caller supplies the full table column list, but evaluation must not
/// scan it per row nor fail on a column the expression never reads. Slots are
/// deduplicated in first-use order and the surviving `Column` nodes are
/// rewritten in place.
fn remap_column(node_li: &mut [ExprNode], slot_col_li: &[ColId]) -> Result<Vec<ColId>> {
  let mut slot_map = vec![u32::MAX; slot_col_li.len()];
  let mut used = Vec::new();
  for node in node_li.iter_mut() {
    let ExprNode::Column(slot) = node else {
      continue;
    };
    let old = *slot as usize;
    let target = match slot_map.get(old) {
      Some(&mapped) if mapped != u32::MAX => mapped,
      Some(_) => {
        let mapped = u32::try_from(used.len()).map_err(|_| Error::IdOverflow)?;
        slot_map[old] = mapped;
        used.push(slot_col_li[old]);
        mapped
      }
      None => return Err(Error::InvalidSpec("column slot is out of range")),
    };
    *slot = target;
  }
  Ok(used)
}

/// Compiles serialized expression bytes into an evaluation plan.
pub fn compile_expr(raw: &[u8], slot_col_li: Vec<ColId>) -> Result<ExprPlan> {
  let mut r = Reader::new(raw);
  if r.u16()? != EXPR_MAGIC || r.u8()? != EXPR_VERSION {
    return Err(Error::BadExprRaw);
  }
  let node_n = r.u32()? as usize;
  // Every node consumes at least one tag byte.
  if node_n > r.remain() {
    return Err(Error::BadExprRaw);
  }
  let arg_n = r.u32()? as usize;
  if arg_n > r.remain() / 4 {
    return Err(Error::BadExprRaw);
  }
  let mut node_li = Vec::with_capacity(node_n);
  let mut param_li = Vec::new();
  for _ in 0..node_n {
    node_li.push(r.node(&mut param_li)?);
  }
  let mut arg_li = Vec::with_capacity(arg_n);
  for _ in 0..arg_n {
    arg_li.push(ExprId(r.u32()?));
  }
  let root = ExprId(r.u32()?);
  if !r.is_empty() {
    return Err(Error::BadExprRaw);
  }
  let slot_col_li = remap_column(&mut node_li, &slot_col_li)?;
  let plan = ExprPlan {
    node_li,
    arg_li,
    root,
    slot_col_li,
    param_li,
    policy: EvalPolicy::PG,
  };
  plan.validate()?;
  Ok(plan)
}

/// Serializes a node slice, argument slice and root into [`compile_expr`] input.
pub fn encode_expr(node_li: &[ExprNode], arg_li: &[ExprId], root: ExprId) -> Result<Vec<u8>> {
  encode_expr_impl(node_li, arg_li, root, &[])
}

/// Serializes an expression tree together with owned literal parameters
/// (`Text`/`Bytea`) referenced by `ExprNode::Param`.
pub fn encode_expr_with_params(
  node_li: &[ExprNode],
  arg_li: &[ExprId],
  root: ExprId,
  param_li: &[OwnedDatum],
) -> Result<Vec<u8>> {
  encode_expr_impl(node_li, arg_li, root, param_li)
}

fn encode_expr_impl(
  node_li: &[ExprNode],
  arg_li: &[ExprId],
  root: ExprId,
  param_li: &[OwnedDatum],
) -> Result<Vec<u8>> {
  require_node(root, node_li.len())?;
  let mut w = Writer::new();
  w.u16(EXPR_MAGIC);
  w.u8(EXPR_VERSION);
  w.u32(u32::try_from(node_li.len()).map_err(|_| Error::IdOverflow)?);
  w.u32(u32::try_from(arg_li.len()).map_err(|_| Error::IdOverflow)?);
  for node in node_li {
    if let ExprNode::Param(slot) = node {
      w.param_datum(param_li.get(*slot as usize))?;
    } else {
      w.node(node)?;
    }
  }
  for arg in arg_li {
    w.u32(arg.0);
  }
  w.u32(root.0);
  Ok(w.buf)
}

/// Append-only writer.
struct Writer {
  buf: Vec<u8>,
}

impl Writer {
  fn new() -> Self {
    Self { buf: Vec::new() }
  }

  fn u8(&mut self, value: u8) {
    self.buf.push(value);
  }

  fn u16(&mut self, value: u16) {
    self.buf.extend_from_slice(&value.to_le_bytes());
  }

  fn u32(&mut self, value: u32) {
    self.buf.extend_from_slice(&value.to_le_bytes());
  }

  fn raw(&mut self, raw: &[u8]) -> Result<()> {
    self.u32(u32::try_from(raw.len()).map_err(|_| Error::IdOverflow)?);
    self.buf.extend_from_slice(raw);
    Ok(())
  }

  fn param_datum(&mut self, datum: Option<&OwnedDatum>) -> Result<()> {
    match datum {
      Some(OwnedDatum::Text(text)) => {
        self.u8(tag::TEXT);
        self.raw(text.as_bytes())
      }
      Some(OwnedDatum::Bytea(bytes)) => {
        self.u8(tag::BYTEA);
        self.raw(bytes)
      }
      _ => Err(Error::InvalidSpec(
        "index expression cannot contain parameters",
      )),
    }
  }

  fn range(&mut self, range: &Range<u32>) {
    self.u32(range.start);
    self.u32(range.end);
  }

  fn node(&mut self, node: &ExprNode) -> Result<()> {
    match node {
      ExprNode::Null => self.u8(tag::NULL),
      ExprNode::Bool(value) => {
        self.u8(tag::BOOL);
        self.u8(u8::from(*value));
      }
      ExprNode::Int1(value) => {
        self.u8(tag::INT1);
        self.u8(*value as u8);
      }
      ExprNode::Uint1(value) => {
        self.u8(tag::UINT1);
        self.u8(*value);
      }
      ExprNode::Int2(value) => {
        self.u8(tag::INT2);
        self.buf.extend_from_slice(&value.to_le_bytes());
      }
      ExprNode::Uint2(value) => {
        self.u8(tag::UINT2);
        self.buf.extend_from_slice(&value.to_le_bytes());
      }
      ExprNode::Int4(value) => {
        self.u8(tag::INT4);
        self.buf.extend_from_slice(&value.to_le_bytes());
      }
      ExprNode::Uint4(value) => {
        self.u8(tag::UINT4);
        self.buf.extend_from_slice(&value.to_le_bytes());
      }
      ExprNode::Int8(value) => {
        self.u8(tag::INT8);
        self.buf.extend_from_slice(&value.to_le_bytes());
      }
      ExprNode::Uint8(value) => {
        self.u8(tag::UINT8);
        self.buf.extend_from_slice(&value.to_le_bytes());
      }
      ExprNode::Int128(value) => {
        self.u8(tag::INT128);
        self.buf.extend_from_slice(&value.get().to_le_bytes());
      }
      ExprNode::Uint128(value) => {
        self.u8(tag::UINT128);
        self.buf.extend_from_slice(&value.get().to_le_bytes());
      }
      ExprNode::Float4(value) => {
        self.u8(tag::FLOAT4);
        self.buf.extend_from_slice(&value.to_le_bytes());
      }
      ExprNode::Float8(value) => {
        self.u8(tag::FLOAT8);
        self.buf.extend_from_slice(&value.to_le_bytes());
      }
      ExprNode::Text(value) => {
        self.u8(tag::TEXT);
        self.raw(value.as_bytes())?;
      }
      ExprNode::Bytea(value) => {
        self.u8(tag::BYTEA);
        self.raw(value)?;
      }
      ExprNode::Uuid(value) => {
        self.u8(tag::UUID);
        self.buf.extend_from_slice(value);
      }
      ExprNode::Column(slot) => {
        self.u8(tag::COLUMN);
        self.u32(*slot);
      }
      ExprNode::Param(_) => {
        return Err(Error::InvalidSpec(
          "index expression cannot contain parameters",
        ));
      }
      ExprNode::Unary { op, arg } => {
        self.u8(tag::UNARY);
        self.u8(unary_code(*op));
        self.u32(arg.0);
      }
      ExprNode::Binary { op, left, right } => {
        self.u8(tag::BINARY);
        self.u8(binary_code(*op));
        self.u32(left.0);
        self.u32(right.0);
      }
      ExprNode::And(left, right) => {
        self.u8(tag::AND);
        self.u32(left.0);
        self.u32(right.0);
      }
      ExprNode::Or(left, right) => {
        self.u8(tag::OR);
        self.u32(left.0);
        self.u32(right.0);
      }
      ExprNode::Not(arg) => {
        self.u8(tag::NOT);
        self.u32(arg.0);
      }
      ExprNode::IsDistinct {
        left,
        right,
        negated,
      } => {
        self.u8(tag::IS_DISTINCT);
        self.u32(left.0);
        self.u32(right.0);
        self.u8(u8::from(*negated));
      }
      ExprNode::Case { when_li, default } => {
        self.u8(tag::CASE);
        self.range(when_li);
        self.u32(default.0);
      }
      ExprNode::Coalesce(range) => {
        self.u8(tag::COALESCE);
        self.range(range);
      }
      ExprNode::NullIf(left, right) => {
        self.u8(tag::NULL_IF);
        self.u32(left.0);
        self.u32(right.0);
      }
      ExprNode::Cast { arg, to, .. } => {
        self.u8(tag::CAST);
        self.u32(arg.0);
        self.u32(to.type_id());
      }
      ExprNode::FuncCall { id, arg_li } => {
        self.u8(tag::FUNC_CALL);
        self.raw(id.sql_name().as_bytes())?;
        self.range(arg_li);
      }
    }
    Ok(())
  }
}

/// Bounds-checked reader.
struct Reader<'a> {
  data: &'a [u8],
  pos: usize,
}

impl<'a> Reader<'a> {
  fn new(data: &'a [u8]) -> Self {
    Self { data, pos: 0 }
  }

  fn remain(&self) -> usize {
    self.data.len().saturating_sub(self.pos)
  }

  fn is_empty(&self) -> bool {
    self.pos == self.data.len()
  }

  fn take(&mut self, len: usize) -> Result<&'a [u8]> {
    let end = self.pos.checked_add(len).ok_or(Error::BadExprRaw)?;
    let raw = self.data.get(self.pos..end).ok_or(Error::BadExprRaw)?;
    self.pos = end;
    Ok(raw)
  }

  fn u8(&mut self) -> Result<u8> {
    self.take(1)?.first().copied().ok_or(Error::BadExprRaw)
  }

  fn u16(&mut self) -> Result<u16> {
    let raw = self.take(2)?;
    let mut buf = [0_u8; 2];
    buf.copy_from_slice(raw);
    Ok(u16::from_le_bytes(buf))
  }

  fn u32(&mut self) -> Result<u32> {
    let raw = self.take(4)?;
    let mut buf = [0_u8; 4];
    buf.copy_from_slice(raw);
    Ok(u32::from_le_bytes(buf))
  }

  fn i32(&mut self) -> Result<i32> {
    Ok(self.u32()? as i32)
  }

  fn u64(&mut self) -> Result<u64> {
    let raw = self.take(8)?;
    let mut buf = [0_u8; 8];
    buf.copy_from_slice(raw);
    Ok(u64::from_le_bytes(buf))
  }

  fn i128(&mut self) -> Result<i128> {
    let raw = self.take(16)?;
    let mut buf = [0_u8; 16];
    buf.copy_from_slice(raw);
    Ok(i128::from_le_bytes(buf))
  }

  fn f32(&mut self) -> Result<f32> {
    let raw = self.take(4)?;
    let mut buf = [0_u8; 4];
    buf.copy_from_slice(raw);
    Ok(f32::from_le_bytes(buf))
  }

  fn f64(&mut self) -> Result<f64> {
    let raw = self.take(8)?;
    let mut buf = [0_u8; 8];
    buf.copy_from_slice(raw);
    Ok(f64::from_le_bytes(buf))
  }

  fn range(&mut self) -> Result<Range<u32>> {
    let start = self.u32()?;
    let end = self.u32()?;
    Ok(start..end)
  }

  fn raw(&mut self) -> Result<&'a [u8]> {
    let len = self.u32()? as usize;
    self.take(len)
  }

  fn node(&mut self, param_li: &mut Vec<OwnedDatum>) -> Result<ExprNode> {
    Ok(match self.u8()? {
      tag::NULL => ExprNode::Null,
      tag::BOOL => ExprNode::Bool(self.u8()? != 0),
      tag::INT1 => ExprNode::Int1(self.u8()? as i8),
      tag::UINT1 => ExprNode::Uint1(self.u8()?),
      tag::INT2 => ExprNode::Int2(self.u16()? as i16),
      tag::UINT2 => ExprNode::Uint2(self.u16()?),
      tag::INT4 => ExprNode::Int4(self.i32()?),
      tag::UINT4 => ExprNode::Uint4(self.u32()?),
      tag::INT8 => ExprNode::Int8(self.u64()? as i64),
      tag::UINT8 => ExprNode::Uint8(self.u64()?),
      tag::INT128 => ExprNode::Int128(self.i128()?.into()),
      tag::UINT128 => ExprNode::Uint128((self.i128()? as u128).into()),
      tag::FLOAT4 => ExprNode::Float4(self.f32()?),
      tag::FLOAT8 => ExprNode::Float8(self.f64()?),
      tag::TEXT => {
        let raw = self.raw()?;
        let text = str::from_utf8(raw).map_err(|_| Error::BadExprRaw)?;
        let slot = param_slot(param_li.len())?;
        param_li.push(OwnedDatum::Text(LocalHipStr::from(text)));
        ExprNode::Param(slot)
      }
      tag::BYTEA => {
        let slot = param_slot(param_li.len())?;
        param_li.push(OwnedDatum::Bytea(LocalHipByt::from(self.raw()?)));
        ExprNode::Param(slot)
      }
      tag::UUID => {
        let raw = self.take(16)?;
        let mut buf = [0_u8; 16];
        buf.copy_from_slice(raw);
        ExprNode::Uuid(buf)
      }
      tag::COLUMN => ExprNode::Column(self.u32()?),
      tag::PARAM => {
        return Err(Error::InvalidSpec(
          "index expression cannot contain parameters",
        ));
      }
      tag::UNARY => {
        let op = unary_from(self.u8()?)?;
        let arg = ExprId(self.u32()?);
        ExprNode::Unary { op, arg }
      }
      tag::BINARY => {
        let op = binary_from(self.u8()?)?;
        let left = ExprId(self.u32()?);
        let right = ExprId(self.u32()?);
        ExprNode::Binary { op, left, right }
      }
      tag::AND => ExprNode::And(ExprId(self.u32()?), ExprId(self.u32()?)),
      tag::OR => ExprNode::Or(ExprId(self.u32()?), ExprId(self.u32()?)),
      tag::NOT => ExprNode::Not(ExprId(self.u32()?)),
      tag::IS_DISTINCT => {
        let left = ExprId(self.u32()?);
        let right = ExprId(self.u32()?);
        let negated = self.u8()? != 0;
        ExprNode::IsDistinct {
          left,
          right,
          negated,
        }
      }
      tag::CASE => {
        let when_li = self.range()?;
        let default = ExprId(self.u32()?);
        ExprNode::Case { when_li, default }
      }
      tag::COALESCE => ExprNode::Coalesce(self.range()?),
      tag::NULL_IF => ExprNode::NullIf(ExprId(self.u32()?), ExprId(self.u32()?)),
      tag::CAST => {
        let arg = ExprId(self.u32()?);
        let to = SqlType::from_type_id(self.u32()?).ok_or(Error::BadExprRaw)?;
        ExprNode::Cast {
          arg,
          to,
          type_mod: -1,
        }
      }
      tag::FUNC_CALL => {
        let raw = self.raw()?;
        let name = str::from_utf8(raw).map_err(|_| Error::BadExprRaw)?;
        let id = FuncId::from_name(name).ok_or(Error::BadExprRaw)?;
        let arg_li = self.range()?;
        ExprNode::FuncCall { id, arg_li }
      }
      _ => return Err(Error::BadExprRaw),
    })
  }
}

/// Stable wire code of one unary operator.
const fn unary_code(op: UnaryOp) -> u8 {
  match op {
    UnaryOp::Neg => 0,
    UnaryOp::Not => 1,
    UnaryOp::BitNot => 2,
    UnaryOp::Abs => 3,
    UnaryOp::IsNull => 4,
    UnaryOp::IsNotNull => 5,
    UnaryOp::IsTrue => 6,
    UnaryOp::IsFalse => 7,
    UnaryOp::IsUnknown => 8,
  }
}

/// Stable wire code of one binary operator.
///
/// The codes are part of the persisted `expr_raw`/`pred_raw` format and must
/// never be derived from an enum discriminant.
const fn binary_code(op: BinaryOp) -> u8 {
  match op {
    BinaryOp::Add => 0,
    BinaryOp::Sub => 1,
    BinaryOp::Mul => 2,
    BinaryOp::Div => 3,
    BinaryOp::Mod => 4,
    BinaryOp::BitAnd => 5,
    BinaryOp::BitOr => 6,
    BinaryOp::BitXor => 7,
    BinaryOp::Shl => 8,
    BinaryOp::Shr => 9,
    BinaryOp::Concat => 10,
    BinaryOp::Eq => 11,
    BinaryOp::Ne => 12,
    BinaryOp::Lt => 13,
    BinaryOp::Le => 14,
    BinaryOp::Gt => 15,
    BinaryOp::Ge => 16,
    BinaryOp::Like => 17,
    BinaryOp::LikeInsensitive => 18,
    BinaryOp::SimilarTo => 19,
    BinaryOp::RegexMatch => 20,
    BinaryOp::RegexMatchInsensitive => 21,
  }
}

/// Decodes a stable unary operator code.
fn unary_from(raw: u8) -> Result<UnaryOp> {
  Ok(match raw {
    0 => UnaryOp::Neg,
    1 => UnaryOp::Not,
    2 => UnaryOp::BitNot,
    3 => UnaryOp::Abs,
    4 => UnaryOp::IsNull,
    5 => UnaryOp::IsNotNull,
    6 => UnaryOp::IsTrue,
    7 => UnaryOp::IsFalse,
    8 => UnaryOp::IsUnknown,
    _ => return Err(Error::BadExprRaw),
  })
}

/// Decodes a stable binary operator code.
fn binary_from(raw: u8) -> Result<BinaryOp> {
  Ok(match raw {
    0 => BinaryOp::Add,
    1 => BinaryOp::Sub,
    2 => BinaryOp::Mul,
    3 => BinaryOp::Div,
    4 => BinaryOp::Mod,
    5 => BinaryOp::BitAnd,
    6 => BinaryOp::BitOr,
    7 => BinaryOp::BitXor,
    8 => BinaryOp::Shl,
    9 => BinaryOp::Shr,
    10 => BinaryOp::Concat,
    11 => BinaryOp::Eq,
    12 => BinaryOp::Ne,
    13 => BinaryOp::Lt,
    14 => BinaryOp::Le,
    15 => BinaryOp::Gt,
    16 => BinaryOp::Ge,
    17 => BinaryOp::Like,
    18 => BinaryOp::LikeInsensitive,
    19 => BinaryOp::SimilarTo,
    20 => BinaryOp::RegexMatch,
    21 => BinaryOp::RegexMatchInsensitive,
    _ => return Err(Error::BadExprRaw),
  })
}
