//! Binary wire codec for compiled index expressions.
//!
//! The catalog stores opaque expression bytes so it never depends on the
//! expression kernel. This module owns the stable wire layout shared by the
//! writer and the reader: node tags, operator codes and the length-prefixed
//! literal pool. Operators use an explicit stable wire code instead of a Rust
//! enum discriminant, so a future variant insertion upstream cannot
//! reinterpret bytes already persisted in the TiKV catalog.

use core::{ops::Range, str};

use anydb_base::{OwnedDatum, SqlType};
use anydb_expr::{BinaryOp, ExprId, ExprNode, FuncId, UnaryOp};
use hipstr::{LocalHipByt, LocalHipStr};

use crate::{
  error::{Error, Result},
  expr::require_node,
};

/// Magic prefix of the serialized expression format.
pub const EXPR_MAGIC: u16 = 0x4558;
/// Version understood by this decoder.
///
/// Version 2 adds the `Cast::type_mod` suffix that version 1 dropped.
/// Version 3 persists permanent column identifiers in `ExprNode::Column`
/// instead of dense active-column slot positions.
pub const EXPR_VERSION: u8 = 3;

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

/// Converts an arena index into a parameter slot.
fn param_slot(index: usize) -> Result<u32> {
  u32::try_from(index).map_err(|_| Error::IdOverflow)
}

/// Serializes a node slice, argument slice and root into [`crate::compile_expr`] input.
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

pub(crate) fn encode_expr_impl(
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
      ExprNode::SqlUdf(_) => {
        return Err(Error::InvalidSpec(
          "SQL UDF expressions cannot be encoded into an index key",
        ));
      }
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
      ExprNode::Cast { arg, to, type_mod } => {
        self.u8(tag::CAST);
        self.u32(arg.0);
        self.u32(to.type_id());
        self.u32(*type_mod as u32);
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
pub(crate) struct Reader<'a> {
  data: &'a [u8],
  pos: usize,
}

impl<'a> Reader<'a> {
  pub(crate) fn new(data: &'a [u8]) -> Self {
    Self { data, pos: 0 }
  }

  pub(crate) fn remain(&self) -> usize {
    self.data.len().saturating_sub(self.pos)
  }

  pub(crate) fn is_empty(&self) -> bool {
    self.pos == self.data.len()
  }

  fn take(&mut self, len: usize) -> Result<&'a [u8]> {
    let end = self.pos.checked_add(len).ok_or(Error::BadExprRaw)?;
    let raw = self.data.get(self.pos..end).ok_or(Error::BadExprRaw)?;
    self.pos = end;
    Ok(raw)
  }

  pub(crate) fn u8(&mut self) -> Result<u8> {
    self.take(1)?.first().copied().ok_or(Error::BadExprRaw)
  }

  pub(crate) fn u16(&mut self) -> Result<u16> {
    let raw = self.take(2)?;
    let mut buf = [0_u8; 2];
    buf.copy_from_slice(raw);
    Ok(u16::from_le_bytes(buf))
  }

  pub(crate) fn u32(&mut self) -> Result<u32> {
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

  pub(crate) fn node(&mut self, param_li: &mut Vec<OwnedDatum>) -> Result<ExprNode> {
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
        let type_mod = self.u32()? as i32;
        ExprNode::Cast { arg, to, type_mod }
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
