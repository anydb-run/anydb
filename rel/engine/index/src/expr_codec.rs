//! `icode`-backed versioned binary frame codec for compiled index expressions.
//!
//! Uses explicit `UNARY_WIRE`/`BINARY_WIRE` and frozen `u16` function opcode
//! tables wrapped in a framed header (`magic || format_ver || flags || incompat_flags`)
//! with a trailing CRC32C checksum.

use anydb_base::OwnedDatum;
use anydb_expr::{BinaryOp, ExprId, ExprNode, UnaryOp};
use anydb_spi_type::{Hash16, Hash32, OwnedBit, OwnedTsQuery, OwnedTsVector, SqlType};
use hipstr::{LocalHipByt, LocalHipStr};
use smallvec::SmallVec;

use crate::{
  error::{Error, Result},
  expr::require_node,
  expr_func_wire::{func_from_wire, func_to_wire},
};

/// Magic prefix identifying a framed binary index expression.
const EXPR_FRAME_MAGIC: [u8; 4] = *b"IDXE";
/// Current binary expression frame format version.
const EXPR_FRAME_VERSION: u8 = 1;
/// Header size: `magic(4) || format_ver(1) || flags(1) || incompat_flags_le(2)`.
const EXPR_FRAME_HEADER_LEN: usize = 8;
/// Trailing CRC32C checksum width.
const EXPR_FRAME_CRC_LEN: usize = 4;
/// Maximum number of expression AST nodes accepted by the wire codec.
const MAX_EXPR_NODES: usize = 4096;
/// Maximum number of argument indices accepted by the wire codec.
const MAX_EXPR_ARGS: usize = 8192;
/// Maximum flattened element/string length accepted by `icode` per column.
const MAX_EXPR_ICODE_LIMIT: usize = 1 << 20;
/// Tight total allocation budget enforced when decoding serialized index expressions.
const MAX_EXPR_ALLOC_BYTES: usize = 4 * 1024 * 1024;

const CRC32C_TABLE: [u32; 256] = {
  let mut table = [0_u32; 256];
  let mut i = 0_usize;
  while i < 256 {
    let mut crc = i as u32;
    let mut bit = 0;
    while bit < 8 {
      crc = if (crc & 1) != 0 {
        (crc >> 1) ^ 0x82F6_3B78
      } else {
        crc >> 1
      };
      bit += 1;
    }
    table[i] = crc;
    i += 1;
  }
  table
};

fn crc32c(bytes: &[u8]) -> u32 {
  let mut crc = !0_u32;
  for &byte in bytes {
    let idx = ((crc ^ u32::from(byte)) & 0xFF) as usize;
    crc = (crc >> 8) ^ CRC32C_TABLE[idx];
  }
  !crc
}

macro_rules! op_wire {
  ($e:ident: $($v:ident),+) => {
    [$($e::$v),+]
  };
}

const UNARY_WIRE: [UnaryOp; 9] = op_wire!(
  UnaryOp: Neg, Not, BitNot, Abs, IsNull, IsNotNull, IsTrue, IsFalse, IsUnknown
);

const BINARY_WIRE: [BinaryOp; 22] = op_wire!(
  BinaryOp: Add, Sub, Mul, Div, Mod, BitAnd, BitOr, BitXor, Shl, Shr, Concat, Eq, Ne, Lt, Le, Gt,
  Ge, Like, LikeInsensitive, SimilarTo, RegexMatch, RegexMatchInsensitive
);

macro_rules! def_wire_node {
  ($name:ident, $bytes:ty, $derive:path) => {
    #[derive($derive)]
    enum $name<'a> {
      Null,
      Bool(bool),
      Int1(i8),
      Uint1(u8),
      Int2(i16),
      Uint2(u16),
      Int4(i32),
      Uint4(u32),
      Int8(i64),
      Uint8(u64),
      Int128(i128),
      Uint128(u128),
      Float4(f32),
      Float8(f64),
      Text(&'a str),
      Bytea($bytes),
      Uuid([u8; 16]),
      Column(u32),
      Unary(u8, u32),
      Binary(u8, u32, u32),
      And(u32, u32),
      Or(u32, u32),
      Not(u32),
      IsDistinct(u32, u32, bool),
      Case(u32, u32, u32),
      Coalesce(u32, u32),
      NullIf(u32, u32),
      Cast(u32, u32, i32),
      FuncCall(u16, u32, u32),
      MacAddr([u8; 6]),
      MacAddr8([u8; 8]),
      Hash16([u8; 16]),
      Hash32([u8; 32]),
      Bit($bytes),
      TsVector($bytes),
      TsQuery($bytes),
    }
  };
}

def_wire_node!(WireNodeEnc, &'a [u8], icode::Encode);
def_wire_node!(WireNodeDec, Vec<u8>, icode::Decode);

#[derive(icode::Encode)]
struct WireExprEnc<'a> {
  node_li: &'a [WireNodeEnc<'a>],
  arg_li: &'a [u32],
  root: u32,
}

#[derive(icode::Decode)]
struct WireExprDec<'a> {
  node_li: Vec<WireNodeDec<'a>>,
  arg_li: Vec<u32>,
  root: u32,
}

/// Returns whether `raw` carries the binary expression frame magic rather than SQL text.
pub fn is_binary_expr(raw: &[u8]) -> bool {
  raw.starts_with(&EXPR_FRAME_MAGIC)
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
  if node_li.len() > MAX_EXPR_NODES || arg_li.len() > MAX_EXPR_ARGS {
    return Err(Error::InvalidSpec("expression exceeds wire limits"));
  }
  let _ = u32::try_from(node_li.len()).map_err(|_| Error::IdOverflow)?;
  let _ = u32::try_from(arg_li.len()).map_err(|_| Error::IdOverflow)?;
  let wire_nodes: SmallVec<[WireNodeEnc<'_>; 16]> = node_li
    .iter()
    .map(|n| to_wire_node(n, param_li))
    .collect::<Result<_>>()?;
  let wire_args: SmallVec<[u32; 16]> = arg_li.iter().map(|id| id.0).collect();
  let body = icode::encode(&WireExprEnc {
    node_li: &wire_nodes,
    arg_li: &wire_args,
    root: root.0,
  });
  let mut out = Vec::with_capacity(EXPR_FRAME_HEADER_LEN + body.len() + EXPR_FRAME_CRC_LEN);
  out.extend_from_slice(&EXPR_FRAME_MAGIC);
  out.push(EXPR_FRAME_VERSION);
  out.push(0);
  out.extend_from_slice(&0_u16.to_le_bytes());
  out.extend_from_slice(&body);
  let sum = crc32c(&out);
  out.extend_from_slice(&sum.to_le_bytes());
  Ok(out)
}

pub(crate) type DecodedExprParts = (Vec<ExprNode>, Vec<ExprId>, ExprId, Vec<OwnedDatum>);

pub(crate) fn decode_expr_impl(raw: &[u8]) -> Result<DecodedExprParts> {
  if raw.len() < EXPR_FRAME_HEADER_LEN + EXPR_FRAME_CRC_LEN {
    return Err(Error::BadExprRaw);
  }
  let body_end = raw.len() - EXPR_FRAME_CRC_LEN;
  let (frame, crc_bytes) = raw.split_at(body_end);
  if frame.get(..4) != Some(&EXPR_FRAME_MAGIC[..]) {
    return Err(Error::BadExprRaw);
  }
  if frame[4] != EXPR_FRAME_VERSION || frame[5] != 0 || frame[6] != 0 || frame[7] != 0 {
    return Err(Error::BadExprRaw);
  }
  let expected_crc = u32::from_le_bytes([crc_bytes[0], crc_bytes[1], crc_bytes[2], crc_bytes[3]]);
  if crc32c(frame) != expected_crc {
    return Err(Error::BadExprRaw);
  }
  let payload = &frame[EXPR_FRAME_HEADER_LEN..];
  let wire: WireExprDec<'_> =
    icode::decode_exact_with_budget(payload, MAX_EXPR_ICODE_LIMIT, MAX_EXPR_ALLOC_BYTES)
      .map_err(|_| Error::BadExprRaw)?;
  if wire.node_li.len() > MAX_EXPR_NODES || wire.arg_li.len() > MAX_EXPR_ARGS {
    return Err(Error::BadExprRaw);
  }
  let mut node_li = Vec::with_capacity(wire.node_li.len());
  let mut param_li = Vec::new();
  for node in wire.node_li {
    node_li.push(from_wire_node(node, &mut param_li)?);
  }
  let arg_li = wire.arg_li.into_iter().map(ExprId).collect();
  Ok((node_li, arg_li, ExprId(wire.root), param_li))
}

fn push_param(param_li: &mut Vec<OwnedDatum>, val: OwnedDatum) -> Result<ExprNode> {
  let slot = u32::try_from(param_li.len()).map_err(|_| Error::IdOverflow)?;
  param_li.push(val);
  Ok(ExprNode::Param(slot))
}

macro_rules! map_expr_codec {
  ($($v:ident),+ $(,)?) => {
    fn to_wire_node<'a>(node: &'a ExprNode, param_li: &'a [OwnedDatum]) -> Result<WireNodeEnc<'a>> {
      Ok(match node {
        ExprNode::SqlUdf(_) => return Err(Error::InvalidSpec("SQL UDF expressions cannot be encoded into an index key")),
        ExprNode::Null => WireNodeEnc::Null,
        $(ExprNode::$v(val) => WireNodeEnc::$v(*val),)+
        ExprNode::Int128(v) => WireNodeEnc::Int128(v.get()),
        ExprNode::Uint128(v) => WireNodeEnc::Uint128(v.get()),
        ExprNode::Text(s) => WireNodeEnc::Text(s),
        ExprNode::Bytea(b) => WireNodeEnc::Bytea(b),
        ExprNode::Param(slot) => match param_li.get(*slot as usize) {
          Some(OwnedDatum::Text(text)) => WireNodeEnc::Text(text.as_str()),
          Some(OwnedDatum::Bytea(bytes)) => WireNodeEnc::Bytea(bytes.as_slice()),
          Some(OwnedDatum::MacAddr(bytes)) => WireNodeEnc::MacAddr(*bytes),
          Some(OwnedDatum::MacAddr8(bytes)) => WireNodeEnc::MacAddr8(*bytes),
          Some(OwnedDatum::Hash16(hash)) => WireNodeEnc::Hash16(*hash.as_bytes()),
          Some(OwnedDatum::Hash32(hash)) => WireNodeEnc::Hash32(*hash.as_bytes()),
          Some(OwnedDatum::Bit(bit)) => WireNodeEnc::Bit(bit.as_bytes()),
          Some(OwnedDatum::TsVector(tsv)) => WireNodeEnc::TsVector(tsv.as_bytes()),
          Some(OwnedDatum::TsQuery(tsq)) => WireNodeEnc::TsQuery(tsq.as_bytes()),
          _ => return Err(Error::InvalidSpec("index expression cannot contain parameters")),
        },
        ExprNode::Unary { op, arg } => WireNodeEnc::Unary(UNARY_WIRE.iter().position(|w| w == op).ok_or(Error::BadExprRaw)? as u8, arg.0),
        ExprNode::Binary { op, left, right } => WireNodeEnc::Binary(BINARY_WIRE.iter().position(|w| w == op).ok_or(Error::BadExprRaw)? as u8, left.0, right.0),
        ExprNode::And(l, r) => WireNodeEnc::And(l.0, r.0),
        ExprNode::Or(l, r) => WireNodeEnc::Or(l.0, r.0),
        ExprNode::Not(a) => WireNodeEnc::Not(a.0),
        ExprNode::IsDistinct { left, right, negated } => WireNodeEnc::IsDistinct(left.0, right.0, *negated),
        ExprNode::Case { when_li, default } => WireNodeEnc::Case(when_li.start, when_li.end, default.0),
        ExprNode::Coalesce(r) => WireNodeEnc::Coalesce(r.start, r.end),
        ExprNode::NullIf(l, r) => WireNodeEnc::NullIf(l.0, r.0),
        ExprNode::Cast { arg, to, type_mod } => WireNodeEnc::Cast(arg.0, to.type_id(), *type_mod),
        ExprNode::FuncCall { id, arg_li } => WireNodeEnc::FuncCall(func_to_wire(*id)?, arg_li.start, arg_li.end),
      })
    }

    fn from_wire_node(node: WireNodeDec<'_>, param_li: &mut Vec<OwnedDatum>) -> Result<ExprNode> {
      Ok(match node {
        WireNodeDec::Null => ExprNode::Null,
        $(WireNodeDec::$v(val) => ExprNode::$v(val),)+
        WireNodeDec::Int128(v) => ExprNode::Int128(v.into()),
        WireNodeDec::Uint128(v) => ExprNode::Uint128(v.into()),
        WireNodeDec::Text(text) => return push_param(param_li, OwnedDatum::Text(LocalHipStr::from(text))),
        WireNodeDec::Bytea(bytes) => return push_param(param_li, OwnedDatum::Bytea(LocalHipByt::from(bytes))),
        WireNodeDec::Unary(code, arg) => ExprNode::Unary { op: *UNARY_WIRE.get(code as usize).ok_or(Error::BadExprRaw)?, arg: ExprId(arg) },
        WireNodeDec::Binary(code, l, r) => ExprNode::Binary { op: *BINARY_WIRE.get(code as usize).ok_or(Error::BadExprRaw)?, left: ExprId(l), right: ExprId(r) },
        WireNodeDec::And(l, r) => ExprNode::And(ExprId(l), ExprId(r)),
        WireNodeDec::Or(l, r) => ExprNode::Or(ExprId(l), ExprId(r)),
        WireNodeDec::Not(a) => ExprNode::Not(ExprId(a)),
        WireNodeDec::IsDistinct(l, r, negated) => ExprNode::IsDistinct { left: ExprId(l), right: ExprId(r), negated },
        WireNodeDec::Case(s, e, d) => ExprNode::Case { when_li: s..e, default: ExprId(d) },
        WireNodeDec::Coalesce(s, e) => ExprNode::Coalesce(s..e),
        WireNodeDec::NullIf(l, r) => ExprNode::NullIf(ExprId(l), ExprId(r)),
        WireNodeDec::Cast(arg, ty, type_mod) => ExprNode::Cast { arg: ExprId(arg), to: SqlType::from_type_id(ty).ok_or(Error::BadExprRaw)?, type_mod },
        WireNodeDec::FuncCall(code, s, e) => ExprNode::FuncCall { id: func_from_wire(code)?, arg_li: s..e },
        WireNodeDec::MacAddr(bytes) => return push_param(param_li, OwnedDatum::MacAddr(bytes)),
        WireNodeDec::MacAddr8(bytes) => return push_param(param_li, OwnedDatum::MacAddr8(bytes)),
        WireNodeDec::Hash16(bytes) => {
          return push_param(param_li, OwnedDatum::Hash16(Hash16::new(bytes)));
        }
        WireNodeDec::Hash32(bytes) => {
          return push_param(param_li, OwnedDatum::Hash32(Box::new(Hash32::new(bytes))));
        }
        WireNodeDec::Bit(bytes) => {
          let bit = OwnedBit::from_wire(bytes.into_boxed_slice()).map_err(|_| Error::BadExprRaw)?;
          return push_param(param_li, OwnedDatum::Bit(bit));
        }
        WireNodeDec::TsVector(bytes) => {
          let tsv = OwnedTsVector::from_wire(bytes.into_boxed_slice()).map_err(|_| Error::BadExprRaw)?;
          return push_param(param_li, OwnedDatum::TsVector(tsv));
        }
        WireNodeDec::TsQuery(bytes) => {
          let tsq = OwnedTsQuery::from_wire(bytes.into_boxed_slice()).map_err(|_| Error::BadExprRaw)?;
          return push_param(param_li, OwnedDatum::TsQuery(tsq));
        }
      })
    }
  };
}

map_expr_codec!(
  Bool, Int1, Uint1, Int2, Uint2, Int4, Uint4, Int8, Uint8, Float4, Float8, Uuid, Column
);
