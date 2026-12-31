//! `icode`-backed binary wire codec for compiled index expressions.
//!
//! Uses explicit `UNARY_WIRE`/`BINARY_WIRE` opcode tables rather than upstream
//! `anydb_expr` discriminants and a trailing `#[icode(default)]` extension
//! slot on `WireExpr*` so persisted index expressions remain forward-compatible.

use anydb_base::OwnedDatum;
use anydb_expr::{BinaryOp, ExprId, ExprNode, FuncId, UnaryOp};
use anydb_spi_type::{Hash16, Hash32, OwnedBit, OwnedTsQuery, OwnedTsVector, SqlType};
use hipstr::{LocalHipByt, LocalHipStr};
use smallvec::SmallVec;

use crate::{
  error::{Error, Result},
  expr::require_node,
};

const BINARY_EXPR_TAG: u8 = 0x00;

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
      FuncCall(&'a str, u32, u32),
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
  #[icode(default)]
  reserved: Option<&'a [u8]>,
}

#[derive(icode::Decode)]
struct WireExprDec<'a> {
  node_li: Vec<WireNodeDec<'a>>,
  arg_li: Vec<u32>,
  root: u32,
  #[icode(default)]
  reserved: Option<Vec<u8>>,
}

/// Returns whether `raw` carries the binary expression frame tag rather than SQL text.
pub fn is_binary_expr(raw: &[u8]) -> bool {
  raw.first() == Some(&BINARY_EXPR_TAG)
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
  let _ = u32::try_from(node_li.len()).map_err(|_| Error::IdOverflow)?;
  let _ = u32::try_from(arg_li.len()).map_err(|_| Error::IdOverflow)?;
  let wire_nodes: SmallVec<[WireNodeEnc<'_>; 16]> = node_li
    .iter()
    .map(|n| to_wire_node(n, param_li))
    .collect::<Result<_>>()?;
  let wire_args: SmallVec<[u32; 16]> = arg_li.iter().map(|id| id.0).collect();
  let mut out = vec![BINARY_EXPR_TAG];
  out.extend_from_slice(&icode::encode(&WireExprEnc {
    node_li: &wire_nodes,
    arg_li: &wire_args,
    root: root.0,
    reserved: None,
  }));
  Ok(out)
}

pub(crate) type DecodedExprParts = (Vec<ExprNode>, Vec<ExprId>, ExprId, Vec<OwnedDatum>);

pub(crate) fn decode_expr_impl(raw: &[u8]) -> Result<DecodedExprParts> {
  let (&tag, payload) = raw.split_first().ok_or(Error::BadExprRaw)?;
  if tag != BINARY_EXPR_TAG {
    return Err(Error::BadExprRaw);
  }
  let wire: WireExprDec<'_> = icode::decode(payload).map_err(|_| Error::BadExprRaw)?;
  let _ = &wire.reserved;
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
        ExprNode::FuncCall { id, arg_li } => WireNodeEnc::FuncCall(id.sql_name(), arg_li.start, arg_li.end),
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
        WireNodeDec::FuncCall(name, s, e) => ExprNode::FuncCall { id: FuncId::from_name(name).ok_or(Error::BadExprRaw)?, arg_li: s..e },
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
