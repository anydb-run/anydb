//! Flat expression IR: `ExprId` indices over a node slice plus an argument
//! slice.
//!
//! The whole tree lives in two borrowed slices, so a compiled plan can be a
//! `'static const` array resident in `.rodata` and evaluation never walks a
//! heap-allocated node tree.

use core::{
  mem::{align_of, size_of},
  ops::Range,
};

use anydb_base::{CompactI128, CompactU128, WireReader, WireWriter};
use anydb_spi_type::SqlType;

use crate::{
  error::{Error, Result},
  func::{FuncId, RoutineId},
};

/// Index of one node in [`ExprIr::node_li`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[repr(transparent)]
pub struct ExprId(pub u32);

impl ExprId {
  /// Index as a `usize`.
  #[inline]
  pub const fn index(self) -> usize {
    self.0 as usize
  }

  /// Whether this index addresses a node in a slice of `len` nodes.
  #[inline]
  pub const fn is_valid(self, len: usize) -> bool {
    self.index() < len
  }
}

/// Unary operators.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[repr(u8)]
pub enum UnaryOp {
  /// Arithmetic negation.
  Neg,
  /// Logical `NOT` with three-valued logic.
  Not,
  /// Bitwise complement.
  BitNot,
  /// Absolute value.
  Abs,
  /// `IS NULL`.
  IsNull,
  /// `IS NOT NULL`.
  IsNotNull,
  /// `IS TRUE`.
  IsTrue,
  /// `IS FALSE`.
  IsFalse,
  /// `IS UNKNOWN`.
  IsUnknown,
}

/// Binary operators, including comparison and pattern matching.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[repr(u8)]
pub enum BinaryOp {
  /// Addition.
  Add,
  /// Subtraction.
  Sub,
  /// Multiplication.
  Mul,
  /// Division.
  Div,
  /// Remainder.
  Mod,
  /// Bitwise AND.
  BitAnd,
  /// Bitwise OR.
  BitOr,
  /// Bitwise XOR.
  BitXor,
  /// Left shift.
  Shl,
  /// Right shift.
  Shr,
  /// Text concatenation.
  Concat,
  /// Equality.
  Eq,
  /// Inequality.
  Ne,
  /// Less than.
  Lt,
  /// Less than or equal.
  Le,
  /// Greater than.
  Gt,
  /// Greater than or equal.
  Ge,
  /// Case-sensitive `LIKE`.
  Like,
  /// Case-insensitive `LIKE`.
  LikeInsensitive,
  /// SQL `SIMILAR TO` regular expression match.
  SimilarTo,
  /// POSIX regular expression match, `~`.
  RegexMatch,
  /// Case-insensitive POSIX regular expression match, `~*`.
  RegexMatchInsensitive,
}

impl BinaryOp {
  /// Returns the operator with its ordered comparison direction reversed
  /// when the operands are swapped.
  ///
  /// Equality, inequality and every non-comparison operator are returned
  /// unchanged because they are symmetric or carry no ordering direction.
  #[inline]
  pub const fn flip_ordering(self) -> Self {
    match self {
      Self::Lt => Self::Gt,
      Self::Le => Self::Ge,
      Self::Gt => Self::Lt,
      Self::Ge => Self::Le,
      other => other,
    }
  }

  /// Whether the operator yields a boolean and uses three-valued logic.
  #[inline]
  pub const fn is_predicate(self) -> bool {
    matches!(
      self,
      Self::Eq
        | Self::Ne
        | Self::Lt
        | Self::Le
        | Self::Gt
        | Self::Ge
        | Self::Like
        | Self::LikeInsensitive
        | Self::SimilarTo
        | Self::RegexMatch
        | Self::RegexMatchInsensitive
    )
  }
}

/// One node of the flat expression IR.
///
/// Every variant is `const`-constructible, so generated code can emit a
/// `'static` node array directly.
#[derive(Debug, Clone, PartialEq)]
pub enum ExprNode {
  /// SQL `NULL`.
  Null,
  /// Boolean literal.
  Bool(bool),
  /// Signed 8-bit literal.
  Int1(i8),
  /// Unsigned 8-bit literal.
  Uint1(u8),
  /// `int2` literal.
  Int2(i16),
  /// Unsigned 16-bit literal.
  Uint2(u16),
  /// `int4` literal.
  Int4(i32),
  /// Unsigned 32-bit literal.
  Uint4(u32),
  /// `int8` literal.
  Int8(i64),
  /// Unsigned 64-bit literal.
  Uint8(u64),
  /// Signed 128-bit literal, stored without 16-byte padding.
  Int128(CompactI128),
  /// Unsigned 128-bit literal, stored without 16-byte padding.
  Uint128(CompactU128),
  /// `float4` literal.
  Float4(f32),
  /// `float8` literal.
  Float8(f64),
  /// `text` literal.
  Text(&'static str),
  /// `bytea` literal.
  Bytea(&'static [u8]),
  /// `uuid` literal stored as its sixteen network-order bytes.
  Uuid([u8; 16]),
  /// Column slot in the evaluation context.
  Column(u32),
  /// Parameter slot in the evaluation context.
  Param(u32),
  /// Unary operator.
  Unary {
    /// Operator.
    op: UnaryOp,
    /// Operand.
    arg: ExprId,
  },
  /// Binary operator.
  Binary {
    /// Operator.
    op: BinaryOp,
    /// Left operand.
    left: ExprId,
    /// Right operand.
    right: ExprId,
  },
  /// `AND` with short-circuit three-valued logic.
  And(ExprId, ExprId),
  /// `OR` with short-circuit three-valued logic.
  Or(ExprId, ExprId),
  /// `NOT`.
  Not(ExprId),
  /// `IS [NOT] DISTINCT FROM`.
  IsDistinct {
    /// Left operand.
    left: ExprId,
    /// Right operand.
    right: ExprId,
    /// Whether the predicate is negated.
    negated: bool,
  },
  /// `CASE WHEN ... THEN ... ELSE ... END`.
  ///
  /// `when_li` indexes [`ExprIr::arg_slice`] in `(when, then)` pairs.
  Case {
    /// Condition and result pairs.
    when_li: Range<u32>,
    /// Fallback result, or `NULL` when omitted.
    default: ExprId,
  },
  /// `COALESCE`.
  Coalesce(Range<u32>),
  /// `NULLIF`.
  NullIf(ExprId, ExprId),
  /// Type cast.
  Cast {
    /// Operand.
    arg: ExprId,
    /// Target type.
    to: SqlType,
    /// Type modifier such as `bit(8)`, or `-1` when unspecified.
    type_mod: i32,
  },
  /// Built-in function call.
  ///
  /// `arg_li` indexes [`ExprIr::arg_slice`].
  FuncCall {
    /// Function identity.
    id: FuncId,
    /// Argument positions.
    arg_li: Range<u32>,
  },
  /// One user-defined routine call resolved through the catalog.
  ///
  /// The binder emits this instead of smuggling a routine name through a
  /// `"__sql_udf:"` text prefix, so the node is type-checked and persisted like
  /// any other expression.
  SqlUdf(RoutineId),
}

// The 128-bit literals are packed into 8-byte-aligned integers, so one node
// fits in three machine words (24 bytes) and the flat IR stays cache friendly.
const _: () = assert!(size_of::<ExprNode>() == 24);
const _: () = assert!(align_of::<ExprNode>() == 8);

impl ExprNode {
  /// Routine id when this node is a user-defined call.
  #[inline]
  pub const fn as_sql_udf(&self) -> Option<RoutineId> {
    match self {
      Self::SqlUdf(id) => Some(*id),
      _ => None,
    }
  }

  /// Encodes a user-defined node through the stable function identity form.
  pub fn encode_udf(&self, wire: &mut WireWriter) -> Result<()> {
    match self {
      Self::SqlUdf(id) => FuncId::SqlUdf(*id).encode(wire),
      _ => Err(Error::InvalidArgument("expression is not a SQL UDF")),
    }
  }

  /// Decodes one node written by [`Self::encode_udf`].
  pub fn decode_udf(wire: &mut WireReader<'_>) -> Result<Self> {
    match FuncId::decode(wire)? {
      FuncId::SqlUdf(id) => Ok(Self::SqlUdf(id)),
      _ => Err(Error::InvalidArgument("function identity is not a SQL UDF")),
    }
  }
}

/// A flat expression tree.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct ExprIr<'a> {
  node_li: &'a [ExprNode],
  arg_li: &'a [ExprId],
}

impl<'a> ExprIr<'a> {
  /// Builds an IR from a node slice and an argument slice.
  #[inline]
  pub const fn new(node_li: &'a [ExprNode], arg_li: &'a [ExprId]) -> Self {
    Self { node_li, arg_li }
  }

  /// Builds an IR that needs no extra argument slice.
  #[inline]
  pub const fn from_node_li(node_li: &'a [ExprNode]) -> Self {
    Self::new(node_li, &[])
  }

  /// Node slice.
  #[inline]
  pub const fn node_li(&self) -> &'a [ExprNode] {
    self.node_li
  }

  /// Node at `id`, or `None` when the index is out of range.
  #[inline]
  pub const fn node(&self, id: ExprId) -> Option<&'a ExprNode> {
    if id.is_valid(self.node_li.len()) {
      Some(&self.node_li[id.index()])
    } else {
      None
    }
  }

  /// Argument at `index`, or `None` when the index is out of range.
  #[inline]
  pub(crate) const fn arg(&self, index: u32) -> Option<ExprId> {
    if (index as usize) < self.arg_li.len() {
      Some(self.arg_li[index as usize])
    } else {
      None
    }
  }

  /// Arguments selected by `range`.
  #[inline]
  pub fn arg_slice(&self, range: Range<u32>) -> Option<&'a [ExprId]> {
    self.arg_li.get(range.start as usize..range.end as usize)
  }

  /// Visits every direct child id of `node`.
  ///
  /// Shared by the evaluator and batch driver so every consumer walks the
  /// same operand shapes.
  pub fn for_each_child(&self, node: &ExprNode, mut visit: impl FnMut(ExprId)) {
    match node {
      ExprNode::Unary { arg, .. } | ExprNode::Cast { arg, .. } | ExprNode::Not(arg) => visit(*arg),
      ExprNode::Binary { left, right, .. }
      | ExprNode::And(left, right)
      | ExprNode::Or(left, right)
      | ExprNode::NullIf(left, right)
      | ExprNode::IsDistinct { left, right, .. } => {
        visit(*left);
        visit(*right);
      }
      ExprNode::Case { when_li, default } => {
        if let Some(arg_li) = self.arg_slice(when_li.clone()) {
          for id in arg_li {
            visit(*id);
          }
        }
        visit(*default);
      }
      ExprNode::Coalesce(range) | ExprNode::FuncCall { arg_li: range, .. } => {
        if let Some(arg_li) = self.arg_slice(range.clone()) {
          for id in arg_li {
            visit(*id);
          }
        }
      }
      _ => {}
    }
  }

  /// Folds a constant integer expression to `i64`.
  ///
  /// The declared width of every intermediate value is preserved, so folding
  /// agrees with [`crate::eval_row`] on narrow overflow, bitwise complement and
  /// shifts; a shape that cannot be made to agree yields `None`. The explicit
  /// depth bound keeps a cyclic or very deep IR from overflowing the stack.
  pub const fn fold_i64(&self, root: ExprId) -> Option<i64> {
    match self.fold_typed(root, 0) {
      Some((_, value)) => {
        if value >= i64::MIN as i128 && value <= i64::MAX as i128 {
          Some(value as i64)
        } else {
          None
        }
      }
      None => None,
    }
  }

  /// Folds one node, returning its declared type and mathematical value.
  const fn fold_typed(&self, root: ExprId, depth: usize) -> Option<(SqlType, i128)> {
    if depth > MAX_FOLD_DEPTH {
      return None;
    }
    let Some(node) = self.node(root) else {
      return None;
    };
    match node {
      ExprNode::Int1(value) => Some((SqlType::Int1, *value as i128)),
      ExprNode::Int2(value) => Some((SqlType::Int2, *value as i128)),
      ExprNode::Int4(value) => Some((SqlType::Int4, *value as i128)),
      ExprNode::Int8(value) => Some((SqlType::Int8, *value as i128)),
      ExprNode::Int128(value) => Some((SqlType::Int128, value.get())),
      ExprNode::Uint1(value) => Some((SqlType::Uint1, *value as i128)),
      ExprNode::Uint2(value) => Some((SqlType::Uint2, *value as i128)),
      ExprNode::Uint4(value) => Some((SqlType::Uint4, *value as i128)),
      ExprNode::Uint8(value) => {
        if *value <= i64::MAX as u64 {
          Some((SqlType::Uint8, *value as i128))
        } else {
          None
        }
      }
      ExprNode::Uint128(value) => {
        let value = value.get();
        if value <= i64::MAX as u128 {
          Some((SqlType::Uint128, value as i128))
        } else {
          None
        }
      }
      ExprNode::Unary { op, arg } => {
        let (kind, value) = match self.fold_typed(*arg, depth + 1) {
          Some(folded) => folded,
          None => return None,
        };
        match op {
          UnaryOp::Neg => {
            if !is_signed_kind(kind) {
              return None;
            }
            let value = match value.checked_neg() {
              Some(value) => value,
              None => return None,
            };
            if fits_signed(kind, value) {
              Some((kind, value))
            } else {
              None
            }
          }
          UnaryOp::BitNot => {
            if is_signed_kind(kind) {
              let width = width_of(kind);
              Some((kind, truncate_signed(width, !value)))
            } else {
              let width = width_of(kind);
              let value = (!(value as u128) & umask_of(width)) as i128;
              if fits_unsigned(kind, value) {
                Some((kind, value))
              } else {
                None
              }
            }
          }
          _ => None,
        }
      }
      ExprNode::Binary { op, left, right } => {
        let (left_kind, left_value) = match self.fold_typed(*left, depth + 1) {
          Some(folded) => folded,
          None => return None,
        };
        let (right_kind, right_value) = match self.fold_typed(*right, depth + 1) {
          Some(folded) => folded,
          None => return None,
        };
        fold_binary_typed(*op, left_kind, left_value, right_kind, right_value)
      }
      ExprNode::Cast {
        arg,
        to,
        type_mod: _,
      } => {
        let (_, value) = match self.fold_typed(*arg, depth + 1) {
          Some(folded) => folded,
          None => return None,
        };
        if is_signed_kind(*to) {
          if fits_signed(*to, value) {
            Some((*to, value))
          } else {
            None
          }
        } else if fits_unsigned(*to, value) {
          Some((*to, value))
        } else {
          None
        }
      }
      _ => None,
    }
  }
}

/// Maximum recursion depth of constant folding.
const MAX_FOLD_DEPTH: usize = 128;

/// Declared width of an integer type in bits.
const fn width_of(kind: SqlType) -> u32 {
  match kind {
    SqlType::Int1 | SqlType::Uint1 => 8,
    SqlType::Int2 | SqlType::Uint2 => 16,
    SqlType::Int4 | SqlType::Uint4 => 32,
    SqlType::Int8 | SqlType::Uint8 => 64,
    _ => 128,
  }
}

/// Whether a type is signed.
const fn is_signed_kind(kind: SqlType) -> bool {
  matches!(
    kind,
    SqlType::Int1 | SqlType::Int2 | SqlType::Int4 | SqlType::Int8 | SqlType::Int128
  )
}

/// Whether a type is unsigned.
const fn is_unsigned_kind(kind: SqlType) -> bool {
  matches!(
    kind,
    SqlType::Uint1 | SqlType::Uint2 | SqlType::Uint4 | SqlType::Uint8 | SqlType::Uint128
  )
}

/// All-ones mask of `width` bits in the unsigned domain.
const fn umask_of(width: u32) -> u128 {
  if width >= 128 {
    u128::MAX
  } else {
    (1_u128 << width) - 1
  }
}

/// Truncates to `width` bits and sign-extends the result.
const fn truncate_signed(width: u32, value: i128) -> i128 {
  if width >= 128 {
    return value;
  }
  let mask = umask_of(width);
  let low = (value as u128) & mask;
  if low & (1_u128 << (width - 1)) != 0 {
    (low | !mask) as i128
  } else {
    low as i128
  }
}

/// Whether `value` fits one signed type.
const fn fits_signed(kind: SqlType, value: i128) -> bool {
  if !is_signed_kind(kind) {
    return false;
  }
  let width = width_of(kind);
  if width >= 128 {
    return true;
  }
  let bound = 1_i128 << (width - 1);
  value >= -bound && value < bound
}

/// Whether `value` fits one unsigned type.
const fn fits_unsigned(kind: SqlType, value: i128) -> bool {
  if !is_unsigned_kind(kind) || value < 0 {
    return false;
  }
  let width = width_of(kind);
  if width >= 128 {
    return true;
  }
  (value as u128) <= umask_of(width)
}

/// Widens one signed type to the wider of two operands.
const fn wider_signed(left: SqlType, right: SqlType) -> SqlType {
  if width_of(right) > width_of(left) {
    right
  } else {
    left
  }
}

/// Applies one checked operator while preserving the declared width.
const fn fold_binary_typed(
  op: BinaryOp,
  left_kind: SqlType,
  left: i128,
  right_kind: SqlType,
  right: i128,
) -> Option<(SqlType, i128)> {
  if is_signed_kind(left_kind) && is_signed_kind(right_kind) {
    let kind = wider_signed(left_kind, right_kind);
    let value = match op {
      BinaryOp::Add => left.checked_add(right),
      BinaryOp::Sub => left.checked_sub(right),
      BinaryOp::Mul => left.checked_mul(right),
      BinaryOp::Div => {
        if right == 0 {
          None
        } else {
          left.checked_div(right)
        }
      }
      BinaryOp::Mod => {
        if right == 0 {
          None
        } else {
          left.checked_rem(right)
        }
      }
      BinaryOp::BitAnd => Some(truncate_signed(width_of(kind), left & right)),
      BinaryOp::BitOr => Some(truncate_signed(width_of(kind), left | right)),
      BinaryOp::BitXor => Some(truncate_signed(width_of(kind), left ^ right)),
      BinaryOp::Shl | BinaryOp::Shr => return fold_shift(left_kind, op, left, right),
      _ => None,
    };
    return match value {
      Some(value) if fits_signed(kind, value) => Some((kind, value)),
      _ => None,
    };
  }
  if is_unsigned_kind(left_kind) && is_unsigned_kind(right_kind) {
    let kind = if width_of(right_kind) > width_of(left_kind) {
      right_kind
    } else {
      left_kind
    };
    let value = match op {
      BinaryOp::Add => left.checked_add(right),
      BinaryOp::Sub => left.checked_sub(right),
      BinaryOp::Mul => left.checked_mul(right),
      BinaryOp::Div => {
        if right == 0 {
          None
        } else {
          left.checked_div(right)
        }
      }
      BinaryOp::Mod => {
        if right == 0 {
          None
        } else {
          left.checked_rem(right)
        }
      }
      BinaryOp::BitAnd => Some(((left as u128 & right as u128) & umask_of(width_of(kind))) as i128),
      BinaryOp::BitOr => Some(((left as u128 | right as u128) & umask_of(width_of(kind))) as i128),
      BinaryOp::BitXor => Some(((left as u128 ^ right as u128) & umask_of(width_of(kind))) as i128),
      BinaryOp::Shl | BinaryOp::Shr => return fold_shift(left_kind, op, left, right),
      _ => None,
    };
    return match value {
      Some(value) if fits_unsigned(kind, value) => Some((kind, value)),
      _ => None,
    };
  }
  // Mixed signedness has no single-width result, so it is left unfolded.
  None
}

/// Folds one shift inside the operand width.
const fn fold_shift(
  kind: SqlType,
  op: BinaryOp,
  left: i128,
  right: i128,
) -> Option<(SqlType, i128)> {
  let mut count = right;
  let mut op = op;
  if count < 0 {
    count = match count.checked_neg() {
      Some(value) => value,
      None => return None,
    };
    op = match op {
      BinaryOp::Shl => BinaryOp::Shr,
      BinaryOp::Shr => BinaryOp::Shl,
      _ => return None,
    };
  }
  let width = width_of(kind);
  if count >= width as i128 {
    return Some((
      kind,
      if matches!(op, BinaryOp::Shr) && is_signed_kind(kind) && left < 0 {
        -1
      } else {
        0
      },
    ));
  }
  let shift = count as u32;
  if is_signed_kind(kind) {
    let value = if matches!(op, BinaryOp::Shl) {
      truncate_signed(width, ((left as u128) << shift) as i128)
    } else {
      left >> shift
    };
    Some((kind, value))
  } else if matches!(op, BinaryOp::Shl) {
    let mask = umask_of(width);
    let value = ((left as u128) << shift & mask) as i128;
    // An unsigned width of 128 has no i128-positive spelling for the top bit,
    // so leave the shift unfolded and let `eval_row` report the exact value.
    if fits_unsigned(kind, value) {
      Some((kind, value))
    } else {
      None
    }
  } else {
    let mask = umask_of(width);
    Some((kind, (((left as u128) & mask) >> shift) as i128))
  }
}
