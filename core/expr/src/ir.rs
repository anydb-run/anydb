//! Flat expression IR: `ExprId` indices over a node slice plus an argument
//! slice.
//!
//! The whole tree lives in two borrowed slices, so a compiled plan can be a
//! `'static const` array resident in `.rodata` and evaluation never walks a
//! heap-allocated node tree.

use core::ops::Range;

use anydb_base::SqlType;

use crate::func::FuncId;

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
  /// Signed 128-bit literal.
  Int128(i128),
  /// Unsigned 128-bit literal.
  Uint128(u128),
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
  /// `when_li` indexes [`ExprIr::arg_li`] in `(when, then)` pairs.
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
  },
  /// Built-in function call.
  ///
  /// `arg_li` indexes [`ExprIr::arg_li`].
  FuncCall {
    /// Function identity.
    id: FuncId,
    /// Argument positions.
    arg_li: Range<u32>,
  },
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

  /// Argument slice.
  #[inline]
  pub const fn arg_li(&self) -> &'a [ExprId] {
    self.arg_li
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
  pub const fn arg(&self, index: u32) -> Option<ExprId> {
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

  /// Folds a constant integer expression to `i64`.
  ///
  /// Only literal integers and the checked integer operators are folded;
  /// anything else yields `None`. This is a `const fn`, so it can run while a
  /// generated module is being compiled.
  pub const fn fold_i64(&self, root: ExprId) -> Option<i64> {
    let Some(node) = self.node(root) else {
      return None;
    };
    match node {
      ExprNode::Int1(value) => Some(*value as i64),
      ExprNode::Int2(value) => Some(*value as i64),
      ExprNode::Int4(value) => Some(*value as i64),
      ExprNode::Int8(value) => Some(*value),
      ExprNode::Int128(value) => {
        if *value >= i64::MIN as i128 && *value <= i64::MAX as i128 {
          Some(*value as i64)
        } else {
          None
        }
      }
      ExprNode::Uint1(value) => Some(*value as i64),
      ExprNode::Uint2(value) => Some(*value as i64),
      ExprNode::Uint4(value) => Some(*value as i64),
      ExprNode::Uint8(value) => {
        if *value <= i64::MAX as u64 {
          Some(*value as i64)
        } else {
          None
        }
      }
      ExprNode::Uint128(value) => {
        if *value <= i64::MAX as u128 {
          Some(*value as i64)
        } else {
          None
        }
      }
      ExprNode::Unary { op, arg } => match self.fold_i64(*arg) {
        Some(value) => match op {
          UnaryOp::Neg => value.checked_neg(),
          UnaryOp::BitNot => Some(!value),
          _ => None,
        },
        None => None,
      },
      ExprNode::Binary { op, left, right } => {
        let left = match self.fold_i64(*left) {
          Some(value) => value,
          None => return None,
        };
        let right = match self.fold_i64(*right) {
          Some(value) => value,
          None => return None,
        };
        fold_binary(*op, left, right)
      }
      ExprNode::Cast { arg, to } => match self.fold_i64(*arg) {
        Some(value) => fold_cast(value, *to),
        None => None,
      },
      _ => None,
    }
  }
}

/// Applies one checked integer operator during constant folding.
const fn fold_binary(op: BinaryOp, left: i64, right: i64) -> Option<i64> {
  match op {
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
    BinaryOp::BitAnd => Some(left & right),
    BinaryOp::BitOr => Some(left | right),
    BinaryOp::BitXor => Some(left ^ right),
    BinaryOp::Shl => {
      if right < 0 || right >= i64::BITS as i64 {
        None
      } else {
        left.checked_shl(right as u32)
      }
    }
    BinaryOp::Shr => {
      if right < 0 || right >= i64::BITS as i64 {
        None
      } else {
        left.checked_shr(right as u32)
      }
    }
    _ => None,
  }
}

/// Narrows a folded `i64` to an integer target type.
const fn fold_cast(value: i64, to: SqlType) -> Option<i64> {
  match to {
    SqlType::Int1 => {
      if value >= i8::MIN as i64 && value <= i8::MAX as i64 {
        Some(value)
      } else {
        None
      }
    }
    SqlType::Int2 => {
      if value >= i16::MIN as i64 && value <= i16::MAX as i64 {
        Some(value)
      } else {
        None
      }
    }
    SqlType::Int4 => {
      if value >= i32::MIN as i64 && value <= i32::MAX as i64 {
        Some(value)
      } else {
        None
      }
    }
    SqlType::Int8 => Some(value),
    _ => None,
  }
}
