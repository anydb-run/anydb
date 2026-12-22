//! Pure expression IR data definitions, columnar read view, and evaluation contract.

use core::ops::Range;

use crate::{
  error::TypeResult,
  row::RowRef,
  sql_type::SqlType,
  value::{CompactI128, CompactU128, OwnedDatum, UuidBytes},
};

/// Bits in one validity word of a columnar batch view.
pub const VIEW_WORD_BIT: usize = 64;

/// Borrowed UTF-8 text payload and offset table indexed by physical row.
pub type TextLane<'a> = (&'a [u8], &'a [u32]);

/// Index of one node in [`ExprIr`].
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

/// Stable identifier of a scalar function referenced by [`ExprNode::FuncCall`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[repr(transparent)]
pub struct FuncId(pub u32);

impl FuncId {
  /// Wraps a raw function identifier.
  #[inline]
  pub const fn new(raw: u32) -> Self {
    Self(raw)
  }

  /// Returns the raw function identifier.
  #[inline]
  pub const fn get(self) -> u32 {
    self.0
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
  /// Signed 128-bit literal without 16-byte padding.
  Int128(CompactI128),
  /// Unsigned 128-bit literal without 16-byte padding.
  Uint128(CompactU128),
  /// `float4` literal.
  Float4(f32),
  /// `float8` literal.
  Float8(f64),
  /// `text` literal.
  Text(&'static str),
  /// `bytea` literal.
  Bytea(&'static [u8]),
  /// `uuid` literal in network byte order.
  Uuid(UuidBytes),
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
  /// Short-circuit three-valued `AND`.
  And(ExprId, ExprId),
  /// Short-circuit three-valued `OR`.
  Or(ExprId, ExprId),
  /// Three-valued `NOT`.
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
  Case {
    /// `(when, then)` pairs indexed into `ExprIr::arg_li`.
    when_li: Range<u32>,
    /// Fallback result node.
    default: ExprId,
  },
  /// `COALESCE` arguments indexed into `ExprIr::arg_li`.
  Coalesce(Range<u32>),
  /// `NULLIF(left, right)`.
  NullIf(ExprId, ExprId),
  /// Type cast.
  Cast {
    /// Operand.
    arg: ExprId,
    /// Target SQL type.
    to: SqlType,
    /// Type modifier, or `-1` when unspecified.
    type_mod: i32,
  },
  /// Function call.
  FuncCall {
    /// Function identifier.
    id: FuncId,
    /// Argument positions indexed into `ExprIr::arg_li`.
    arg_li: Range<u32>,
  },
}

/// Borrowed flat expression tree.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct ExprIr<'a> {
  node_li: &'a [ExprNode],
  arg_li: &'a [ExprId],
}

impl<'a> ExprIr<'a> {
  /// Builds an IR view from a node slice and an argument slice.
  #[inline]
  pub const fn new(node_li: &'a [ExprNode], arg_li: &'a [ExprId]) -> Self {
    Self { node_li, arg_li }
  }

  /// Builds an IR view with no extra argument slice.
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

  /// Node at `id`, or `None` when out of bounds.
  #[inline]
  pub const fn node(&self, id: ExprId) -> Option<&'a ExprNode> {
    if id.is_valid(self.node_li.len()) {
      Some(&self.node_li[id.index()])
    } else {
      None
    }
  }

  /// Argument slice selected by `range`.
  #[inline]
  pub fn arg_slice(&self, range: Range<u32>) -> Option<&'a [ExprId]> {
    self.arg_li.get(range.start as usize..range.end as usize)
  }
}

/// Read-only batch view of typed columns for vectorized expression evaluation.
pub trait ColumnView {
  /// Number of logical rows.
  fn row_len(&self) -> usize;

  /// Number of columns.
  fn col_len(&self) -> usize;

  /// Declared SQL type of one column.
  fn col_ty(&self, col: usize) -> Option<SqlType>;

  /// Whether one logical cell is SQL `NULL`.
  fn is_null(&self, col: usize, row: usize) -> bool;

  /// Physical lane index of one logical row.
  fn physical_row(&self, row: usize) -> Option<usize> {
    (row < self.row_len()).then_some(row)
  }

  /// Whether logical and physical rows coincide.
  fn is_dense(&self) -> bool {
    false
  }

  /// Contiguous `int4` lane indexed by physical row.
  fn i32_lane(&self, _col: usize) -> Option<&[i32]> {
    None
  }

  /// Contiguous `int8` lane indexed by physical row.
  fn i64_lane(&self, _col: usize) -> Option<&[i64]> {
    None
  }

  /// Contiguous `float8` lane indexed by physical row.
  fn f64_lane(&self, _col: usize) -> Option<&[f64]> {
    None
  }

  /// Contiguous `float4` lane indexed by physical row.
  fn f32_lane(&self, _col: usize) -> Option<&[f32]> {
    None
  }

  /// Contiguous 64-bit decimal coefficients and scale indexed by physical row.
  fn decimal64_lane(&self, _col: usize) -> Option<(&[i64], i16)> {
    None
  }

  /// Contiguous 128-bit decimal coefficients and scale indexed by physical row.
  fn decimal128_lane(&self, _col: usize) -> Option<(&[i128], i16)> {
    None
  }

  /// Contiguous `date` lane (days since Unix epoch) indexed by physical row.
  fn date_lane(&self, _col: usize) -> Option<&[i32]> {
    None
  }

  /// Contiguous UTF-8 text payload and offset table indexed by physical row.
  fn text_lane(&self, _col: usize) -> Option<TextLane<'_>> {
    None
  }

  /// One `bool` value indexed by physical row.
  fn bool_at(&self, _col: usize, _row: usize) -> Option<bool> {
    None
  }

  /// One `int4` value indexed by physical row.
  fn i32_at(&self, col: usize, row: usize) -> Option<i32> {
    self.i32_lane(col)?.get(row).copied()
  }

  /// One `int8` value indexed by physical row.
  fn i64_at(&self, col: usize, row: usize) -> Option<i64> {
    self.i64_lane(col)?.get(row).copied()
  }

  /// One `float8` value indexed by physical row.
  fn f64_at(&self, col: usize, row: usize) -> Option<f64> {
    self.f64_lane(col)?.get(row).copied()
  }

  /// One `float4` value indexed by physical row.
  fn f32_at(&self, col: usize, row: usize) -> Option<f32> {
    self.f32_lane(col)?.get(row).copied()
  }

  /// Validity words indexed by physical row, or `None` when every row is valid.
  fn null_word_li(&self, _col: usize) -> Option<&[u64]> {
    None
  }
}

/// Pure expression evaluation contract over row and columnar views.
pub trait ExprEval {
  /// Caller-supplied evaluation context (parameters, timezone, collation).
  type Ctx<'a>;

  /// Evaluates `root` of `ir` against one borrowed row.
  fn eval_row<'a>(
    &self,
    ir: ExprIr<'_>,
    root: ExprId,
    row: &RowRef<'a>,
    ctx: &Self::Ctx<'a>,
  ) -> TypeResult<OwnedDatum>;

  /// Evaluates predicate `root` over a columnar batch into `out`.
  fn eval_filter<'a>(
    &self,
    ir: ExprIr<'_>,
    root: ExprId,
    batch: &impl ColumnView,
    ctx: &Self::Ctx<'a>,
    out: &mut Vec<bool>,
  ) -> TypeResult<()>;
}
