use core::num::NonZeroU32;

use anydb_spi_type::SqlType;
use hipstr::LocalHipStr;

use crate::{
  ddl::{AlterTableAction, ConstraintKind, PsmDecl},
  ident::{Ident, ObjectName},
  oracle::HierarchyQuery,
  session::{SetScope, SetValue},
  shared::{FrameExclusion, FrameUnit},
  stmt::{
    ConflictAction, ConflictTarget, InsertSource, JoinCondition, MergeAction, MergeSource,
    OrderByItem, QueryStmt,
  },
};

/// Engine-neutral type modifier.
///
/// PostgreSQL's packed `typmod` never crosses the IR boundary, so negative
/// Oracle scale, multi-dimensional arrays and MariaDB member lists all survive.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub enum TypeMod {
  /// No modifier.
  #[default]
  None,
  /// Fixed or maximum length, for example `varchar(32)`.
  Length(u32),
  /// Decimal precision and scale; `scale` may be negative (Oracle `NUMBER`).
  PrecisionScale {
    /// Total number of significant decimal digits.
    precision: u16,
    /// Digits to the right of the decimal point.
    scale: i16,
  },
  /// `ENUM` or `SET` member list.
  MemberList(Vec<LocalHipStr<'static>>),
}

/// A resolved SQL type together with the dialect spelling and its modifier.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TypeName {
  /// Engine-neutral scalar type.
  pub sql_type: SqlType,
  /// Original dialect spelling, retained when a catalog or DDL echo needs it.
  pub name: Option<LocalHipStr<'static>>,
  /// Engine-neutral type modifier.
  pub typmod: TypeMod,
  /// Number of array dimensions; `0` is a scalar.
  pub array_dim: u8,
}

impl TypeName {
  /// Creates a type reference without a modifier.
  pub fn new(sql_type: SqlType) -> Self {
    Self {
      sql_type,
      name: None,
      typmod: TypeMod::None,
      array_dim: 0,
    }
  }

  /// Creates a type reference from its dialect spelling.
  pub fn named(sql_type: SqlType, name: impl Into<LocalHipStr<'static>>) -> Self {
    Self {
      sql_type,
      name: Some(name.into()),
      typmod: TypeMod::None,
      array_dim: 0,
    }
  }

  /// Attaches a type modifier.
  #[must_use]
  pub fn with_typmod(mut self, typmod: TypeMod) -> Self {
    self.typmod = typmod;
    self
  }

  /// Marks the type as a one-dimensional array.
  #[must_use]
  pub fn with_array_dim(mut self, array_dim: u8) -> Self {
    self.array_dim = array_dim;
    self
  }

  /// Fractional seconds precision of a temporal type, or `None`.
  ///
  /// MariaDB accepts `DATETIME(p)`, `TIMESTAMP(p)` and `TIME(p)` with
  /// `p` in `0..=6`; any other modifier is not a fractional precision.
  pub const fn fsp(&self) -> Option<u8> {
    if !matches!(
      self.sql_type,
      SqlType::Timestamp | SqlType::TimestampTz | SqlType::Time
    ) {
      return None;
    }
    match &self.typmod {
      TypeMod::Length(value) if *value <= 6 => Some(*value as u8),
      _ => None,
    }
  }

  /// Declared dimension of a `VECTOR(N)` type, or `None`.
  pub const fn vector_dim(&self) -> Option<u32> {
    match (&self.sql_type, &self.typmod) {
      (SqlType::Vector, TypeMod::Length(dim)) => Some(*dim),
      _ => None,
    }
  }

  /// `ENUM` or `SET` member list, or an empty slice for other types.
  pub fn member_li(&self) -> &[LocalHipStr<'static>] {
    match &self.typmod {
      TypeMod::MemberList(member_li) => member_li,
      _ => &[],
    }
  }
}

/// Prefix operator.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum UnaryOp {
  /// Unary `+`.
  Plus,
  /// Unary `-`.
  Minus,
  /// `NOT`.
  Not,
  /// `~`.
  BitNot,
}

/// Infix operator.
///
/// `LIKE` and `ILIKE` live in [`IrExpr::Like`] because they carry an optional
/// escape and case-insensitive flag.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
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
  Rem,
  /// String concatenation.
  Concat,
  /// Equality.
  Eq,
  /// Inequality.
  NotEq,
  /// Less than.
  Lt,
  /// Less than or equal.
  LtEq,
  /// Greater than.
  Gt,
  /// Greater than or equal.
  GtEq,
  /// Boolean conjunction.
  And,
  /// Boolean disjunction.
  Or,
  /// Bitwise and.
  BitAnd,
  /// Bitwise or.
  BitOr,
  /// Bitwise exclusive or.
  BitXor,
  /// `IS DISTINCT FROM`.
  IsDistinctFrom,
  /// `IS NOT DISTINCT FROM`.
  IsNotDistinctFrom,
}

/// One `WHEN ... THEN ...` arm of a `CASE` expression.
#[derive(Debug, Clone, PartialEq)]
pub struct WhenClause {
  /// Condition, or value compared with the `CASE` operand.
  pub when: IrExpr,
  /// Result of the arm.
  pub then: IrExpr,
}

/// One bound of a window frame.
#[derive(Debug, Clone, PartialEq)]
pub enum WindowFrameBound {
  /// `UNBOUNDED PRECEDING`.
  UnboundedPreceding,
  /// `<expr> PRECEDING`.
  Preceding(Box<IrExpr>),
  /// `CURRENT ROW`.
  CurrentRow,
  /// `<expr> FOLLOWING`.
  Following(Box<IrExpr>),
  /// `UNBOUNDED FOLLOWING`.
  UnboundedFollowing,
}

/// `OVER (...)` window specification.
#[derive(Debug, Clone, PartialEq, Default)]
pub struct WindowSpec {
  /// `PARTITION BY` expressions.
  pub partition_by_li: Vec<IrExpr>,
  /// `ORDER BY` items.
  pub order_by_li: Vec<OrderByItem>,
  /// Frame unit.
  pub unit: FrameUnit,
  /// Frame start bound.
  pub start: Option<WindowFrameBound>,
  /// Frame end bound.
  pub end: Option<WindowFrameBound>,
  /// Frame exclusion.
  pub exclusion: FrameExclusion,
}

/// A positional or named bind parameter.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum ParamRef {
  /// `$n`; the position is always one-based.
  Positional(NonZeroU32),
  /// Oracle `:name` and PostgreSQL `:name` style named parameter.
  Named(LocalHipStr<'static>),
}

/// One function call, boxed to keep [`IrExpr`] compact.
#[derive(Debug, Clone, PartialEq)]
pub struct FuncCall {
  /// Function name.
  pub name: ObjectName,
  /// Argument list.
  pub arg_li: Vec<IrExpr>,
  /// Whether the call carries `DISTINCT`.
  pub distinct: bool,
  /// Optional `FILTER (WHERE ...)` predicate.
  pub filter: Option<Box<IrExpr>>,
  /// Aggregate `ORDER BY` items.
  pub order_by_li: Vec<OrderByItem>,
  /// Optional window specification.
  pub over: Option<Box<WindowSpec>>,
}

/// Engine-neutral scalar expression tree.
///
/// The tree keeps literals in their widest lossless representation and refers
/// to columns by identifier. Binding, type resolution and dialect folding
/// happen later in the shared planner.
#[derive(Debug, Clone, PartialEq)]
pub enum IrExpr {
  /// SQL `NULL`.
  Null,
  /// Boolean literal.
  Bool(bool),
  /// Signed integer literal.
  Int(i128),
  /// Unsigned integer literal; the target dialect picks the anydb integer
  /// width when it binds the containing column or cast.
  Uint(u128),
  /// Binary floating-point literal, used only for explicitly typed floats.
  Float(f64),
  /// Exact decimal literal in canonical source notation.
  Numeric(LocalHipStr<'static>),
  /// Character string literal.
  Text(LocalHipStr<'static>),
  /// Binary string literal.
  Bytea(Vec<u8>),
  /// Column reference with an optional qualifier chain.
  Column {
    /// Qualifiers from the outermost namespace to the column.
    qualifier_li: Vec<Ident>,
    /// Column name.
    name: Ident,
  },
  /// Bind parameter.
  Param(ParamRef),
  /// Prefix operator.
  Unary {
    /// Operator.
    op: UnaryOp,
    /// Operand.
    expr: Box<IrExpr>,
  },
  /// Infix operator.
  Binary {
    /// Operator.
    op: BinaryOp,
    /// Left operand.
    left: Box<IrExpr>,
    /// Right operand.
    right: Box<IrExpr>,
  },
  /// Function call.
  FuncCall(Box<FuncCall>),
  /// `expr [NOT] LIKE pattern [ESCAPE escape]`, optionally case-insensitive.
  Like {
    /// Tested expression.
    expr: Box<IrExpr>,
    /// Pattern expression.
    pattern: Box<IrExpr>,
    /// Optional `ESCAPE` expression.
    escape: Option<Box<IrExpr>>,
    /// Whether the test is negated.
    negated: bool,
    /// Whether matching ignores case (`ILIKE`).
    case_insensitive: bool,
  },
  /// Explicit type cast.
  Cast {
    /// Source expression.
    expr: Box<IrExpr>,
    /// Target type.
    to: Box<TypeName>,
    /// Whether the parser inserted the cast implicitly.
    implicit: bool,
  },
  /// Simple or searched `CASE`.
  Case {
    /// Optional operand compared with every arm.
    operand: Option<Box<IrExpr>>,
    /// `WHEN ... THEN ...` arms.
    when_li: Vec<WhenClause>,
    /// Optional `ELSE` result.
    else_expr: Option<Box<IrExpr>>,
  },
  /// `expr IS [NOT] NULL`.
  IsNull {
    /// Tested expression.
    expr: Box<IrExpr>,
    /// Whether the test is negated.
    negated: bool,
  },
  /// `expr [NOT] BETWEEN [SYMMETRIC] low AND high`.
  Between {
    /// Tested expression.
    expr: Box<IrExpr>,
    /// Inclusive lower bound.
    low: Box<IrExpr>,
    /// Inclusive upper bound.
    high: Box<IrExpr>,
    /// Whether the test is negated.
    negated: bool,
    /// Whether the bounds may swap (`BETWEEN SYMMETRIC`).
    symmetric: bool,
  },
  /// `expr [NOT] IN (item, ...)`.
  InList {
    /// Tested expression.
    expr: Box<IrExpr>,
    /// Candidate values.
    item_li: Vec<IrExpr>,
    /// Whether the test is negated.
    negated: bool,
  },
  /// `expr [NOT] IN (subquery)`.
  InSubquery {
    /// Tested expression.
    expr: Box<IrExpr>,
    /// Row-producing subquery.
    query: Box<QueryStmt>,
    /// Whether the test is negated.
    negated: bool,
  },
  /// `[NOT] EXISTS (subquery)`.
  Exists {
    /// Subquery tested for at least one row.
    query: Box<QueryStmt>,
    /// Whether the test is negated.
    negated: bool,
  },
  /// `ARRAY[...]`.
  Array {
    /// Element expressions.
    elem_li: Vec<IrExpr>,
  },
  /// Parenthesized row value.
  Row {
    /// Field expressions.
    field_li: Vec<IrExpr>,
  },
  /// Scalar subquery.
  Subquery(Box<QueryStmt>),
  /// Unqualified `*`.
  Star,
  /// `qualifier.*`.
  QualifiedStar {
    /// Qualifier chain before the star.
    qualifier_li: Vec<Ident>,
  },
  /// Oracle `PRIOR` operand of a `CONNECT BY` predicate.
  Prior {
    /// Expression evaluated on the parent row.
    expr: Box<IrExpr>,
  },
  /// Legacy Oracle `(+)` operand that may be null-extended.
  OuterMark {
    /// Operand that may be null-extended.
    expr: Box<IrExpr>,
  },
  /// System variable reference `@@[GLOBAL|SESSION|LOCAL.]name`.
  SystemVar {
    /// Explicit scope, or `None` for the bare `@@name` form.
    scope: Option<SetScope>,
    /// Variable name.
    name: Ident,
  },
  /// User-defined variable reference `@name`.
  UserVar(Ident),
}

mod drain;
