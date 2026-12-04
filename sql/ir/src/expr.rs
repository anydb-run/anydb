use anydb_base::SqlType;

use crate::{
  ident::{Ident, ObjectName},
  stmt::SelectStmt,
};

/// A resolved SQL type together with the dialect spelling and any type
/// modifier such as `varchar(32)`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TypeName {
  /// Engine-neutral scalar type.
  pub sql_type: SqlType,
  /// Original dialect spelling, retained when a catalog or DDL echo needs it.
  pub name: Option<String>,
  /// Type modifier, for example the length of `varchar`.
  pub typmod: Option<i32>,
}

impl TypeName {
  /// Creates a type reference without a modifier.
  pub fn new(sql_type: SqlType) -> Self {
    Self {
      sql_type,
      name: None,
      typmod: None,
    }
  }

  /// Creates a type reference from its dialect spelling.
  pub fn named(sql_type: SqlType, name: impl Into<String>) -> Self {
    Self {
      sql_type,
      name: Some(name.into()),
      typmod: None,
    }
  }

  /// Attaches a type modifier.
  pub fn with_typmod(mut self, typmod: i32) -> Self {
    self.typmod = Some(typmod);
    self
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
  /// `LIKE`.
  Like,
  /// `NOT LIKE`.
  NotLike,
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
  /// Floating-point literal.
  Float(f64),
  /// Character string literal.
  Text(String),
  /// Binary string literal.
  Bytea(Vec<u8>),
  /// Column reference with an optional qualifier chain.
  Column {
    /// Qualifiers from the outermost namespace to the column.
    qualifier_li: Vec<Ident>,
    /// Column name.
    name: Ident,
  },
  /// One-based positional parameter.
  Parameter(u32),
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
  FuncCall {
    /// Function name.
    name: ObjectName,
    /// Argument list.
    arg_li: Vec<IrExpr>,
    /// Whether the call carries `DISTINCT`.
    distinct: bool,
  },
  /// Explicit type cast.
  Cast {
    /// Source expression.
    expr: Box<IrExpr>,
    /// Target type.
    to: TypeName,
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
  /// `expr [NOT] BETWEEN low AND high`.
  Between {
    /// Tested expression.
    expr: Box<IrExpr>,
    /// Inclusive lower bound.
    low: Box<IrExpr>,
    /// Inclusive upper bound.
    high: Box<IrExpr>,
    /// Whether the test is negated.
    negated: bool,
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
  Subquery(Box<SelectStmt>),
  /// Unqualified `*`.
  Star,
  /// `qualifier.*`.
  QualifiedStar {
    /// Qualifier chain before the star.
    qualifier_li: Vec<Ident>,
  },
}
