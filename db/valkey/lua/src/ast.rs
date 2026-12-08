//! Lua 5.1 abstract syntax tree.

/// A sequence of statements.
pub type Block = Vec<Stmt>;

/// One function body.
#[derive(Debug, Clone, PartialEq)]
pub struct FuncBody {
  /// Declared parameter names.
  pub param_li: Vec<Box<str>>,
  /// Whether the body accepts `...`.
  pub is_vararg: bool,
  /// Declared statements.
  pub body: Block,
}

/// One expression.
#[derive(Debug, Clone, PartialEq)]
pub enum Expr {
  /// `nil`
  Nil,
  /// `true`
  True,
  /// `false`
  False,
  /// Numeric literal.
  Number(f64),
  /// Binary string literal.
  Str(Box<[u8]>),
  /// `...`
  Vararg,
  /// Parenthesized expression, which truncates multiple results.
  Paren(Box<Expr>),
  /// Variable reference.
  Name(Box<str>),
  /// Indexed expression `obj[key]`.
  Index(Box<Expr>, Box<Expr>),
  /// Function call `func(args)`.
  Call(Box<Expr>, Vec<Expr>),
  /// Method call `obj:name(args)`.
  Method(Box<Expr>, Box<str>, Vec<Expr>),
  /// Anonymous function.
  Func(Box<FuncBody>),
  /// Table constructor.
  Table(Vec<Field>),
  /// Binary operation.
  Bin(BinOp, Box<Expr>, Box<Expr>),
  /// Unary operation.
  Un(UnOp, Box<Expr>),
}

/// One table constructor field.
#[derive(Debug, Clone, PartialEq)]
pub enum Field {
  /// Positional value.
  Pos(Expr),
  /// Named value `name = exp`.
  Named(Box<str>, Expr),
  /// Keyed value `[exp] = exp`.
  Keyed(Expr, Expr),
}

/// Binary operators.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BinOp {
  /// `+`
  Add,
  /// `-`
  Sub,
  /// `*`
  Mul,
  /// `/`
  Div,
  /// `%`
  Mod,
  /// `^`
  Pow,
  /// `..`
  Concat,
  /// `==`
  Eq,
  /// `~=`
  Ne,
  /// `<`
  Lt,
  /// `<=`
  Le,
  /// `>`
  Gt,
  /// `>=`
  Ge,
  /// `and`
  And,
  /// `or`
  Or,
}

/// Unary operators.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum UnOp {
  /// `-`
  Neg,
  /// `not`
  Not,
  /// `#`
  Len,
}

/// One statement.
#[derive(Debug, Clone, PartialEq)]
pub enum Stmt {
  /// Multiple assignment.
  Assign(Vec<Expr>, Vec<Expr>),
  /// Local declaration.
  Local(Vec<Box<str>>, Vec<Expr>),
  /// Local recursive function.
  LocalFunc(Box<str>, Box<FuncBody>),
  /// Call used as a statement.
  Call(Expr),
  /// `do ... end`
  Do(Block),
  /// `while cond do ... end`
  While(Expr, Block),
  /// `repeat ... until cond`
  Repeat(Block, Expr),
  /// `if ... elseif ... else ... end`
  If(Vec<(Expr, Block)>, Option<Block>),
  /// Numeric `for`.
  NumFor {
    /// Loop variable.
    name: Box<str>,
    /// Initial value.
    start: Expr,
    /// Limit value.
    stop: Expr,
    /// Optional step.
    step: Option<Expr>,
    /// Loop body.
    body: Block,
  },
  /// Generic `for`.
  GenFor {
    /// Loop variables.
    name_li: Vec<Box<str>>,
    /// Iterator expression list.
    expr_li: Vec<Expr>,
    /// Loop body.
    body: Block,
  },
  /// `return ...`
  Return(Vec<Expr>),
  /// `break`
  Break,
}
