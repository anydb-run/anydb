//! Declarative extension descriptors shared with SQL planning.

use std::borrow::Cow;

use anydb_base::SqlType;

/// Execution volatility matching PostgreSQL `pg_proc.provolatile`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum PluginVolatility {
  /// Always produces the same output for identical inputs.
  #[default]
  Immutable,
  /// Stable within a single table scan / statement.
  Stable,
  /// Side-effecting or time/random-dependent within one statement.
  Volatile,
}

impl PluginVolatility {
  /// Single-character tag stored in `pg_proc.provolatile`.
  #[inline]
  pub const fn as_char(self) -> char {
    match self {
      Self::Immutable => 'i',
      Self::Stable => 's',
      Self::Volatile => 'v',
    }
  }
}

/// Operator metadata exported by an extension (`CREATE OPERATOR`).
///
/// Built-in providers keep every textual field borrowed from a `'static`
/// literal, while dynamically loaded extensions fill them with owned values.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PluginOpDef {
  /// SQL operator token such as `%`, `<->`, `@>`, `?`, or `->`.
  pub symbol: Cow<'static, str>,
  /// Left operand type, or `None` for prefix unary operators.
  pub left_ty: Option<SqlType>,
  /// Right operand type.
  pub right_ty: SqlType,
  /// Operator return type.
  pub ret_ty: SqlType,
  /// Canonical lower-case plugin function backing this operator.
  pub func_name: Cow<'static, str>,
}

impl PluginOpDef {
  /// Builds a binary operator definition from static literals.
  #[must_use]
  pub const fn static_binary(
    symbol: &'static str,
    left_ty: Option<SqlType>,
    right_ty: SqlType,
    ret_ty: SqlType,
    func_name: &'static str,
  ) -> Self {
    Self {
      symbol: Cow::Borrowed(symbol),
      left_ty,
      right_ty,
      ret_ty,
      func_name: Cow::Borrowed(func_name),
    }
  }
}

/// Custom or domain-like SQL type exported by an extension.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PluginTypeDef {
  /// Canonical lower-case SQL type name (e.g. `citext`, `hstore`).
  pub name: Cow<'static, str>,
  /// Underlying physical storage/execution type used inside `anydb`.
  pub base_ty: SqlType,
  /// Whether equality and ordering comparisons ignore ASCII case.
  pub case_insensitive: bool,
  /// Optional text input routine (`CREATE TYPE ... (INPUT = ...)`).
  pub input_func: Option<Cow<'static, str>>,
  /// Optional text output routine (`CREATE TYPE ... (OUTPUT = ...)`).
  pub output_func: Option<Cow<'static, str>>,
}

impl PluginTypeDef {
  /// Builds a type definition from static literals.
  #[must_use]
  pub const fn static_def(
    name: &'static str,
    base_ty: SqlType,
    case_insensitive: bool,
    input_func: Option<&'static str>,
    output_func: Option<&'static str>,
  ) -> Self {
    Self {
      name: Cow::Borrowed(name),
      base_ty,
      case_insensitive,
      input_func: match input_func {
        Some(func) => Some(Cow::Borrowed(func)),
        None => None,
      },
      output_func: match output_func {
        Some(func) => Some(Cow::Borrowed(func)),
        None => None,
      },
    }
  }
}
