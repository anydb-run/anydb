//! Plugin function descriptors, static/dynamic handlers and evaluation helpers.

use core::fmt;
use std::{borrow::Cow, rc::Rc};

use anydb_base::{
  OwnedDatum, SQLSTATE_FEATURE_NOT_SUPPORTED, SQLSTATE_UNDEFINED_FUNCTION, SqlType,
};

use crate::{
  def::{PluginVolatility, ascii_lower},
  host::{PluginHost, Result, plugin_err},
};

/// Scalar function handler backed by a capturing closure.
pub type ScalarPluginFn = Rc<dyn Fn(&[OwnedDatum], &mut dyn PluginHost) -> Result<OwnedDatum>>;

/// Bare function pointer for static scalar plugin functions (zero `Rc`/vtable overhead).
pub type ScalarPluginFnPtr = fn(&[OwnedDatum], &mut dyn PluginHost) -> Result<OwnedDatum>;

/// Set-returning function handler backed by a capturing closure.
pub type SetPluginFn =
  Rc<dyn Fn(&[OwnedDatum], &mut dyn PluginHost) -> Result<Vec<Vec<OwnedDatum>>>>;

/// Bare function pointer for static set-returning plugin functions.
pub type SetPluginFnPtr = fn(&[OwnedDatum], &mut dyn PluginHost) -> Result<Vec<Vec<OwnedDatum>>>;

/// One output column of a table-returning function: its name and SQL type.
pub type PluginOutCol = (Cow<'static, str>, SqlType);

/// Callable implementation of one registered plugin function.
///
/// Built-in extensions use the bare function-pointer variants on every call
/// path. The capturing-closure variants exist only for foreign handlers that
/// must keep per-install state alive (native C symbols and SQL UDF bodies).
#[derive(Clone)]
pub enum PluginFuncHandler {
  /// Single-value scalar function backed by a capturing closure.
  Scalar(ScalarPluginFn),
  /// Single-value scalar function backed by a bare function pointer.
  ScalarPtr(ScalarPluginFnPtr),
  /// Set-returning table/column function backed by a capturing closure.
  SetReturning(SetPluginFn),
  /// Set-returning table/column function backed by a bare function pointer.
  SetReturningPtr(SetPluginFnPtr),
}

impl fmt::Debug for PluginFuncHandler {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      Self::Scalar(_) => f.write_str("PluginFuncHandler::Scalar(..)"),
      Self::ScalarPtr(_) => f.write_str("PluginFuncHandler::ScalarPtr(..)"),
      Self::SetReturning(_) => f.write_str("PluginFuncHandler::SetReturning(..)"),
      Self::SetReturningPtr(_) => f.write_str("PluginFuncHandler::SetReturningPtr(..)"),
    }
  }
}

impl PluginFuncHandler {
  /// Whether this handler yields a set of rows rather than a single value.
  #[inline]
  pub const fn is_set_returning(&self) -> bool {
    matches!(self, Self::SetReturning(_) | Self::SetReturningPtr(_))
  }
}

/// Declarative definition and handler for one SQL function contributed by an extension.
///
/// Built-in providers populate the textual and slice metadata with `'static`
/// borrows so their descriptor tables can live in read-only memory, while
/// dynamically loaded extensions use owned `Cow::Owned` values.
#[derive(Debug, Clone)]
pub struct PluginFuncDef {
  /// Lower-case SQL function name.
  pub name: Cow<'static, str>,
  /// Positional input parameter types.
  pub arg_ty_li: Cow<'static, [SqlType]>,
  /// Primary return SQL type.
  pub ret_ty: SqlType,
  /// Optional multi-column output schema for `SETOF record` / `TABLE(...)` SRFs.
  pub out_col_li: Cow<'static, [PluginOutCol]>,
  /// Whether the function accepts trailing extra/optional arguments.
  pub variadic: bool,
  /// PostgreSQL `STRICT`: returns `NULL` automatically when any input is `NULL`.
  pub strict: bool,
  /// Volatility marker (`i`, `s`, `v`).
  pub volatility: PluginVolatility,
  /// Callable implementation.
  pub handler: PluginFuncHandler,
}

impl PluginFuncDef {
  /// Builds a concise strict immutable scalar function definition.
  pub fn scalar(
    name: impl Into<String>,
    arg_ty_li: Vec<SqlType>,
    ret_ty: SqlType,
    handler: ScalarPluginFn,
  ) -> Self {
    Self {
      name: Cow::Owned(name.into().to_ascii_lowercase()),
      arg_ty_li: Cow::Owned(arg_ty_li),
      ret_ty,
      out_col_li: Cow::Borrowed(&[]),
      variadic: false,
      strict: true,
      volatility: PluginVolatility::Immutable,
      handler: PluginFuncHandler::Scalar(handler),
    }
  }

  /// Builds a strict immutable set-returning function (`RETURNS SETOF` / `TABLE`).
  pub fn set_returning(
    name: impl Into<String>,
    arg_ty_li: Vec<SqlType>,
    ret_ty: SqlType,
    handler: SetPluginFn,
  ) -> Self {
    Self {
      name: Cow::Owned(name.into().to_ascii_lowercase()),
      arg_ty_li: Cow::Owned(arg_ty_li),
      ret_ty,
      out_col_li: Cow::Borrowed(&[]),
      variadic: false,
      strict: true,
      volatility: PluginVolatility::Immutable,
      handler: PluginFuncHandler::SetReturning(handler),
    }
  }

  /// Builds a strict immutable scalar function from a bare function pointer.
  pub fn scalar_fn(
    name: impl Into<String>,
    arg_ty_li: Vec<SqlType>,
    ret_ty: SqlType,
    handler: ScalarPluginFnPtr,
  ) -> Self {
    Self {
      name: Cow::Owned(name.into().to_ascii_lowercase()),
      arg_ty_li: Cow::Owned(arg_ty_li),
      ret_ty,
      out_col_li: Cow::Borrowed(&[]),
      variadic: false,
      strict: true,
      volatility: PluginVolatility::Immutable,
      handler: PluginFuncHandler::ScalarPtr(handler),
    }
  }

  /// Builds a strict immutable set-returning function from a bare function pointer.
  pub fn set_fn(
    name: impl Into<String>,
    arg_ty_li: Vec<SqlType>,
    ret_ty: SqlType,
    handler: SetPluginFnPtr,
  ) -> Self {
    Self {
      name: Cow::Owned(name.into().to_ascii_lowercase()),
      arg_ty_li: Cow::Owned(arg_ty_li),
      ret_ty,
      out_col_li: Cow::Borrowed(&[]),
      variadic: false,
      strict: true,
      volatility: PluginVolatility::Immutable,
      handler: PluginFuncHandler::SetReturningPtr(handler),
    }
  }

  /// Builds a strict immutable scalar function from static literals so the
  /// descriptor can live in read-only memory.
  #[must_use]
  pub const fn static_scalar(
    name: &'static str,
    arg_ty_li: &'static [SqlType],
    ret_ty: SqlType,
    handler: ScalarPluginFnPtr,
  ) -> Self {
    Self {
      name: Cow::Borrowed(name),
      arg_ty_li: Cow::Borrowed(arg_ty_li),
      ret_ty,
      out_col_li: Cow::Borrowed(&[]),
      variadic: false,
      strict: true,
      volatility: PluginVolatility::Immutable,
      handler: PluginFuncHandler::ScalarPtr(handler),
    }
  }

  /// Builds a strict immutable set-returning function from static literals.
  #[must_use]
  pub const fn static_set(
    name: &'static str,
    arg_ty_li: &'static [SqlType],
    ret_ty: SqlType,
    handler: SetPluginFnPtr,
  ) -> Self {
    Self {
      name: Cow::Borrowed(name),
      arg_ty_li: Cow::Borrowed(arg_ty_li),
      ret_ty,
      out_col_li: Cow::Borrowed(&[]),
      variadic: false,
      strict: true,
      volatility: PluginVolatility::Immutable,
      handler: PluginFuncHandler::SetReturningPtr(handler),
    }
  }

  /// Declares multi-column output schema for table-returning SRFs.
  #[must_use]
  pub fn with_out_col_li(mut self, out_col_li: Vec<(String, SqlType)>) -> Self {
    self.out_col_li = Cow::Owned(
      out_col_li
        .into_iter()
        .map(|(name, ty)| (Cow::Owned(name), ty))
        .collect(),
    );
    self
  }

  /// Builds a strict immutable set-returning function with a static output
  /// schema so the whole descriptor can live in read-only memory.
  #[must_use]
  pub const fn static_set_cols(
    name: &'static str,
    arg_ty_li: &'static [SqlType],
    ret_ty: SqlType,
    out_col_li: &'static [PluginOutCol],
    handler: SetPluginFnPtr,
  ) -> Self {
    Self {
      name: Cow::Borrowed(name),
      arg_ty_li: Cow::Borrowed(arg_ty_li),
      ret_ty,
      out_col_li: Cow::Borrowed(out_col_li),
      variadic: false,
      strict: true,
      volatility: PluginVolatility::Immutable,
      handler: PluginFuncHandler::SetReturningPtr(handler),
    }
  }

  /// Marks `strict` behavior (`false` = `CALLED ON NULL INPUT`).
  #[must_use]
  pub const fn with_strict(mut self, strict: bool) -> Self {
    self.strict = strict;
    self
  }

  /// Sets execution volatility.
  #[must_use]
  pub const fn with_volatility(mut self, volatility: PluginVolatility) -> Self {
    self.volatility = volatility;
    self
  }

  /// Marks variable arity (`variadic = true`).
  #[must_use]
  pub const fn with_variadic(mut self, variadic: bool) -> Self {
    self.variadic = variadic;
    self
  }

  /// Whether this function yields a set of rows, derived from the handler variant.
  #[inline]
  pub const fn returns_set(&self) -> bool {
    self.handler.is_set_returning()
  }

  /// Returns a cheap copyable invoker that borrows the handler without cloning the descriptor.
  #[inline]
  pub fn invoker(&self) -> PluginInvoker<'_> {
    PluginInvoker {
      name: self.name.as_ref(),
      arg_ty_li: self.arg_ty_li.as_ref(),
      variadic: self.variadic,
      strict: self.strict,
      returns_set: self.returns_set(),
      handler: &self.handler,
    }
  }

  /// Validates that a call with `arg_cnt` arguments matches this signature.
  pub fn check_arity(&self, arg_cnt: usize) -> Result<()> {
    let fixed = self.arg_ty_li.len();
    if arg_cnt == fixed || (self.variadic && arg_cnt >= fixed) {
      return Ok(());
    }
    Err(plugin_err(
      SQLSTATE_UNDEFINED_FUNCTION,
      format!(
        "function {} does not accept {} argument(s)",
        self.name, arg_cnt
      ),
    ))
  }

  /// Evaluates a scalar plugin function, applying PostgreSQL `STRICT` `NULL` propagation.
  pub fn eval_scalar(&self, arg_li: &[OwnedDatum], ctx: &mut dyn PluginHost) -> Result<OwnedDatum> {
    self.invoker().eval_scalar(arg_li, ctx)
  }

  /// Evaluates a set-returning plugin function into zero or more rows.
  pub fn eval_set(
    &self,
    arg_li: &[OwnedDatum],
    ctx: &mut dyn PluginHost,
  ) -> Result<Vec<Vec<OwnedDatum>>> {
    self.invoker().eval_set(arg_li, ctx)
  }
}

/// Borrowed, copyable view over one [`PluginFuncDef`] handler for hot-path invocation.
#[derive(Clone, Copy)]
pub struct PluginInvoker<'a> {
  name: &'a str,
  arg_ty_li: &'a [SqlType],
  variadic: bool,
  strict: bool,
  returns_set: bool,
  handler: &'a PluginFuncHandler,
}

impl fmt::Debug for PluginInvoker<'_> {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.debug_struct("PluginInvoker")
      .field("name", &self.name)
      .field("variadic", &self.variadic)
      .field("strict", &self.strict)
      .field("returns_set", &self.returns_set)
      .finish_non_exhaustive()
  }
}

impl PluginInvoker<'_> {
  /// Evaluates a scalar plugin function, rejecting set-returning handlers.
  pub fn eval_scalar(&self, arg_li: &[OwnedDatum], ctx: &mut dyn PluginHost) -> Result<OwnedDatum> {
    self.check_arity(arg_li.len())?;
    if self.returns_set {
      return Err(plugin_err(
        SQLSTATE_FEATURE_NOT_SUPPORTED,
        format!(
          "set-returning function \"{}\" cannot be evaluated in scalar context",
          self.name
        ),
      ));
    }
    if self.strict && arg_li.iter().any(OwnedDatum::is_null) {
      return Ok(OwnedDatum::Null);
    }
    match self.handler {
      PluginFuncHandler::Scalar(func) => func(arg_li, ctx),
      PluginFuncHandler::ScalarPtr(func) => func(arg_li, ctx),
      _ => Err(plugin_err(
        SQLSTATE_FEATURE_NOT_SUPPORTED,
        "plugin handler variant is not a scalar function",
      )),
    }
  }

  /// Evaluates a set-returning plugin function into zero or more rows.
  pub fn eval_set(
    &self,
    arg_li: &[OwnedDatum],
    ctx: &mut dyn PluginHost,
  ) -> Result<Vec<Vec<OwnedDatum>>> {
    self.check_arity(arg_li.len())?;
    if self.strict && arg_li.iter().any(OwnedDatum::is_null) {
      return Ok(Vec::new());
    }
    match self.handler {
      PluginFuncHandler::SetReturning(func) => func(arg_li, ctx),
      PluginFuncHandler::SetReturningPtr(func) => func(arg_li, ctx),
      PluginFuncHandler::Scalar(func) => Ok(vec![vec![func(arg_li, ctx)?]]),
      PluginFuncHandler::ScalarPtr(func) => Ok(vec![vec![func(arg_li, ctx)?]]),
    }
  }

  fn check_arity(&self, arg_cnt: usize) -> Result<()> {
    let fixed = self.arg_ty_li.len();
    if arg_cnt == fixed || (self.variadic && arg_cnt >= fixed) {
      return Ok(());
    }
    Err(plugin_err(
      SQLSTATE_UNDEFINED_FUNCTION,
      format!(
        "function {} does not accept {} argument(s)",
        self.name, arg_cnt
      ),
    ))
  }
}

/// Normalizes a SQL function name to its canonical lower-case map key.
#[inline]
pub(crate) fn func_key(name: &str) -> Cow<'_, str> {
  ascii_lower(name.trim())
}
