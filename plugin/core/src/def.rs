//! Sync executable plugin function definitions and name normalization helpers.

use core::{
  fmt,
  ops::{Deref, DerefMut},
};
use std::{borrow::Cow, cell::RefCell, rc::Rc};

use anydb_spi_plugin::{
  PluginFuncDef as SpiPluginFuncDef, PluginHost, PluginOutCol, PluginResult, PluginScalarDispatch,
  PluginSetBuf, PluginVolatility, ScalarPluginFnPtr, ScalarTaggedFnPtr,
};
use anydb_spi_type::{Datum, OwnedDatum, SqlType};

use crate::{
  datum::plugin_err, name::NameFold, scope::ErasedPlugin, sqlstate::SQLSTATE_UNDEFINED_FUNCTION,
};

/// Synchronous scalar plugin handler closure accepting borrowed [`Datum`] views.
pub type ScalarPluginFn = Rc<dyn Fn(&[Datum<'_>], &mut dyn PluginHost) -> PluginResult<OwnedDatum>>;

/// Synchronous set-returning plugin handler closure appending rows into a flat [`PluginSetBuf`].
pub type SetPluginFn =
  Rc<dyn Fn(&[Datum<'_>], &mut dyn PluginHost, &mut PluginSetBuf) -> PluginResult<()>>;

/// Synchronous set-returning plugin function pointer appending rows into a flat [`PluginSetBuf`].
pub type SetPluginFnPtr =
  fn(&[Datum<'_>], &mut dyn PluginHost, &mut PluginSetBuf) -> PluginResult<()>;

/// Callable implementation of a plugin SQL function.
pub enum PluginFuncHandler {
  /// Scalar function returning one datum per invocation.
  Scalar(ScalarPluginFn),
  /// Zero-allocation static scalar function pointer.
  ScalarPtr(ScalarPluginFnPtr),
  /// Zero-allocation static scalar function pointer with inline `Copy` `u64` tag.
  ScalarTagged(ScalarTaggedFnPtr, u64),
  /// Set-returning function producing zero or more rows into [`PluginSetBuf`].
  SetReturning(SetPluginFn),
  /// Zero-allocation static set-returning function pointer.
  SetReturningPtr(SetPluginFnPtr),
}

impl Clone for PluginFuncHandler {
  #[inline]
  fn clone(&self) -> Self {
    match self {
      Self::Scalar(func) => Self::Scalar(Rc::clone(func)),
      Self::ScalarPtr(ptr) => Self::ScalarPtr(*ptr),
      Self::ScalarTagged(ptr, tag) => Self::ScalarTagged(*ptr, *tag),
      Self::SetReturning(func) => Self::SetReturning(Rc::clone(func)),
      Self::SetReturningPtr(ptr) => Self::SetReturningPtr(*ptr),
    }
  }
}

impl fmt::Debug for PluginFuncHandler {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      Self::Scalar(_) => f.write_str("PluginFuncHandler::Scalar(..)"),
      Self::ScalarPtr(_) => f.write_str("PluginFuncHandler::ScalarPtr(..)"),
      Self::ScalarTagged(_, tag) => f
        .debug_tuple("PluginFuncHandler::ScalarTagged")
        .field(tag)
        .finish(),
      Self::SetReturning(_) => f.write_str("PluginFuncHandler::SetReturning(..)"),
      Self::SetReturningPtr(_) => f.write_str("PluginFuncHandler::SetReturningPtr(..)"),
    }
  }
}

impl PluginFuncHandler {
  /// Whether this handler yields a set of rows rather than a single datum.
  #[inline]
  #[must_use]
  pub const fn returns_set(&self) -> bool {
    matches!(self, Self::SetReturning(_) | Self::SetReturningPtr(_))
  }

  /// Invokes a scalar function handler.
  pub fn call_scalar(
    &self,
    name: &str,
    arg_li: &[Datum<'_>],
    host: &mut dyn PluginHost,
  ) -> PluginResult<OwnedDatum> {
    match self {
      Self::Scalar(func) => func(arg_li, host),
      Self::ScalarPtr(func) => func(arg_li, host),
      Self::ScalarTagged(func, tag) => func(*tag, arg_li, host),
      Self::SetReturning(_) | Self::SetReturningPtr(_) => Err(plugin_err(
        SQLSTATE_UNDEFINED_FUNCTION,
        format!("function {name} is set-returning and cannot be called as scalar"),
      )),
    }
  }

  /// Invokes a set-returning function handler, appending materialized rows into `out`.
  pub fn call_set(
    &self,
    name: &str,
    arg_li: &[Datum<'_>],
    host: &mut dyn PluginHost,
    out: &mut PluginSetBuf,
  ) -> PluginResult<()> {
    match self {
      Self::SetReturning(func) => func(arg_li, host, out),
      Self::SetReturningPtr(func) => func(arg_li, host, out),
      Self::Scalar(_) | Self::ScalarPtr(_) | Self::ScalarTagged(..) => Err(plugin_err(
        SQLSTATE_UNDEFINED_FUNCTION,
        format!("function {name} is scalar and cannot be called in set context"),
      )),
    }
  }
}

/// Complete SQL function definition registered by an extension, including its sync handler.
pub struct PluginFuncDef {
  /// Declarative SPI descriptor shared with catalog lookups without cloning.
  pub meta: SpiPluginFuncDef,
  /// Sync executable handler.
  pub handler: PluginFuncHandler,
}

impl Clone for PluginFuncDef {
  #[inline]
  fn clone(&self) -> Self {
    Self {
      meta: self.meta.clone(),
      handler: self.handler.clone(),
    }
  }
}

impl fmt::Debug for PluginFuncDef {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.debug_struct("PluginFuncDef")
      .field("meta", &self.meta)
      .field("handler", &self.handler)
      .finish()
  }
}

impl Deref for PluginFuncDef {
  type Target = SpiPluginFuncDef;

  #[inline]
  fn deref(&self) -> &Self::Target {
    &self.meta
  }
}

impl DerefMut for PluginFuncDef {
  #[inline]
  fn deref_mut(&mut self) -> &mut Self::Target {
    &mut self.meta
  }
}

impl PluginFuncDef {
  /// Wraps a declarative [`SpiPluginFuncDef`] and executable handler.
  #[inline]
  #[must_use]
  pub fn new(mut meta: SpiPluginFuncDef, handler: PluginFuncHandler) -> Self {
    meta.returns_set = matches!(
      handler,
      PluginFuncHandler::SetReturning(_) | PluginFuncHandler::SetReturningPtr(_)
    );
    Self { meta, handler }
  }

  /// Constructs a static scalar function definition without heap allocation.
  #[must_use]
  pub const fn static_scalar(
    name: &'static str,
    arg_ty_li: &'static [SqlType],
    ret_ty: SqlType,
    handler: ScalarPluginFnPtr,
  ) -> Self {
    Self {
      meta: SpiPluginFuncDef::static_scalar(name, arg_ty_li, ret_ty)
        .with_volatility(PluginVolatility::Immutable),
      handler: PluginFuncHandler::ScalarPtr(handler),
    }
  }

  /// Constructs a static single-column set-returning function definition without heap allocation.
  #[must_use]
  pub const fn static_set(
    name: &'static str,
    arg_ty_li: &'static [SqlType],
    ret_ty: SqlType,
    handler: SetPluginFnPtr,
  ) -> Self {
    Self::static_set_cols(name, arg_ty_li, ret_ty, &[], handler)
  }

  /// Constructs a static multi-column set-returning function definition without heap allocation.
  #[must_use]
  pub const fn static_set_cols(
    name: &'static str,
    arg_ty_li: &'static [SqlType],
    ret_ty: SqlType,
    out_col_li: &'static [PluginOutCol],
    handler: SetPluginFnPtr,
  ) -> Self {
    Self {
      meta: SpiPluginFuncDef::static_set(name, arg_ty_li, ret_ty, out_col_li)
        .with_volatility(PluginVolatility::Volatile),
      handler: PluginFuncHandler::SetReturningPtr(handler),
    }
  }

  /// Constructs an owned scalar function definition from a closure handler.
  #[must_use]
  pub fn scalar(
    name: impl Into<String>,
    arg_ty_li: Vec<SqlType>,
    ret_ty: SqlType,
    handler: ScalarPluginFn,
  ) -> Self {
    Self {
      meta: SpiPluginFuncDef {
        name: Cow::Owned(ascii_lower(&name.into()).into_owned()),
        arg_ty_li: Cow::Owned(arg_ty_li),
        ret_ty,
        out_col_li: Cow::Borrowed(&[]),
        variadic: false,
        strict: true,
        volatility: PluginVolatility::Immutable,
        returns_set: false,
      },
      handler: PluginFuncHandler::Scalar(handler),
    }
  }

  /// Constructs an owned set-returning function definition from a closure handler.
  #[must_use]
  pub fn set(
    name: impl Into<String>,
    arg_ty_li: Vec<SqlType>,
    ret_ty: SqlType,
    out_col_li: Vec<PluginOutCol>,
    handler: SetPluginFn,
  ) -> Self {
    Self {
      meta: SpiPluginFuncDef {
        name: Cow::Owned(ascii_lower(&name.into()).into_owned()),
        arg_ty_li: Cow::Owned(arg_ty_li),
        ret_ty,
        out_col_li: Cow::Owned(out_col_li),
        variadic: false,
        strict: true,
        volatility: PluginVolatility::Volatile,
        returns_set: true,
      },
      handler: PluginFuncHandler::SetReturning(handler),
    }
  }

  /// Builds an executable function definition dispatching into static pointers when
  /// supplied, falling back to `plugin` only when no static entry point exists.
  #[must_use]
  pub fn from_spi_plugin(
    spi: &SpiPluginFuncDef,
    scalar_dispatch: Option<PluginScalarDispatch>,
    plugin: &Rc<RefCell<dyn ErasedPlugin>>,
  ) -> Self {
    let name = match &spi.name {
      Cow::Borrowed(raw) if !raw.bytes().any(|b| b.is_ascii_uppercase()) => Cow::Borrowed(*raw),
      other => Cow::Owned(ascii_lower(other.as_ref()).into_owned()),
    };
    let handler = if spi.returns_set {
      let plugin = Rc::clone(plugin);
      let dispatch_name = name.clone().into_owned();
      PluginFuncHandler::SetReturning(Rc::new(move |arg_li, host, out| {
        plugin
          .borrow()
          .invoke_set(&dispatch_name, arg_li, host, out)
      }))
    } else if let Some(dispatch) = scalar_dispatch {
      match dispatch {
        PluginScalarDispatch::Ptr(ptr) => PluginFuncHandler::ScalarPtr(ptr),
        PluginScalarDispatch::Tagged(ptr, tag) => PluginFuncHandler::ScalarTagged(ptr, tag),
      }
    } else {
      let plugin = Rc::clone(plugin);
      let dispatch_name = name.clone().into_owned();
      PluginFuncHandler::Scalar(Rc::new(move |arg_li, host| {
        plugin.borrow().invoke_scalar(&dispatch_name, arg_li, host)
      }))
    };
    let mut meta = spi.clone();
    meta.name = name;
    meta.returns_set = matches!(
      handler,
      PluginFuncHandler::SetReturning(_) | PluginFuncHandler::SetReturningPtr(_)
    );
    Self { meta, handler }
  }

  /// Sets `strict` (`RETURNS NULL ON NULL INPUT`) semantics.
  #[must_use]
  pub const fn with_strict(mut self, strict: bool) -> Self {
    self.meta.strict = strict;
    self
  }

  /// Sets function volatility.
  #[must_use]
  pub const fn with_volatility(mut self, volatility: PluginVolatility) -> Self {
    self.meta.volatility = volatility;
    self
  }

  /// Sets `VARIADIC` argument handling.
  #[must_use]
  pub const fn with_variadic(mut self, variadic: bool) -> Self {
    self.meta.variadic = variadic;
    self
  }

  /// Sets output columns for a set-returning function.
  #[must_use]
  pub fn with_out_col_li(mut self, out_col_li: Vec<PluginOutCol>) -> Self {
    self.meta.out_col_li = Cow::Owned(out_col_li);
    self
  }

  /// Whether this function returns a set of rows.
  #[inline]
  #[must_use]
  pub const fn returns_set(&self) -> bool {
    matches!(
      self.handler,
      PluginFuncHandler::SetReturning(_) | PluginFuncHandler::SetReturningPtr(_)
    )
  }

  /// Checks whether `arg_cnt` satisfies this signature's arity.
  pub fn check_arity(&self, arg_cnt: usize) -> PluginResult<()> {
    let fixed = self.meta.arg_ty_li.len();
    if arg_cnt == fixed || (self.meta.variadic && arg_cnt > fixed) {
      Ok(())
    } else {
      Err(plugin_err(
        SQLSTATE_UNDEFINED_FUNCTION,
        format!(
          "function {} does not accept {arg_cnt} arguments",
          self.meta.name
        ),
      ))
    }
  }

  /// Invokes this function in scalar context over borrowed [`Datum`] views, honouring `STRICT`.
  pub fn invoke_scalar(
    &self,
    arg_li: &[Datum<'_>],
    host: &mut dyn PluginHost,
  ) -> PluginResult<OwnedDatum> {
    self.check_arity(arg_li.len())?;
    if self.meta.strict && arg_li.iter().any(|datum| datum.is_null()) {
      return Ok(OwnedDatum::Null);
    }
    self.handler.call_scalar(&self.meta.name, arg_li, host)
  }

  /// Invokes this function in set-returning context into `out`, honouring `STRICT`.
  pub fn invoke_set(
    &self,
    arg_li: &[Datum<'_>],
    host: &mut dyn PluginHost,
    out: &mut PluginSetBuf,
  ) -> PluginResult<()> {
    out.clear();
    self.check_arity(arg_li.len())?;
    if self.meta.strict && arg_li.iter().any(|d| d.is_null()) {
      return Ok(());
    }
    self.handler.call_set(&self.meta.name, arg_li, host, out)
  }

  /// Borrowing convenience wrapper over [`Self::invoke_scalar`] for owned argument slices.
  #[inline]
  pub fn eval_scalar(
    &self,
    arg_li: &[OwnedDatum],
    host: &mut dyn PluginHost,
  ) -> PluginResult<OwnedDatum> {
    let mut stack = [Datum::Null; 8];
    if arg_li.len() <= stack.len() {
      for (dst, src) in stack.iter_mut().zip(arg_li.iter()) {
        *dst = src.as_datum();
      }
      self.invoke_scalar(&stack[..arg_li.len()], host)
    } else {
      let borrowed: Vec<Datum<'_>> = arg_li.iter().map(OwnedDatum::as_datum).collect();
      self.invoke_scalar(&borrowed, host)
    }
  }

  /// Borrowing convenience wrapper over [`Self::invoke_set`] for owned argument slices.
  #[inline]
  pub fn eval_set(
    &self,
    arg_li: &[OwnedDatum],
    host: &mut dyn PluginHost,
    out: &mut PluginSetBuf,
  ) -> PluginResult<()> {
    let mut stack = [Datum::Null; 8];
    if arg_li.len() <= stack.len() {
      for (dst, src) in stack.iter_mut().zip(arg_li.iter()) {
        *dst = src.as_datum();
      }
      self.invoke_set(&stack[..arg_li.len()], host, out)
    } else {
      let borrowed: Vec<Datum<'_>> = arg_li.iter().map(OwnedDatum::as_datum).collect();
      self.invoke_set(&borrowed, host, out)
    }
  }

  /// Projects this executable definition into pure metadata for `anydb_spi_plugin`.
  #[must_use]
  pub fn to_spi_def(&self) -> SpiPluginFuncDef {
    let mut spi = self.meta.clone();
    spi.returns_set = self.returns_set();
    spi
  }
}

impl From<&PluginFuncDef> for SpiPluginFuncDef {
  fn from(def: &PluginFuncDef) -> Self {
    def.to_spi_def()
  }
}

impl From<PluginFuncDef> for SpiPluginFuncDef {
  fn from(def: PluginFuncDef) -> Self {
    def.to_spi_def()
  }
}

/// Lowercases an ASCII identifier, borrowing already-normalized strings without allocation.
#[inline]
#[must_use]
pub fn ascii_lower(name: &str) -> Cow<'_, str> {
  if name.bytes().any(|byte| byte.is_ascii_uppercase()) {
    Cow::Owned(name.to_ascii_lowercase())
  } else {
    Cow::Borrowed(name)
  }
}

/// Normalizes an extension name to canonical lowercase and PostgreSQL aliases.
#[inline]
#[must_use]
pub fn normalize_ext_name(name: &str) -> String {
  NameFold::canonical(name).as_str().to_owned()
}
