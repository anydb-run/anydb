//! Configurable mock `PgPlugin` double.

use std::cell::Cell;

use anydb_spi_plugin::{
  PgPlugin, PluginErr, PluginFuncDef, PluginGucDef, PluginHost, PluginIndexAmDef, PluginManifest,
  PluginOpDef, PluginResult, PluginSetBuf, PluginTypeDef,
};
use anydb_spi_type::{Datum, OwnedDatum, SqlType};
use hio_sync::AbortToken;

/// Scalar mock function pointer invoked by [`MockPlugin`].
pub type MockScalarFn = fn(&[Datum<'_>], AbortToken) -> PluginResult<OwnedDatum>;

/// Set-returning mock function pointer invoked by [`MockPlugin`], appending rows into `out`.
pub type MockSetFn = fn(&[Datum<'_>], AbortToken, &mut PluginSetBuf) -> PluginResult<()>;

#[derive(Clone, Copy)]
enum FuncHandler {
  Scalar(MockScalarFn),
  Set(MockSetFn),
}

/// Deterministic in-memory [`PgPlugin`] double.
pub struct MockPlugin {
  manifest: PluginManifest,
  func_li: Vec<PluginFuncDef>,
  handler_li: Vec<FuncHandler>,
  op_li: Vec<PluginOpDef>,
  type_li: Vec<PluginTypeDef>,
  guc_li: Vec<PluginGucDef>,
  index_am_li: Vec<PluginIndexAmDef>,
  install_cnt: usize,
  drop_cnt: usize,
  call_cnt: Cell<usize>,
}

impl MockPlugin {
  /// Creates a mock plugin with the supplied manifest and no exported objects.
  #[must_use]
  pub fn new(manifest: PluginManifest) -> Self {
    Self {
      manifest,
      func_li: Vec::new(),
      handler_li: Vec::new(),
      op_li: Vec::new(),
      type_li: Vec::new(),
      guc_li: Vec::new(),
      index_am_li: Vec::new(),
      install_cnt: 0,
      drop_cnt: 0,
      call_cnt: Cell::new(0),
    }
  }

  fn push_func(mut self, def: PluginFuncDef, handler: FuncHandler) -> Self {
    if let Some(pos) = self.func_li.iter().enumerate().position(|(idx, existing)| {
      existing.name.eq_ignore_ascii_case(&def.name)
        && existing.arg_ty_li == def.arg_ty_li
        && existing.variadic == def.variadic
        && matches!(
          (self.handler_li[idx], handler),
          (FuncHandler::Scalar(_), FuncHandler::Scalar(_))
            | (FuncHandler::Set(_), FuncHandler::Set(_))
        )
    }) {
      self.func_li[pos] = def;
      self.handler_li[pos] = handler;
    } else {
      self.func_li.push(def);
      self.handler_li.push(handler);
    }
    self
  }

  /// Registers a scalar function descriptor and handler.
  #[must_use]
  pub fn with_scalar(self, def: PluginFuncDef, handler: MockScalarFn) -> Self {
    self.push_func(def, FuncHandler::Scalar(handler))
  }

  /// Registers a set-returning function descriptor and handler.
  #[must_use]
  pub fn with_set(self, def: PluginFuncDef, handler: MockSetFn) -> Self {
    self.push_func(def, FuncHandler::Set(handler))
  }

  /// Appends an operator descriptor.
  #[must_use]
  pub fn with_op(mut self, op: PluginOpDef) -> Self {
    self.op_li.push(op);
    self
  }

  /// Appends a custom SQL type descriptor.
  #[must_use]
  pub fn with_type(mut self, ty: PluginTypeDef) -> Self {
    self.type_li.push(ty);
    self
  }

  /// Appends a GUC descriptor.
  #[must_use]
  pub fn with_guc(mut self, guc: PluginGucDef) -> Self {
    self.guc_li.push(guc);
    self
  }

  /// Appends an index access method descriptor.
  #[must_use]
  pub fn with_index_am(mut self, index_am: PluginIndexAmDef) -> Self {
    self.index_am_li.push(index_am);
    self
  }

  /// Number of `on_install` lifecycle invocations observed.
  #[inline]
  #[must_use]
  pub const fn install_cnt(&self) -> usize {
    self.install_cnt
  }

  /// Number of `on_drop` lifecycle invocations observed.
  #[inline]
  #[must_use]
  pub const fn drop_cnt(&self) -> usize {
    self.drop_cnt
  }

  /// Number of scalar or set-returning function calls observed.
  #[inline]
  #[must_use]
  pub fn call_cnt(&self) -> usize {
    self.call_cnt.get()
  }

  fn resolve_scalar(
    &self,
    name: &str,
    arg_cnt: usize,
    arg_type: impl Fn(usize) -> Option<SqlType>,
  ) -> PluginResult<(&PluginFuncDef, MockScalarFn)> {
    self.resolve_matching(name, arg_cnt, arg_type, |handler| match handler {
      FuncHandler::Scalar(f) => Some(f),
      FuncHandler::Set(_) => None,
    })
  }

  fn resolve_set(
    &self,
    name: &str,
    arg_cnt: usize,
    arg_type: impl Fn(usize) -> Option<SqlType>,
  ) -> PluginResult<(&PluginFuncDef, MockSetFn)> {
    self.resolve_matching(name, arg_cnt, arg_type, |handler| match handler {
      FuncHandler::Set(f) => Some(f),
      FuncHandler::Scalar(_) => None,
    })
  }

  fn resolve_matching<F>(
    &self,
    name: &str,
    arg_cnt: usize,
    arg_type: impl Fn(usize) -> Option<SqlType>,
    extract: impl Fn(FuncHandler) -> Option<F>,
  ) -> PluginResult<(&PluginFuncDef, F)> {
    let mut first_expected: Option<usize> = None;
    let mut variadic_typed: Option<(&PluginFuncDef, F)> = None;
    let mut exact_arity: Option<(&PluginFuncDef, F)> = None;
    let mut variadic_arity: Option<(&PluginFuncDef, F)> = None;
    for (idx, def) in self.func_li.iter().enumerate() {
      let Some(handler) = extract(self.handler_li[idx]) else {
        continue;
      };
      if !def.name.eq_ignore_ascii_case(name) {
        continue;
      }
      first_expected.get_or_insert(def.arg_ty_li.len());
      let prefix_matches = def
        .arg_ty_li
        .iter()
        .enumerate()
        .all(|(i, &expected)| i < arg_cnt && arg_type(i).is_none_or(|actual| actual == expected));
      if arg_cnt == def.arg_ty_li.len() {
        if !def.variadic {
          if prefix_matches {
            return Ok((def, handler));
          }
          if exact_arity.is_none() {
            exact_arity = Some((def, handler));
          }
        } else if prefix_matches {
          if variadic_typed.is_none() {
            variadic_typed = Some((def, handler));
          }
        } else if variadic_arity.is_none() {
          variadic_arity = Some((def, handler));
        }
      } else if def.variadic && arg_cnt > def.arg_ty_li.len() {
        let tail_matches = def.arg_ty_li.last().is_some_and(|&tail_ty| {
          (def.arg_ty_li.len()..arg_cnt).all(|i| arg_type(i).is_none_or(|actual| actual == tail_ty))
        });
        if prefix_matches && tail_matches {
          if variadic_typed.is_none() {
            variadic_typed = Some((def, handler));
          }
        } else if variadic_arity.is_none() {
          variadic_arity = Some((def, handler));
        }
      }
    }
    if let Some(found) = variadic_typed.or(exact_arity).or(variadic_arity) {
      return Ok(found);
    }
    if let Some(expected) = first_expected {
      return Err(PluginErr::arity_mismatch(expected, arg_cnt));
    }
    Err(PluginErr::NotFound(name.into()))
  }
}

impl PgPlugin for MockPlugin {
  fn manifest(&self) -> &PluginManifest {
    &self.manifest
  }

  fn func_li(&self) -> &[PluginFuncDef] {
    &self.func_li
  }

  fn op_li(&self) -> &[PluginOpDef] {
    &self.op_li
  }

  fn type_li(&self) -> &[PluginTypeDef] {
    &self.type_li
  }

  fn guc_li(&self) -> &[PluginGucDef] {
    &self.guc_li
  }

  fn index_am_li(&self) -> &[PluginIndexAmDef] {
    &self.index_am_li
  }

  fn on_install<H: PluginHost + ?Sized>(&mut self, host: &mut H) -> PluginResult<()> {
    if host.is_aborted() {
      return Err(PluginErr::Aborted);
    }
    self.install_cnt += 1;
    for guc in &self.guc_li {
      host.set_guc(guc.name.as_ref(), guc.default_val.as_ref());
    }
    Ok(())
  }

  fn on_drop<H: PluginHost + ?Sized>(&mut self, host: &mut H) -> PluginResult<()> {
    if host.is_aborted() {
      return Err(PluginErr::Aborted);
    }
    self.drop_cnt += 1;
    Ok(())
  }

  fn invoke_scalar<H: PluginHost + ?Sized>(
    &self,
    name: &str,
    arg_li: &[Datum<'_>],
    host: &mut H,
  ) -> PluginResult<OwnedDatum> {
    if host.is_aborted() {
      return Err(PluginErr::Aborted);
    }
    let token = host.abort_token();
    let (def, f) = self.resolve_scalar(name, arg_li.len(), |idx| arg_li[idx].sql_type())?;
    self.call_cnt.set(self.call_cnt.get() + 1);
    if def.strict && arg_li.iter().any(|datum| datum.is_null()) {
      return Ok(OwnedDatum::Null);
    }
    f(arg_li, token)
  }

  fn invoke_set<H: PluginHost + ?Sized>(
    &self,
    name: &str,
    arg_li: &[Datum<'_>],
    host: &mut H,
    out: &mut PluginSetBuf,
  ) -> PluginResult<()> {
    out.clear();
    if host.is_aborted() {
      return Err(PluginErr::Aborted);
    }
    let token = host.abort_token();
    let (def, f) = self.resolve_set(name, arg_li.len(), |idx| arg_li[idx].sql_type())?;
    self.call_cnt.set(self.call_cnt.get() + 1);
    if def.strict && arg_li.iter().any(|d| d.is_null()) {
      return Ok(());
    }
    f(arg_li, token, out)
  }
}
