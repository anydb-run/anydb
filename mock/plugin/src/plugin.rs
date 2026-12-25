//! Configurable mock `PgPlugin` double.

use std::cell::Cell;

use anydb_spi_plugin::{
  PgPlugin, PluginErr, PluginFuncDef, PluginGucDef, PluginHost, PluginIndexAmDef, PluginManifest,
  PluginOpDef, PluginResult, PluginTypeDef,
};
use anydb_spi_type::{Datum, OwnedDatum};
use hio_sync::AbortToken;

/// Scalar mock function pointer invoked by [`MockPlugin`].
pub type MockScalarFn = fn(&[Datum<'_>], AbortToken) -> PluginResult<OwnedDatum>;

/// Set-returning mock function pointer invoked by [`MockPlugin`].
pub type MockSetFn = fn(&[OwnedDatum], AbortToken) -> PluginResult<Vec<Vec<OwnedDatum>>>;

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
        && existing.arg_ty_li.len() == def.arg_ty_li.len()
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

  fn resolve_handler(
    &self,
    name: &str,
    arg_cnt: usize,
    want_scalar: bool,
  ) -> PluginResult<(&PluginFuncDef, FuncHandler)> {
    let mut first_expected: Option<usize> = None;
    let mut variadic_match: Option<(&PluginFuncDef, FuncHandler)> = None;
    for (idx, def) in self.func_li.iter().enumerate() {
      let kind_ok = matches!(
        (want_scalar, self.handler_li[idx]),
        (true, FuncHandler::Scalar(_)) | (false, FuncHandler::Set(_))
      );
      if !kind_ok || !def.name.eq_ignore_ascii_case(name) {
        continue;
      }
      first_expected.get_or_insert(def.arg_ty_li.len());
      if arg_cnt == def.arg_ty_li.len() {
        return Ok((def, self.handler_li[idx]));
      }
      if def.variadic && arg_cnt >= def.arg_ty_li.len() && variadic_match.is_none() {
        variadic_match = Some((def, self.handler_li[idx]));
      }
    }
    if let Some(found) = variadic_match {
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

  fn on_install(&mut self, host: &mut dyn PluginHost) -> PluginResult<()> {
    if host.is_aborted() {
      return Err(PluginErr::Aborted);
    }
    self.install_cnt += 1;
    for guc in &self.guc_li {
      host.set_guc(guc.name.as_ref(), guc.default_val.as_ref());
    }
    Ok(())
  }

  fn on_drop(&mut self, host: &mut dyn PluginHost) -> PluginResult<()> {
    if host.is_aborted() {
      return Err(PluginErr::Aborted);
    }
    self.drop_cnt += 1;
    Ok(())
  }

  fn invoke_scalar(
    &self,
    name: &str,
    arg_li: &[Datum<'_>],
    host: &mut dyn PluginHost,
  ) -> PluginResult<OwnedDatum> {
    if host.is_aborted() {
      return Err(PluginErr::Aborted);
    }
    let token = host.abort_token();
    let (def, handler) = self.resolve_handler(name, arg_li.len(), true)?;
    let FuncHandler::Scalar(f) = handler else {
      return Err(PluginErr::NotFound(name.into()));
    };
    self.call_cnt.set(self.call_cnt.get() + 1);
    if def.strict && arg_li.iter().any(|datum| datum.is_null()) {
      return Ok(OwnedDatum::Null);
    }
    f(arg_li, token)
  }

  fn invoke_set(
    &self,
    name: &str,
    arg_li: &[OwnedDatum],
    host: &mut dyn PluginHost,
  ) -> PluginResult<Vec<Vec<OwnedDatum>>> {
    if host.is_aborted() {
      return Err(PluginErr::Aborted);
    }
    let token = host.abort_token();
    let (def, handler) = self.resolve_handler(name, arg_li.len(), false)?;
    let FuncHandler::Set(f) = handler else {
      return Err(PluginErr::NotFound(name.into()));
    };
    self.call_cnt.set(self.call_cnt.get() + 1);
    if def.strict && arg_li.iter().any(OwnedDatum::is_null) {
      return Ok(Vec::new());
    }
    f(arg_li, token)
  }
}
