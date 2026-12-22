//! Configurable mock `PgPlugin` and `PluginFactory` doubles.

use std::cell::Cell;

use anydb_spi_plugin::{
  PgPlugin, PluginErr, PluginFactory, PluginFuncDef, PluginGucDef, PluginHost, PluginIndexAmDef,
  PluginManifest, PluginOpDef, PluginResult, PluginTypeDef,
};
use anydb_spi_type::OwnedDatum;
use hio_sync::AbortToken;
use ihash::{HashMap, HashMapExt};

/// Scalar mock function pointer invoked by [`MockPlugin`].
pub type MockScalarFn = fn(&[OwnedDatum], AbortToken) -> PluginResult<OwnedDatum>;

/// Set-returning mock function pointer invoked by [`MockPlugin`].
pub type MockSetFn = fn(&[OwnedDatum], AbortToken) -> PluginResult<Vec<Vec<OwnedDatum>>>;

/// Deterministic in-memory [`PgPlugin`] double.
pub struct MockPlugin {
  manifest: PluginManifest,
  func_li: Vec<PluginFuncDef>,
  op_li: Vec<PluginOpDef>,
  type_li: Vec<PluginTypeDef>,
  guc_li: Vec<PluginGucDef>,
  index_am_li: Vec<PluginIndexAmDef>,
  scalar_map: HashMap<Box<str>, MockScalarFn>,
  set_map: HashMap<Box<str>, MockSetFn>,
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
      op_li: Vec::new(),
      type_li: Vec::new(),
      guc_li: Vec::new(),
      index_am_li: Vec::new(),
      scalar_map: HashMap::new(),
      set_map: HashMap::new(),
      install_cnt: 0,
      drop_cnt: 0,
      call_cnt: Cell::new(0),
    }
  }

  /// Registers a scalar function descriptor and handler.
  #[must_use]
  pub fn with_scalar(mut self, def: PluginFuncDef, handler: MockScalarFn) -> Self {
    let key = def.name.to_ascii_lowercase().into_boxed_str();
    self.func_li.push(def);
    self.scalar_map.insert(key, handler);
    self
  }

  /// Registers a set-returning function descriptor and handler.
  #[must_use]
  pub fn with_set(mut self, def: PluginFuncDef, handler: MockSetFn) -> Self {
    let key = def.name.to_ascii_lowercase().into_boxed_str();
    self.func_li.push(def);
    self.set_map.insert(key, handler);
    self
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

  fn find_func(&self, name: &str, arg_cnt: usize) -> Option<&PluginFuncDef> {
    let lower = name.to_ascii_lowercase();
    self.func_li.iter().find(|def| {
      def.name.eq_ignore_ascii_case(&lower)
        && (arg_cnt == def.arg_ty_li.len() || (def.variadic && arg_cnt >= def.arg_ty_li.len()))
    })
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

  async fn on_install<H: PluginHost>(&mut self, host: &mut H) -> PluginResult<()> {
    if host.abort_token().is_aborted() {
      return Err(PluginErr::Aborted);
    }
    self.install_cnt += 1;
    for guc in &self.guc_li {
      host.set_guc(guc.name.as_ref(), guc.default_val.as_ref())?;
    }
    Ok(())
  }

  async fn on_drop<H: PluginHost>(&mut self, host: &mut H) -> PluginResult<()> {
    if host.abort_token().is_aborted() {
      return Err(PluginErr::Aborted);
    }
    self.drop_cnt += 1;
    Ok(())
  }

  async fn invoke_scalar<H: PluginHost>(
    &self,
    name: &str,
    arg_li: &[OwnedDatum],
    host: &mut H,
  ) -> PluginResult<OwnedDatum> {
    let token = host.abort_token();
    if token.is_aborted() {
      return Err(PluginErr::Aborted);
    }
    let key = name.to_ascii_lowercase();
    let Some(handler) = self.scalar_map.get(key.as_str()).copied() else {
      return Err(PluginErr::NotFound(name.into()));
    };
    let Some(def) = self.find_func(name, arg_li.len()) else {
      let expected = self
        .func_li
        .iter()
        .find(|def| def.name.eq_ignore_ascii_case(&key))
        .map_or(0, |def| def.arg_ty_li.len());
      return Err(PluginErr::arity_mismatch(expected, arg_li.len()));
    };
    self.call_cnt.set(self.call_cnt.get() + 1);
    if def.strict && arg_li.iter().any(OwnedDatum::is_null) {
      return Ok(OwnedDatum::Null);
    }
    handler(arg_li, token)
  }

  async fn invoke_set<H: PluginHost>(
    &self,
    name: &str,
    arg_li: &[OwnedDatum],
    host: &mut H,
  ) -> PluginResult<Vec<Vec<OwnedDatum>>> {
    let token = host.abort_token();
    if token.is_aborted() {
      return Err(PluginErr::Aborted);
    }
    let key = name.to_ascii_lowercase();
    let Some(handler) = self.set_map.get(key.as_str()).copied() else {
      return Err(PluginErr::NotFound(name.into()));
    };
    let Some(def) = self.find_func(name, arg_li.len()) else {
      let expected = self
        .func_li
        .iter()
        .find(|def| def.name.eq_ignore_ascii_case(&key))
        .map_or(0, |def| def.arg_ty_li.len());
      return Err(PluginErr::arity_mismatch(expected, arg_li.len()));
    };
    self.call_cnt.set(self.call_cnt.get() + 1);
    if def.strict && arg_li.iter().any(OwnedDatum::is_null) {
      return Ok(Vec::new());
    }
    handler(arg_li, token)
  }
}

/// Deterministic factory constructing [`MockPlugin`] instances on a worker core.
pub struct MockPluginFactory {
  name: Box<str>,
  builder: fn() -> PluginResult<MockPlugin>,
}

impl MockPluginFactory {
  /// Builds a factory from a canonical plugin name and constructor pointer.
  #[must_use]
  pub fn new(name: impl Into<Box<str>>, builder: fn() -> PluginResult<MockPlugin>) -> Self {
    Self {
      name: name.into(),
      builder,
    }
  }
}

impl PluginFactory for MockPluginFactory {
  type Plugin = MockPlugin;

  fn name(&self) -> &str {
    &self.name
  }

  fn create(&self) -> PluginResult<Self::Plugin> {
    (self.builder)()
  }
}
