//! Shared in-memory plugin registry view for executor tests.

use anydb_spi_plugin::{
  PluginCatalogView, PluginFuncDef, PluginManifest, PluginOpDef, PluginRegistryView, PluginResult,
  PluginScope, PluginTypeDef,
};
use anydb_spi_type::SqlType;

/// In-memory registry view backed by a fixed function list and scope.
pub struct TestPluginRegistry {
  func_li: Vec<PluginFuncDef>,
  scope: PluginScope,
}

impl TestPluginRegistry {
  /// Builds a registry view over the provided function descriptors.
  #[must_use]
  pub fn new(func_li: Vec<PluginFuncDef>, scope: PluginScope) -> Self {
    Self { func_li, scope }
  }

  fn find_func(&self, name: &str, arg_cnt: usize) -> Option<&PluginFuncDef> {
    self.func_li.iter().find(|func| {
      func.name.as_ref() == name
        && (func.arg_ty_li.len() == arg_cnt || (func.variadic && arg_cnt >= func.arg_ty_li.len()))
    })
  }
}

impl PluginCatalogView for TestPluginRegistry {
  fn manifest(&self, _name: &str) -> Option<PluginManifest> {
    None
  }

  fn resolve_func(&self, name: &str, arg_cnt: usize) -> Option<PluginFuncDef> {
    self.find_func(name, arg_cnt).cloned()
  }

  fn func_returns_set(&self, name: &str, arg_cnt: usize) -> bool {
    self
      .find_func(name, arg_cnt)
      .is_some_and(|func| func.returns_set)
  }

  fn resolve_func_typed(&self, name: &str, arg_ty_li: &[SqlType]) -> Option<PluginFuncDef> {
    self
      .func_li
      .iter()
      .find(|func| func.name.as_ref() == name && func.arg_ty_li.as_ref() == arg_ty_li)
      .cloned()
  }

  fn resolve_op(
    &self,
    _symbol: &str,
    _left_ty: Option<SqlType>,
    _right_ty: SqlType,
  ) -> Option<PluginOpDef> {
    None
  }

  fn resolve_type(&self, _name: &str) -> Option<PluginTypeDef> {
    None
  }

  fn get_guc(&self, _name: &str) -> Option<Box<str>> {
    None
  }
}

impl PluginRegistryView for TestPluginRegistry {
  fn set_guc(&mut self, _name: &str, _value: &str) -> PluginResult<()> {
    Ok(())
  }

  fn active_scope(&self) -> PluginScope {
    self.scope
  }
}
