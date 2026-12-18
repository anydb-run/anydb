//! Shared in-memory plugin registry view for executor tests.

use anydb_base::SqlType;
use anydb_engine_spi::{
  PluginCatalogView, PluginFuncDef, PluginRegistryView, PluginScope, PluginTypeDef,
};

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
  fn resolve_func(&self, name: &str, arg_cnt: usize) -> Option<PluginFuncDef> {
    self.find_func(name, arg_cnt).cloned()
  }

  fn func_returns_set(&self, name: &str, arg_cnt: usize) -> bool {
    self
      .find_func(name, arg_cnt)
      .is_some_and(PluginFuncDef::returns_set)
  }

  fn resolve_func_typed(&self, name: &str, arg_ty_li: &[SqlType]) -> Option<PluginFuncDef> {
    self
      .func_li
      .iter()
      .find(|func| func.name.as_ref() == name && func.arg_ty_li.as_ref() == arg_ty_li)
      .cloned()
  }

  fn resolve_type(&self, _name: &str) -> Option<PluginTypeDef> {
    None
  }

  fn get_guc(&self, _name: &str) -> Option<String> {
    None
  }
}

impl PluginRegistryView for TestPluginRegistry {
  fn set_guc(&mut self, _name: &str, _value: &str) {}

  fn active_scope(&self) -> PluginScope {
    self.scope
  }
}
