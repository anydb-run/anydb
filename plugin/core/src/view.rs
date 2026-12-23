//! Direct `anydb_spi_plugin::{PluginCatalogView, PluginRegistryView}` implementations.

use anydb_spi_plugin::{
  PluginCatalogView, PluginFuncDef as SpiPluginFuncDef, PluginManifest, PluginOpDef,
  PluginRegistryView, PluginResult, PluginScope, PluginTypeDef,
};
use anydb_spi_type::SqlType;

use crate::registry::PluginRegistry;

impl PluginCatalogView for PluginRegistry {
  fn manifest(&self, name: &str) -> Option<PluginManifest> {
    self.builtin_manifest(name)
  }

  fn resolve_func(&self, name: &str, arg_cnt: usize) -> Option<SpiPluginFuncDef> {
    PluginRegistry::resolve_func(self, name, arg_cnt).map(|def| def.to_spi_def())
  }

  fn func_returns_set(&self, name: &str, arg_cnt: usize) -> bool {
    PluginRegistry::resolve_func(self, name, arg_cnt).is_some_and(|def| def.returns_set())
  }

  fn resolve_func_typed(&self, name: &str, arg_ty_li: &[SqlType]) -> Option<SpiPluginFuncDef> {
    PluginRegistry::resolve_func_typed(self, name, arg_ty_li).map(|def| def.to_spi_def())
  }

  fn resolve_op(
    &self,
    symbol: &str,
    left_ty: Option<SqlType>,
    right_ty: SqlType,
  ) -> Option<PluginOpDef> {
    PluginRegistry::resolve_op(self, symbol, left_ty, right_ty).cloned()
  }

  fn resolve_type(&self, name: &str) -> Option<PluginTypeDef> {
    PluginRegistry::resolve_type(self, name).cloned()
  }

  fn get_guc(&self, name: &str) -> Option<Box<str>> {
    PluginRegistry::get_guc(self, name).map(Box::from)
  }
}

impl PluginRegistryView for PluginRegistry {
  fn set_guc(&mut self, name: &str, value: &str) -> PluginResult<()> {
    PluginRegistry::set_guc(self, name, value);
    Ok(())
  }

  fn active_scope(&self) -> PluginScope {
    PluginRegistry::active_scope(self)
  }
}
