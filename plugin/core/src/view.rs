//! Direct `anydb_spi_plugin::{PluginCatalogView, PluginRegistryView}` implementations.

use anydb_spi_plugin::{
  PluginCatalogView, PluginFuncDef as SpiPluginFuncDef, PluginManifest, PluginOpDef,
  PluginRegistryView, PluginScope, PluginTypeDef,
};
use anydb_spi_type::SqlType;

use crate::registry::PluginRegistry;

impl PluginCatalogView for PluginRegistry {
  fn manifest(&self, name: &str) -> Option<&PluginManifest> {
    self
      .builtin_catalog()
      .get(name)
      .map(|entry| &entry.manifest)
  }

  fn resolve_func(&self, name: &str, arg_cnt: usize) -> Option<&SpiPluginFuncDef> {
    PluginRegistry::resolve_func(self, name, arg_cnt).map(|def| &def.meta)
  }

  fn resolve_func_typed(&self, name: &str, arg_ty_li: &[SqlType]) -> Option<&SpiPluginFuncDef> {
    PluginRegistry::resolve_func_typed(self, name, arg_ty_li).map(|def| &def.meta)
  }

  fn resolve_op(
    &self,
    symbol: &str,
    left_ty: Option<SqlType>,
    right_ty: SqlType,
  ) -> Option<&PluginOpDef> {
    PluginRegistry::resolve_op(self, symbol, left_ty, right_ty)
  }

  fn resolve_type(&self, name: &str) -> Option<&PluginTypeDef> {
    PluginRegistry::resolve_type(self, name)
  }

  fn get_guc(&self, name: &str) -> Option<&str> {
    PluginRegistry::get_guc(self, name)
  }
}

impl PluginRegistryView for PluginRegistry {
  fn set_guc(&mut self, name: &str, value: &str) {
    PluginRegistry::set_guc(self, name, value);
  }

  fn active_scope(&self) -> PluginScope {
    PluginRegistry::active_scope(self)
  }
}
