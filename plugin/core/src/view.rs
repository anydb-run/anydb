//! Direct `anydb_spi_plugin::{PluginCatalogView, PluginRegistryView}` implementations.

use anydb_spi_plugin::{
  PluginCatalogView, PluginFuncDef as SpiPluginFuncDef, PluginManifest, PluginOpDef,
  PluginRegistryView, PluginScope, PluginTypeDef,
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

  fn with_manifest<R>(&self, name: &str, f: impl FnOnce(&PluginManifest) -> R) -> Option<R> {
    self
      .builtin_catalog()
      .get(name)
      .map(|entry| f(&entry.manifest))
  }

  fn with_func<R>(
    &self,
    name: &str,
    arg_cnt: usize,
    f: impl FnOnce(&SpiPluginFuncDef) -> R,
  ) -> Option<R> {
    PluginRegistry::resolve_func(self, name, arg_cnt).map(|def| f(&def.meta))
  }

  fn with_func_typed<R>(
    &self,
    name: &str,
    arg_ty_li: &[SqlType],
    f: impl FnOnce(&SpiPluginFuncDef) -> R,
  ) -> Option<R> {
    PluginRegistry::resolve_func_typed(self, name, arg_ty_li).map(|def| f(&def.meta))
  }

  fn with_op<R>(
    &self,
    symbol: &str,
    left_ty: Option<SqlType>,
    right_ty: SqlType,
    f: impl FnOnce(&PluginOpDef) -> R,
  ) -> Option<R> {
    PluginRegistry::resolve_op(self, symbol, left_ty, right_ty).map(f)
  }

  fn with_type<R>(&self, name: &str, f: impl FnOnce(&PluginTypeDef) -> R) -> Option<R> {
    PluginRegistry::resolve_type(self, name).map(f)
  }

  fn with_guc<R>(&self, name: &str, f: impl FnOnce(&str) -> R) -> Option<R> {
    PluginRegistry::get_guc(self, name).map(f)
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
