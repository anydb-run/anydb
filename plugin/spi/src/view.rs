//! Read-only catalog and per-query registry views over `PluginRegistry`.
//!
//! The SQL-facing traits live in `engine/spi`; this module connects them to
//! the concrete registry while keeping install, drop and undo state private to
//! the plugin layer.

use anydb_base::SqlType;
use anydb_engine_spi::{
  PluginCatalogView, PluginFuncDef, PluginRegistryView, PluginScope, PluginTypeDef,
};

use crate::PluginRegistry;

impl PluginCatalogView for PluginRegistry {
  fn resolve_func(&self, name: &str, arg_cnt: usize) -> Option<PluginFuncDef> {
    PluginRegistry::resolve_func(self, name, arg_cnt).cloned()
  }

  fn func_returns_set(&self, name: &str, arg_cnt: usize) -> bool {
    PluginRegistry::resolve_func(self, name, arg_cnt).is_some_and(PluginFuncDef::returns_set)
  }

  fn resolve_func_typed(&self, name: &str, arg_ty_li: &[SqlType]) -> Option<PluginFuncDef> {
    PluginRegistry::resolve_func_typed(self, name, arg_ty_li).cloned()
  }

  fn resolve_type(&self, name: &str) -> Option<PluginTypeDef> {
    PluginRegistry::resolve_type(self, name).cloned()
  }

  fn get_guc(&self, name: &str) -> Option<String> {
    PluginRegistry::get_guc(self, name).map(str::to_owned)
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
