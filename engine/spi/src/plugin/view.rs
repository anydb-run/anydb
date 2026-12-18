//! Narrow read-only catalog and per-query registry views consumed by SQL.

use anydb_base::SqlType;

use super::{PluginFuncDef, PluginScope, PluginTypeDef};

/// Read-only extension catalog lookups used by SQL bind and execution.
///
/// Implementations return owned descriptors so the view stays independent of
/// the concrete registry type, its borrow discipline and its scope map.
pub trait PluginCatalogView {
  /// Resolves one function overload by name and arity.
  fn resolve_func(&self, name: &str, arg_cnt: usize) -> Option<PluginFuncDef>;

  /// Reports whether the overload resolved by name and arity returns a set.
  ///
  /// Hot paths that only dispatch on the set-returning flag use this narrow
  /// query instead of cloning the full descriptor.
  fn func_returns_set(&self, name: &str, arg_cnt: usize) -> bool;

  /// Resolves one typed function overload by exact argument types.
  fn resolve_func_typed(&self, name: &str, arg_ty_li: &[SqlType]) -> Option<PluginFuncDef>;

  /// Resolves one custom type name.
  fn resolve_type(&self, name: &str) -> Option<PluginTypeDef>;

  /// Reads one extension GUC value.
  fn get_guc(&self, name: &str) -> Option<String>;
}

/// Narrow per-query registry view held by `SysEvalHost`.
///
/// SQL execution only resolves functions, reads or writes session GUCs and
/// observes the active scope. Registry installation, drop and undo stay in
/// `plugin/spi`.
pub trait PluginRegistryView: PluginCatalogView {
  /// Writes one extension GUC value.
  fn set_guc(&mut self, name: &str, value: &str);

  /// Active `(org, database, generation)` scope of the query.
  fn active_scope(&self) -> PluginScope;
}
