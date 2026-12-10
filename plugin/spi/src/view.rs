//! Read-only extension catalog surface used by SQL bind and execution.
//!
//! [`PluginCatalogView`] exposes only lookups over an already-built
//! [`PluginRegistry`]. Planner and executor crates therefore never gain access
//! to install, drop or undo state, and the runtime mutation surface stays in
//! `app/embed`.

use crate::{
  def::{PluginGucDef, PluginIndexAmDef, PluginTypeDef},
  func::PluginFuncDef,
  registry::{InstalledExtension, PluginRegistry},
  scope::PluginScope,
};

/// Borrowed read-only view over one registry.
#[derive(Clone, Copy)]
pub struct PluginCatalogView<'a> {
  reg: &'a PluginRegistry,
}

impl<'a> PluginCatalogView<'a> {
  /// Wraps one registry without taking ownership.
  #[inline]
  pub const fn new(reg: &'a PluginRegistry) -> Self {
    Self { reg }
  }

  /// Resolves one function overload by name and arity.
  #[inline]
  pub fn resolve_func(&self, name: &str, arg_cnt: usize) -> Option<&PluginFuncDef> {
    self.reg.resolve_func(name, arg_cnt)
  }

  /// Resolves one typed function overload.
  #[inline]
  pub fn resolve_func_typed(
    &self,
    name: &str,
    arg_ty_li: &[anydb_base::SqlType],
  ) -> Option<&PluginFuncDef> {
    self.reg.resolve_func_typed(name, arg_ty_li)
  }

  /// Reads one extension GUC value.
  #[inline]
  pub fn get_guc(&self, name: &str) -> Option<&str> {
    self.reg.get_guc(name)
  }

  /// Resolves one custom type name.
  #[inline]
  pub fn resolve_type(&self, name: &str) -> Option<&PluginTypeDef> {
    self.reg.resolve_type(name)
  }

  /// Resolves one index access method, merging opclasses from every visible view.
  #[inline]
  pub fn index_am(&self, name: &str) -> Option<PluginIndexAmDef> {
    self.reg.index_am(name)
  }

  /// Resolves one GUC definition.
  #[inline]
  pub fn guc_def(&self, name: &str) -> Option<&PluginGucDef> {
    self.reg.guc_def(name)
  }

  /// Looks up one installed extension in `scope`.
  #[inline]
  pub fn installed_in(&self, scope: PluginScope, name: &str) -> Option<&InstalledExtension> {
    self.reg.installed_in(scope, name)
  }
}

impl PluginRegistry {
  /// Borrows this registry through the read-only planner/executor surface.
  #[inline]
  pub const fn catalog_view(&self) -> PluginCatalogView<'_> {
    PluginCatalogView::new(self)
  }
}
