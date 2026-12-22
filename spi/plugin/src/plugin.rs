//! Per-core `!Send` plugin provider and factory traits.

use core::future::Future;

use anydb_spi_type::OwnedDatum;

use crate::{
  def::{
    PluginFuncDef, PluginGucDef, PluginIndexAmDef, PluginManifest, PluginOpDef, PluginTypeDef,
  },
  error::{PluginErr, PluginResult},
  host::PluginHost,
};

/// Static-dispatch per-core extension contract implemented by built-in and native plugins.
pub trait PgPlugin {
  /// Extension manifest metadata.
  fn manifest(&self) -> &PluginManifest;

  /// SQL scalar and set-returning functions exported on install.
  fn func_li(&self) -> &[PluginFuncDef] {
    &[]
  }

  /// SQL operators exported on install.
  fn op_li(&self) -> &[PluginOpDef] {
    &[]
  }

  /// Custom SQL types exported on install.
  fn type_li(&self) -> &[PluginTypeDef] {
    &[]
  }

  /// Extension GUCs exported on install.
  fn guc_li(&self) -> &[PluginGucDef] {
    &[]
  }

  /// Custom index access methods exported on install.
  fn index_am_li(&self) -> &[PluginIndexAmDef] {
    &[]
  }

  /// Runs during `CREATE EXTENSION`.
  fn on_install<H: PluginHost>(
    &mut self,
    _host: &mut H,
  ) -> impl Future<Output = PluginResult<()>> {
    async { Ok(()) }
  }

  /// Runs during `DROP EXTENSION`.
  fn on_drop<H: PluginHost>(
    &mut self,
    _host: &mut H,
  ) -> impl Future<Output = PluginResult<()>> {
    async { Ok(()) }
  }

  /// Invokes one exported scalar function by canonical name.
  fn invoke_scalar<H: PluginHost>(
    &self,
    name: &str,
    _arg_li: &[OwnedDatum],
    _host: &mut H,
  ) -> impl Future<Output = PluginResult<OwnedDatum>> {
    let err = PluginErr::NotFound(name.into());
    async move { Err(err) }
  }

  /// Invokes one exported set-returning function by canonical name.
  fn invoke_set<H: PluginHost>(
    &self,
    name: &str,
    _arg_li: &[OwnedDatum],
    _host: &mut H,
  ) -> impl Future<Output = PluginResult<Vec<Vec<OwnedDatum>>>> {
    let err = PluginErr::NotFound(name.into());
    async move { Err(err) }
  }
}

/// Per-core factory instantiating one [`PgPlugin`] instance without `Send` or `dyn`.
pub trait PluginFactory {
  /// Concrete plugin type constructed by this factory.
  type Plugin: PgPlugin;

  /// Canonical extension name produced by this factory.
  fn name(&self) -> &str;

  /// Constructs a fresh per-core plugin instance.
  fn create(&self) -> PluginResult<Self::Plugin>;
}
