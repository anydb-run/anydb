//! Per-core `!Send` plugin provider trait.

use core::fmt;

use anydb_spi_type::{Datum, OwnedDatum};

use crate::{
  def::{
    PluginFuncDef, PluginGucDef, PluginIndexAmDef, PluginManifest, PluginOpDef, PluginSetBuf,
    PluginTypeDef,
  },
  error::PluginResult,
  host::PluginHost,
};

/// Static zero-allocation hostless scalar pointer accepting borrowed [`Datum`] views.
pub type ScalarPluginFnPtr = fn(&[Datum<'_>]) -> PluginResult<OwnedDatum>;

/// Static zero-allocation hostless scalar pointer paired with an inline `Copy` `u64` tag.
pub type ScalarTaggedFnPtr = fn(u64, &[Datum<'_>]) -> PluginResult<OwnedDatum>;

/// Static host-aware scalar pointer receiving the live [`PluginHost`].
///
/// For stateless scalars that read session state such as GUCs or the active
/// [`PluginScope`]: dispatch stays static, only the host is dynamic.
pub type HostScalarPluginFnPtr = fn(&[Datum<'_>], &mut dyn PluginHost) -> PluginResult<OwnedDatum>;

/// Static scalar dispatch target exported by [`PgPlugin`] providers.
#[derive(Clone, Copy)]
pub enum PluginScalarDispatch {
  /// Plain stateless scalar function pointer.
  Ptr(ScalarPluginFnPtr),
  /// Scalar function pointer paired with an inline `Copy` `u64` dispatch tag.
  Tagged(ScalarTaggedFnPtr, u64),
  /// Stateless scalar function pointer observing the live host.
  Host(HostScalarPluginFnPtr),
  /// Compute-intensive scalar whose CPU cost must not block the owning core.
  ///
  /// Hosts offload this target to the blocking pool and call it with a
  /// [`crate::ComputeHost`] snapshot instead of invoking it inline.
  Compute(HostScalarPluginFnPtr),
}

impl fmt::Debug for PluginScalarDispatch {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      Self::Ptr(_) => f.write_str("PluginScalarDispatch::Ptr(..)"),
      Self::Tagged(_, tag) => f
        .debug_tuple("PluginScalarDispatch::Tagged")
        .field(tag)
        .finish(),
      Self::Host(_) => f.write_str("PluginScalarDispatch::Host(..)"),
      Self::Compute(_) => f.write_str("PluginScalarDispatch::Compute(..)"),
    }
  }
}

/// Per-core extension contract implemented by built-in, mock, and native plugins.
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
  fn on_install<H: PluginHost + ?Sized>(&mut self, _host: &mut H) -> PluginResult<()> {
    Ok(())
  }

  /// Runs during `DROP EXTENSION`.
  fn on_drop<H: PluginHost + ?Sized>(&mut self, _host: &mut H) -> PluginResult<()> {
    Ok(())
  }

  /// Optional static scalar dispatch target for `self.func_li()[func_idx]`.
  ///
  /// Providers return `Some(...)` for every stateless scalar so callers bind
  /// directly to static pointers without `Rc<RefCell<..>>` or per-row name
  /// lookup. [`PluginScalarDispatch::Host`] covers scalars that read the live
  /// [`PluginHost`]. Set-returning functions and stateful providers return
  /// `None` and reuse [`Self::invoke_scalar`] / [`Self::invoke_set`].
  fn scalar_dispatch(&self, _func_idx: usize) -> Option<PluginScalarDispatch> {
    None
  }

  /// Invokes one exported scalar function by canonical name.
  fn invoke_scalar<H: PluginHost + ?Sized>(
    &self,
    name: &str,
    arg_li: &[Datum<'_>],
    host: &mut H,
  ) -> PluginResult<OwnedDatum>;

  /// Invokes one exported set-returning function by canonical name, appending rows into `out`.
  fn invoke_set<H: PluginHost + ?Sized>(
    &self,
    name: &str,
    arg_li: &[Datum<'_>],
    host: &mut H,
    out: &mut PluginSetBuf,
  ) -> PluginResult<()>;
}
