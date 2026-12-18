//! Pure zero-cycle extension Service Provider Interface (`SPI`) for `anydb`.
//!
//! Both feature-gated Rust plugins (`plugin/builtin`) and the
//! PostgreSQL 19 native C-ABI dynamic loader (`plugin/pg_abi`) implement the
//! traits in this crate, while `app/embed` and the engine crates consume the
//! single-core [`PluginRegistry`]. The narrow SQL-facing traits and descriptors
//! live in `engine/spi`; this crate implements them for [`PluginRegistry`] and
//! re-exports them unchanged.
//!
//! The crate is split into focused modules:
//! - `def`: declarative manifests, GUCs and index access methods;
//! - `host`: the in-memory call context implementing [`PluginHost`];
//! - `set`: thread-safe plugin recipes populated per worker core;
//! - `registry`: the per-core built-in catalog and installed extension views;
//! - `view`: narrow catalog and registry view implementations.

mod datum;
mod def;
mod host;
mod name;
mod registry;
mod scope;
mod set;
mod view;

pub use anydb_engine_spi::{
  PluginAbort, PluginCatalogView, PluginErr, PluginFuncDef, PluginFuncHandler, PluginHost,
  PluginInvoker, PluginOpDef, PluginOutCol, PluginRegistryView, PluginScope, PluginSqlResult,
  PluginSqlRow, PluginTypeDef, PluginVolatility, Result, ScalarPluginFn, ScalarPluginFnPtr,
  SetPluginFn, SetPluginFnPtr, plugin_err,
};
pub use datum::{arity_err, datum_i32, datum_str};
pub use def::{PluginGucDef, PluginIndexAmDef, PluginManifest, ascii_lower, normalize_ext_name};
pub use host::LocalPluginCallCtx;
pub use name::{ExtName, INLINE_CAP, NameFold};
pub use registry::{
  AvailableExtension, FuncSig, InstallExtOpt, InstalledExtension, PluginRegistry,
};
pub use scope::{BuiltinCatalog, DbPluginState, InstalledSnapshot, PluginDelta, PluginUndoOp};
pub use set::{PgPlugin, PluginFactory, PluginHook, PluginSet, PluginSpec};
