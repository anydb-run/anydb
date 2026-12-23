//! PostgreSQL extension registry, installation state, scope deltas, and sync
//! plugin execution core.
//!
//! This crate owns the concrete runtime registry (`PluginRegistry`, `PluginSet`,
//! `DbPluginState`, `PluginDelta`), installation/drop lifecycle, and synchronous
//! handler definitions (`PluginFuncDef`, `PluginHost`) built strictly on top of
//! `anydb_spi_plugin` and `anydb_spi_type`.

#![forbid(unsafe_code)]

pub mod array;
pub mod crypto;
mod datum;
mod def;
mod host;
pub mod jsonb;
mod name;
mod registry;
mod scope;
mod set;
pub mod sqlstate;
mod view;

pub use anydb_spi_plugin::{
  PgPlugin as SpiPgPlugin, PluginCatalogView, PluginDiag, PluginErr, PluginFactory as SpiFactory,
  PluginFuncDef as SpiPluginFuncDef, PluginGucDef, PluginHost as SpiPluginHost, PluginIndexAmDef,
  PluginManifest, PluginOpDef, PluginOutCol, PluginRegistryView, PluginResult, PluginScope,
  PluginSqlResult, PluginSqlRow, PluginTypeDef, PluginVolatility,
};
pub use datum::{arity_err, datum_i32, datum_str, err_sqlstate, plugin_err};
pub use def::{
  PluginFuncDef, PluginFuncHandler, ScalarPluginFn, ScalarPluginFnPtr, SetPluginFn,
  SetPluginFnPtr, ascii_lower, normalize_ext_name,
};
pub use host::{LocalPluginCallCtx, PluginAbort, PluginHost};
pub use name::{ExtName, INLINE_CAP, NameFold};
pub use registry::{AvailableExtension, FuncSig, InstallExtOpt, InstalledExtension, PluginRegistry};
pub use scope::{
  BuiltinCatalog, BuiltinEntry, DbPluginState, InstalledSnapshot, PluginDelta, PluginUndoOp,
};
pub use set::{PgPlugin, PluginFactory, PluginHook, PluginSet, PluginSpec};

/// Compatibility result alias carrying [`PluginErr`].
pub type Result<T> = PluginResult<T>;
