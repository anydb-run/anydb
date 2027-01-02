//! Zero-cycle plugin manifest, host, catalog view, and factory SPI contracts.
//!
//! All traits stay per-core `!Send` with explicit `impl Future` returns and
//! zero dynamic dispatch on hot paths.

#![forbid(unsafe_code)]

mod def;
mod error;
mod host;
mod plugin;

pub use def::{
  GucCheckFnPtr, PluginFuncDef, PluginGucDef, PluginIndexAmDef, PluginManifest, PluginOpDef,
  PluginOutCol, PluginScope, PluginSetBuf, PluginSqlResult, PluginSqlRow, PluginTypeDef,
  PluginVolatility,
};
pub use error::{PluginDiag, PluginErr, PluginResult};
pub use host::{
  CancelFlag, ComputeHost, GucEntryLi, NeverCancel, PluginCatalogView, PluginHost,
  PluginRegistryView,
};
pub use plugin::{
  HostScalarPluginFnPtr, PgPlugin, PluginScalarDispatch, ScalarPluginFnPtr, ScalarTaggedFnPtr,
};
