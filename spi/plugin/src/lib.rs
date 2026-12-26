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
  PluginFuncDef, PluginGucDef, PluginIndexAmDef, PluginManifest, PluginOpDef, PluginOutCol,
  PluginScope, PluginSetBuf, PluginSqlResult, PluginSqlRow, PluginTypeDef, PluginVolatility,
};
pub use error::{PluginDiag, PluginErr, PluginResult};
pub use hio_sync::AbortToken;
pub use host::{PluginCatalogView, PluginHost, PluginRegistryView};
pub use plugin::{PgPlugin, PluginScalarDispatch, ScalarPluginFnPtr, ScalarTaggedFnPtr};
