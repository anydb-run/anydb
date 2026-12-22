//! Narrow extension interfaces consumed by SQL planning and execution.
//!
//! Only declarative descriptors, the host seam and narrow registry lookups live
//! here. Installation, undo logs and runtime scope maps remain in `plugin/spi`,
//! which implements these traits for the plugin registry.

mod def;
mod func;
mod host;
mod scope;
mod sql;
mod view;

pub use def::{PluginOpDef, PluginTypeDef, PluginVolatility};
pub use func::{
  PluginFuncDef, PluginFuncHandler, PluginInvoker, PluginOutCol, ScalarPluginFn, ScalarPluginFnPtr,
  SetPluginFn, SetPluginFnPtr,
};
pub use host::{PluginAbort, PluginErr, PluginHost, Result, plugin_err};
pub use scope::PluginScope;
pub use sql::{PluginSqlResult, PluginSqlRow};
pub use view::{PluginCatalogView, PluginRegistryView};
