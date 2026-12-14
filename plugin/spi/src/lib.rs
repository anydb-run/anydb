//! Pure zero-cycle extension Service Provider Interface (`SPI`) for `anydb`.
//!
//! Both feature-gated Rust plugins (`plugin/builtin`) and the
//! PostgreSQL 19 native C-ABI dynamic loader (`plugin/pg_abi`) implement the
//! traits in this crate, while `sql/plan`, `sql/exec` and `app/embed` consume
//! the single-core [`PluginRegistry`] without cyclic dependencies.
//!
//! The crate is split into focused modules:
//! - `def`: declarative manifests, operators, types, GUCs and SQL results;
//! - `func`: function descriptors, static/dynamic handlers and evaluation;
//! - `host`: the single [`PluginHost`] seam plus an in-memory call context;
//! - `set`: thread-safe plugin recipes populated per worker core;
//! - `registry`: the per-core built-in catalog and installed extension views.

mod datum;
mod def;
mod func;
mod host;
mod name;
mod registry;
mod scope;
mod set;
mod view;

pub use datum::{arity_err, datum_i32, datum_str};
pub use def::{
  PluginGucDef, PluginIndexAmDef, PluginManifest, PluginOpDef, PluginSqlResult, PluginSqlRow,
  PluginTypeDef, PluginVolatility, ascii_lower, normalize_ext_name,
};
pub use func::{
  PluginFuncDef, PluginFuncHandler, PluginInvoker, PluginOutCol, ScalarPluginFn, ScalarPluginFnPtr,
  SetPluginFn, SetPluginFnPtr,
};
pub use host::{LocalPluginCallCtx, PluginErr, PluginHost, Result, plugin_err};
pub use name::{ExtName, INLINE_CAP, NameFold};
pub use registry::{
  AvailableExtension, FuncSig, InstallExtOpt, InstalledExtension, PluginRegistry,
};
pub use scope::{
  BuiltinCatalog, DbPluginState, InstalledSnapshot, PluginDelta, PluginScope, PluginUndoOp,
};
pub use set::{PgPlugin, PluginFactory, PluginHook, PluginSet, PluginSpec};
pub use view::PluginCatalogView;
