//! Embedded anydb engine: in-process SQL over mock or real TiKV.
//!
//! The crate is the thin assembly point shared by the daemon and an embedded
//! caller. The protocol-neutral core lives in [`anydb_runtime`], the PostgreSQL
//! engine in `anydb_pg_engine` and the remaining engines in their own server
//! crates, so enabling one engine never links another protocol stack.
//!
//! ```text
//! engine/runtime ─► anydb_runtime ─► db/pg/engine ─► db/pg/server
//!                                            │
//!                                          anydb  -- module registration
//!                                            │
//!                                         app/srv
//! ```

pub mod module;

#[cfg(feature = "pg")]
pub use anydb_pg_engine::*;
pub use anydb_runtime::{
  AnyDbConfig, BackoffCfg, CdcFactory, CdcFeedSpi, ClusterRuntimeOf, ColdStoreCfg,
  CoreClusterRuntime, CoreKeyspaceSet, Error, GrpcCompression, GrpcCompressionCfg, KeyspaceSetOf,
  Result, RuntimeCdcFeed, RuntimeMetric, SafePointRegistration, config, error, metric, runtime,
};
#[cfg(feature = "sql")]
pub use anydb_runtime::{SqlRuntimeEnv, sql_runtime};
#[cfg(feature = "mariadb")]
pub use module::MariaDbModule;
#[cfg(feature = "oracle")]
pub use module::OracleModule;
#[cfg(feature = "valkey")]
pub use module::ValkeyModule;
#[cfg(feature = "mariadb")]
pub use module::mariadb_server;
pub use module::{EngineModuleDesc, module_addr, module_desc, module_li};
