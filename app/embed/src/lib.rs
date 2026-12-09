//! Embedded anydb engine: in-process SQL over mock or real TiKV.
//!
//! The crate assembles the per-core runtime the daemon and an embedded caller
//! share: [`AnyDbInstance`] owns one dedicated Infra/CDC/GC core plus
//! `worker_core_cnt` SQL worker cores, [`PgTenantAuth`] resolves logins through
//! the tenant plane, [`EmbedSqlSession`] runs the real
//! `parser -> plan -> exec -> sysview -> gen` pipeline, and
//! [`EmbedReplBackend`] exposes logical replication through `db/pg/repl`.
//!
//! ```text
//! db/pg/repl, db/pg/server, app/srv
//!             |
//!          anydb  -- AnyDbInstance -> N + 1 cores
//!             |
//! engine/catalog, sql/exec, kv/tikv
//! ```
pub mod config;
pub mod error;
pub mod metric;
pub mod module;
pub mod runtime;

#[cfg(feature = "sql")]
pub mod sql_runtime;
// The native C-ABI host is only reachable through `plugin_host` on the
// PostgreSQL path, but the Cargo feature still links the crate when `pg` is
// disabled; bind it so the dependency stays intentional in every feature set.
#[cfg(feature = "pg_abi")]
use anydb_pg_abi as _;
#[cfg(feature = "sql")]
pub use sql_runtime::SqlRuntimeEnv;

#[cfg(feature = "pg")]
pub mod auth;
#[cfg(feature = "pg")]
mod catalog_store;
#[cfg(feature = "pg")]
pub mod cluster;
#[cfg(feature = "pg")]
pub mod engine;
#[cfg(feature = "pg")]
pub mod instance;
#[cfg(feature = "pg")]
pub mod partition_host;
#[cfg(feature = "pg")]
pub(crate) mod pl_host;
#[cfg(feature = "pg")]
pub mod plugin_host;
#[cfg(feature = "pg")]
pub(crate) mod plugin_txn;
#[cfg(feature = "pg")]
pub mod repl;
#[cfg(feature = "pg")]
pub mod repl_sub;
#[cfg(feature = "pg")]
pub mod sql;
#[cfg(feature = "pg")]
pub mod tier2;

#[cfg(feature = "pg")]
pub use auth::{EmbedTenantPlane, PgTenantAuth, auth_diag, session_identity};
pub use config::{AnyDbConfig, BackoffCfg, ColdStoreCfg, GrpcCompression, GrpcCompressionCfg};
#[cfg(feature = "pg")]
pub use engine::{EngineCtx, RuntimeInvalidation, TenantCatalog};
pub use error::{Error, Result};
#[cfg(feature = "pg")]
pub use instance::{
  AnyDbBuilder, AnyDbInstance, CoreBoot, CoreRole, CoreSpec, SessionHandle, WorkerReq, own_output,
  run_topology, run_topology_with_plugin_set, run_topology_with_plugin_set_and_usage,
};
pub use metric::RuntimeMetric;
#[cfg(feature = "oracle")]
pub use module::OracleModule;
#[cfg(feature = "pg")]
pub use module::PgModule;
#[cfg(feature = "valkey")]
pub use module::ValkeyModule;
pub use module::{EngineModuleDesc, module_addr, module_desc, module_li};
#[cfg(feature = "mariadb")]
pub use module::{MariaDbModule, mariadb_server};
#[cfg(feature = "pg")]
pub use repl::EmbedReplBackend;
#[cfg(feature = "pg")]
pub use repl_sub::{ConnInfoSpec, EmbedInboundSink, InboundSinkStorage, parse_conninfo};
pub use runtime::{CoreClusterRuntime, CoreKeyspaceSet, RuntimeCdcFeed, SafePointRegistration};
#[cfg(feature = "pg")]
pub use sql::{EmbedSqlSession, EmbedTable, QueryOutcome};
