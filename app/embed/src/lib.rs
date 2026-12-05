//! Embedded anydb engine: in-process SQL over mock or real TiKV.
//!
//! The crate assembles the per-core runtime the daemon and an embedded caller
//! share: [`AnyDbInstance`] owns one dedicated Infra/CDC/GC core plus
//! `worker_core_cnt` SQL worker cores, [`EmbedAuthLookup`] resolves logins
//! through the catalog, [`EmbedSqlSession`] runs the real
//! `parser -> plan -> exec -> sysview -> gen` pipeline, and
//! [`EmbedReplBackend`] exposes logical replication through `pg/repl`.
//!
//! ```text
//! pg/repl, pg/server, app/srv
//!             |
//!          anydb  -- AnyDbInstance -> N + 1 cores
//!             |
//! engine/catalog, sql/exec, kv/tikv
//! ```
#![cfg_attr(
  feature = "pg",
  expect(
    clippy::result_large_err,
    reason = "the pg/spi boundary returns PgDiag by value"
  )
)]

pub mod config;
pub mod error;
pub mod metrics;
pub mod module;
pub mod usage;

#[cfg(feature = "pg")]
pub mod auth;
#[cfg(feature = "pg")]
mod embed_meta;
#[cfg(feature = "pg")]
pub mod engine;
#[cfg(feature = "pg")]
pub mod instance;
#[cfg(feature = "pg")]
pub(crate) mod pl_host;
#[cfg(feature = "pg")]
pub mod plugin_host;
#[cfg(feature = "pg")]
pub mod repl;
#[cfg(feature = "pg")]
pub mod repl_sub;
#[cfg(feature = "pg")]
pub mod sql;
#[cfg(feature = "pg")]
pub mod tier2;

pub use anydb_plugin as plugin;
pub use anydb_plugin_spi::{
  AvailableExtension, InstalledExtension, PgPlugin, PluginFuncDef, PluginGucDef, PluginHost,
  PluginIndexAmDef, PluginManifest, PluginOpDef, PluginRegistry, PluginSet, PluginSqlResult,
  PluginSqlRow, PluginTypeDef, PluginVolatility,
};
#[cfg(feature = "pg")]
pub use auth::{
  EmbedAuthLookup, SlotCmd, SlotCoordinatorRx, SlotCoordinatorTx, run_slot_coordinator,
  run_slot_coordinator_until, slot_coordinator_channel,
};
pub use config::{
  AnyDbConfig, AutoIdCfg, BackoffCfg, ColdStoreCfg, GrpcCompression, GrpcCompressionCfg, TlsMode,
};
#[cfg(feature = "pg")]
pub use engine::{CatalogDirectory, EngineCtx};
pub use error::{Error, Result};
#[cfg(feature = "pg")]
pub use instance::{
  AnyDbBuilder, AnyDbInstance, CoreBoot, CoreRole, CoreSpec, SessionHandle, UsageMirrorTx,
  WorkerReq, own_output, run_topology, run_topology_with_plugins,
  run_topology_with_plugins_and_usage,
};
pub use metrics::RuntimeMetrics;
#[cfg(feature = "mariadb")]
pub use module::MariaDbModule;
#[cfg(feature = "oracle")]
pub use module::OracleModule;
#[cfg(feature = "pg")]
pub use module::PgModule;
#[cfg(feature = "valkey")]
pub use module::ValkeyModule;
pub use module::{EngineModuleDesc, module_addr, module_desc, module_li};
#[cfg(feature = "pg")]
pub use repl::EmbedReplBackend;
#[cfg(feature = "pg")]
pub use repl_sub::{ConnInfoSpec, EmbedInboundSink, InboundSinkStorage, parse_conninfo};
#[cfg(feature = "pg")]
pub use sql::{EmbedSqlSession, EmbedTable, QueryOutcome};
pub use usage::UsageFlushMsg;
