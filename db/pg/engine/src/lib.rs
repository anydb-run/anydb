//! PostgreSQL 19 embedded engine.
//!
//! The crate owns the PostgreSQL-specific half of an in-process server:
//! catalog persistence, org catalogs, sessions, DDL and DML, routines, tier-2
//! state, logical replication and the plugin extension host. The protocol
//! server (`anydb_pg_server`) drives it through the static
//! `anydb_spi_proto` / `anydb_spi_tenant` contracts.
//!
//! ```text
//! db/pg/server ── SqlSessionSpi / ReplHandlerSpi ──► EmbedSqlSession
//!                                                         │
//!                                     anydb_pg_engine ────┤
//!                                                         │
//!                           anydb_spi_* ─► engine/catalog, kv_spi
//! ```

pub mod adapter;
pub mod auth;
mod catalog_store;
pub mod cdc_feed;
pub mod cluster;
pub mod config;
pub mod database_ext;
pub mod engine;
pub mod error;
pub mod instance;
mod module;
mod opener;
pub mod partition_host;
pub(crate) mod pl_host;
pub mod plugin_host;
pub(crate) mod plugin_txn;
pub mod repl;
pub mod repl_sub;
pub mod sql;
pub(crate) mod static_rel;
pub mod tier2;

pub use adapter::PgEngineAdapter;
pub use anydb_base::{ActiveGuard, RuntimeMetric};
#[cfg(feature = "cron")]
pub use anydb_pg_cron::{PgCronExecutor, PgCronSqlSession};
pub use auth::{PgOrgAuth, auth_diag};
pub use cluster::RevokeStatus;
pub use config::{AnyDbConfig, NodePluginCfg, PgCryptoCfg, SharedEngineCfg};
#[cfg(feature = "cron")]
pub use engine::cron::EngineCronSqlSession;
pub use engine::{
  CreateRoleSpec, EngineCtx, MetadataCacheStats, OrgCatalog, PgDbInstall, PgProvision,
  PgRoleMember, PgRoleRecord, RuntimeInvalidation,
  dns::{
    DnsControlBridge, DnsControlFut, DnsControlResult, DnsControlSqlErr, DnsRecordRmReq,
    DnsRecordSetReq, DnsZoneRmReq, DnsZoneSetReq,
  },
  mail::{MailDkimEnsureBridge, MailResult, MailSqlErr, map_rel as mail_map_rel},
  s3::{S3CredBridge, S3Result, S3ScopedKeyReq, S3SqlErr},
  tls_cert::{TlsCertBridge, TlsCertFut, TlsCertResult, TlsCertSqlErr},
  trigger::{
    TriggerBridge, TriggerEmitReq, TriggerFut, TriggerReplayReq, TriggerResult, TriggerRuleSetReq,
    TriggerSqlErr,
  },
};
pub use error::{Error, Result};
pub use instance::{
  AnyDbBuilder, AnyDbInstance, BindParam, CoreBoot, CoreRole, CoreSpec, SessionHandle,
  TopologyRuntime, TypedQueryOutcome, WorkerReq, decode_pg_bytea_text, own_output,
  topology::{
    BootReadySignal, NoopPostStop, TopologyHooks, TopologyMode, TopologyOpts,
    resolve_topology_plan, run_topology,
  },
};
pub use module::PgModule;
pub use opener::KvOpener;
pub use repl::EmbedReplBackend;
pub use repl_sub::{ConnInfoSpec, EmbedInboundSink, InboundSinkStorage, parse_conninfo};
pub use sql::{EmbedSqlSession, EmbedTable, PgTenantDestroy, QueryOutcome};
