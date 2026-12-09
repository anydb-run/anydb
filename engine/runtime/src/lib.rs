//! Protocol-neutral per-core runtime shared by every engine front end.
//!
//! The crate owns the pieces that do not depend on a wire protocol: the five
//! API v2 keyspace views, the catalog, the tenant and usage stores, the
//! cross-core invalidation feed, PD safe points, catalog GC and the shared
//! configuration and metric types. Protocol crates layer their sessions and SQL
//! stacks on top of these handles.
//!
//! ```text
//! engine/catalog, engine/tenant, engine/usage, engine/cdc, kv/tikv
//!             |
//!       anydb_runtime  -- one CoreClusterRuntime per core
//!             |
//!   db/pg/engine, db/mariadb/server, db/oracle/server, db/valkey/server
//! ```

pub mod config;
pub mod error;
pub mod metric;
pub mod runtime;
#[cfg(feature = "sql")]
pub mod sql_runtime;

pub use config::{AnyDbConfig, BackoffCfg, ColdStoreCfg, GrpcCompression, GrpcCompressionCfg};
pub use error::{Error, Result};
pub use metric::RuntimeMetric;
pub use runtime::{
  CoreClusterRuntime, CoreKeyspaceSet, RuntimeCdcFeed, SafePointRegistration,
  advance_gc_with_backend, coalesce_batch_invalidation_li, compression_cfg, delete_gc_barrier,
  set_gc_barrier, sys_meta_cfg, unique_node_id,
};
#[cfg(feature = "sql")]
pub use sql_runtime::SqlRuntimeEnv;
