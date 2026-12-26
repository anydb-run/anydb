//! Protocol-neutral per-core runtime shared by every engine front end.
//!
//! The crate owns the pieces that do not depend on a wire protocol: the five
//! API v2 keyspace views, the catalog, the org and usage stores, the
//! cross-core invalidation feed, GC safe points and barriers, and the shared
//! configuration and metric types. Protocol crates layer their sessions and SQL
//! stacks on top of these handles.
//!
//! ```text
//! engine/catalog, engine/org, engine/usage, engine/cdc, kv/spi
//!             |
//!       anydb_runtime  -- one CoreClusterRuntime per core
//!             |
//!   db/pg/engine, db/mariadb/server, db/oracle/server, db/valkey/server
//! ```

pub mod config;
pub mod error;
pub mod metric;
pub mod runtime;

pub use config::{
  AnyDbConfig, BackoffCfg, DEFAULT_RESOURCE_GROUP_EXTERNAL, DEFAULT_RESOURCE_GROUP_INTERNAL,
  ResourceGroupPolicy, RetryCfg, TlsPolicy, TrafficClass, ValidatedConfig,
};
pub use error::{Error, Result};
pub use metric::RuntimeMetric;
pub use runtime::{
  BackgroundCdcFeed, CdcFeedSpi, CdcOpen, CoreClusterRuntime, CoreKeyspaceSet, KvSafePointPlane,
  KvSafePointRegistration, RuntimeCdcFeed,
};
