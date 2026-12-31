//! Protocol-neutral per-core runtime shared by every engine front end.
//!
//! The crate owns the pieces that do not depend on a wire protocol: the five
//! logical keyspace views, the catalog, the org and usage stores, the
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

pub mod error;
pub mod runtime;

pub use anydb_runtime_meta::{
  ActiveGuard, AnyDbConfig, RetryCfg, RuntimeMetric, SharedEngineCfg, TlsPolicy, ValidatedConfig,
  config, metric,
};
pub use error::{Error, Result};
pub use runtime::{
  BackgroundCdcFeed, CdcFeedSpi, CdcOpen, CoreClusterRuntime, CoreKeyspaceSet, KvSafePointPlane,
  KvSafePointRegistration, RuntimeCdcFeed,
};
