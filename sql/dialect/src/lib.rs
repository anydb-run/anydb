//! Zero-cost compile-time SQL dialect policy traits and concrete implementations.

mod keyword;
mod mariadb;
mod oracle;
mod pg;
mod policy;
mod sysview;
mod trait_def;

pub use mariadb::MariaDbDialect;
pub use oracle::OracleDialect;
pub use pg::PgDialect;
pub use policy::{
  CaseFold, DialectDiag, DivByZeroMode, NamespaceModel, NullsOrder, OverflowMode, PushdownFeature,
  QuoteStyle, TxnDdlMode,
};
pub use sysview::{NoopSysViewProvider, SysViewLookup, SysViewProviderSpi};
pub use trait_def::SqlDialect;
