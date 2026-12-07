//! Zero-cost compile-time SQL dialect policy traits and concrete implementations.

mod keyword;
mod mariadb;
mod mariadb_mode;
mod oracle;
mod pg;
mod policy;
mod sysview;
mod trait_def;

pub use mariadb::MariaDbDialect;
pub use mariadb_mode::MariaDbSqlMode;
pub use oracle::OracleDialect;
pub use pg::PgDialect;
pub use policy::{
  CaseFold, DefaultNullOrder, DialectDiag, DivByZeroMode, DmlCoercion, LiteralEscape,
  NamespaceModel, OverflowMode, PushdownFeature, QuoteStyle, TriggerOrder, TxnDdlMode,
};
pub use sysview::{NoSysView, SysViewProviderSpi};
pub use trait_def::SqlDialect;
