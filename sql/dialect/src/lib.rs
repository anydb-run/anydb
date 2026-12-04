//! Zero-cost compile-time SQL dialect policy traits and concrete implementations.

mod mariadb;
mod oracle;
mod pg;
mod policy;
mod trait_def;

pub use mariadb::MariaDbDialect;
pub use oracle::OracleDialect;
pub use pg::PgDialect;
pub use policy::{
  CaseFold, DialectDiag, DivByZeroMode, NamespaceModel, NullsOrder, OverflowMode, PushdownFeature,
  QuoteStyle, TxnDdlMode,
};
pub use trait_def::SqlDialect;
