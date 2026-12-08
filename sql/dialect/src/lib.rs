//! Zero-cost compile-time SQL dialect policy traits and concrete implementations.

mod keyword;
mod maria_type;
mod mariadb;
mod mariadb_mode;
mod oracle;
mod pg;
mod policy;
mod session;
mod sysview;
mod trait_def;

pub use maria_type::{
  MAX_VECTOR_DIM, MAX_YEAR, MIN_YEAR, MariaDbInt, normalize_year, normalize_year_text,
  validate_vector_dim,
};
pub use mariadb::MariaDbDialect;
pub use mariadb_mode::MariaDbSqlMode;
pub use oracle::OracleDialect;
pub use pg::PgDialect;
pub use policy::{
  CaseFold, DefaultNullOrder, DialectDiag, DivByZeroMode, DmlCoercion, LiteralEscape,
  NamespaceModel, OverflowMode, PushdownFeature, QuoteStyle, TriggerOrder, TxnDdlMode,
};
pub use session::{
  SQL_MODE_VAR, SessionVarStore, TXN_SETTING_VAR, TxnIsolation, TxnSetting, VarValue,
};
pub use sysview::{NoSysView, SysViewProviderSpi};
pub use trait_def::SqlDialect;
