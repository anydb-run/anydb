//! MariaDB 13 virtual system catalog.
//!
//! `information_schema`, `mysql` and `performance_schema` are synthesized from
//! engine metadata instead of stored as ordinary tables. The crate exposes the
//! context-free [`MariaDbSysView`] classification so the server adapts one
//! [`anydb_sql_dialect::SysViewProviderSpi`] implementation, and
//! [`DictCatalog`] so the executor renders virtual rows on demand.
//!
//! Every scan is clamped to the caller's tenant, account, host and privileges:
//! no per-tenant catalog copy table exists.

#![cfg_attr(docsrs, feature(doc_cfg))]

mod dict;
mod error;
mod host;
mod meta;
mod relation;
mod view;

pub use dict::{
  DEFAULT_SQL_MODE, DictCatalog, DictDatabase, DictGrant, DictParam, DictProcess, DictProgram,
  DictProgramKind, DictRow, DictScope, DictSession, DictUsage, DictUser, DictValue, DictVar,
  default_charset_name, default_collation_name, priv_name_li, program_row_li, render_ms,
  set_process_row_li, set_program_row_li,
  stream::{DictCursor, DictScanSession, DictSnapshot},
};
pub use error::{Error, Result};
pub use host::host_match;
pub use meta::{
  CHARSET_SPEC_LI, COLLATION_SPEC_LI, CharsetSpec, CollationSpec, ENGINE_SPEC_LI, EngineSpec,
  canonical_charset, canonical_collation,
};
pub use relation::{
  INFORMATION_SCHEMA, MYSQL_SCHEMA, PERFORMANCE_SCHEMA, RELATION_LI, VirtualColumn,
  VirtualRelation, relation, relation_by_id,
};
pub use view::{
  BILLING_VIEW_BEGIN, BILLING_VIEW_END, MYSQL_SCHEMA_ID, MariaDbSysView, PERFORMANCE_SCHEMA_ID,
  SYSTEM_SCHEMA_ID, SYSTEM_SCHEMA_LI, SYSTEM_VIEW_LI, canonical_view,
};
