//! MariaDB 13 virtual system catalog.
//!
//! `information_schema`, `mysql` and `performance_schema` are synthesized from
//! engine metadata instead of stored as ordinary tables. The crate implements
//! the compile-time [`anydb_sql_dialect::SysViewProviderSpi`] classification so
//! the planner can resolve them without session state, and exposes
//! [`DictCatalog`] so the executor renders virtual rows on demand.
//!
//! Every scan is clamped to the caller's tenant, account, host and privileges:
//! no per-tenant catalog copy table exists.

#![cfg_attr(docsrs, feature(doc_cfg))]

mod dict;
mod error;
mod host;
mod relation;
mod view;

pub use dict::{
  DictCatalog, DictDatabase, DictGrant, DictRow, DictScope, DictSession, DictUsage, DictUser,
  DictValue, DictVar, priv_name_li,
};
pub use error::{Error, Result};
pub use host::host_match;
pub use relation::{
  INFORMATION_SCHEMA, MYSQL_SCHEMA, PERFORMANCE_SCHEMA, RELATION_LI, VirtualColumn,
  VirtualRelation, relation, relation_by_id,
};
pub use view::{
  BILLING_VIEW_BEGIN, BILLING_VIEW_END, MYSQL_SCHEMA_ID, MariaDbSysView, PERFORMANCE_SCHEMA_ID,
  SYSTEM_SCHEMA_ID, SYSTEM_SCHEMA_LI, SYSTEM_VIEW_LI, canonical_view,
};
