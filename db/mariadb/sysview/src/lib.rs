//! MariaDB 13 virtual system catalog.
//!
//! `information_schema`, `mysql` and `performance_schema` are synthesized from
//! engine metadata instead of stored as ordinary tables. The crate implements
//! the compile-time [`anydb_sql_dialect::SysViewProviderSpi`] classification so
//! the planner can resolve them without session state.

#![cfg_attr(docsrs, feature(doc_cfg))]

mod error;
mod view;

pub use error::{Error, Result};
pub use view::{
  BILLING_VIEW_BEGIN, BILLING_VIEW_END, MariaDbSysView, SYSTEM_SCHEMA_ID, SYSTEM_SCHEMA_LI,
  SYSTEM_VIEW_LI, canonical_view,
};
