//! Oracle virtual system catalog.
//!
//! `SYS`, `SYSTEM` and the `ALL_*`, `DBA_*`, `USER_*` and `V$*` views are
//! synthesized from engine metadata instead of stored as ordinary tables. The
//! crate implements the compile-time
//! [`anydb_sql_dialect::SysViewProviderSpi`] classification so the planner can
//! resolve them without session state.

#![cfg_attr(docsrs, feature(doc_cfg))]
#![forbid(unsafe_code)]

mod error;
mod view;

pub use error::{Error, Result};
pub use view::{
  BILLING_VIEW_BEGIN, BILLING_VIEW_END, OracleSysView, SYSTEM_OBJECT_KIND, SYSTEM_SCHEMA_ID,
  SYSTEM_SCHEMA_LI, SYSTEM_VIEW_LI, USAGE_TABLE_ID_LI, canonical_view,
};
