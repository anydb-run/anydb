//! Oracle data-dictionary classification.

use anydb_base::SchemaId;
use anydb_catalog::MetaKind;
use anydb_sql_dialect::SysViewProviderSpi;
use anydb_usage::{SYS_USAGE_ENGINE_DAILY, SYS_USAGE_ENGINE_HOURLY};

use crate::{Error, Result};

/// Synthetic identifier of the primary Oracle system schema.
pub const SYSTEM_SCHEMA_ID: u64 = 2;

/// Synthesized Oracle system schemas.
pub const SYSTEM_SCHEMA_LI: [&str; 2] = ["SYS", "SYSTEM"];

/// Canonical synthesized data-dictionary views exposed by this scaffold.
pub const SYSTEM_VIEW_LI: [&str; 5] = [
  "ALL_TABLES",
  "ALL_VIEWS",
  "DBA_TABLES",
  "USER_TABLES",
  "V$SESSION",
];

/// Catalog object kind backing a synthesized Oracle view.
pub const SYSTEM_OBJECT_KIND: MetaKind = MetaKind::View;

/// Usage tables projected by the Oracle metering views.
pub const USAGE_TABLE_ID_LI: [i64; 2] = [SYS_USAGE_ENGINE_HOURLY, SYS_USAGE_ENGINE_DAILY];

/// First identifier reserved for synthesized system metadata.
const SYSTEM_ID_BEGIN: u32 = 1;

/// Last identifier reserved for synthesized system metadata.
const SYSTEM_ID_END: u32 = 0x3fff;

/// First metering view identifier.
pub const BILLING_VIEW_BEGIN: u32 = 0x8000;

/// Last metering view identifier.
pub const BILLING_VIEW_END: u32 = 0x8fff;

/// Last tenant-scope metering view identifier.
const TENANT_VIEW_END: u32 = 0x87ff;

/// Zero-sized Oracle system-view provider.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct OracleSysView;

impl SysViewProviderSpi for OracleSysView {
  fn is_system_schema(schema: &str) -> bool {
    SYSTEM_SCHEMA_LI
      .iter()
      .any(|name| schema.eq_ignore_ascii_case(name))
  }

  fn implicit_system_schema() -> Option<&'static str> {
    None
  }

  fn system_schema_id() -> SchemaId {
    SchemaId::new(SYSTEM_SCHEMA_ID)
  }

  fn system_schema_name() -> &'static str {
    "SYS"
  }

  fn is_system_relation(schema: &str, name: &str) -> bool {
    Self::is_system_schema(schema)
      && SYSTEM_VIEW_LI
        .iter()
        .any(|view| name.eq_ignore_ascii_case(view))
  }

  fn is_billing_view(view_id: u32) -> bool {
    (BILLING_VIEW_BEGIN..=BILLING_VIEW_END).contains(&view_id)
  }

  fn is_tenant_scope_view(view_id: u32) -> bool {
    (BILLING_VIEW_BEGIN..=TENANT_VIEW_END).contains(&view_id)
  }

  fn is_readonly_system_id(id: u32) -> bool {
    (SYSTEM_ID_BEGIN..=SYSTEM_ID_END).contains(&id)
  }

  fn is_typeof_fn(_name: &str) -> bool {
    false
  }
}

/// Resolves a synthesized data-dictionary view name.
///
/// # Errors
///
/// Returns [`Error::UnknownView`] for names outside the scaffold catalogue.
pub fn canonical_view(name: &str) -> Result<&'static str> {
  SYSTEM_VIEW_LI
    .iter()
    .copied()
    .find(|view| name.eq_ignore_ascii_case(view))
    .ok_or_else(|| Error::UnknownView(name.to_owned()))
}
