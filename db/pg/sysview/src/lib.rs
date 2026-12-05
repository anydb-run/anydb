//! PostgreSQL 19 virtual system catalogs backed by live metadata.
//!
//! `pg_catalog` and `information_schema` are synthesized from the catalog and
//! metering counters instead of being physically copied per tenant. Static
//! dictionaries serve builtin rows with zero heap allocation, while dynamic
//! relations stream chunks and resolve `WHERE oid = ...` through the
//! `SYS_META_OID` point index. Every scan is clamped by the immutable
//! [`SessionAuth`], so no SQL predicate can widen a tenant's view.

pub mod advisory;
pub mod dict;
pub mod error;
pub mod func;
pub mod oid;
pub mod plan_view;
pub mod provider;
pub mod relation;
pub mod scan;
pub mod sequence;
pub mod source;
pub mod usage;
pub mod value;

pub use advisory::{AdvisoryKey, AdvisoryLockState};
pub use error::{Error, Result};
pub use func::{FuncValue, SysFuncEval};
pub use plan_view::{PgSysCatalog, virtual_relation};
pub use provider::PgSysViewProvider;
pub use relation::{
  BillingKind, CatalogKind, ColumnSpec, DictKind, INFORMATION_SCHEMA, InfoKind, PG_CATALOG,
  RELATION_LI, RelKind, RelSource, RelationSpec, is_billing_view, is_tenant_scope_view, relation,
  relation_by_oid, relation_in, relation_li_in,
};
pub use scan::{Lookup, SysContext, SysPredicate, VirtualSysTableScan, billing_scan, count_row};
pub use sequence::SequenceState;
pub use source::{
  AvailableExtensionMeta, ExtensionMeta, MetaSource, PhysicalClamp, PublicationMeta,
  PublicationTableMeta, ReplicationSlotMeta, RoutineMeta, SessionAuth, SnapshotSource,
  SubscriptionMeta, TableUsage, TriggerMeta, UsageBucket, UsageCounter, UsageSnapshot,
  schema_pg_oid,
};
pub use value::{Row, Value, row_text};
