//! Authoritative R03 static control-plane table models, `TableSchema`
//! constants, and single-source [`OutboxEntry`] / [`TriggerRuleRecord`]
//! definitions derived via [`rel_derive::RelTable`].

#![forbid(unsafe_code)]

mod identity;
mod ops;

use anydb_spi_rel::{StaticTable, TableSchema};
use anydb_spi_type::{ColId, TableId};
pub use identity::{
  CREDENTIAL_SCHEMA, CredentialRow, CredentialRowKey, GLOBAL_ALLOC_SCHEMA, GLOBAL_NAME_SCHEMA,
  GLOBAL_ROUTE_SCHEMA, GRANT_SCHEMA, GlobalAllocRow, GlobalAllocRowKey, GlobalNameRow,
  GlobalNameRowKey, GlobalRouteRow, GlobalRouteRowKey, GrantRow, GrantRowKey,
  PRINCIPAL_MEMBER_SCHEMA, PRINCIPAL_PG_SCHEMA, PRINCIPAL_SCHEMA, PrincipalMemberRow,
  PrincipalMemberRowKey, PrincipalPgRow, PrincipalPgRowKey, PrincipalRow, PrincipalRowKey,
  RESOURCE_SCHEMA, RESOURCE_STATE_ACTIVE, RESOURCE_STATE_PROVISIONING, RESOURCE_STATE_RETIRED,
  RESOURCE_STATE_RETIRING, ResourceRow, ResourceRowKey, TENANT_CHILD_SCHEMA,
  TENANT_RETIRE_TASK_SCHEMA, TENANT_SCHEMA, TenantChildRow, TenantChildRowKey, TenantRetireTaskRow,
  TenantRetireTaskRowKey, TenantRow, TenantRowKey,
};
pub use ops::{
  CRON_JOB_IDX_DUE, CRON_JOB_IDX_NAME, CRON_JOB_SCHEMA, CRON_RUN_FAILED, CRON_RUN_IDX_STATE_LEASE,
  CRON_RUN_ORPHANED, CRON_RUN_RUNNING, CRON_RUN_SCHEMA, CRON_RUN_SUCCEEDED, CronDbCmdPayload,
  CronJobRow, CronJobRowKey, CronRunRow, CronRunRowKey, CronWireAction, CronWorkerFnPayload,
  OUTBOX_SCHEMA, OutboxEntry, OutboxEntryKey, OutboxEnvelope, TRIGGER_ERROR_SCHEMA,
  TRIGGER_RULE_SCHEMA, TriggerErrorRecord, TriggerErrorRecordKey, TriggerRuleRecord,
  TriggerRuleRecordKey, USAGE_DELTA_SCHEMA, USAGE_META_DELTA_SCHEMA, USAGE_PUB_SCHEMA,
  USAGE_ROLLUP_SCHEMA, UsageDeltaRow, UsageDeltaRowKey, UsageMetaDeltaRow, UsageMetaDeltaRowKey,
  UsagePubRow, UsagePubRowKey, UsageRollupRow, UsageRollupRowKey,
};

/// Hidden verifier column identifier on [`CREDENTIAL_SCHEMA`].
pub const CREDENTIAL_COL_VERIFIER: ColId = ColId::new(7);

/// Ordered slice of all 21 core R03 static control-plane table schemas.
pub const CONTROL_PLANE_SCHEMA_LI: &[TableSchema] = &[
  TenantRow::SCHEMA,
  PrincipalRow::SCHEMA,
  CredentialRow::SCHEMA,
  ResourceRow::SCHEMA,
  GrantRow::SCHEMA,
  UsageDeltaRow::SCHEMA,
  TriggerRuleRecord::SCHEMA,
  TriggerErrorRecord::SCHEMA,
  TenantChildRow::SCHEMA,
  TenantRetireTaskRow::SCHEMA,
  PrincipalPgRow::SCHEMA,
  UsageRollupRow::SCHEMA,
  UsagePubRow::SCHEMA,
  PrincipalMemberRow::SCHEMA,
  CronJobRow::SCHEMA,
  CronRunRow::SCHEMA,
  UsageMetaDeltaRow::SCHEMA,
  OutboxEntry::SCHEMA,
  GlobalAllocRow::SCHEMA,
  GlobalRouteRow::SCHEMA,
  GlobalNameRow::SCHEMA,
];

/// Subject discriminant for per-principal usage rows.
pub const USAGE_SUBJECT_USER: u8 = 1;
/// Subject discriminant for per-database / per-resource usage rows.
pub const USAGE_SUBJECT_DB: u8 = 2;
/// Subject discriminant for tenant/org-wide usage rows.
pub const USAGE_SUBJECT_TENANT: u8 = 3;

/// Looks up one static R03 control-plane table schema by reserved [`TableId`].
#[inline]
pub fn control_plane_schema(id: TableId) -> Option<&'static TableSchema> {
  CONTROL_PLANE_SCHEMA_LI
    .iter()
    .find(|schema| schema.table_id == id)
}
