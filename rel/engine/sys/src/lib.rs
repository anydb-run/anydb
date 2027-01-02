//! Authoritative R03 static control-plane table models, `TableSchema`
//! constants, and single-source [`OutboxEntry`] / [`TriggerRuleRecord`]
//! definitions derived via [`rel_derive::RelTable`].

#![forbid(unsafe_code)]

mod cron;
mod identity;
pub mod mail_verify;
mod ops;
mod subtree;
pub mod tls_cert;
mod validate;

pub use anydb_spi_rel::{ActiveTenantHub, ColocatedTenantHit, scan_colocated_tenant};
use anydb_spi_rel::{StaticTable, TableSchema};
use anydb_spi_type::{ColId, TableId};
pub use cron::{
  action_from_wire, decode_job_row, decode_job_row_at, decode_run_row, decode_run_row_at,
  encode_job_row, encode_job_row_at, encode_run_row, encode_run_row_at, job_to_row, row_to_job,
  row_to_run, wire_from_action,
};
pub use identity::{
  CREDENTIAL_SCHEMA, CredentialRow, CredentialRowKey, GLOBAL_ALLOC_SCHEMA, GLOBAL_NAME_SCHEMA,
  GLOBAL_ROUTE_SCHEMA, GRANT_SCHEMA, GlobalAllocRow, GlobalAllocRowKey, GlobalNameRow,
  GlobalNameRowKey, GlobalRouteRow, GlobalRouteRowKey, GrantRow, GrantRowKey, PRINCIPAL_KIND_MAX,
  PRINCIPAL_KIND_ROLE, PRINCIPAL_KIND_SERVICE, PRINCIPAL_KIND_SYSTEM, PRINCIPAL_KIND_USER,
  PRINCIPAL_MEMBER_SCHEMA, PRINCIPAL_PG_SCHEMA, PRINCIPAL_SCHEMA, PrincipalMemberRow,
  PrincipalMemberRowKey, PrincipalPgRow, PrincipalPgRowKey, PrincipalRow, PrincipalRowKey,
  RESOURCE_SCHEMA, RESOURCE_STATE_ACTIVE, RESOURCE_STATE_PROVISIONING, RESOURCE_STATE_RETIRED,
  RESOURCE_STATE_RETIRING, ResourceRow, ResourceRowKey, TENANT_CHILD_SCHEMA,
  TENANT_RETIRE_TASK_SCHEMA, TENANT_SCHEMA, TenantChildRow, TenantChildRowKey, TenantRetireTaskRow,
  TenantRetireTaskRowKey, TenantRow, TenantRowKey, WORKER_SECRET_COL_CIPHERTEXT,
  WORKER_SECRET_SCHEMA, WorkerSecretRow, WorkerSecretRowKey,
};
pub use mail_verify::{
  DomainCheckRecord, DomainCheckRecordKey, MAIL_DOMAIN_CHECK_SCHEMA, MAIL_VERIFY_QUEUE_SCHEMA,
  MAIL_VERIFY_QUEUE_TABLE_ID, MailVerifyQueueRecord, MailVerifyQueueRecordKey,
  VERIFY_QUEUE_BUCKET_CNT, sync_verify_queue_in_txn, verify_queue_bucket,
};
pub use ops::{
  CRON_ENGINE_PG, CRON_ENGINE_TRIGGER_EVENT, CRON_ENGINE_WORKER, CRON_JOB_IDX_DUE,
  CRON_JOB_IDX_NAME, CRON_JOB_SCHEMA, CRON_RUN_FAILED, CRON_RUN_IDX_STATE_LEASE, CRON_RUN_ORPHANED,
  CRON_RUN_RUNNING, CRON_RUN_SCHEMA, CRON_RUN_SUCCEEDED, CronEngineCmdPayload, CronJobRow,
  CronJobRowKey, CronRunRow, CronRunRowKey, CronTriggerEventPayload, CronWireAction,
  CronWorkerFnPayload, OUTBOX_SCHEMA, OutboxEntry, OutboxEntryKey, OutboxEnvelope,
  TRIGGER_ERROR_SCHEMA, TRIGGER_RULE_SCHEMA, TriggerErrorRecord, TriggerErrorRecordKey,
  TriggerRuleRecord, TriggerRuleRecordKey, USAGE_DELTA_SCHEMA, USAGE_META_DELTA_SCHEMA,
  USAGE_PUB_SCHEMA, USAGE_ROLLUP_SCHEMA, UsageDeltaRow, UsageDeltaRowKey, UsageMetaDeltaRow,
  UsageMetaDeltaRowKey, UsagePubRow, UsagePubRowKey, UsageRollupRow, UsageRollupRowKey,
  ValkeyAclRow, ValkeyAclRowKey, ValkeyReplicaRow, ValkeyReplicaRowKey,
};
pub use subtree::{TenantChildReader, collect_tenant_subtree_in_txn};
pub use tls_cert::{
  TLS_CERT_COL_KEY_ENC, TLS_CERT_STORE_SCHEMA, TlsCertStoreRecord, TlsCertStoreRecordKey,
  normalize_tls_host, tls_cert_aad, validate_tls_cert_record,
};
pub use validate::{
  OutboxKvRow, TRIGGER_HARD_MAX_DEPTH, encode_outbox_row_with, insert_grant, insert_grant_scoped,
  validate_grant_row, validate_principal_member_row, validate_principal_row, validate_resource_row,
  validate_trigger_rule_row, validate_worker_secret_row,
};

/// Hidden verifier column identifier on [`CREDENTIAL_SCHEMA`].
pub const CREDENTIAL_COL_VERIFIER: ColId = ColId::new(7);

/// Ordered slice of all core R03 static control-plane table schemas.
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
  TLS_CERT_STORE_SCHEMA,
  WORKER_SECRET_SCHEMA,
  ValkeyAclRow::SCHEMA,
  ValkeyReplicaRow::SCHEMA,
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
/// Subject discriminant for per-mail-domain usage rows.
pub const USAGE_SUBJECT_MAIL_DOMAIN: u8 = 4;
/// Subject discriminant for per-mail-quota-group usage rows.
pub const USAGE_SUBJECT_MAIL_GROUP: u8 = 5;

/// Looks up one static R03 control-plane table schema by reserved [`TableId`].
#[inline]
pub fn control_plane_schema(id: TableId) -> Option<&'static TableSchema> {
  CONTROL_PLANE_SCHEMA_LI
    .iter()
    .find(|schema| schema.table_id == id)
}
