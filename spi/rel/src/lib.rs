//! Storage-agnostic `!Send` relational catalog, transaction, DDL, and CDC contracts.
//!
//! Row binary encoding reuses `anydb_spi_type::RowCodec` directly so only one
//! row codec contract exists across the workspace.

#![forbid(unsafe_code)]

extern crate alloc;

mod active_tenant;
mod cap;
mod cdc;
mod codec;
mod codec_proj;
mod codec_wire;
mod error;
mod key;
mod key_ord;
mod meta;
mod row;
mod sys_row;
mod txn;

pub use active_tenant::{ActiveTenantHub, ColocatedTenantHit, scan_colocated_tenant};
pub use anydb_spi_type::{ROW_CHECKSUM_HEADER, ROW_CHECKSUM_TRAILER_LEN, RowKeyAad};
pub use cap::{IdRange, RelAutoId, RelCdc, RelIndex};
pub use cdc::{CdcBatch, CdcBuf, IndexChange, RowChange, RowOp};
pub use codec::{
  SpiRowCodec, array_ref_from_bytes, decode_row_ref_with, decode_row_ref_with_aad, decode_spi_row,
  decode_spi_row_with_aad, decode_u64_array, encode_spi_row, encode_spi_row_with_aad,
  encode_u64_array, extract_key_li, get_bool, get_bytes, get_opt_bytes, get_str, get_u8, get_u16,
  get_u32, get_u64, has_null_datum, has_null_owned, project_spi_row, project_spi_row_with_aad,
  tokenize_text,
};
pub use codec_wire::ROW_VERSION;
pub use error::{RelErr, RelResult};
pub use key::{
  COLOCATED_TAG, DecodedKey, FTS_TAG, INDEX_TAG, KeyRangePair, ROW_TAG, RowKeyMatch, TABLE_TAG,
  colocated_row_prefix, colocated_row_prefix_clamped, colocated_table_prefix, colocated_tag_key,
  colocated_tenant_domain_range, colocated_tenant_id_of_key, colocated_tenant_row_prefix,
  colocated_tenant_row_range, colocated_tenant_shard_prefix, colocated_tenant_table_prefix,
  colocated_tenant_tag_key, decode_colocated_tenant_key, decode_kv_key, discover_colocated_tenants,
  fts_key, fts_token_prefix, index_prefix, index_range_bounds, mail_cycle_fence_key, match_row_key,
  next_colocated_tenant_cursor, next_shard_prefix, non_colocated_row_prefix,
  non_colocated_row_range, non_colocated_table_prefix, non_unique_index_key, non_unique_key_prefix,
  prefix_upper, rel_colocated_domain_range, rel_table_range, row_key, row_prefix, shard_prefix_of,
  static_row_key, static_row_kv_key, table_prefix, unique_index_key,
};
pub use key_ord::{
  KeyTag, encode_decimal_ord, encode_inet_ord, encode_spi_datum_ord, try_encode_spi_key_col,
  try_encode_spi_owned_key_col,
};
pub use meta::{
  CatalogBackupScan, CdcMode, ColumnMeta, DatabaseMeta, HandleLayout, IndexKind, IndexMeta,
  IndexSchema, IndexState, PartBound, PartitionDef, PartitionMeta, PartitionStrategy, SchemaFence,
  SchemaState, StaticHandleLayout, StaticTable, TableKind, TableMeta, TableSchema, WritePolicy,
};
/// Re-export used by generated relational key code so model crates do not
/// depend on the key codec crate directly.
pub use ordkey;
pub use row::{
  Handle, IndexRange, KeyBuilder, RawRow, RowBatch, RowBatchPushErr, RowBuf, RowBuilder, RowBytes,
  RowRange, ShardKey,
};
pub use sys_row::{
  CRON_JOB_IDX_DUE, CRON_JOB_IDX_NAME, CRON_JOB_SCHEMA, CRON_RUN_FAILED, CRON_RUN_IDX_STATE_LEASE,
  CRON_RUN_ORPHANED, CRON_RUN_RUNNING, CRON_RUN_SCHEMA, CRON_RUN_SUCCEEDED, CronEngineCmdPayload,
  CronJobRow, CronJobRowKey, CronRunRow, CronRunRowKey, CronTriggerEventPayload, CronWireAction,
  CronWorkerFnPayload, RESOURCE_SCHEMA, RESOURCE_STATE_ACTIVE, RESOURCE_STATE_PROVISIONING,
  RESOURCE_STATE_RETIRED, RESOURCE_STATE_RETIRING, ResourceRow, ResourceRowKey, TENANT_SCHEMA,
  TRIGGER_RULE_SCHEMA, TenantRow, TenantRowKey, TriggerRuleRecord, TriggerRuleRecordKey,
  WORKER_SECRET_COL_CIPHERTEXT, WORKER_SECRET_SCHEMA, WorkerSecretRow, WorkerSecretRowKey,
  action_from_wire, col_bool, col_bytes, col_i32, col_i64, col_opt_str, col_opt_u64, col_str,
  col_u8, col_u8_or_zero, col_u16, col_u16_or_zero, col_u32, col_u32_or_zero, col_u64, col_u64_arr,
  job_to_row_at, row_to_job, row_to_run, wire_from_action,
};
pub use txn::{
  PutMode, RelCatalog, RelKey, RelRow, RelScan, RelStaticTable, RelTable, RelTxn,
  decode_row_ref_at, decode_static_row_at, decode_static_row_with_aad, static_get, static_get_with,
  static_put, static_put_with, static_row_aad_key,
};
