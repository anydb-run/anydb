//! Storage-agnostic `!Send` relational catalog, transaction, DDL, and CDC contracts.
//!
//! Row binary encoding reuses `anydb_spi_type::RowCodec` directly so only one
//! row codec contract exists across the workspace.

#![forbid(unsafe_code)]

extern crate alloc;

mod cap;
mod cdc;
mod codec;
mod codec_wire;
mod error;
mod key;
mod key_ord;
mod meta;
mod row;
mod sys_row;
mod txn;

pub use cap::{IdRange, RelAutoId, RelCdc, RelIndex};
pub use cdc::{CdcBatch, CdcBuf, IndexChange, RowChange, RowOp};
pub use codec::{
  SpiRowCodec, array_ref_from_bytes, decode_row_ref_with, decode_spi_row, decode_u64_array,
  encode_spi_row, encode_u64_array, extract_key_li, get_bool, get_bytes, get_opt_bytes, get_str,
  get_u8, get_u16, get_u32, get_u64, has_null_datum, has_null_owned, project_spi_row,
  tokenize_text,
};
pub use error::{RelErr, RelResult};
pub use key::{
  COLOCATED_TAG, DecodedKey, FTS_TAG, INDEX_TAG, KeyRangePair, ROW_TAG, TABLE_TAG, decode_kv_key,
  fts_key, fts_token_prefix, index_prefix, index_range_bounds, non_unique_index_key,
  non_unique_key_prefix, prefix_upper, rel_colocated_domain_range, rel_table_range, row_key,
  row_prefix, shard_prefix_of, table_prefix, unique_index_key,
};
pub use key_ord::{
  KeyTag, encode_decimal_ord, encode_inet_ord, encode_spi_datum_ord, try_encode_spi_key_col,
  try_encode_spi_owned_key_col,
};
pub use meta::{
  CdcMode, ColumnMeta, DatabaseMeta, HandleLayout, IndexKind, IndexMeta, IndexSchema, IndexState,
  PartBound, PartitionDef, PartitionMeta, PartitionStrategy, SchemaFence, SchemaState,
  StaticHandleLayout, StaticTable, TableKind, TableMeta, TableSchema, WritePolicy,
};
pub use row::{
  Handle, IndexRange, KeyBuilder, RawRow, RowBatch, RowBatchPushErr, RowBuf, RowBuilder, RowBytes,
  RowRange, ShardKey,
};
pub use sys_row::{
  RESOURCE_SCHEMA, RESOURCE_STATE_ACTIVE, RESOURCE_STATE_PROVISIONING, RESOURCE_STATE_RETIRED,
  RESOURCE_STATE_RETIRING, ResourceRow, ResourceRowKey, TENANT_SCHEMA, TRIGGER_RULE_SCHEMA,
  TenantRow, TenantRowKey, TriggerRuleRecord, TriggerRuleRecordKey,
};
pub use txn::{
  PutMode, RelCatalog, RelKey, RelRow, RelScan, RelStaticTable, RelTable, RelTxn,
  decode_static_row_with, static_get, static_get_with, static_put, static_put_with, static_remove,
};
