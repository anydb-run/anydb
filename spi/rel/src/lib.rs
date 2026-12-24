//! Storage-agnostic `!Send` relational catalog, transaction, DDL, and CDC contracts.
//!
//! Row binary encoding reuses `anydb_spi_type::RowCodec` directly so only one
//! row codec contract exists across the workspace.

#![forbid(unsafe_code)]

extern crate alloc;

mod cap;
mod cdc;
mod codec;
mod error;
mod meta;
mod row;
mod txn;

pub use cap::{
  DEFAULT_DDL_BATCH_ROW, DdlJobSpec, DdlProgress, DocHit, IdRange, Predicate, RelAutoId, RelCdc,
  RelDdl, RelFts, RelIndex, RelPartition, RelUniqueConstraint, TsQuerySpec, UniqueVerdict,
};
pub use cdc::{CdcBatch, CdcBuf, CdcSpanPlan, IndexChange, RowChange, RowOp};
pub use codec::{
  SPI_ROW_MAGIC, SpiRowCodec, array_ref_from_bytes, cmp_owned_datum, decode_spi_row,
  decode_u64_array, encode_spi_row, encode_u64_array, extract_key_li, has_null_datum,
  has_null_owned, hash_partition_bucket, owned_array_from_u64, owned_decimal, owned_from_datum,
  owned_jsonb, project_spi_row, tokenize_text,
};
pub use error::{RelErr, RelResult};
pub use meta::{
  CdcMode, ColocationId, ColumnMeta, DatabaseMeta, DdlJobState, HandleLayout, IndexKind, IndexMeta,
  IndexSchema, IndexState, PartBound, PartitionDef, PartitionMeta, PartitionStrategy, SchemaFence,
  SchemaState, StaticHandleLayout, StaticTable, TableKind, TableMeta, TableSchema, WritePolicy,
};
pub use row::{
  Handle, IndexRange, KeyBuilder, RawRow, RowBatch, RowBatchPushErr, RowBuf, RowBuilder, RowBytes,
  RowRange, ShardKey,
};
pub use txn::{
  PutMode, RelCatalog, RelKey, RelRow, RelScan, RelStaticTable, RelTable, RelTxn,
  decode_static_row_with, static_get, static_put, static_remove,
};
