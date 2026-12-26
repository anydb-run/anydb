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

pub use cap::{IdRange, RelAutoId, RelCdc, RelIndex};
pub use cdc::{CdcBatch, CdcBuf, IndexChange, RowChange, RowOp};
pub use codec::{
  SPI_ROW_MAGIC, SpiRowCodec, array_ref_from_bytes, decode_row_ref_with, decode_spi_row,
  decode_u64_array, encode_spi_row, encode_u64_array, extract_key_li, get_bool, get_bytes,
  get_opt_bytes, get_str, get_u8, get_u16, get_u32, get_u64, has_null_datum, has_null_owned,
  project_spi_row, tokenize_text,
};
pub use error::{RelErr, RelResult};
pub use meta::{
  CdcMode, ColocationId, ColumnMeta, DatabaseMeta, HandleLayout, IndexKind, IndexMeta, IndexSchema,
  IndexState, PartBound, PartitionDef, PartitionMeta, PartitionStrategy, SchemaFence, SchemaState,
  StaticHandleLayout, StaticTable, TableKind, TableMeta, TableSchema, WritePolicy,
};
pub use row::{
  Handle, IndexRange, KeyBuilder, RawRow, RowBatch, RowBatchPushErr, RowBuf, RowBuilder, RowBytes,
  RowRange, ShardKey,
};
pub use txn::{
  PutMode, RelCatalog, RelKey, RelRow, RelScan, RelStaticTable, RelTable, RelTxn,
  decode_static_row_with, static_get, static_get_with, static_put, static_put_with, static_remove,
};
