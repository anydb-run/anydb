//! Storage-agnostic `!Send` relational catalog, transaction, DDL, and CDC contracts.
//!
//! Row binary encoding reuses `anydb_spi_type::RowCodec` directly so only one
//! row codec contract exists across the workspace.

#![forbid(unsafe_code)]

extern crate alloc;

mod cap;
mod cdc;
mod error;
mod meta;
mod row;
mod txn;

pub use cap::{
  DEFAULT_DDL_BATCH_ROW, DdlJobSpec, DdlProgress, DocHit, IdRange, Predicate, RelAutoId, RelCdc,
  RelDdl, RelFts, RelIndex, RelPartition, RelUniqueConstraint, TsQuerySpec, UniqueVerdict,
};
pub use cdc::{CdcBatch, CdcBuf, IndexChange, OutboxEntry, OutboxItem, RowChange, RowOp};
pub use error::{RelErr, RelResult};
pub use meta::{
  CdcMode, ColocationId, ColumnMeta, DatabaseMeta, DdlJobState, HandleLayout, IndexKind, IndexMeta,
  IndexSchema, IndexState, PartBound, PartitionDef, PartitionMeta, PartitionStrategy, SchemaFence,
  SchemaState, StaticHandleLayout, StaticTable, TableKind, TableMeta, TableSchema, WritePolicy,
};
pub use row::{Handle, IndexRange, KeyBuilder, RawRow, RowBatch, RowBuf, RowBuilder, RowBytes, RowRange, ShardKey};
pub use txn::{RelCatalog, RelKey, RelRow, RelScan, RelStaticTable, RelTable, RelTxn};
