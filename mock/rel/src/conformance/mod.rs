//! Trait-only async conformance checks for `anydb_spi_rel` implementations.
//!
//! Every check returns `Result<(), Box<str>>` without panicking or asserting.

mod core;
mod order;
mod static_row;

pub use core::{
  CORRUPT_ROW_BYTES, CorruptRowTarget, ExplicitShardLookupTarget, OpCounterFn, verify_rel_catalog,
  verify_rel_cdc, verify_rel_corrupt_existing_row, verify_rel_corrupt_static_row_write,
  verify_rel_index_explicit_shard_lookup, verify_rel_table, verify_rel_txn_and_scan,
};

pub use order::{
  DatumOrderTarget, EncodeKeyFn, all_datum_ordered_groups, verify_rel_index_all_datum_range_order,
  verify_rel_unique_index_bounded_range, verify_rel_unique_index_null_range,
};
pub use static_row::{RelTxnSource, verify_rel_static_table_ops};

pub(crate) fn check(cond: bool, msg: impl Into<Box<str>>) -> Result<(), Box<str>> {
  if cond { Ok(()) } else { Err(msg.into()) }
}
