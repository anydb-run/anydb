//! Table rows, Mode A scoping and the SQL transaction router.
//!
//! The crate is the last mile between SQL DML and TiKV: it encodes rows in the
//! checksum-free TiKV Row Format v2 layout (a CRC32 trailer is opt-in), keeps
//! every Mode A read and write
//! inside one `_scope_id`, and drives pessimistic, optimistic and pipelined
//! transactions through [`SqlTxn`].
//!
//! `SAVEPOINT` state never touches TiKV until a subtransaction rolls back; a
//! local [`MutationOverlay`] stacks writes by depth together with a per-depth
//! undo log, so only the locks acquired inside the rolled-back depth are
//! released and the cost is proportional to the subtransaction's own writes.

mod datum;
mod error;
mod scope;
mod store;
mod txn;
mod usage;

pub use datum::{
  PreparedRow, RowDecodeCtx, decode_row, decode_row_projected, decode_row_sparse_opt,
  decode_row_with_lookup_opt, encode_row, encode_row_checked, encode_row_xmin, parse_prepared_row,
  row_xmin,
};
pub use error::{Error, Result, SQLSTATE_READ_ONLY_TXN};
pub use anydb_kv_proto::kvrpcpb::Assertion;
pub use scope::{
  SSI_PREFIX_SEP, decode_epoch, index_scope_range, row_prefix, row_scope_range, ssi_range_bounds,
  ssi_scope_prefix, ssi_scope_range, ssi_table_range, ssi_write_key,
};
pub use store::{
  MoveDestImage, MoveIndexEntry, SourceIndexKeyLi, TableStore, unique_value_is_strict,
};
pub use txn::{
  SqlTxn,
  types::{
    DEFAULT_TXN_TIMEOUT, IsolationLevel, MutationOverlay, Notice, OverlayEntry, ReadShape,
    RollbackReport, Savepoint, SqlTxnCfg, TxnDdlPolicy, TxnOutcome, TxnStateTag, TxnUsageBuf,
    UsageDelta, UsageHolder, UsageObject,
  },
};
pub use usage::{
  USAGE_OWNER_PREFIX, USAGE_SIDECAR_MARKER_TAG, USAGE_SIDECAR_MARKER_VALUE, decode_usage_owner,
  encode_usage_owner, is_gin_sidecar_key, sidecar_object_byte, usage_owner_key, usage_owner_prefix,
  usage_sidecar_marker_key,
};
