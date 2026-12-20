//! Table rows, Mode A scoping and the SQL transaction router.
//!
//! The crate is the last mile between SQL DML and TiKV: it encodes persistent
//! rows in the authenticated Row Format v2 layout (fixed nine-byte trailer with
//! whole-frame CRC32 and `xmin`), keeps every Mode A read and write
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

pub use anydb_kv_proto::kvrpcpb::Assertion;
pub use datum::{
  PreparedRow, RowDecodeCtx, decode_canonical_row, decode_row, decode_row_projected,
  decode_row_sparse, decode_row_with_lookup, encode_canonical_row, encode_row, encode_row_xmin,
  parse_prepared_row,
};
pub use error::{Error, Result, SQLSTATE_READ_ONLY_TXN};
pub use scope::{
  SSI_PREFIX_SEP, SsiInterval, decode_epoch, index_scope_range, row_prefix, row_scope_range,
  ssi_full_table_interval_li, ssi_range_bounds, ssi_range_interval_li, ssi_scope_prefix,
  ssi_scope_range, ssi_table_range, ssi_write_key,
};
pub use store::TableStore;
pub use txn::{
  SqlTxn,
  types::{
    DEFAULT_TXN_TIMEOUT, IsolationLevel, LocalKeyState, MutationOverlay, Notice, OverlayEntry,
    ReadShape, RollbackReport, Savepoint, ScanScope, SqlTxnCfg, TxnDdlPolicy, TxnOutcome,
    TxnStateTag, TxnUsageBuf, UsageDelta, UsageHolder, UsageObject,
  },
};
pub use usage::{
  USAGE_OWNER_PREFIX, USAGE_SIDECAR_MARKER_TAG, USAGE_SIDECAR_MARKER_VALUE, decode_usage_owner,
  encode_usage_owner, is_gin_sidecar_key, is_hnsw_sidecar_key, sidecar_object_byte,
  usage_owner_key, usage_owner_prefix, usage_sidecar_marker_key,
};
