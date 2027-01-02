//! Table rows and the SQL transaction router.
//!
//! The crate is the last mile between SQL DML and the KV storage layer: it
//! encodes persistent rows in the compact O(1) Row v2 layout (fixed 13-byte
//! trailer with whole-frame CRC32 and 64-bit `xmin`), keeps every read and
//! write inside one physical table namespace, and drives pessimistic,
//! optimistic and pipelined transactions through [`SqlTxn`].
//!
//! `SAVEPOINT` state never touches the KV store until a subtransaction rolls
//! back; a local [`MutationOverlay`] stacks writes by depth together with a
//! per-depth undo log, so only the locks acquired inside the rolled-back depth
//! are released and the cost is proportional to the subtransaction's own writes.

mod datum;
mod error;
mod resource_group;
mod scope;
mod spi_rel;
mod store;
mod txn;

pub use anydb_base::SQLSTATE_READ_ONLY_TXN;
pub use anydb_tuple::SSI_TAG;
pub use datum::{
  DecodedCell, DecodedRowXmin, DecodedValueXmin, PreparedRow, RowDecodeCtx, decode_canonical_row,
  decode_row, decode_row_projected, decode_row_projected_with_xmin, decode_row_sparse,
  decode_row_with_lookup, decode_row_with_xmin, decode_v2_col_borrowed, default_value,
  encode_canonical_row, encode_row, encode_row_xmin, encode_row_xmin_with_cap,
  encode_table_row_xmin_with_cap, encode_v2_col, fixed_col_width, parse_prepared_row,
};
pub use error::{Error, Result};
pub use resource_group::{
  DEFAULT_RESOURCE_GROUP_EXTERNAL, DEFAULT_RESOURCE_GROUP_INTERNAL,
  DEFAULT_RESOURCE_GROUP_INTERNAL_BG, DEFAULT_RESOURCE_GROUP_OLAP_BATCH,
  DEFAULT_RESOURCE_GROUP_OLTP_HIGH, DEFAULT_RESOURCE_GROUP_THROTTLED, ResourceGroupPolicy,
  TrafficClass,
};
pub use scope::{
  SsiInterval, decode_epoch, index_range, row_prefix, row_range, ssi_range_bounds,
  ssi_range_interval_li, ssi_table_range, ssi_write_key,
};
pub use spi_rel::{
  DecodedKey, KvRelCatalogTemplate, KvRelEngine, KvRelScan, KvRelTable, KvRelTxn,
  MAX_LOOKUP_HANDLES, decode_kv_key, decode_spi_row, encode_spi_row, rel_colocated_domain_range,
  rel_table_range,
};
pub use store::TableStore;
pub use txn::{
  SqlTxn, SqlTxnHandle, SqlTxnLease, SqlTxnOwner, SsiRelScanReq,
  types::{
    DEFAULT_TXN_TIMEOUT, IsolationLevel, LocalKeyState, MutationOverlay, Notice, OverlayEntry,
    ReadShape, RollbackReport, Savepoint, ScanScope, SqlTxnCfg, TxnDdlPolicy, TxnMode, TxnOutcome,
    TxnStateTag,
  },
};

/// Encoded logical bytes of one physical sidecar key/value pair.
///
/// The count is the exact physical key width plus the physical value width,
/// which covers node payloads, edge lists, vectors and their encoding metadata.
#[must_use]
pub fn sidecar_object_byte(key: &[u8], value: &[u8]) -> u64 {
  let byte = key.len().saturating_add(value.len());
  let Ok(v) = u64::try_from(byte) else {
    return u64::MAX;
  };
  v
}
