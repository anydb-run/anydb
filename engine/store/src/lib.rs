//! Table rows and the SQL transaction router.
//!
//! The crate is the last mile between SQL DML and the KV storage layer: it
//! encodes persistent rows in the authenticated Row Format v2 layout (fixed
//! nine-byte trailer with whole-frame CRC32 and `xmin`), keeps every read and
//! write inside one physical table namespace, and drives pessimistic,
//! optimistic and pipelined transactions through [`SqlTxn`].
//!
//! `SAVEPOINT` state never touches the KV store until a subtransaction rolls
//! back; a local [`MutationOverlay`] stacks writes by depth together with a
//! per-depth undo log, so only the locks acquired inside the rolled-back depth
//! are released and the cost is proportional to the subtransaction's own writes.

mod datum;
mod error;
mod scope;
mod spi_rel;
mod store;
mod txn;
mod usage;

pub use datum::{
  DecodedCell, PreparedRow, RowDecodeCtx, decode_canonical_row, decode_row, decode_row_projected,
  decode_row_sparse, decode_row_with_lookup, decode_v2_col_borrowed, default_value,
  encode_canonical_row, encode_row, encode_row_xmin, encode_row_xmin_with_cap, encode_v2_col,
  parse_prepared_row,
};
pub use error::{Error, Result, SQLSTATE_READ_ONLY_TXN};
pub use scope::{
  SSI_PREFIX_SEP, SsiInterval, decode_epoch, index_range, row_prefix, row_range, ssi_range_bounds,
  ssi_range_interval_li, ssi_table_range, ssi_write_key,
};
pub use spi_rel::{
  DecodedKey, KvRelCatalogTemplate, KvRelEngine, KvRelScan, KvRelTable, KvRelTxn,
  MAX_LOOKUP_HANDLES, decode_kv_key, decode_spi_row, encode_spi_row, rel_colocated_domain_range,
  rel_table_range, try_encode_spi_key_col,
};
pub use store::TableStore;
pub use txn::{
  SqlTxn,
  types::{
    DEFAULT_TXN_TIMEOUT, IsolationLevel, LocalKeyState, MutationOverlay, Notice, OverlayEntry,
    ReadShape, RollbackReport, Savepoint, ScanScope, SqlTxnCfg, TxnDdlPolicy, TxnMode, TxnOutcome,
    TxnStateTag,
  },
};
pub use usage::sidecar_object_byte;
