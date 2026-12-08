//! Table rows, Mode A scoping and the SQL transaction router.
//!
//! The crate is the last mile between SQL DML and TiKV: it encodes rows in
//! Row Format v2 with a CRC32 trailer, keeps every Mode A read and write
//! inside one `_scope_id`, and drives pessimistic, optimistic and pipelined
//! transactions through [`SqlTxn`].
//!
//! `SAVEPOINT` state never touches TiKV until a subtransaction rolls back; a
//! local [`MutationOverlay`] stacks writes by depth together with a per-depth
//! undo log, so only the locks acquired inside the rolled-back depth are
//! released and the cost is proportional to the subtransaction's own writes.

mod blob;
mod datum;
mod error;
mod scope;
mod store;
mod txn;

pub use blob::{ArchiveWriter, BlobStore, ColdManifestMeta};
pub use datum::{
  PreparedRow, decode_row, decode_row_projected, decode_row_sparse_opt, decode_row_with_lookup_opt,
  encode_row, encode_row_xmin, parse_prepared_row, row_xmin,
};
pub use error::{Error, Result, SQLSTATE_READ_ONLY_TXN};
pub use scope::{decode_epoch, index_scope_range, row_prefix, row_scope_range, ssi_epoch_key};
pub use store::TableStore;
pub use txn::{
  SqlTxn,
  types::{
    IsolationLevel, MutationOverlay, Notice, OverlayEntry, RollbackReport, Savepoint, SqlTxnCfg,
    TxnDdlPolicy, TxnOutcome, TxnStateTag, TxnUsageBuf, UsageDelta,
  },
};
