//! Declarative partitioning and streaming partition scans on TiKV 9.
//!
//! `RANGE`, `LIST`, `HASH` and nested partition trees share one directory:
//! range routing is a binary search over ordered bounds, hash routing is one
//! remainder lookup, and list routing is one canonical-tuple lookup. Every
//! partition resolves to its own `phys_table_id`, so `DROP PARTITION` destroys
//! one physical range instead of scanning historical rows.
//!
//! Pruned `Append` plans fan out through a bounded window derived from the
//! `kv/flow` congestion window; a 10,000-partition table therefore issues at
//! most `FanoutBudget::max_in_flight` concurrent scans. When `ORDER BY` starts
//! with the range partition key, the ordered plan stops scanning as soon as
//! `LIMIT` rows are collected.
//!
//! Cross-partition `UPDATE` moves use one Percolator transaction and forbid
//! one-phase commit whenever the source and destination physical tables
//! differ. The coordinator locks the old row, deletes it with its indexes,
//! validates destination bounds, inserts the new row with atomic unique-index
//! assertions, and emits the row-trigger sequence.
//!
//! Every host seam is `!Send`: the crate is owned by one `hio` reactor and
//! never creates a thread, lock or shared handle.

mod detach;
mod error;
mod fanout;
mod host;
mod scheme;
mod value;

pub use detach::{
  DetachFsm, DetachPhase, DetachPoll, begin_detach, drop_partition, partition_state, poll_detach,
};
pub use error::{Error, Result};
pub use fanout::{
  AppendOutcome, AppendPlan, FanoutBudget, OrderedAppendOutcome, OrderedAppendPlan,
};
pub use host::{
  IndexKey, OrderCol, PartitionCatalogReq, PartitionHost, RowImage, RowLock, ScanOrder,
  ScanPartOutcome, ScanReq, ScanRow, TriggerEvent, TriggerKind, UniqueIndexSpec,
};
pub use scheme::{
  GLOBAL_INDEX_VALUE_LEN, GLOBAL_INDEX_VALUE_VERSION, GlobalIndexCleanup, IndexScope,
  PARTITION_ID_FLAG, PartBound, PartPred, Partition, PartitionDirectory, PartitionMeta,
  PartitionScheme, PartitionState, PartitionStrategy, PrunedPart, PublicationIdentity, SchemeCfg,
  TierPlacement, decode_partition_id, encode_partition_id, rebind_partition_id,
};
pub use value::{
  BoundValue, DecimalKey, FloatKey, NullRoute, PartValue, ValueKind, hash_remainder,
};
