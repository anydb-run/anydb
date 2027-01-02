//! Declarative partitioning and streaming partition scans on AnyDB KV.
//!
//! `RANGE`, `LIST`, `HASH` and nested partition trees share one directory:
//! range routing is a binary search over ordered bounds, hash routing is one
//! remainder lookup, and list routing is one canonical-tuple lookup. Every
//! partition resolves to its own `phys_table_id`, so `DROP PARTITION` destroys
//! one physical range instead of scanning historical rows.
//!
//! Cross-partition `UPDATE` moves use one distributed transaction and forbid
//! one-phase commit whenever the source and destination physical tables
//! differ. The coordinator locks the old row, deletes it with its indexes,
//! validates destination bounds, inserts the new row with atomic unique-index
//! conditional writes, and emits the row-trigger sequence.
//!
//! Every host seam is `!Send`: the crate is owned by one `hio` reactor and
//! never creates a thread, lock or shared handle.

mod decimal;
mod detach;
mod error;
mod host;
mod scheme;
mod value;

pub use detach::{
  DetachFsm, DetachPhase, DetachPoll, begin_detach, drop_partition, partition_state, poll_detach,
  resume_detach,
};
pub use error::{Error, Result};
pub use host::{
  OrderCol, PartitionCatalogReq, PartitionHost, ScanOrder, ScanPartOutcome, ScanReq, ScanRow,
};
pub use scheme::{
  IndexScope, PartBound, PartPred, Partition, PartitionDirectory, PartitionMeta, PartitionScheme,
  PartitionState, PartitionStrategy, PrunedPart, PublicationIdentity, SchemeCfg, TierPlacement,
};
pub use value::{
  BoundValue, DecimalKey, FloatKey, HASH_ALGO_PG_V1, HASH_COMBINE_MAGIC, HASH_LAYOUT_PG_V1,
  HASH_PARTITION_SEED, NullRoute, PartValue, ValueKind, durable_hash_value, hash_remainder,
  hash_remainder_versioned,
};
