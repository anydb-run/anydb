//! Declarative partitioning and materialized views for PostgreSQL 19 on TiKV 9.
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
//! validates destination bounds and unique constraints, inserts the new row,
//! and emits the PostgreSQL trigger sequence.
//!
//! Materialized views refresh by an atomic `phys_table_id` swap plus one range
//! destruction, or concurrently by a unique-key outer match applied as a
//! minimal `DELETE`/`UPDATE`/`INSERT` set in one transaction. Opt-in CDC
//! maintenance is limited to algebraically maintainable views and serialized by
//! the `SYS_IVM_LEASE` single-writer lease.
//!
//! Every host seam is `!Send`: the crate is owned by one `hio` reactor and
//! never creates a thread, lock or shared handle.

mod detach;
mod error;
mod fanout;
mod host;
mod ivm;
mod matview;
mod move_row;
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
  DestroyHost, DiffOutcome, DiffReq, IndexKey, IvmApplyReq, IvmHost, IvmMutation, MatViewHost,
  MoveHost, OrderCol, PartitionCatalogReq, PartitionHost, RowImage, ScanOrder, ScanPartOutcome,
  ScanReq, ScanRow, SnapshotReq, SnapshotRow, SwapPhysReq, TriggerEvent, TriggerKind,
  UniqueIndexSpec, UniqueProbe,
};
pub use ivm::{
  AggKind, BaseEvent, IVM_LEASE_FORMAT, IVM_LEASE_KEY_LEN, IVM_LEASE_LEN, IvmAction, IvmFeature,
  IvmLease, IvmLeaseGuard, IvmVerdict, JoinShape, LEASE_NO_OWNER, LeaseId, LeaseWindow, ViewShape,
  acquire, action_for, ivm_lease_key, mark_applied, release, renew,
};
pub use matview::{
  ConcurrentRefreshOutcome, FullRefreshOutcome, MatView, UniqueIndex, refresh_concurrently,
  refresh_full, validate_concurrent,
};
pub use move_row::{MoveOutcome, MovePlan, move_row};
pub use scheme::{
  PartBound, PartPred, Partition, PartitionDirectory, PartitionMeta, PartitionScheme,
  PartitionState, PartitionStrategy, PrunedPart, PublicationIdentity, SchemeCfg, TierPlacement,
};
pub use value::{BoundValue, DecimalKey, FloatKey, PartValue, ValueKind, hash_remainder};
