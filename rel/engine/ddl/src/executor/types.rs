//! Shared executor types and descriptor helpers.

use std::time::{Duration, Instant};

use anydb_base::{
  ColId, DatabaseId, KeyRange, OrgId, OwnedDatum, TableId, TimeoutBudget, now_instant,
};
use anydb_catalog::{
  CatalogMutation, CatalogNameKind, ColumnMeta, FIRST_USER_OID, FIRST_USER_PHYS_TABLE_ID,
  IndexMeta, SchemaState, TableExtList, TableMeta, meta_name_key, obj_key, oid_key, oid_value,
};
use anydb_spi_kv::{KvErr, KvStore, KvTxn, WriteCond};
use anydb_spi_rel::IndexState;
use anydb_spi_type::DeadlineMs;
use anydb_store::{TableStore, index_range};
use anydb_tuple::RowKeyAad;
use hio_sync::{AbortSource, AbortToken};
use hlc_clock::HlcTs;

use super::DdlExecutor;
use crate::{
  error::{Error, Result},
  gc::SafePointPlane,
  job::AddColumnMode,
};

/// Maximum keys loaded per snapshot page during chunked flashback.
pub(crate) const FLASHBACK_SCAN_PAGE: u32 = 1_024;
/// Maximum mutations committed by one bounded flashback batch.
pub(crate) const FLASHBACK_COMMIT_BATCH: usize = 512;
/// Default cap on concurrent range scans of one B-tree index backfill.
pub(crate) const DEFAULT_BACKFILL_CONCURRENCY: usize = 4;
/// Default in-memory byte budget of one local backfill sort run.
pub(crate) const DEFAULT_BACKFILL_SORT_BYTE: usize = 8 * 1024 * 1024;
/// Write batches between two durable backfill checkpoints.
pub(crate) const CHECKPOINT_BATCH_CNT: u32 = 32;
/// Wall-clock interval between two durable backfill checkpoints.
pub(crate) const CHECKPOINT_INTERVAL_MS: u64 = 2_000;

/// Current monotonic timestamp of the executor cadence clock.
///
/// Inside an executor this follows the virtual monotonic clock, and outside one
/// it falls back to the host monotonic clock, so a cadence never loses its
/// deadline when no executor context is entered.
#[inline]
pub fn cadence_now() -> Instant {
  now_instant()
}

/// Reports whether `interval_ms` elapsed between two cadence timestamps.
#[inline]
pub fn cadence_due(started: Instant, now: Instant, interval_ms: u64) -> bool {
  now.saturating_duration_since(started) >= Duration::from_millis(interval_ms)
}

/// Monotonic interval timer shared by barrier renewal and job checkpointing.
#[derive(Debug)]
pub(crate) struct Cadence {
  started: Instant,
}

impl Cadence {
  /// Starts a cadence at the current monotonic timestamp.
  pub(crate) fn start() -> Self {
    Self {
      started: cadence_now(),
    }
  }

  /// Reports whether `interval_ms` elapsed since the last mark.
  pub(crate) fn reached(&self, interval_ms: u64) -> bool {
    cadence_due(self.started, cadence_now(), interval_ms)
  }

  /// Moves the cadence mark to the current monotonic timestamp.
  pub(crate) fn reset(&mut self) {
    self.started = cadence_now();
  }
}

/// Decides when a running backfill persists its durable cursor.
///
/// The job row is written every few batches instead of in every data
/// transaction: a checkpoint costs one extra CAS and one lock mutation, while a
/// crash only repeats at most [`CHECKPOINT_BATCH_CNT`] idempotent batches.
#[derive(Debug)]
pub(crate) struct CheckpointCadence {
  batch: u32,
  interval: Cadence,
}

impl Default for CheckpointCadence {
  fn default() -> Self {
    Self {
      batch: 0,
      interval: Cadence::start(),
    }
  }
}

impl CheckpointCadence {
  /// Starts a cadence at the first batch of one job.
  pub(crate) fn new() -> Self {
    Self::default()
  }

  /// Records one committed batch and reports whether a checkpoint is due.
  pub(crate) fn due(&mut self) -> bool {
    self.batch = self.batch.saturating_add(1);
    let interval_due = self.interval.reached(CHECKPOINT_INTERVAL_MS);
    if self.batch < CHECKPOINT_BATCH_CNT && !interval_due {
      return false;
    }
    self.batch = 0;
    self.interval.reset();
    true
  }
}

/// One half-open logical range handed to a backfill scan task.
pub(crate) type BackfillRange = (Vec<u8>, Vec<u8>);

/// Logical byte counters a DDL commit must reset immediately.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ResetTableByte {
  /// Owning org.
  pub org_id: OrgId,
  /// Owning database.
  pub db_id: DatabaseId,
  /// Table whose logical bytes go to zero.
  pub table_id: TableId,
}

impl ResetTableByte {
  /// Builds the reset marker of one table descriptor.
  #[inline]
  pub(crate) const fn for_table(meta: &TableMeta) -> Self {
    Self {
      org_id: meta.org_id,
      db_id: meta.db_id,
      table_id: meta.table_id,
    }
  }
}

/// Commit result of a structural DDL mutation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DdlOutcome {
  /// Commit timestamp recorded in the catalog diff.
  pub commit_ts: u64,
  /// Table descriptor version after the mutation.
  pub table_version: u64,
  /// Physical table identifier owned before the mutation.
  pub old_phys_table_id: i64,
  /// Physical table identifier active after the mutation, if the table survives.
  pub new_phys_table_id: Option<i64>,
  /// Durable GC task identifier written in the same transaction, if any.
  pub gc_task_id: Option<u64>,
  /// Logical byte counters that must return to zero immediately on commit.
  pub reset_byte_li: Vec<ResetTableByte>,
}

/// Inputs of one durable `ADD COLUMN` job request.
#[derive(Debug, Clone)]
pub struct AddColumnJobReq {
  /// Caller-supplied durable job identifier to resume; `None` starts a fresh job.
  pub task_id: Option<u64>,
  /// Column definition to add when starting a new job.
  pub column: ColumnMeta,
  /// Execution mode selected when starting a new job.
  pub mode: AddColumnMode,
  /// Row handle column of the table.
  pub handle_col: ColId,
}

/// State transitions emitted by an online `ADD COLUMN`.
#[derive(Debug, Clone, PartialEq)]
pub struct AddColumnReport {
  /// Latest table descriptor persisted by this call.
  pub meta: TableMeta,
  /// Last descriptor commit timestamp observed by this call.
  pub commit_ts: u64,
  /// Durable `SYS_DDL_JOB` identifier owning this add-column flow, if any.
  pub job_id: Option<u64>,
  /// Present when a `WriteReorg` barrier requires a session-evaluated backfill.
  pub backfill: Option<BackfillJob>,
  /// States traversed while running this call.
  pub state_li: Vec<SchemaState>,
}

/// State transitions emitted by an online `DROP COLUMN`.
#[derive(Debug, Clone, PartialEq)]
pub struct DropColumnReport {
  /// Latest table descriptor persisted by this call.
  pub meta: TableMeta,
  /// Last descriptor commit timestamp observed by this call.
  pub commit_ts: u64,
  /// States traversed while dropping the column.
  pub state_li: Vec<SchemaState>,
}

/// Resumable volatile-default backfill handed to the caller at `WriteReorg`.
#[derive(Debug, Clone, PartialEq)]
pub struct BackfillJob {
  /// Durable `SYS_DDL_JOB` identifier whose cursor stores resume progress.
  pub job_id: Option<u64>,
  /// Persisted execution mode controlling post-backfill barrier behavior.
  pub mode: AddColumnMode,
  /// Descriptor pinned at `WriteReorg`.
  pub table: TableMeta,
  /// Column being backfilled.
  pub column: ColumnMeta,
  /// Row handle column.
  pub handle_col: ColId,
  /// Resumable primary-key cursor if this job is continuing from an earlier pass.
  pub cursor: Vec<u8>,
  /// Historical row count already backfilled before resuming.
  pub applied_n: u64,
}

/// Outcome of an online index creation.
#[derive(Debug, Clone, PartialEq)]
pub struct CreateIndexReport {
  /// Latest table descriptor published by this call.
  pub meta: TableMeta,
  /// Last descriptor commit timestamp observed by this call.
  pub commit_ts: u64,
  /// Historical rows backfilled while building the index.
  pub backfilled_n: usize,
  /// Encoded index entry bytes committed during backfill or graph delta growth.
  pub backfilled_byte: u64,
  /// Durable job identifier written under `SYS_DDL_JOB`.
  pub job_id: u64,
  /// Shard that ordered the job.
  pub shard: u16,
}

/// Outcome of an online index drop.
#[derive(Debug, Clone, PartialEq)]
pub struct DropIndexReport {
  /// Latest table descriptor published by this call.
  pub meta: TableMeta,
  /// Last descriptor commit timestamp observed by this call.
  pub commit_ts: u64,
  /// Durable job identifier written under `SYS_DDL_JOB`.
  pub job_id: u64,
  /// Shard that ordered the job.
  pub shard: u16,
  /// Durable GC task scheduled once the index reached `Absent`.
  pub gc_task_id: Option<u64>,
  /// States traversed while retiring the index.
  pub state_li: Vec<IndexState>,
}

/// Outcome of a shared or isolated table flashback.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FlashbackOutcome {
  /// Rows written or restored.
  pub applied_n: usize,
  /// Keys deleted because they did not exist at the target timestamp.
  pub deleted_n: usize,
  /// True when flashback ran on a whole-database isolated keyspace.
  pub isolated: bool,
  /// Commit timestamp observed by readers after the restore completed.
  pub commit_ts: u64,
}

/// Schema fence produced by one published DDL mutation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SchemaEpoch {
  /// Org whose schema epoch advanced.
  pub org_id: OrgId,
  /// Database whose schema epoch advanced.
  pub db_id: DatabaseId,
  /// Commit timestamp of the published schema change.
  pub epoch: u64,
}

/// Deadline and cancellation token shared by one DDL call.
#[derive(Debug, Clone, Copy)]
pub struct DdlCall<'a> {
  /// Statement or transaction deadline.
  pub budget: TimeoutBudget,
  /// Cooperative cancellation token.
  pub abort: &'a AbortToken,
}

/// Explicit physical target of one HNSW build.
///
/// A partitioned index stores every leaf row in the parent physical graph, so
/// the caller overrides the descriptor's own physical identity with the parent
/// one before the online build starts.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct HnswBuildTarget {
  /// Physical table that owns the graph and index rows.
  pub phys_table_id: i64,
}

/// Deadline and explicit physical target of one partitioned HNSW build.
#[derive(Debug, Clone, Copy)]
pub struct HnswBuildCall<'a> {
  /// Statement or transaction deadline.
  pub call: DdlCall<'a>,
  /// Physical key space shared by every leaf partition.
  pub target: HnswBuildTarget,
}

/// One online index request bound to its text-search host.
pub struct IndexBuildReq<'a, G> {
  /// Deadline and cancellation of the statement.
  pub call: DdlCall<'a>,
  /// Host that owns a GIN builder.
  pub gin: &'a mut G,
}

/// One online DDL request bound to the safe-point plane that pins history.
///
/// Keeping the plane beside the request keeps the entry-point argument list
/// short while making the barrier source explicit at every call site.
pub struct SafePointReq<'a, R, P: SafePointPlane> {
  /// GC safe-point plane that owns the barrier.
  pub safe_point: &'a P,
  /// Request the barrier protects.
  pub req: R,
}

/// Target and authorization of one flashback request.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FlashbackTarget {
  /// Historical timestamp to restore.
  pub target_ts: u64,
  /// Whether the caller proved administrator authorization.
  pub authorized: bool,
}

/// Creates an un-aborted token for entry points that do not expose one.
pub(crate) fn detached_abort() -> AbortToken {
  AbortSource::new().token()
}

/// Moves one index or column to its next online phase.
pub(crate) fn set_index_state(
  meta: &mut TableMeta,
  index_id: anydb_base::IndexId,
  state: IndexState,
) -> Result<()> {
  let index = meta
    .index_li
    .iter_mut()
    .find(|index| index.index_id == index_id)
    .ok_or(Error::InvalidTable("index is not part of the descriptor"))?;
  index.state = state;
  Ok(())
}

/// Whether two descriptors describe the same index build.
pub(crate) fn same_index_definition(left: &IndexMeta, right: &IndexMeta) -> bool {
  left.index_id == right.index_id
    && left.name == right.name
    && left.pg_oid == right.pg_oid
    && left.key_col_li == right.key_col_li
    && left.key_attr_li == right.key_attr_li
    && left.include_col_li == right.include_col_li
    && left.unique == right.unique
    && left.nulls_not_distinct == right.nulls_not_distinct
    && left.kind == right.kind
    && left.expr_raw == right.expr_raw
    && left.pred_raw == right.pred_raw
}

/// Loads one table descriptor through a fresh point read.
pub async fn load_table<B: KvStore>(
  backend: &B,
  org_id: u64,
  db_id: u64,
  schema_id: u64,
  table_id: u64,
  budget: TimeoutBudget,
) -> Result<Option<TableMeta>> {
  Ok(
    read_table_at(backend, (org_id, db_id, schema_id, table_id), None, budget)
      .await?
      .map(|(meta, ..)| meta),
  )
}

/// Reads one table descriptor, its dialect extensions, and the catalog epoch
/// at `read_ts` (or latest committed when `None`).
pub(crate) async fn read_table_at<B: KvStore>(
  backend: &B,
  id: (u64, u64, u64, u64),
  read_ts: Option<HlcTs>,
  budget: TimeoutBudget,
) -> Result<Option<(TableMeta, TableExtList, u64)>> {
  let (org_id, db_id, schema_id, table_id) = id;
  let key = obj_key(org_id, db_id, schema_id, table_id);
  let deadline = budget.effective_deadline_checked()?;
  let raw = backend.get(&key, read_ts, deadline).await?;
  match raw {
    Some(bytes) => {
      let (meta, ext_li, epoch) = TableMeta::decode_with_ext_epoch(&bytes)?;
      Ok(Some((meta, ext_li, epoch)))
    }
    None => Ok(None),
  }
}

/// Reads one table descriptor inside an open transaction `txn`.
pub(crate) async fn read_table_in_txn<T: KvTxn>(
  txn: &T,
  id: (u64, u64, u64, u64),
  deadline: Option<DeadlineMs>,
) -> Result<Option<(TableMeta, TableExtList, u64)>> {
  let (org_id, db_id, schema_id, table_id) = id;
  let key = obj_key(org_id, db_id, schema_id, table_id);
  let raw = txn.get(&key, deadline).await?;
  match raw {
    Some(bytes) => {
      let (meta, ext_li, epoch) = TableMeta::decode_with_ext_epoch(&bytes)?;
      Ok(Some((meta, ext_li, epoch)))
    }
    None => Ok(None),
  }
}

impl<B: KvStore, W: super::LocalWatermarkSource> DdlExecutor<B, W> {
  /// Reads one descriptor at `read_ts` (or latest) and raises the observed epoch.
  pub(crate) async fn read_table_at(
    &self,
    id: (u64, u64, u64, u64),
    read_ts: Option<HlcTs>,
    budget: TimeoutBudget,
  ) -> Result<Option<(TableMeta, TableExtList)>> {
    let Some((meta, ext_li, epoch)) = read_table_at(&self.backend, id, read_ts, budget).await?
    else {
      return Ok(None);
    };
    let (org_id, db_id) = (OrgId::new(id.0), DatabaseId::new(id.1));
    self.observe_catalog_epoch(org_id, db_id, epoch);
    Ok(Some((meta, ext_li)))
  }

  /// Reads the latest committed descriptor and rejects a missing table.
  pub(crate) async fn read_current_latest(
    &self,
    meta: &TableMeta,
    budget: TimeoutBudget,
  ) -> Result<(TableMeta, TableExtList)> {
    self
      .read_table_at(
        (
          meta.org_id.get(),
          meta.db_id.get(),
          meta.schema_id.get(),
          meta.table_id.get(),
        ),
        None,
        budget,
      )
      .await?
      .ok_or(Error::TableNotFound(meta.table_id.get()))
  }

  /// Reads one descriptor inside `txn` and raises the published epoch.
  pub(crate) async fn read_table_in_txn(
    &self,
    txn: &B::Txn,
    id: (u64, u64, u64, u64),
    budget: TimeoutBudget,
  ) -> Result<Option<(TableMeta, TableExtList)>> {
    let deadline = budget.effective_deadline_checked()?;
    let Some((meta, ext_li, epoch)) = read_table_in_txn(txn, id, deadline).await? else {
      return Ok(None);
    };
    let (org_id, db_id) = (OrgId::new(id.0), DatabaseId::new(id.1));
    self.observe_catalog_epoch(org_id, db_id, epoch);
    Ok(Some((meta, ext_li)))
  }

  /// Reads the current descriptor inside `txn` and rejects a missing table.
  pub(crate) async fn read_current_in_txn(
    &self,
    txn: &B::Txn,
    meta: &TableMeta,
    budget: TimeoutBudget,
  ) -> Result<(TableMeta, TableExtList)> {
    self
      .read_table_in_txn(
        txn,
        (
          meta.org_id.get(),
          meta.db_id.get(),
          meta.schema_id.get(),
          meta.table_id.get(),
        ),
        budget,
      )
      .await?
      .ok_or(Error::TableNotFound(meta.table_id.get()))
  }
}

/// Rejects a descriptor that moved its physical identity.
pub(crate) fn validate_same_identity(current: &TableMeta, meta: &TableMeta) -> Result<()> {
  if current.phys_table_id != meta.phys_table_id {
    return Err(Error::InvalidTable(
      "concurrent ddl changed the physical table identity",
    ));
  }
  Ok(())
}

/// Builds the descriptor and reverse-OID mutations of one table.
pub(crate) fn table_pair_li(
  meta: &TableMeta,
  catalog_epoch: u64,
  ext_li: &TableExtList,
) -> Result<Vec<CatalogMutation>> {
  let obj = obj_key(
    meta.org_id.get(),
    meta.db_id.get(),
    meta.schema_id.get(),
    meta.table_id.get(),
  );
  let value = meta.encode_with_ext(catalog_epoch, ext_li)?;
  let mut out = vec![CatalogMutation::put(&obj, &value)];
  let name = meta_name_key(
    meta.org_id.get(),
    meta.db_id.get(),
    meta.schema_id.get(),
    CatalogNameKind::Table,
    meta.name.as_str(),
  );
  out.push(
    CatalogMutation::put(&name, &meta.table_id.get().to_be_bytes()).with_cond(WriteCond::IfAbsent),
  );
  if meta.pg_oid >= FIRST_USER_OID {
    let oid = oid_key(meta.org_id.get(), meta.db_id.get(), meta.pg_oid);
    let oid_body = oid_value(
      meta.org_id.get(),
      meta.db_id.get(),
      meta.schema_id.get(),
      meta.table_id.get(),
    );
    out.push(CatalogMutation::put(&oid, &oid_body));
  }
  Ok(out)
}

/// Rejects descriptors the executor cannot publish.
pub(crate) fn validate_table(meta: &TableMeta) -> Result<()> {
  if meta.phys_table_id < FIRST_USER_PHYS_TABLE_ID {
    return Err(Error::InvalidTable(
      "physical table id must be at least 4096",
    ));
  }
  if meta.pg_oid < FIRST_USER_OID {
    return Err(Error::InvalidTable(
      "pg_oid is reserved for builtin objects",
    ));
  }
  if meta.column_li.iter().any(|column| column.col_id.get() < 1) {
    return Err(Error::InvalidTable("column ids must be at least one"));
  }
  Ok(())
}

/// Whether a bounded write failed because a concurrent writer touched the span.
pub(crate) fn is_retryable_write(error: &Error) -> bool {
  matches!(
    error,
    Error::Kv(KvErr::Conflict | KvErr::KeyLocked | KvErr::AlreadyExists | KvErr::LockTimeout)
  )
}

/// Rejects descriptors whose columns are not strictly ascending by id.
pub(crate) fn validate_column_li(meta: &TableMeta) -> Result<()> {
  let mut previous = 0_u32;
  for column in &meta.column_li {
    let id = column.col_id.get();
    if id <= previous {
      return Err(Error::InvalidTable("column ids must be strictly ascending"));
    }
    previous = id;
  }
  Ok(())
}

/// Converts the catalog index identifiers into the signed width keys use.
pub(crate) fn index_id_li(meta: &TableMeta) -> Result<Vec<i64>> {
  meta
    .index_li
    .iter()
    .map(|index| {
      i64::try_from(index.index_id.get()).map_err(|_| Error::InvalidTable("index id overflows"))
    })
    .collect()
}

/// Ranges of every secondary index of one physical table.
pub(crate) fn index_range_li(meta: &TableMeta) -> Result<Vec<KeyRange>> {
  Ok(
    index_id_li(meta)?
      .into_iter()
      .map(|index_id| index_range(meta.phys_table_id, index_id))
      .collect(),
  )
}

/// Decodes one row through the dense column-type lookup table.
pub(crate) fn decode_projected(
  store: &TableStore,
  raw: &[u8],
  projection: &[ColId],
  aad: RowKeyAad<'_>,
) -> Result<Vec<(ColId, OwnedDatum)>> {
  Ok(store.decode(raw, projection, aad)?)
}
