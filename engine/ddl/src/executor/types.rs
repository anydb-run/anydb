//! Shared executor types and descriptor helpers.

use std::time::{Duration, Instant};

use anydb_base::{ColId, DatabaseId, KeyRange, OrgId, ScopeId, TableId, TimeoutBudget};
use anydb_catalog::{
  CatalogNameKind, ColumnMeta, FIRST_USER_OID, FIRST_USER_PHYS_TABLE_ID, IndexMeta,
  IndexState, SchemaState, TableExtList, TableMeta, meta_name_key, obj_key, oid_key, oid_value,
};
use anydb_kv::{GcPd, GetReq, KvClient, KvError, MutationEntry, ReadMode};
use anydb_kv_proto::kvrpcpb::Assertion;
use anydb_store::{decode_row, index_scope_range};
use hio_sync::{AbortSource, AbortToken};

use super::DdlExecutor;
use crate::{error::{Error, Result}, job::AddColumnMode};

/// Maximum keys loaded per snapshot page during chunked flashback.
pub(crate) const FLASHBACK_SCAN_PAGE: u32 = 1_024;
/// Maximum mutations committed by one bounded flashback batch.
pub(crate) const FLASHBACK_COMMIT_BATCH: usize = 512;
pub use anydb_catalog::handle_col;
/// Backfill scan back-pressure threshold in milliseconds.
///
/// A zero threshold lets a backfill scan keep preempting online traffic on a
/// busy Region. Fifty milliseconds keeps the reorg on the same cluster while
/// bounding the extra latency of foreground reads and writes.
pub(crate) const BACKFILL_BUSY_THRESHOLD_MS: u32 = 50;
/// Default cap on concurrent region scans of one B-tree index backfill.
pub(crate) const DEFAULT_BACKFILL_CONCURRENCY: usize = 4;
/// Default in-memory byte budget of one local backfill sort run.
pub(crate) const DEFAULT_BACKFILL_SORT_BYTE: usize = 8 * 1024 * 1024;
/// Write batches between two durable backfill checkpoints.
pub(crate) const CHECKPOINT_BATCH_CNT: u32 = 32;
/// Wall-clock interval between two durable backfill checkpoints.
pub(crate) const CHECKPOINT_INTERVAL_MS: u64 = 2_000;

/// Decides when a running backfill persists its durable cursor.
///
/// The job row is written every few batches instead of in every data
/// transaction: a checkpoint costs one extra CAS and one lock mutation, while a
/// crash only repeats at most [`CHECKPOINT_BATCH_CNT`] idempotent batches.
#[derive(Debug)]
pub(crate) struct CheckpointCadence {
  batch: u32,
  started: Instant,
}

impl Default for CheckpointCadence {
  fn default() -> Self {
    Self {
      batch: 0,
      started: Instant::now(),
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
    if self.batch < CHECKPOINT_BATCH_CNT
      && self.started.elapsed() < Duration::from_millis(CHECKPOINT_INTERVAL_MS)
    {
      return false;
    }
    self.batch = 0;
    self.started = Instant::now();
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
  pub const fn for_table(meta: &TableMeta) -> Self {
    Self {
      org_id: meta.org_id,
      db_id: meta.db_id,
      table_id: meta.table_id,
    }
  }
}

/// Result of one catalog-changing DDL.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DdlOutcome {
  /// Commit timestamp shared by the catalog row and the data transaction.
  pub commit_ts: u64,
  /// New table schema version.
  pub table_version: u64,
  /// Physical table id that becomes unreachable, when a swap happened.
  pub old_phys_table_id: i64,
  /// New physical table id, absent for `DROP TABLE`.
  pub new_phys_table_id: Option<i64>,
  /// Old Mode A scope, absent for Mode B.
  pub old_scope_id: Option<u64>,
  /// New Mode A scope, absent for Mode B and `DROP TABLE`.
  pub new_scope_id: Option<u64>,
  /// Queued GC task, when ranges became unreachable.
  pub gc_task_id: Option<u64>,
  /// Logical byte counters to clear on commit.
  pub reset_byte_li: Vec<ResetTableByte>,
}

/// Inputs of one durable job-backed `ADD COLUMN` call.
#[derive(Debug, Clone, PartialEq)]
pub struct AddColumnJobReq {
  /// Explicit job identifier when resuming or replaying a previously created
  /// task. `None` always creates a brand-new task and rejects any unfinished
  /// add-column job on the same table.
  pub task_id: Option<u64>,
  /// Full bound column definition.
  pub column: ColumnMeta,
  /// Execution strategy captured in the durable job specification.
  pub mode: AddColumnMode,
  /// Primary-key column used to open the table store.
  pub handle_col: ColId,
}

/// Report of one `ADD COLUMN`.
#[derive(Debug, Clone, PartialEq)]
pub struct AddColumnReport {
  /// Descriptor with the new column and a bumped table version.
  pub meta: TableMeta,
  /// Commit timestamp of the catalog write.
  pub commit_ts: u64,
  /// Durable job identifier owning this column transition.
  pub job_id: Option<u64>,
  /// Backfill job for a volatile default, generated column, or pre-publish
  /// `NOT NULL` barrier scan; absent for a published metadata-only column.
  pub backfill: Option<BackfillJob>,
  /// Lifecycle states the column passed through, ending at `Public`.
  pub state_li: Vec<SchemaState>,
}

/// Report of one `DROP COLUMN`.
#[derive(Debug, Clone, PartialEq)]
pub struct DropColumnReport {
  /// Descriptor with the column slot marked dropped.
  pub meta: TableMeta,
  /// Commit timestamp of the final state transition.
  pub commit_ts: u64,
  /// Lifecycle states the column passed through, ending at `Absent`.
  pub state_li: Vec<SchemaState>,
}

/// Result of one online `CREATE INDEX`.
#[derive(Debug, Clone, PartialEq)]
pub struct CreateIndexReport {
  /// Descriptor with the index in `Public` state.
  pub meta: TableMeta,
  /// Commit timestamp of the final state transition.
  pub commit_ts: u64,
  /// Rows visited by the snapshot backfill.
  pub backfilled_n: usize,
  /// Persisted `SYS_DDL_JOB` identifier.
  pub job_id: u64,
  /// Shard that holds the job row.
  pub shard: u16,
}

/// Report of one online `DROP INDEX`.
#[derive(Debug, Clone, PartialEq)]
pub struct DropIndexReport {
  /// Descriptor with the index removed.
  pub meta: TableMeta,
  /// Commit timestamp of the final state transition.
  pub commit_ts: u64,
  /// Persisted `SYS_DDL_JOB` identifier.
  pub job_id: u64,
  /// Shard that holds the job row.
  pub shard: u16,
  /// Queued GC task, when the index range became unreachable.
  pub gc_task_id: Option<u64>,
  /// Lifecycle states the index passed through, ending at `Absent`.
  pub state_li: Vec<IndexState>,
}

/// Batched rewrite of rows whose new column needs a per-row value.
#[derive(Debug, Clone, PartialEq)]
pub struct BackfillJob {
  /// Durable `SYS_DDL_JOB` identifier owning this backfill, when job-backed.
  pub job_id: Option<u64>,
  /// Persisted execution mode read strictly from the durable job.
  pub mode: AddColumnMode,
  /// Descriptor that already contains the new column.
  pub table: TableMeta,
  /// New column, without a constant default.
  pub column: ColumnMeta,
  /// Primary-key column used to open the table store.
  pub handle_col: ColId,
  /// Last committed scan cursor; empty starts at the beginning of the span.
  pub cursor: Vec<u8>,
  /// Rows processed before `cursor`.
  pub applied_n: u64,
}

/// Outcome of one flashback.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct FlashbackOutcome {
  /// Rows rewritten to their target value.
  pub applied_n: usize,
  /// Rows deleted because they did not exist at the target.
  pub deleted_n: usize,
  /// Whether the Region-level hook ran instead of the diff apply.
  pub isolated: bool,
  /// Commit timestamp of the diff apply.
  pub commit_ts: u64,
}

/// Target of one schema convergence wait.
///
/// The epoch is the PD TSO commit timestamp of one published descriptor change,
/// so it uniquely identifies that change across every database and org. A node
/// that reports a lower `applied_control_ts` has not consumed the change yet.
/// `org_id` and `db_id` name the published change for diagnostics only and
/// never take part in the barrier comparison.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SchemaEpoch {
  /// Org whose descriptor was published (diagnostic only).
  pub org_id: OrgId,
  /// Database whose descriptor was published (diagnostic only).
  pub db_id: DatabaseId,
  /// Commit TSO every live node must have consumed.
  pub epoch: u64,
}

/// Deadline and cancellation shared by one long-running DDL call.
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
  /// Mode A isolation scope of that physical table.
  pub scope_id: Option<ScopeId>,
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

/// One online DDL request bound to the PD handle that pins history.
///
/// Keeping the handle beside the request keeps the entry-point argument list
/// short while making the barrier source explicit at every call site.
pub struct SafePointReq<'a, R, P: GcPd> {
  /// GC control plane that owns the barrier.
  pub pd: &'a P,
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
pub async fn load_table<B: KvClient>(
  backend: &B,
  org_id: u64,
  db_id: u64,
  schema_id: u64,
  table_id: u64,
  budget: TimeoutBudget,
) -> Result<Option<TableMeta>> {
  let ts = backend.tso().await?;
  Ok(
    read_table_at(backend, (org_id, db_id, schema_id, table_id), ts, budget)
      .await?
      .map(|(meta, ..)| meta),
  )
}

/// Reads one table descriptor, its dialect extensions, and the catalog epoch
/// its value was published under at `ts`.
pub(crate) async fn read_table_at<B: KvClient>(
  backend: &B,
  id: (u64, u64, u64, u64),
  ts: u64,
  budget: TimeoutBudget,
) -> Result<Option<(TableMeta, TableExtList, u64)>> {
  let (org_id, db_id, schema_id, table_id) = id;
  let key = obj_key(org_id, db_id, schema_id, table_id);
  let value_li = backend
    .get(GetReq {
      key_li: vec![key],
      ts,
      mode: ReadMode::Leader,
      budget,
      now: Instant::now(),
      request_source: Some(crate::INTERNAL_DDL_SOURCE),
    })
    .await?;
  match value_li.into_iter().next().flatten() {
    Some(raw) => {
      let (meta, ext_li, epoch) = TableMeta::decode_with_ext_epoch(&raw)?;
      Ok(Some((meta, ext_li, epoch)))
    }
    None => Ok(None),
  }
}

impl<B: KvClient> DdlExecutor<B> {
  /// Reads one descriptor and raises the published epoch to the stored value.
  ///
  /// Another node or an earlier process incarnation may own a higher epoch
  /// than the value this executor captured at construction; observing every
  /// descriptor read keeps later rewrites monotonic without a second round
  /// trip.
  pub(crate) async fn read_table(
    &self,
    id: (u64, u64, u64, u64),
    ts: u64,
    budget: TimeoutBudget,
  ) -> Result<Option<(TableMeta, TableExtList)>> {
    let Some((meta, ext_li, epoch)) = read_table_at(&self.backend, id, ts, budget).await? else {
      return Ok(None);
    };
    let (org_id, db_id) = (OrgId::new(id.0), DatabaseId::new(id.1));
    self.observe_catalog_epoch(org_id, db_id, epoch);
    Ok(Some((meta, ext_li)))
  }

  /// Reads the current descriptor and rejects a missing table.
  pub(crate) async fn read_current(
    &self,
    meta: &TableMeta,
    ts: u64,
    budget: TimeoutBudget,
  ) -> Result<(TableMeta, TableExtList)> {
    self
      .read_table(
        (
          meta.org_id.get(),
          meta.db_id.get(),
          meta.schema_id.get(),
          meta.table_id.get(),
        ),
        ts,
        budget,
      )
      .await?
      .ok_or(Error::TableNotFound(meta.table_id.get()))
  }
}

/// Rejects a descriptor that moved its physical identity.
pub(crate) fn validate_same_identity(current: &TableMeta, meta: &TableMeta) -> Result<()> {
  if current.phys_table_id != meta.phys_table_id || current.scope_id != meta.scope_id {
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
) -> Result<Vec<MutationEntry>> {
  let obj = obj_key(
    meta.org_id.get(),
    meta.db_id.get(),
    meta.schema_id.get(),
    meta.table_id.get(),
  );
  let value = meta.encode_with_ext(catalog_epoch, ext_li)?;
  let mut out = vec![MutationEntry::put(&obj, &value)];
  let name = meta_name_key(
    meta.org_id.get(),
    meta.db_id.get(),
    meta.schema_id.get(),
    CatalogNameKind::Table,
    meta.name.as_str(),
  );
  out.push(
    MutationEntry::put(&name, &meta.table_id.get().to_be_bytes())
      .with_assertion(Assertion::NotExist),
  );
  if meta.pg_oid >= FIRST_USER_OID {
    let oid = oid_key(meta.org_id.get(), meta.db_id.get(), meta.pg_oid);
    let oid_body = oid_value(
      meta.org_id.get(),
      meta.db_id.get(),
      meta.schema_id.get(),
      meta.table_id.get(),
    );
    out.push(MutationEntry::put(&oid, &oid_body));
  }
  Ok(out)
}

/// Rejects descriptors the executor cannot publish.
pub(crate) fn validate_table(meta: &TableMeta) -> Result<()> {
  if meta.phys_table_id < FIRST_USER_PHYS_TABLE_ID {
    return Err(Error::InvalidTable(
      "physical table id must be at least 1024",
    ));
  }
  if meta.scope_id == Some(ScopeId(0)) {
    return Err(Error::InvalidTable("Mode A scope id must be non-zero"));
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
    Error::Kv(
      KvError::Conflict
      | KvError::KeyLocked(_)
      | KvError::Deadlock
      // A `NotExist` assertion loss means a concurrent writer created the
      // key; re-reading at a fresh timestamp can make the CAS succeed.
      | KvError::AlreadyExist
    )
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

/// Ranges of every secondary index of one Mode A scope.
pub(crate) fn index_range_li(meta: &TableMeta, scope: ScopeId) -> Result<Vec<KeyRange>> {
  Ok(
    index_id_li(meta)?
      .into_iter()
      .map(|index_id| index_scope_range(meta.phys_table_id, index_id, Some(scope)))
      .collect(),
  )
}

/// Decodes one row through the dense column-type lookup table.
pub(crate) fn decode_projected(
  store: &anydb_store::TableStore,
  raw: &[u8],
  projection: &[ColId],
  aad: anydb_store::RowKeyAad<'_>,
) -> Result<Vec<(ColId, anydb_base::OwnedDatum)>> {
  Ok(decode_row(raw, projection, store.meta(), aad)?)
}
