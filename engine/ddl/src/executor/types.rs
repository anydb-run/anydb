//! Shared executor types and descriptor helpers.

use std::time::Instant;

use anydb_base::{ColId, DatabaseId, KeyRange, ScopeId, TableId, TenantId, TimeoutBudget};
use anydb_catalog::{
  ColumnMeta, FIRST_USER_OID, FIRST_USER_PHYS_TABLE_ID, IndexMeta, IndexState, SchemaState,
  TableExtList, TableMeta, obj_key, oid_key, oid_value,
};
use anydb_kv::{GetReq, KvClient, KvError, MutationEntry, ReadMode};
use anydb_store::{decode_row, index_scope_range};
use anydb_tuple::RowV2;
use hio_sync::{AbortSource, AbortToken};

use super::DdlExecutor;
use crate::error::{Error, Result};

/// Maximum keys loaded per snapshot page during chunked flashback.
pub(crate) const FLASHBACK_SCAN_PAGE: u32 = 1_024;
/// Maximum mutations committed by one bounded flashback batch.
pub(crate) const FLASHBACK_COMMIT_BATCH: usize = 512;

/// One half-open logical range handed to a backfill scan task.
pub(crate) type BackfillRange = (Vec<u8>, Vec<u8>);

/// Logical byte counters a DDL commit must reset immediately.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ResetTableByte {
  /// Owning tenant.
  pub tenant_id: TenantId,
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
      tenant_id: meta.tenant_id,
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

/// Report of one `ADD COLUMN`.
#[derive(Debug, Clone, PartialEq)]
pub struct AddColumnReport {
  /// Descriptor with the new column and a bumped table version.
  pub meta: TableMeta,
  /// Commit timestamp of the catalog write.
  pub commit_ts: u64,
  /// Backfill job for a volatile default, absent for a constant default.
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
  /// Descriptor that already contains the new column.
  pub table: TableMeta,
  /// New column, without a constant default.
  pub column: ColumnMeta,
  /// Primary-key column used to open the table store.
  pub handle_col: ColId,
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

/// Target and authorization of one flashback request.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FlashbackTarget {
  /// Historical timestamp to restore.
  pub target_ts: u64,
  /// Whether the caller proved administrator authorization.
  pub authorized: bool,
}

/// Region-level flashback hook used only for isolated physical tables.
///
/// The methods are asynchronous `!Send` RPITIT so a real TiKV 9 client can
/// issue `KvPrepareFlashbackToVersion` and `KvFlashbackToVersion` without
/// blocking the reactor thread.
pub trait RegionFlashbackHook {
  /// Freezes the Region and kills conflicting locks.
  fn prepare(
    &mut self,
    phys_table_id: i64,
    target_ts: u64,
    budget: TimeoutBudget,
    abort: &AbortToken,
  ) -> impl Future<Output = Result<()>>;

  /// Runs the Region flashback and returns its commit timestamp.
  fn flashback(
    &mut self,
    phys_table_id: i64,
    target_ts: u64,
    budget: TimeoutBudget,
    abort: &AbortToken,
  ) -> impl Future<Output = Result<u64>>;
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
  tenant_id: u64,
  db_id: u64,
  schema_id: u64,
  table_id: u64,
  budget: TimeoutBudget,
) -> Result<Option<TableMeta>> {
  let ts = backend.tso().await?;
  Ok(
    read_table_at(backend, (tenant_id, db_id, schema_id, table_id), ts, budget)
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
  let (tenant_id, db_id, schema_id, table_id) = id;
  let key = obj_key(tenant_id, db_id, schema_id, table_id);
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
    let (tenant_id, db_id) = (TenantId::new(id.0), DatabaseId::new(id.1));
    self.observe_catalog_epoch(tenant_id, db_id, epoch);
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
          meta.tenant_id.get(),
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
    meta.tenant_id.get(),
    meta.db_id.get(),
    meta.schema_id.get(),
    meta.table_id.get(),
  );
  let value = meta.encode_with_ext(catalog_epoch, ext_li)?;
  let mut out = vec![MutationEntry::put(&obj, &value)];
  if meta.pg_oid >= FIRST_USER_OID {
    let oid = oid_key(meta.tenant_id.get(), meta.db_id.get(), meta.pg_oid);
    let oid_body = oid_value(
      meta.tenant_id.get(),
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

/// Re-uses the row decoder to distinguish an absent column from SQL `NULL`.
pub(crate) fn row_has_column(raw: &[u8], col_id: ColId) -> Result<bool> {
  let row = RowV2::parse(raw).map_err(|err| Error::Kv(KvError::Tuple(err)))?;
  let id = i64::from(col_id.get());
  Ok(row.get(id).is_ok_and(|value| value.is_some()) || row.is_null(id))
}

/// Decodes one row through the dense column-type lookup table.
pub(crate) fn decode_projected(
  store: &anydb_store::TableStore,
  raw: &[u8],
  projection: &[ColId],
) -> Result<Vec<(ColId, anydb_base::OwnedDatum)>> {
  Ok(decode_row(raw, projection, store.meta())?)
}

/// Smallest key strictly above `key`.
pub(crate) fn successor(key: &[u8]) -> Vec<u8> {
  let mut out = Vec::with_capacity(key.len().saturating_add(1));
  out.extend_from_slice(key);
  out.push(0);
  out
}
