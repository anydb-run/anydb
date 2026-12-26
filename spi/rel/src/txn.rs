//! Catalog, table layout, transaction, scan, and typed static-table contracts.

use core::future::Future;

use anydb_spi_kv::{CommitRes, KeyRange};
use anydb_spi_type::{
  ColId, DatabaseId, Datum, DecodedRow, IndexId, KeyBuf, OrgId, RowScratch, SchemaVer, TableId, Tso,
};

use crate::{
  codec::decode_row_ref_with,
  error::RelResult,
  meta::{DatabaseMeta, SchemaFence, TableMeta, TableSchema},
  row::{Handle, KeyBuilder, RowBatch, RowBuf, RowBuilder, RowBytes, RowRange, ShardKey},
};

/// Read-only catalog view over databases, tables, and reserved static schemas.
pub trait RelCatalog {
  /// Loads the descriptor for `id` inside `db`.
  fn table_meta(&self, db: DatabaseId, id: TableId) -> impl Future<Output = RelResult<TableMeta>>;

  /// Resolves a table by schema and unqualified name.
  fn lookup(
    &self,
    db: DatabaseId,
    schema: &str,
    name: &str,
  ) -> impl Future<Output = RelResult<Option<TableMeta>>>;

  /// Lists all tables visible inside `db`.
  fn list_table(&self, db: DatabaseId) -> impl Future<Output = RelResult<Vec<TableMeta>>>;

  /// Lists all databases owned by `org`.
  fn list_database(&self, org: OrgId) -> impl Future<Output = RelResult<Vec<DatabaseMeta>>>;

  /// Returns the compile-time schema for a reserved static table identifier.
  fn static_schema(&self, id: TableId) -> Option<&'static TableSchema>;

  /// Current monotonic catalog schema version.
  fn schema_ver(&self) -> SchemaVer;
}

/// Compiled physical key layout for one table.
///
/// Single-shard colocation invariant: whenever `meta().shard_by` is non-empty
/// (for example containing `tenant_id`), [`Self::row_key`], [`Self::index_key`],
/// and [`Self::row_range`] must all share the exact same leading shard prefix
/// (`b's' || u8(shard_len) || shard_bytes`) so row mutations and all secondary
/// or unique index updates remain co-located on one shard.
pub trait RelTable {
  /// Borrowed table metadata from which this layout was compiled.
  fn meta(&self) -> &TableMeta;

  /// Encodes the physical key of one row handle within `shard`.
  fn row_key(&self, shard: &ShardKey, handle: &Handle) -> RelResult<KeyBuf>;

  /// Encodes the physical prefix key of one secondary or unique index entry within `shard`.
  fn index_key(&self, shard: &ShardKey, index: IndexId, col_li: &[Datum<'_>]) -> RelResult<KeyBuf>;

  /// Returns the half-open key range covering every row of this table within `shard`.
  fn row_range(&self, shard: &ShardKey) -> RelResult<KeyRange>;
}

/// Forward or reverse cursor filling a caller-owned contiguous [`RowBatch`].
pub trait RelScan {
  /// Clears `out` and appends up to `limit` rows from the scan cursor.
  ///
  /// Returns the number of rows written (`0` indicates end of scan).
  fn next_batch(
    &mut self,
    out: &mut RowBatch,
    limit: usize,
  ) -> impl Future<Output = RelResult<usize>>;
}

/// Write precondition for [`RelTxn::put`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
pub enum PutMode {
  /// Fail with [`crate::RelErr::AlreadyExists`] when the row handle already exists.
  Insert,
  /// Fail with [`crate::RelErr::NotFound`] when the row handle does not exist.
  Update,
  /// Insert when absent, or replace and re-index when present.
  #[default]
  Upsert,
}

/// Active snapshot-isolated relational transaction bound to one `!Send` core.
///
/// All write operations (`put`, `delete`) are async so engines can
/// atomically read prior rows and maintain secondary, unique, and full-text
/// indexes inside the same transaction without leaking orphan entries.
pub trait RelTxn {
  /// Cursor type produced by [`Self::scan`].
  type Scan<'a>: RelScan
  where
    Self: 'a;

  /// Snapshot timestamp observed by all reads in this transaction.
  fn start_ts(&self) -> Tso;

  /// Monotonic per-engine transaction identifier isolating overlays sharing `start_ts`.
  #[inline]
  fn txn_id(&self) -> u64 {
    0
  }

  /// Point read returning an owned [`RowBuf`] to avoid borrowing across async polls.
  fn get(
    &self,
    table: TableId,
    shard: &ShardKey,
    handle: &Handle,
    col_li: &[ColId],
  ) -> impl Future<Output = RelResult<Option<RowBuf>>>;

  /// Opens a bounded scan cursor within one table and shard.
  fn scan(
    &self,
    table: TableId,
    range: &RowRange,
  ) -> impl Future<Output = RelResult<Self::Scan<'_>>>;

  /// Inserts, updates, or upserts a row under `mode` and atomically maintains all active indexes.
  fn put(
    &mut self,
    table: TableId,
    shard: &ShardKey,
    row: RowBytes<'_>,
    mode: PutMode,
  ) -> impl Future<Output = RelResult<()>>;

  /// Deletes an existing row and atomically removes all active secondary, unique, and FTS index entries.
  fn delete(
    &mut self,
    table: TableId,
    shard: &ShardKey,
    handle: &Handle,
  ) -> impl Future<Output = RelResult<()>>;

  /// Returns the schema version fence pinned to this transaction.
  fn schema_fence(&self) -> SchemaFence;

  /// Commits all row, index, and FTS mutations atomically.
  fn commit(self) -> impl Future<Output = RelResult<CommitRes>>;

  /// Rolls back and discards all staged row, index, and FTS mutations.
  fn rollback(self) -> impl Future<Output = RelResult<()>>;
}

/// Strongly-typed primary key codec for reserved static tables.
pub trait RelKey: Sized {
  /// Appends this key into `out`.
  fn encode(&self, out: &mut KeyBuilder<'_>);

  /// Decodes a key from raw bytes.
  fn decode(bytes: &[u8]) -> RelResult<Self>;

  /// Extracts the colocation shard key for this primary key.
  fn shard_key(&self) -> ShardKey;

  /// Encodes this key into an owned primary row [`Handle`].
  fn to_handle(&self) -> Handle {
    let mut buf = KeyBuf::new();
    let mut builder = KeyBuilder::new(&mut buf);
    self.encode(&mut builder);
    Handle::new(buf.into_vec())
  }
}

/// Strongly-typed row codec for reserved static tables.
pub trait RelRow: Sized {
  /// Reserved table identifier owning this row type.
  const TABLE: TableId;

  /// Primary key type addressing rows of this table.
  type Key: RelKey;

  /// Extracts the primary key of this row.
  fn key(&self) -> Self::Key;

  /// Encodes this row into `out`, leaving `out` unchanged if any column fails to encode.
  fn encode(&self, out: &mut RowBuilder<'_>) -> RelResult<()>;

  /// Decodes a row from a zero-copy [`DecodedRow`].
  fn decode(row: &DecodedRow<'_>) -> RelResult<Self>;
}

/// Direct zero-SQL typed access helpers for reserved static tables.
pub trait RelStaticTable: RelRow {
  /// Reads one typed row by key within `txn`.
  fn get<T: RelTxn>(txn: &T, key: &Self::Key) -> impl Future<Output = RelResult<Option<Self>>>;

  /// Inserts or replaces one typed row within `txn`.
  fn put<T: RelTxn>(txn: &mut T, row: &Self) -> impl Future<Output = RelResult<()>>;

  /// Deletes one typed row by key within `txn`.
  fn remove<T: RelTxn>(txn: &mut T, key: &Self::Key) -> impl Future<Output = RelResult<()>>;
}

/// Decodes one compact SPI row payload into typed row `R` using caller-reused `scratch`.
pub fn decode_static_row_with<R: RelRow>(raw: &[u8], scratch: &mut RowScratch) -> RelResult<R> {
  decode_row_ref_with(raw, scratch, R::decode)
}

/// Generic typed point read reusing caller-supplied `scratch`.
pub async fn static_get_with<R: RelRow, T: RelTxn>(
  txn: &T,
  key: &R::Key,
  scratch: &mut RowScratch,
) -> RelResult<Option<R>> {
  let shard = key.shard_key();
  let handle = key.to_handle();
  let Some(buf) = txn.get(R::TABLE, &shard, &handle, &[]).await? else {
    return Ok(None);
  };
  Ok(Some(decode_static_row_with::<R>(buf.val(), scratch)?))
}

/// Generic typed point read used by `#[derive(RelTable)]` implementations.
pub async fn static_get<R: RelRow, T: RelTxn>(txn: &T, key: &R::Key) -> RelResult<Option<R>> {
  let mut scratch = RowScratch::new();
  static_get_with::<R, T>(txn, key, &mut scratch).await
}

/// Generic typed upsert reusing caller-supplied `buf` for row encoding.
pub async fn static_put_with<R: RelRow, T: RelTxn>(
  txn: &mut T,
  row: &R,
  buf: &mut Vec<u8>,
) -> RelResult<()> {
  let key = row.key();
  let shard = key.shard_key();
  let handle = key.to_handle();
  buf.clear();
  let mut builder = RowBuilder::new(buf);
  row.encode(&mut builder)?;
  let bytes = RowBytes::new(handle.as_slice(), buf);
  txn.put(R::TABLE, &shard, bytes, PutMode::Upsert).await
}

/// Generic typed upsert used by `#[derive(RelTable)]` implementations.
pub async fn static_put<R: RelRow, T: RelTxn>(txn: &mut T, row: &R) -> RelResult<()> {
  let mut encoded = Vec::new();
  static_put_with::<R, T>(txn, row, &mut encoded).await
}

/// Generic typed delete used by `#[derive(RelTable)]` implementations.
pub async fn static_remove<R: RelRow, T: RelTxn>(txn: &mut T, key: &R::Key) -> RelResult<()> {
  let shard = key.shard_key();
  let handle = key.to_handle();
  txn.delete(R::TABLE, &shard, &handle).await
}
