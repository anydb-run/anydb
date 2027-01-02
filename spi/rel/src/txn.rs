//! Catalog, table layout, transaction, scan, and typed static-table contracts.

use core::future::Future;

use anydb_spi_kv::{CommitRes, KeyRange};
use anydb_spi_type::{
  ColId, DatabaseId, Datum, DecodedRow, IndexId, KeyBuf, KeyspaceId, OrgId, RowKeyAad, RowScratch,
  SchemaVer, TableId, Tso,
};

use crate::{
  codec::decode_row_ref_with_aad,
  error::RelResult,
  key::{prefix_upper, row_key, row_prefix, static_row_kv_key, unique_index_key},
  key_ord::try_encode_spi_key_col,
  meta::{DatabaseMeta, SchemaFence, StaticTable, TableMeta, TableSchema},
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
  fn row_key(&self, shard: &ShardKey, handle: &Handle) -> RelResult<KeyBuf> {
    let meta = self.meta();
    row_key(
      meta.is_colocated(),
      shard.as_slice(),
      meta.table_id,
      handle.as_slice(),
    )
  }

  /// Encodes the physical prefix key of one secondary or unique index entry within `shard`.
  fn index_key(&self, shard: &ShardKey, index: IndexId, col_li: &[Datum<'_>]) -> RelResult<KeyBuf> {
    let meta = self.meta();
    let mut encoded = Vec::new();
    try_encode_spi_key_col(col_li, &mut encoded)?;
    unique_index_key(
      meta.is_colocated(),
      shard.as_slice(),
      meta.table_id,
      index,
      &encoded,
    )
  }

  /// Returns the half-open key range covering every row of this table within `shard`.
  fn row_range(&self, shard: &ShardKey) -> RelResult<KeyRange> {
    let meta = self.meta();
    let prefix = row_prefix(meta.is_colocated(), shard.as_slice(), meta.table_id)?;
    let end = prefix_upper(&prefix)?;
    Ok(KeyRange::forward(prefix, end, usize::MAX))
  }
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
///
/// Every `RelRow + StaticTable` type receives this trait through the blanket
/// implementation below, so handwritten and derived rows share one body.
pub trait RelStaticTable: RelRow + StaticTable {
  /// Reads one typed row by key within `txn`.
  fn get<T: RelTxn>(txn: &T, key: &Self::Key) -> impl Future<Output = RelResult<Option<Self>>> {
    async move {
      let mut scratch = RowScratch::new();
      static_get_with::<Self, T>(txn, key, &mut scratch).await
    }
  }

  /// Inserts or replaces one typed row within `txn`.
  fn put<T: RelTxn>(txn: &mut T, row: &Self) -> impl Future<Output = RelResult<()>> {
    async move {
      let mut encoded = Vec::new();
      static_put_with::<Self, T>(txn, row, &mut encoded).await
    }
  }

  /// Deletes one typed row by key within `txn`.
  fn remove<T: RelTxn>(txn: &mut T, key: &Self::Key) -> impl Future<Output = RelResult<()>> {
    async move {
      let shard = key.shard_key();
      let handle = key.to_handle();
      txn.delete(Self::TABLE, &shard, &handle).await
    }
  }
}

/// Blanket [`RelStaticTable`] implementation for every typed static table row.
impl<R: RelRow + StaticTable> RelStaticTable for R {}

/// Decodes one compact static row payload after verifying its AAD-bound checksum trailer.
pub fn decode_static_row_with_aad<R: RelRow>(
  raw: &[u8],
  scratch: &mut RowScratch,
  aad: RowKeyAad<'_>,
) -> RelResult<R> {
  decode_row_ref_with_aad(raw, scratch, aad, R::decode)
}

/// Builds the AAD key binding one static-table row frame to its physical location.
#[inline]
pub fn static_row_aad_key(table: TableId, shard: &[u8], handle: &[u8]) -> RelResult<Vec<u8>> {
  static_row_kv_key(table, shard, handle)
}

/// Decodes one static-table row after verifying the checksum bound to its physical location.
pub fn decode_static_row_at<R: RelRow>(
  table: TableId,
  shard: &[u8],
  handle: &[u8],
  raw: &[u8],
  scratch: &mut RowScratch,
) -> RelResult<R> {
  let kv_key = static_row_aad_key(table, shard, handle)?;
  let aad = RowKeyAad::new(KeyspaceId::default(), &kv_key);
  decode_static_row_with_aad::<R>(raw, scratch, aad)
}

/// Decodes one static-table row with a caller closure after physical-location AAD verification.
pub fn decode_row_ref_at<'a, T>(
  table: TableId,
  shard: &[u8],
  handle: &[u8],
  raw: &'a [u8],
  scratch: &'a mut RowScratch,
  f: impl FnOnce(&DecodedRow<'a>) -> RelResult<T>,
) -> RelResult<T> {
  let kv_key = static_row_aad_key(table, shard, handle)?;
  let aad = RowKeyAad::new(KeyspaceId::default(), &kv_key);
  decode_row_ref_with_aad(raw, scratch, aad, f)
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
  let kv_key = static_row_aad_key(R::TABLE, shard.as_slice(), handle.as_slice())?;
  let aad = RowKeyAad::new(KeyspaceId::default(), &kv_key);
  Ok(Some(decode_static_row_with_aad::<R>(
    buf.val(),
    scratch,
    aad,
  )?))
}

/// Generic typed point read as a convenience wrapper for [`RelRow`] callers
/// without a reusable [`RowScratch`]; prefer [`RelStaticTable`].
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
  let kv_key = static_row_aad_key(R::TABLE, shard.as_slice(), handle.as_slice())?;
  buf.clear();
  {
    let aad = RowKeyAad::new(KeyspaceId::default(), &kv_key);
    let mut builder = RowBuilder::new_with_aad(buf, aad);
    row.encode(&mut builder)?;
  }
  let bytes = RowBytes::new(handle.as_slice(), buf);
  txn.put(R::TABLE, &shard, bytes, PutMode::Upsert).await
}

/// Generic typed upsert as a convenience wrapper for [`RelRow`] callers
/// without a reusable encode buffer; prefer [`RelStaticTable`].
pub async fn static_put<R: RelRow, T: RelTxn>(txn: &mut T, row: &R) -> RelResult<()> {
  let mut encoded = Vec::new();
  static_put_with::<R, T>(txn, row, &mut encoded).await
}
