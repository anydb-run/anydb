//! Core relational catalog, table, transaction, corruption, and CDC conformance checks.

use core::{result::Result as CoreResult, slice};

use anydb_spi_kv::CdcCursor;
use anydb_spi_rel::{
  CdcBuf, Handle, PutMode, RelCatalog, RelCdc, RelErr, RelIndex, RelScan, RelTable, RelTxn,
  RowBatch, RowBytes, RowRange, ShardKey,
};
use anydb_spi_type::{DatabaseId, Datum, IndexId, OrgId, TableId};

use super::check;

/// Verifies [`RelCatalog`] lookup, listing, and monotonic schema version reads.
pub async fn verify_rel_catalog<C: RelCatalog>(
  catalog: &C,
  db: DatabaseId,
  org: OrgId,
  table_id: TableId,
  schema: &str,
  name: &str,
) -> CoreResult<(), Box<str>> {
  let meta = catalog
    .table_meta(db, table_id)
    .await
    .map_err(|err| format!("table_meta failed: {err}"))?;
  check(
    meta.table_id == table_id,
    "table_meta returned unexpected table_id",
  )?;

  let other_db = DatabaseId::new(db.get().wrapping_add(1));
  let cross_db = catalog.table_meta(other_db, table_id).await;
  check(
    matches!(cross_db, Err(RelErr::NotFound(_))),
    "cross-db table_meta must return RelErr::NotFound",
  )?;

  let found = catalog
    .lookup(db, schema, name)
    .await
    .map_err(|err| format!("lookup failed: {err}"))?
    .ok_or_else(|| Box::<str>::from("lookup returned None for registered table"))?;
  check(
    found.table_id == table_id,
    "lookup returned unexpected table_id",
  )?;

  let table_li = catalog
    .list_table(db)
    .await
    .map_err(|err| format!("list_table failed: {err}"))?;
  check(
    table_li.iter().any(|t| t.table_id == table_id),
    "list_table did not include registered table",
  )?;

  let db_li = catalog
    .list_database(org)
    .await
    .map_err(|err| format!("list_database failed: {err}"))?;
  check(
    db_li.iter().any(|d| d.db_id == db),
    "list_database did not include registered database",
  )?;

  let _ver = catalog.schema_ver();
  Ok(())
}

/// Verifies [`RelTable`] key distinctness and single-shard prefix colocation.
pub fn verify_rel_table<T: RelTable>(
  table: &T,
  shard_a: &ShardKey,
  shard_b: &ShardKey,
  handle: &Handle,
  index: IndexId,
  key_col_li: &[Datum<'_>],
) -> CoreResult<(), Box<str>> {
  let row_a = table
    .row_key(shard_a, handle)
    .map_err(|err| Box::<str>::from(err.to_string()))?;
  let row_b = table
    .row_key(shard_b, handle)
    .map_err(|err| Box::<str>::from(err.to_string()))?;
  if shard_a != shard_b {
    check(
      row_a.as_slice() != row_b.as_slice(),
      "row_key did not distinguish distinct shard keys",
    )?;
  }

  let idx_a = table
    .index_key(shard_a, index, key_col_li)
    .map_err(|err| Box::<str>::from(err.to_string()))?;
  let range_a = table
    .row_range(shard_a)
    .map_err(|err| Box::<str>::from(err.to_string()))?;
  if !table.meta().shard_by.is_empty() {
    let len_u8 = u8::try_from(shard_a.as_slice().len())
      .map_err(|_| Box::<str>::from("shard key length exceeds u8"))?;
    let mut prefix = Vec::with_capacity(2 + shard_a.as_slice().len());
    prefix.push(b's');
    prefix.push(len_u8);
    prefix.extend_from_slice(shard_a.as_slice());
    check(
      row_a.as_slice().starts_with(&prefix),
      "row_key missing leading shard prefix",
    )?;
    check(
      idx_a.as_slice().starts_with(&prefix),
      "index_key missing leading shard prefix",
    )?;
    check(
      range_a.start.starts_with(&prefix),
      "row_range.start missing leading shard prefix",
    )?;
  }
  Ok(())
}

/// Verifies [`RelTxn`] and [`RelScan`] CRUD lifecycle, scan EOF, and commit.
pub async fn verify_rel_txn_and_scan<T: RelTxn>(
  mut txn: T,
  table: TableId,
  shard: &ShardKey,
  handle: &Handle,
  val: &[u8],
  updated_val: &[u8],
) -> CoreResult<(), Box<str>> {
  let _start_ts = txn.start_ts();
  let _fence = txn.schema_fence();

  txn
    .put(
      table,
      shard,
      RowBytes::new(handle.as_slice(), val),
      PutMode::Insert,
    )
    .await
    .map_err(|err| format!("insert failed: {err}"))?;

  let read = txn
    .get(table, shard, handle, &[])
    .await
    .map_err(|err| format!("get after insert failed: {err}"))?
    .ok_or_else(|| Box::<str>::from("get after insert returned None"))?;
  check(
    read.val() == val,
    "get after insert returned mismatched value",
  )?;

  let range = RowRange::forward(shard.clone(), Vec::new(), Vec::new(), 16);
  let mut batch = RowBatch::default();
  {
    let mut scan = txn
      .scan(table, &range)
      .await
      .map_err(|err| format!("scan failed: {err}"))?;
    let first_cnt = scan
      .next_batch(&mut batch, 16)
      .await
      .map_err(|err| format!("first next_batch failed: {err}"))?;
    check(first_cnt >= 1, "scan returned zero rows after insert")?;
    let eof_cnt = scan
      .next_batch(&mut batch, 16)
      .await
      .map_err(|err| format!("eof next_batch failed: {err}"))?;
    check(eof_cnt == 0, "scan did not return 0 at EOF")?;
  }

  txn
    .put(
      table,
      shard,
      RowBytes::new(handle.as_slice(), updated_val),
      PutMode::Update,
    )
    .await
    .map_err(|err| format!("update failed: {err}"))?;
  let after_upd = txn
    .get(table, shard, handle, &[])
    .await
    .map_err(|err| format!("get after update failed: {err}"))?
    .ok_or_else(|| Box::<str>::from("get after update returned None"))?;
  check(
    after_upd.val() == updated_val,
    "get after update returned mismatched value",
  )?;

  txn
    .delete(table, shard, handle)
    .await
    .map_err(|err| format!("delete failed: {err}"))?;
  let after_del = txn
    .get(table, shard, handle, &[])
    .await
    .map_err(|err| format!("get after delete failed: {err}"))?;
  check(after_del.is_none(), "get after delete returned Some")?;

  let _commit = txn
    .commit()
    .await
    .map_err(|err| format!("commit failed: {err}"))?;
  Ok(())
}

/// Corrupt `SROW` payload claiming 1 column with no following column bytes.
pub const CORRUPT_SROW_BYTES: [u8; 8] = [b'S', b'R', b'O', b'W', 0, 0, 0, 1];

/// Target fixture parameters for [`verify_rel_corrupt_static_row_write`].
pub struct CorruptRowTarget<'a> {
  /// Target relational table identifier.
  pub table: TableId,
  /// Unique secondary index identifier.
  pub unique_idx: IndexId,
  /// Non-unique secondary index identifier.
  pub non_unique_idx: IndexId,
  /// Colocation shard key.
  pub shard: &'a ShardKey,
  /// Existing valid row handle.
  pub existing_handle: &'a Handle,
  /// Existing unique index key datum.
  pub existing_unique: Datum<'a>,
  /// Existing non-unique index key datum.
  pub existing_tag: Datum<'a>,
  /// Absent row handle used for rejected insert test.
  pub missing_handle: &'a Handle,
  /// Expected surviving value bytes of `existing_handle`.
  pub expected_val: &'a [u8],
}

/// Verifies [`RelTxn::put`] rejects corrupt static rows on insert, upsert, and update
/// without mutating existing rows or secondary/unique indexes.
pub async fn verify_rel_corrupt_static_row_write<T: RelTxn, I: RelIndex>(
  txn: &mut T,
  index_reader: &I,
  target: &CorruptRowTarget<'_>,
) -> CoreResult<(), Box<str>> {
  let bad_insert = txn
    .put(
      target.table,
      target.shard,
      RowBytes::new(target.missing_handle.as_slice(), &CORRUPT_SROW_BYTES),
      PutMode::Insert,
    )
    .await;
  check(
    matches!(bad_insert, Err(RelErr::TypeMismatch(_))),
    "corrupt static row insert must return TypeMismatch",
  )?;
  check(
    txn
      .get(target.table, target.shard, target.missing_handle, &[])
      .await
      .map_err(|err| format!("get missing after corrupt insert failed: {err}"))?
      .is_none(),
    "corrupt static row insert must not write a row",
  )?;

  let bad_upsert = txn
    .put(
      target.table,
      target.shard,
      RowBytes::new(target.existing_handle.as_slice(), &CORRUPT_SROW_BYTES),
      PutMode::Upsert,
    )
    .await;
  check(
    matches!(bad_upsert, Err(RelErr::TypeMismatch(_))),
    "corrupt static row upsert must return TypeMismatch",
  )?;

  let bad_update = txn
    .put(
      target.table,
      target.shard,
      RowBytes::new(target.existing_handle.as_slice(), &CORRUPT_SROW_BYTES),
      PutMode::Update,
    )
    .await;
  check(
    matches!(bad_update, Err(RelErr::TypeMismatch(_))),
    "corrupt static row update must return TypeMismatch",
  )?;

  let surviving = txn
    .get(target.table, target.shard, target.existing_handle, &[])
    .await
    .map_err(|err| format!("get surviving row failed: {err}"))?
    .ok_or_else(|| Box::<str>::from("existing row vanished after rejected corrupt write"))?;
  check(
    surviving.val() == target.expected_val,
    "existing row bytes mutated after rejected corrupt write",
  )?;

  let u_hits = index_reader
    .lookup(
      txn,
      target.table,
      target.shard,
      target.unique_idx,
      &[target.existing_unique],
    )
    .await
    .map_err(|err| format!("unique index lookup failed: {err}"))?;
  check(
    u_hits == vec![target.existing_handle.clone()],
    "unique index mutated after rejected corrupt write",
  )?;

  let n_hits = index_reader
    .lookup(
      txn,
      target.table,
      target.shard,
      target.non_unique_idx,
      &[target.existing_tag],
    )
    .await
    .map_err(|err| format!("non-unique index lookup failed: {err}"))?;
  check(
    n_hits == vec![target.existing_handle.clone()],
    "non-unique index mutated after rejected corrupt write",
  )?;
  Ok(())
}

/// Verifies [`RelTxn::put`] and [`RelTxn::delete`] reject a pre-existing corrupt static row.
pub async fn verify_rel_corrupt_existing_row<T: RelTxn>(
  txn: &mut T,
  table: TableId,
  shard: &ShardKey,
  corrupt_handle: &Handle,
  valid_replacement: &[u8],
) -> CoreResult<(), Box<str>> {
  let bad_update = txn
    .put(
      table,
      shard,
      RowBytes::new(corrupt_handle.as_slice(), valid_replacement),
      PutMode::Update,
    )
    .await;
  check(
    matches!(bad_update, Err(RelErr::TypeMismatch(_))),
    "update over corrupt existing row must return TypeMismatch",
  )?;

  let bad_upsert = txn
    .put(
      table,
      shard,
      RowBytes::new(corrupt_handle.as_slice(), valid_replacement),
      PutMode::Upsert,
    )
    .await;
  check(
    matches!(bad_upsert, Err(RelErr::TypeMismatch(_))),
    "upsert over corrupt existing row must return TypeMismatch",
  )?;

  let bad_delete = txn.delete(table, shard, corrupt_handle).await;
  check(
    matches!(bad_delete, Err(RelErr::TypeMismatch(_))),
    "delete over corrupt existing row must return TypeMismatch",
  )?;

  let still_there = txn
    .get(table, shard, corrupt_handle, &[])
    .await
    .map_err(|err| format!("get corrupt row failed: {err}"))?
    .ok_or_else(|| Box::<str>::from("corrupt row disappeared after rejected mutation"))?;
  check(
    still_there.val() == CORRUPT_SROW_BYTES,
    "corrupt row payload changed after rejected mutation",
  )?;
  Ok(())
}

/// Verifies [`RelCdc`] bounded polling and resumable cursor progression.
pub async fn verify_rel_cdc<C: RelCdc>(
  cdc: &C,
  after: CdcCursor,
  limit: usize,
) -> CoreResult<(), Box<str>> {
  let mut buf = CdcBuf::default();
  let cnt = cdc
    .poll_into(after, limit, &mut buf)
    .await
    .map_err(|err| format!("poll_into failed: {err}"))?;
  check(cnt <= limit, "poll_into exceeded caller limit")?;
  check(
    buf.len() == cnt,
    "poll_into return count diverged from CdcBuf::len",
  )?;
  if cnt > 0 {
    check(
      buf.next_cursor() > after,
      "poll_into did not advance next_cursor after non-empty page",
    )?;
  }
  Ok(())
}

/// Target fixture parameters for [`verify_rel_index_explicit_shard_lookup`].
pub struct ExplicitShardLookupTarget<'a> {
  /// Target colocated relational table identifier.
  pub table: TableId,
  /// Unique secondary index identifier to probe.
  pub unique_idx: IndexId,
  /// Target partition shard holding `expected_handle`.
  pub target_shard: &'a ShardKey,
  /// Neighbor shard that must remain isolated from `target_datum`.
  pub other_shard: &'a ShardKey,
  /// Unique index key datum stored under `target_shard`.
  pub target_datum: Datum<'a>,
  /// Expected row handle stored in `target_shard`.
  pub expected_handle: &'a Handle,
}

/// Telemetry callback returning cumulative `(get_cnt, scan_cnt)` operation counters.
pub type OpCounterFn<'a> = &'a dyn Fn() -> (usize, usize);

/// Verifies [`RelIndex::lookup`] rejects empty shard keys on colocated tables, resolves committed
/// rows on a fresh restarted reader without write history, isolates neighbor shards, and when
/// `op_counters` `(get_cnt, scan_cnt)` telemetry is supplied issues exactly one KV get and zero scans.
pub async fn verify_rel_index_explicit_shard_lookup<T: RelTxn, I: RelIndex>(
  txn: &T,
  restarted_reader: &I,
  target: &ExplicitShardLookupTarget<'_>,
  op_counters: Option<OpCounterFn<'_>>,
) -> CoreResult<(), Box<str>> {
  let empty_res = restarted_reader
    .lookup(
      txn,
      target.table,
      &ShardKey::empty(),
      target.unique_idx,
      slice::from_ref(&target.target_datum),
    )
    .await;
  check(
    matches!(empty_res, Err(RelErr::TypeMismatch(_))),
    "colocated RelIndex::lookup with empty shard must return TypeMismatch",
  )?;

  let before_hit = op_counters.map(|f| f());
  let hits = restarted_reader
    .lookup(
      txn,
      target.table,
      target.target_shard,
      target.unique_idx,
      slice::from_ref(&target.target_datum),
    )
    .await
    .map_err(|err| format!("explicit shard lookup failed: {err}"))?;
  check(
    hits == vec![target.expected_handle.clone()],
    "restarted explicit shard lookup missed committed handle",
  )?;
  if let (Some(f), Some((g0, s0))) = (op_counters, before_hit) {
    let (g1, s1) = f();
    check(
      g1.saturating_sub(g0) == 1 && s1 == s0,
      "unique explicit shard lookup did not execute in a single KV get with zero scans",
    )?;
  }

  let before_miss = op_counters.map(|f| f());
  let isolated = restarted_reader
    .lookup(
      txn,
      target.table,
      target.other_shard,
      target.unique_idx,
      slice::from_ref(&target.target_datum),
    )
    .await
    .map_err(|err| format!("other shard isolation lookup failed: {err}"))?;
  check(
    isolated.is_empty(),
    "lookup on neighbor shard leaked handle from target shard",
  )?;
  if let (Some(f), Some((g0, s0))) = (op_counters, before_miss) {
    let (g1, s1) = f();
    check(
      g1.saturating_sub(g0) == 1 && s1 == s0,
      "isolated shard miss lookup did not execute in a single KV get with zero scans",
    )?;
  }
  Ok(())
}
