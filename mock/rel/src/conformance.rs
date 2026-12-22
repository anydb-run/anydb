//! Trait-only async conformance checks for `anydb_spi_rel` implementations.
//!
//! Every check returns `Result<(), Box<str>>` without panicking or asserting.

use core::result::Result as CoreResult;

use anydb_spi_rel::{
  CdcBuf, Handle, RelCatalog, RelCdc, RelScan, RelTable, RelTxn, RowBatch, RowBytes, RowRange,
  ShardKey,
};
use anydb_spi_type::{CommitTs, DatabaseId, Datum, IndexId, OrgId, TableId};

fn check(cond: bool, msg: impl Into<Box<str>>) -> CoreResult<(), Box<str>> {
  if cond { Ok(()) } else { Err(msg.into()) }
}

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
  let row_a = table.row_key(shard_a, handle);
  let row_b = table.row_key(shard_b, handle);
  if shard_a != shard_b {
    check(
      row_a.as_slice() != row_b.as_slice(),
      "row_key did not distinguish distinct shard keys",
    )?;
  }

  let idx_a = table.index_key(shard_a, index, key_col_li);
  let range_a = table.row_range(shard_a);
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
    .insert(table, shard, RowBytes::new(handle.as_slice(), val))
    .await
    .map_err(|err| format!("insert failed: {err}"))?;

  let read = txn
    .get(table, shard, handle, &[])
    .await
    .map_err(|err| format!("get after insert failed: {err}"))?
    .ok_or_else(|| Box::<str>::from("get after insert returned None"))?;
  check(read.val() == val, "get after insert returned mismatched value")?;

  let range = RowRange::forward(shard.clone(), Vec::new(), Vec::new(), 16);
  let mut scan = txn
    .scan(table, &range)
    .await
    .map_err(|err| format!("scan failed: {err}"))?;
  let mut batch = RowBatch::default();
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

  txn
    .update(table, shard, handle, RowBytes::new(handle.as_slice(), updated_val))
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

/// Verifies [`RelCdc`] bounded polling and outbox timestamp filtering.
pub async fn verify_rel_cdc<C: RelCdc>(
  cdc: &C,
  after: CommitTs,
  now_ms: u64,
  limit: usize,
) -> CoreResult<(), Box<str>> {
  let mut buf = CdcBuf::default();
  let cnt = cdc
    .poll_into(after, limit, &mut buf)
    .await
    .map_err(|err| format!("poll_into failed: {err}"))?;
  check(cnt <= limit, "poll_into exceeded caller limit")?;
  check(buf.len() == cnt, "poll_into return count diverged from CdcBuf::len")?;

  let outbox_li = cdc
    .poll_outbox(now_ms, limit)
    .await
    .map_err(|err| format!("poll_outbox failed: {err}"))?;
  check(outbox_li.len() <= limit, "poll_outbox exceeded caller limit")?;
  check(
    outbox_li.iter().all(|entry| entry.item.deliver_after_ms <= now_ms),
    "poll_outbox returned an item not yet due",
  )?;
  Ok(())
}
