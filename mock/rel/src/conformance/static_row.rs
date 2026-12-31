//! Static-table blanket conformance checks over a transactional engine source.

use core::{future::Future, result::Result as CoreResult};

use anydb_spi_kv::{KvStore, KvTxn};
use anydb_spi_rel::{
  Handle, RelErr, RelKey, RelStaticTable, RelTable, RelTxn, RowBuilder, ShardKey, static_get_with,
  static_put_with, static_row_aad_key,
};
use anydb_spi_type::{DatabaseId, KeyspaceId, RowKeyAad, RowScratch, SchemaId, TableId, TenantId};

use super::check;
use crate::{MemRelEngine, MemRelTxn};

/// Fresh-transaction and raw-row seeding source for [`verify_rel_static_table_ops`].
pub trait RelTxnSource {
  /// Transaction type opened by [`Self::open_txn`].
  type Txn<'a>: RelTxn
  where
    Self: 'a;

  /// Opens one fresh transaction against `table`.
  fn open_txn(&self, table: TableId) -> impl Future<Output = CoreResult<Self::Txn<'_>, Box<str>>>;

  /// Writes raw row bytes underneath the physical row key of `handle` inside `shard`.
  fn seed_raw_row(
    &self,
    table: TableId,
    shard: &ShardKey,
    handle: &Handle,
    raw: &[u8],
  ) -> impl Future<Output = CoreResult<(), Box<str>>>;
}

impl RelTxnSource for MemRelEngine {
  type Txn<'a>
    = MemRelTxn
  where
    Self: 'a;

  async fn open_txn(&self, table: TableId) -> CoreResult<Self::Txn<'_>, Box<str>> {
    let txn = self
      .begin(TenantId::ROOT, DatabaseId::new(0), SchemaId::new(0), table)
      .await
      .map_err(|err| format!("open_txn failed: {err}"))?;
    Ok(txn)
  }

  async fn seed_raw_row(
    &self,
    table: TableId,
    shard: &ShardKey,
    handle: &Handle,
    raw: &[u8],
  ) -> CoreResult<(), Box<str>> {
    let tbl = self
      .table_handle(table)
      .map_err(|err| format!("table_handle failed: {err}"))?;
    let key = tbl
      .row_key(shard, handle)
      .map_err(|err| format!("row_key failed: {err}"))?;
    let fence = self
      .kv()
      .shard_fence(key.as_slice())
      .map_err(|err| format!("shard_fence failed: {err}"))?;
    let mut kv_txn = self
      .kv()
      .begin(None)
      .await
      .map_err(|err| format!("kv begin failed: {err}"))?;
    kv_txn
      .put(key.into_vec(), raw.to_vec())
      .map_err(|err| format!("kv put failed: {err}"))?;
    kv_txn
      .commit(&[fence], None)
      .await
      .map_err(|err| format!("kv commit failed: {err}"))?;
    Ok(())
  }
}

/// Verifies the [`RelStaticTable`] blanket implementation over a transactional engine.
///
/// Covers same-key insert, overwrite, miss, delete, rollback preservation, corrupt-frame
/// rejection through both [`RelStaticTable::get`] and [`static_get_with`], and zero-residue
/// reuse of one encode `Vec<u8>` plus one [`RowScratch`] across transactions.
pub async fn verify_rel_static_table_ops<R, S>(
  source: &S,
  initial: &R,
  updated: &R,
  missing_key: &R::Key,
  corrupt_bytes: &[u8],
) -> CoreResult<(), Box<str>>
where
  R: RelStaticTable + PartialEq,
  S: RelTxnSource,
{
  let key = initial.key();
  let table = R::TABLE;
  let shard = key.shard_key();
  let handle = key.to_handle();
  let kv_key = static_row_aad_key(table, shard.as_slice(), handle.as_slice())
    .map_err(|err| format!("static row aad key failed: {err}"))?;
  let aad = RowKeyAad::new(KeyspaceId::default(), &kv_key);

  let mut exp_initial = Vec::new();
  initial
    .encode(&mut RowBuilder::new_with_aad(&mut exp_initial, aad))
    .map_err(|err| format!("initial encode failed: {err}"))?;
  let mut exp_updated = Vec::new();
  updated
    .encode(&mut RowBuilder::new_with_aad(&mut exp_updated, aad))
    .map_err(|err| format!("updated encode failed: {err}"))?;

  let mut txn = source.open_txn(table).await?;
  R::put(&mut txn, initial)
    .await
    .map_err(|err| format!("insert put failed: {err}"))?;
  let staged = R::get(&txn, &key)
    .await
    .map_err(|err| format!("insert get failed: {err}"))?;
  check(
    staged.as_ref() == Some(initial),
    "staged insert not visible inside transaction",
  )?;
  txn
    .commit()
    .await
    .map_err(|err| format!("insert commit failed: {err}"))?;

  let txn = source.open_txn(table).await?;
  let committed = R::get(&txn, &key)
    .await
    .map_err(|err| format!("committed get failed: {err}"))?;
  check(
    committed.as_ref() == Some(initial),
    "committed insert missing in fresh transaction",
  )?;
  txn
    .rollback()
    .await
    .map_err(|err| format!("read rollback failed: {err}"))?;

  let mut txn = source.open_txn(table).await?;
  R::put(&mut txn, updated)
    .await
    .map_err(|err| format!("overwrite put failed: {err}"))?;
  txn
    .commit()
    .await
    .map_err(|err| format!("overwrite commit failed: {err}"))?;
  let txn = source.open_txn(table).await?;
  let replaced = R::get(&txn, &key)
    .await
    .map_err(|err| format!("overwritten get failed: {err}"))?;
  check(
    replaced.as_ref() == Some(updated),
    "same-key overwrite did not replace committed value",
  )?;
  check(
    R::get(&txn, missing_key)
      .await
      .map_err(|err| format!("miss get failed: {err}"))?
      .is_none(),
    "absent key returned a row",
  )?;
  txn
    .rollback()
    .await
    .map_err(|err| format!("read rollback failed: {err}"))?;

  let mut txn = source.open_txn(table).await?;
  R::put(&mut txn, initial)
    .await
    .map_err(|err| format!("staged overwrite failed: {err}"))?;
  let staged = R::get(&txn, &key)
    .await
    .map_err(|err| format!("staged overwrite get failed: {err}"))?;
  check(
    staged.as_ref() == Some(initial),
    "staged overwrite not visible inside transaction",
  )?;
  R::remove(&mut txn, &key)
    .await
    .map_err(|err| format!("staged remove failed: {err}"))?;
  check(
    R::get(&txn, &key)
      .await
      .map_err(|err| format!("staged remove get failed: {err}"))?
      .is_none(),
    "staged remove not visible inside transaction",
  )?;
  txn
    .rollback()
    .await
    .map_err(|err| format!("staged rollback failed: {err}"))?;
  let txn = source.open_txn(table).await?;
  let preserved = R::get(&txn, &key)
    .await
    .map_err(|err| format!("preserved get failed: {err}"))?;
  check(
    preserved.as_ref() == Some(updated),
    "rollback did not preserve committed value",
  )?;
  txn
    .rollback()
    .await
    .map_err(|err| format!("read rollback failed: {err}"))?;

  let mut txn = source.open_txn(table).await?;
  R::remove(&mut txn, &key)
    .await
    .map_err(|err| format!("remove failed: {err}"))?;
  check(
    R::get(&txn, &key)
      .await
      .map_err(|err| format!("deleted get failed: {err}"))?
      .is_none(),
    "staged delete not visible inside transaction",
  )?;
  txn
    .commit()
    .await
    .map_err(|err| format!("delete commit failed: {err}"))?;
  let mut txn = source.open_txn(table).await?;
  R::put(&mut txn, initial)
    .await
    .map_err(|err| format!("staged re-insert failed: {err}"))?;
  txn
    .rollback()
    .await
    .map_err(|err| format!("insert rollback failed: {err}"))?;
  let txn = source.open_txn(table).await?;
  check(
    R::get(&txn, &key)
      .await
      .map_err(|err| format!("discarded insert get failed: {err}"))?
      .is_none(),
    "rolled back insert leaked into committed state",
  )?;
  txn
    .rollback()
    .await
    .map_err(|err| format!("read rollback failed: {err}"))?;

  let mut buf = Vec::new();
  let mut scratch = RowScratch::new();
  let mut txn = source.open_txn(table).await?;
  static_put_with::<R, _>(&mut txn, initial, &mut buf)
    .await
    .map_err(|err| format!("reused put initial failed: {err}"))?;
  check(
    buf == exp_initial,
    "reused encode buffer retained residue after first put",
  )?;
  static_put_with::<R, _>(&mut txn, updated, &mut buf)
    .await
    .map_err(|err| format!("reused put updated failed: {err}"))?;
  check(
    buf == exp_updated,
    "reused encode buffer retained residue after shrinking put",
  )?;
  txn
    .commit()
    .await
    .map_err(|err| format!("buffer commit failed: {err}"))?;
  let txn = source.open_txn(table).await?;
  let decoded = static_get_with::<R, _>(&txn, &key, &mut scratch)
    .await
    .map_err(|err| format!("reused scratch get failed: {err}"))?;
  check(
    decoded.as_ref() == Some(updated),
    "reused scratch decoded a stale row",
  )?;
  txn
    .rollback()
    .await
    .map_err(|err| format!("read rollback failed: {err}"))?;

  source
    .seed_raw_row(table, &shard, &handle, corrupt_bytes)
    .await?;
  let txn = source.open_txn(table).await?;
  check(
    matches!(R::get(&txn, &key).await, Err(RelErr::TypeMismatch(_))),
    "RelStaticTable::get must reject a corrupt frame with TypeMismatch",
  )?;
  check(
    matches!(
      static_get_with::<R, _>(&txn, &key, &mut scratch).await,
      Err(RelErr::TypeMismatch(_))
    ),
    "static_get_with must reject a corrupt frame with TypeMismatch",
  )?;
  check(
    static_get_with::<R, _>(&txn, missing_key, &mut scratch)
      .await
      .map_err(|err| format!("miss after corrupt failed: {err}"))?
      .is_none(),
    "reused scratch leaked a row after a corrupt decode",
  )?;
  txn
    .rollback()
    .await
    .map_err(|err| format!("read rollback failed: {err}"))?;

  source
    .seed_raw_row(table, &shard, &handle, &exp_initial)
    .await?;
  let txn = source.open_txn(table).await?;
  let clean = static_get_with::<R, _>(&txn, &key, &mut scratch)
    .await
    .map_err(|err| format!("clean scratch get failed: {err}"))?;
  check(
    clean.as_ref() == Some(initial),
    "reused scratch retained corrupt decode residue",
  )?;
  txn
    .rollback()
    .await
    .map_err(|err| format!("read rollback failed: {err}"))?;
  Ok(())
}
