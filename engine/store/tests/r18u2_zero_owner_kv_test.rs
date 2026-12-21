//! r18u2 verification: zero `b'u'` owner KV keys, single-key DML 1PC, half lock count,
//! SKIP LOCKED support, and exact database-level balance across multi-user DML and indexes.

use std::error;

use anydb_base::{ColId, IndexId, LockStrength, LockWait, OwnedDatum, SqlType};
use anydb_catalog::{ColumnMeta, FIRST_USER_OID, IndexMeta};
use anydb_index::Handle;
use anydb_kv_mock::MockCluster;
use anydb_store::{RawUsageDelta, SqlTxnCfg, TableStore};
use hio::MockRuntime;

mod support;

use support::{TestResult, begin, table_meta};

fn net_delta(delta: &RawUsageDelta) -> i128 {
  i128::from(delta.storage_byte_delta)
}

fn row_val(id: i64, name: &str) -> Vec<(ColId, OwnedDatum)> {
  vec![
    (ColId::new(1), OwnedDatum::Int8(id)),
    (ColId::new(2), OwnedDatum::Text(name.into())),
  ]
}

fn covering_indexed_meta() -> anydb_catalog::TableMeta {
  let mut meta = table_meta(None);
  meta
    .column_li
    .push(ColumnMeta::new(ColId::new(3), "note", SqlType::Text));
  let mut idx = IndexMeta::new(
    IndexId::new(9),
    "idx_name_inc_note",
    FIRST_USER_OID + 31,
    vec![ColId::new(2)],
  );
  idx.include_col_li.push(ColId::new(3));
  meta.index_li.push(idx);
  meta
}

fn covering_row(id: i64, name: &str, note: &str) -> Vec<(ColId, OwnedDatum)> {
  vec![
    (ColId::new(1), OwnedDatum::Int8(id)),
    (ColId::new(2), OwnedDatum::Text(name.into())),
    (ColId::new(3), OwnedDatum::Text(note.into())),
  ]
}

#[test]
fn r18u2_single_row_dml_writes_one_key_zero_owner_keys_and_uses_one_pc() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    cluster.set_one_pc(true);
    let codec = cluster.codec("anydb")?;
    let store = TableStore::new(table_meta(None), ColId::new(1))?;
    let handle = Handle::Int(1);
    let row_key = store.row_key(&handle);

    let owner_start = codec.pack_key(b"u");
    let owner_end = codec.pack_key(b"v");
    let mut balance = 0_i128;

    // Point insert: exactly 1 KV key written, zero b'u' keys, 1PC commit.
    let mut ins = begin(&cluster, SqlTxnCfg::new().optimistic().with_owner(Some(1))).await?;
    store.insert(&mut ins, &handle, &row_val(1, "alpha"))?;
    assert_eq!(ins.overlay().map_or(0, |o| o.len()), 1);
    assert!(
      ins
        .overlay()
        .is_some_and(|o| o.contains_key(row_key.as_slice()))
    );
    let ins_out = ins.commit().await?;
    balance += net_delta(&ins_out.usage);
    assert!(balance > 0);
    assert_eq!(cluster.commit_call_cnt(), 0);
    assert!(
      cluster
        .scan_range(&owner_start, &owner_end, cluster.tso_one(), 1)
        .is_empty()
    );

    // Same-width point update: writes 1 key, emits no empty usage transition, 1PC.
    let mut same_upd = begin(&cluster, SqlTxnCfg::new().optimistic().with_owner(Some(2))).await?;
    assert!(
      store
        .update(&mut same_upd, &handle, &row_val(1, "bravo"))
        .await?
    );
    assert_eq!(same_upd.overlay().map_or(0, |o| o.len()), 1);
    let same_out = same_upd.commit().await?;
    assert_eq!(same_out.usage.storage_byte_delta, 0);
    assert_eq!(same_out.usage.write_row_cnt, 1);
    assert_eq!(cluster.commit_call_cnt(), 0);

    // Changing-width point update: writes 1 key, exact byte diff, 1PC.
    let mut upd = begin(&cluster, SqlTxnCfg::new().optimistic().with_owner(Some(2))).await?;
    assert!(
      store
        .update(&mut upd, &handle, &row_val(1, "much-longer-value"))
        .await?
    );
    assert_eq!(upd.overlay().map_or(0, |o| o.len()), 1);
    let upd_out = upd.commit().await?;
    balance += net_delta(&upd_out.usage);
    assert_eq!(cluster.commit_call_cnt(), 0);

    // Point delete: writes 1 key, balance returns to exactly zero, 1PC.
    let mut del = begin(&cluster, SqlTxnCfg::new().optimistic().with_owner(Some(3))).await?;
    assert!(store.delete(&mut del, &handle).await?);
    assert_eq!(del.overlay().map_or(0, |o| o.len()), 1);
    let del_out = del.commit().await?;
    balance += net_delta(&del_out.usage);
    assert_eq!(balance, 0);
    assert_eq!(cluster.commit_call_cnt(), 0);
    assert!(
      cluster
        .scan_range(&owner_start, &owner_end, cluster.tso_one(), 1)
        .is_empty()
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn r18u2_row_lock_halves_lock_count_and_supports_skip_locked() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let store = TableStore::new(table_meta(None), ColId::new(1))?;
    let mut seed = begin(&cluster, SqlTxnCfg::new().optimistic()).await?;
    store.insert(&mut seed, &Handle::Int(1), &row_val(1, "one"))?;
    store.insert(&mut seed, &Handle::Int(2), &row_val(2, "two"))?;
    seed.commit().await?;

    let k1 = store.row_key(&Handle::Int(1));
    let k2 = store.row_key(&Handle::Int(2));
    let mut holder = begin(&cluster, SqlTxnCfg::new().pessimistic()).await?;
    let got = holder
      .get_for_update_row(&k1, LockStrength::Update, LockWait::Block)
      .await?;
    assert!(got.is_some());
    assert_eq!(cluster.txn_lock_li(holder.start_ts()).len(), 1);

    let mut skipper = begin(&cluster, SqlTxnCfg::new().pessimistic()).await?;
    let skip_li = skipper
      .batch_get_for_update_row_li(&[k1, k2], LockStrength::Update, LockWait::SkipLocked)
      .await?;
    assert_eq!(skip_li.len(), 2);
    assert!(skip_li[0].is_none());
    assert!(skip_li[1].is_some());
    assert_eq!(cluster.txn_lock_li(skipper.start_ts()).len(), 1);

    skipper.rollback().await?;
    holder.rollback().await?;
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn r18u2_covering_index_and_rollback_balance_to_zero() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let store = TableStore::new(covering_indexed_meta(), ColId::new(1))?;
    let handle = Handle::Int(10);
    let mut balance = 0_i128;

    let mut ins = begin(&cluster, SqlTxnCfg::new().with_owner(Some(11))).await?;
    store.insert(
      &mut ins,
      &handle,
      &covering_row(10, "name", "include-payload"),
    )?;
    balance += net_delta(&ins.commit().await?.usage);
    assert!(balance > 0);

    // Rolled-back savepoint and full rollback leave balance untouched.
    let mut sp = begin(&cluster, SqlTxnCfg::new().with_owner(Some(12))).await?;
    sp.savepoint("s1")?;
    store.insert(
      &mut sp,
      &Handle::Int(11),
      &covering_row(11, "tmp", "tmp-note"),
    )?;
    sp.rollback_to_savepoint("s1").await?;
    balance += net_delta(&sp.commit().await?.usage);

    let mut rb = begin(&cluster, SqlTxnCfg::new().with_owner(Some(13))).await?;
    assert!(
      store
        .update(
          &mut rb,
          &handle,
          &covering_row(10, "new", "longer-include-payload")
        )
        .await?
    );
    rb.rollback().await?;

    // Committed covering-index update by a different user + delete closes to 0.
    let mut upd = begin(&cluster, SqlTxnCfg::new().with_owner(Some(14))).await?;
    assert!(
      store
        .update(
          &mut upd,
          &handle,
          &covering_row(10, "new-k", "very-long-include-payload")
        )
        .await?
    );
    balance += net_delta(&upd.commit().await?.usage);

    let mut del = begin(&cluster, SqlTxnCfg::new().with_owner(Some(15))).await?;
    assert!(store.delete(&mut del, &handle).await?);
    balance += net_delta(&del.commit().await?.usage);
    assert_eq!(balance, 0);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
