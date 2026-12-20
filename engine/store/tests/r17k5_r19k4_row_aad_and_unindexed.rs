//! Targeted regression tests for r17k5 (AAD-bound RowV2) and r19k4 (unindexed old-row validation).

use std::{error, slice};

use anydb_base::{ColId, IndexId, OwnedDatum, SqlType};
use anydb_catalog::{ColumnMeta, FIRST_USER_OID, IndexMeta, TableMeta};
use anydb_index::Handle;
use anydb_kv_mock::MockCluster;
use anydb_store::{Error, RowKeyAad, SqlTxnCfg, TableStore, encode_row_xmin};
use anydb_tuple::{Error as TupleError, RowV2};
use hio::MockRuntime;

mod support;

use support::{TestResult, begin, row_a, table_meta};

fn table_with_phys_id(phys_table_id: i64, scope_id: Option<u64>) -> TableMeta {
  let mut meta = table_meta(scope_id);
  meta.phys_table_id = phys_table_id;
  meta
}

fn indexed_meta() -> TableMeta {
  let mut meta = table_meta(None);
  meta.column_li[1] = ColumnMeta::new(ColId::new(2), "v", SqlType::Text);
  meta.index_li.push(IndexMeta::new(
    IndexId::new(7),
    "idx_v",
    FIRST_USER_OID + 20,
    vec![ColId::new(2)],
  ));
  meta
}

fn text_row(id: i64, val: &str) -> Vec<(ColId, OwnedDatum)> {
  vec![
    (ColId::new(1), OwnedDatum::Int8(id)),
    (ColId::new(2), OwnedDatum::Text(val.into())),
  ]
}

fn assert_checksum_err<T>(res: Result<T, Error>, ctx: &str) {
  match res {
    Err(Error::Tuple(TupleError::ChecksumMismatch { .. })) => {}
    Err(other) => panic!("{ctx}: expected ChecksumMismatch, got {other:?}"),
    Ok(_) => panic!("{ctx}: expected ChecksumMismatch, got Ok"),
  }
}

fn assert_tuple_err<T>(res: Result<T, Error>, ctx: &str) {
  match res {
    Err(Error::Tuple(_)) => {}
    Err(other) => panic!("{ctx}: expected Tuple error, got {other:?}"),
    Ok(_) => panic!("{ctx}: expected Tuple error, got Ok"),
  }
}

#[test]
fn r17k5_swapping_frames_across_tables_pks_scopes_and_keyspaces_fails() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let store_a = TableStore::new(table_with_phys_id(1024, None), ColId::new(1))?;
    let store_b = TableStore::new(table_with_phys_id(1025, None), ColId::new(1))?;
    let h1 = Handle::Int(1);
    let h2 = Handle::Int(2);
    let proj = [ColId::new(1), ColId::new(2)];

    let mut w = begin(&cluster, SqlTxnCfg::new()).await?;
    store_a.insert(&mut w, &h1, &text_row(1, "a1"))?;
    store_a.insert(&mut w, &h2, &text_row(2, "a2"))?;
    store_b.insert(&mut w, &h1, &text_row(1, "b1"))?;
    w.commit().await?;

    let codec = cluster.codec("anydb")?;
    let ka1 = store_a.row_key(&h1);
    let ka2 = store_a.row_key(&h2);
    let kb1 = store_b.row_key(&h1);
    let raw_a1 = cluster
      .get_value(&codec.pack_key(&ka1), u64::MAX)
      .ok_or("missing a1")?;
    let raw_a2 = cluster
      .get_value(&codec.pack_key(&ka2), u64::MAX)
      .ok_or("missing a2")?;
    let raw_b1 = cluster
      .get_value(&codec.pack_key(&kb1), u64::MAX)
      .ok_or("missing b1")?;

    // Swap frames across two tables sharing the same primary key (h1).
    let mut swap_txn = begin(&cluster, SqlTxnCfg::new()).await?;
    swap_txn.put(&ka1, &raw_b1)?;
    swap_txn.put(&kb1, &raw_a1)?;
    swap_txn.commit().await?;

    let mut r = begin(&cluster, SqlTxnCfg::new()).await?;
    assert_checksum_err(store_a.get(&mut r, &h1, &proj).await, "cross-table get a1");
    assert_checksum_err(store_b.get(&mut r, &h1, &proj).await, "cross-table get b1");
    assert_checksum_err(
      store_a.get_projected_row(&mut r, &h1, &proj).await,
      "cross-table get_projected_row a1",
    );
    assert_checksum_err(
      store_a.batch_get(&mut r, slice::from_ref(&h1), &proj).await,
      "cross-table batch_get single",
    );
    assert_checksum_err(
      store_a.batch_get(&mut r, &[h1.clone(), h2.clone()], &proj).await,
      "cross-table batch_get multi",
    );
    assert_checksum_err(
      store_a
        .batch_get_projected_row_li(&mut r, slice::from_ref(&h1), &proj)
        .await,
      "cross-table batch_get_projected",
    );
    assert_checksum_err(
      store_a.scan(&mut r, None, None, 10, &proj).await,
      "cross-table scan",
    );
    assert_checksum_err(
      store_a.scan_projected_row_li(&mut r, (None, None), 10, &proj).await,
      "cross-table scan_projected",
    );
    assert_checksum_err(
      store_a.scan_sparse(&mut r, (None, None), 10, &proj, &[0]).await,
      "cross-table scan_sparse",
    );
    r.rollback().await?;

    // Restore tables, then swap two different PKs within the same table.
    let mut fix = begin(&cluster, SqlTxnCfg::new()).await?;
    fix.put(&ka1, &raw_a1)?;
    fix.put(&kb1, &raw_b1)?;
    fix.commit().await?;

    let mut pk_swap = begin(&cluster, SqlTxnCfg::new()).await?;
    pk_swap.put(&ka1, &raw_a2)?;
    pk_swap.put(&ka2, &raw_a1)?;
    pk_swap.commit().await?;

    let mut r = begin(&cluster, SqlTxnCfg::new()).await?;
    assert_checksum_err(store_a.get(&mut r, &h1, &proj).await, "cross-pk get h1");
    assert_checksum_err(store_a.get(&mut r, &h2, &proj).await, "cross-pk get h2");
    assert_checksum_err(
      store_a.scan(&mut r, None, None, 10, &proj).await,
      "cross-pk scan",
    );
    r.rollback().await?;

    // Restore and confirm legitimate read & xmin preservation on same-key rewrite.
    let mut restore = begin(&cluster, SqlTxnCfg::new()).await?;
    restore.put(&ka1, &raw_a1)?;
    restore.put(&ka2, &raw_a2)?;
    restore.commit().await?;

    let mut r = begin(&cluster, SqlTxnCfg::new()).await?;
    assert_eq!(store_a.get(&mut r, &h1, &proj).await?, Some(text_row(1, "a1")));
    assert_eq!(store_a.get(&mut r, &h2, &proj).await?, Some(text_row(2, "a2")));
    r.rollback().await?;

    // Same table_id and handle across different Mode A scopes.
    let s1 = TableStore::new(table_with_phys_id(2048, Some(1)), ColId::new(1))?;
    let s2 = TableStore::new(table_with_phys_id(2048, Some(2)), ColId::new(1))?;
    let k_s1 = s1.row_key(&h1);
    let k_s2 = s2.row_key(&h1);
    let ks0 = codec.id();
    let v_s1 = encode_row_xmin(&text_row(1, "s1"), 11, RowKeyAad::new(ks0, &k_s1))?;
    assert!(RowV2::parse(&v_s1, RowKeyAad::new(ks0, &k_s1)).is_ok());
    assert_checksum_err(
      s2.decode(&v_s1, &proj, RowKeyAad::new(ks0, &k_s2)),
      "cross-scope decode",
    );

    // Same table_id, scope_id, and handle across different API v2 keyspaces.
    let ks1 = anydb_base::KeyspaceId::new(ks0.get() + 1)?;
    assert_checksum_err(
      s1.decode(&v_s1, &proj, RowKeyAad::new(ks1, &k_s1)),
      "cross-keyspace decode",
    );
    let v_ks1 = encode_row_xmin(&text_row(1, "ks1"), 17, RowKeyAad::new(ks1, &k_s1))?;
    assert_eq!(
      RowV2::parse(&v_ks1, RowKeyAad::new(ks1, &k_s1))?.extra(),
      17
    );
    assert_checksum_err(
      s1.decode(&v_ks1, &proj, RowKeyAad::new(ks0, &k_s1)),
      "reverse cross-keyspace decode",
    );

    // Legitimate key move (delete old + insert new) re-encodes with the new handle.
    let h3 = Handle::Int(3);
    let mut mv = begin(&cluster, SqlTxnCfg::new()).await?;
    assert!(store_a.delete(&mut mv, &h1).await?);
    store_a.insert(&mut mv, &h3, &text_row(3, "a1"))?;
    mv.commit().await?;
    let mut r = begin(&cluster, SqlTxnCfg::new()).await?;
    assert_eq!(store_a.get(&mut r, &h1, &proj).await?, None);
    assert_eq!(store_a.get(&mut r, &h3, &proj).await?, Some(text_row(3, "a1")));
    r.rollback().await?;
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn r19k4_unindexed_and_indexed_dml_reject_truncated_and_flipped_old_rows() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cases = [
      ("unindexed", table_meta(None)),
      ("indexed", indexed_meta()),
    ];
    for (label, meta) in cases {
      let cluster = MockCluster::new();
      let store = TableStore::new(meta, ColId::new(1))?;
      let handle = Handle::Int(1);
      let key = store.row_key(&handle);
      let proj = [ColId::new(1), ColId::new(2)];

      let mut w = begin(&cluster, SqlTxnCfg::new()).await?;
      store.insert(&mut w, &handle, &row_a())?;
      w.commit().await?;

      let codec = cluster.codec("anydb")?;
      let good_raw = cluster
        .get_value(&codec.pack_key(&key), u64::MAX)
        .ok_or("missing row")?;
      let truncated = good_raw[..good_raw.len() - 1].to_vec();
      let mut flipped = good_raw.clone();
      let flip_pos = flipped.len() - 10;
      flipped[flip_pos] ^= 0x01;

      for (fault_name, bad_raw) in [("truncated", &truncated), ("flipped", &flipped)] {
        // 1. Caller-supplied locked old row fails before mutating anything.
        let mut t = begin(&cluster, SqlTxnCfg::new()).await?;
        assert_tuple_err(
          store.update_with_old(&mut t, &handle, &row_a(), Some(bad_raw)).await,
          &format!("{label}/{fault_name} update_with_old"),
        );
        assert!(t.overlay().is_none_or(|o| o.is_empty()));
        assert!(t.usage_pending().is_zero());
        assert_tuple_err(
          store.delete_with_old(&mut t, &handle, Some(bad_raw)).await,
          &format!("{label}/{fault_name} delete_with_old"),
        );
        assert!(t.overlay().is_none_or(|o| o.is_empty()));
        assert!(t.usage_pending().is_zero());
        t.rollback().await?;

        // 2. Direct read from storage fails before writing, leaving row & usage intact.
        let mut inject = begin(&cluster, SqlTxnCfg::new()).await?;
        inject.put(&key, bad_raw)?;
        inject.commit().await?;

        let mut u = begin(&cluster, SqlTxnCfg::new()).await?;
        assert_tuple_err(
          store.update(&mut u, &handle, &row_a()).await,
          &format!("{label}/{fault_name} direct update"),
        );
        assert!(u.overlay().is_none_or(|o| o.is_empty()));
        assert!(u.usage_pending().is_zero());
        u.rollback().await?;

        let mut d = begin(&cluster, SqlTxnCfg::new()).await?;
        assert_tuple_err(
          store.delete(&mut d, &handle).await,
          &format!("{label}/{fault_name} direct delete"),
        );
        assert!(d.overlay().is_none_or(|o| o.is_empty()));
        assert!(d.usage_pending().is_zero());
        d.rollback().await?;

        // Verify stored raw bytes are unchanged after failed DML.
        let still = cluster
          .get_value(&codec.pack_key(&key), u64::MAX)
          .ok_or("row disappeared")?;
        assert_eq!(&still, bad_raw);
      }

      // Restore original intact frame and verify exact deltas for same, grow, shrink, delete.
      let mut restore = begin(&cluster, SqlTxnCfg::new()).await?;
      restore.put(&key, &good_raw)?;
      restore.commit().await?;

      let mut same = begin(&cluster, SqlTxnCfg::new()).await?;
      assert!(store.update(&mut same, &handle, &row_a()).await?);
      assert!(same.usage_pending().is_zero(), "{label}: same-size delta must be 0");
      same.commit().await?;

      let longer = text_row(1, "alpha-much-longer-value");
      let mut grow = begin(&cluster, SqlTxnCfg::new()).await?;
      assert!(store.update(&mut grow, &handle, &longer).await?);
      let grow_delta = grow.usage_pending();
      let grow_obj = grow_delta
        .object_li
        .iter()
        .find(|o| o.key == key)
        .ok_or("missing grow usage")?;
      assert!(
        grow_obj.after.as_ref().ok_or("after")?.byte
          > grow_obj.before.as_ref().ok_or("before")?.byte
      );
      grow.commit().await?;

      let shorter = text_row(1, "a");
      let mut shrink = begin(&cluster, SqlTxnCfg::new()).await?;
      assert!(store.update(&mut shrink, &handle, &shorter).await?);
      let shrink_delta = shrink.usage_pending();
      let shrink_obj = shrink_delta
        .object_li
        .iter()
        .find(|o| o.key == key)
        .ok_or("missing shrink usage")?;
      assert!(
        shrink_obj.after.as_ref().ok_or("after")?.byte
          < shrink_obj.before.as_ref().ok_or("before")?.byte
      );
      let final_after_byte = shrink_obj.after.as_ref().ok_or("after")?.byte;
      shrink.commit().await?;

      let mut del = begin(&cluster, SqlTxnCfg::new()).await?;
      assert!(store.delete(&mut del, &handle).await?);
      let del_delta = del.usage_pending();
      let del_obj = del_delta
        .object_li
        .iter()
        .find(|o| o.key == key)
        .ok_or("missing delete usage")?;
      assert_eq!(del_obj.before.as_ref().ok_or("before")?.byte, final_after_byte);
      assert!(del_obj.after.is_none());
      del.commit().await?;

      let mut check = begin(&cluster, SqlTxnCfg::new()).await?;
      assert_eq!(store.get(&mut check, &handle, &proj).await?, None);
      check.rollback().await?;
    }
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
