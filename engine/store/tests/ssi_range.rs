//! Fine-grained table key-range SSI predicate locking (`0_base_r7d3b`).

use std::{error, rc::Rc, time::Instant};

use anydb_base::{ColId, IndexId, OwnedDatum, TimeoutBudget, strinc};
use anydb_catalog::{FIRST_USER_OID, IndexMeta, TableMeta, table_boundary};
use anydb_index::Handle;
use anydb_kv::{
  MutationEntry,
  rpc::{KvTxnRpc, PrewriteReq},
};
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_store::{
  IsolationLevel, ScanScope, SqlTxnCfg, TableStore, row_prefix, ssi_range_bounds, ssi_scope_range,
  ssi_write_key,
};
use anydb_tuple::{KeyDatum, encode_key, encode_scope_datum};
use hio::MockRuntime;

mod support;

use support::{TestResult, begin, row_a, table_meta};

fn indexed_meta(scope: Option<u64>) -> TableMeta {
  let mut meta = table_meta(scope);
  meta.index_li.push(IndexMeta::new(
    IndexId::new(7),
    "idx_name",
    FIRST_USER_OID + 20,
    vec![ColId::new(2)],
  ));
  meta
}

fn row(id: i64, name: &str) -> Vec<(ColId, OwnedDatum)> {
  vec![
    (ColId::new(1), OwnedDatum::Int8(id)),
    (ColId::new(2), OwnedDatum::Text(name.into())),
  ]
}

fn idx_bound(
  store: &TableStore,
  index: &IndexMeta,
  name: &str,
) -> Result<Vec<u8>, Box<dyn error::Error>> {
  let mut key = store.index_range(index)?.to_kv_bounds().0;
  encode_key(&KeyDatum::Bytea(name.as_bytes().into()), &mut key)?;
  Ok(key)
}

#[test]
fn disjoint_row_range_scans_have_no_false_serialization_conflict() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let store = TableStore::new(table_meta(None), ColId::new(1))?;
    let cfg = SqlTxnCfg::new()
      .optimistic()
      .with_isolation(IsolationLevel::Serializable);

    let mut setup = begin(&cluster, cfg.clone()).await?;
    store.insert(&mut setup, &Handle::Int(5), &row(5, "five"))?;
    store.insert(&mut setup, &Handle::Int(1000), &row(1000, "thousand"))?;
    setup.commit().await?;

    let lo = Handle::Int(1).encode_handle();
    let hi = Handle::Int(11).encode_handle();

    // Disjoint INSERT (both far and adjacent at upper bound `11`), UPDATE, DELETE.
    for op in ["insert-far", "insert-adjacent", "update-far", "delete-far"] {
      let mut reader = begin(&cluster, cfg.clone()).await?;
      let scanned = store
        .scan_raw_dir(&mut reader, (Some(&lo), Some(&hi)), 16, false)
        .await?;
      assert_eq!(scanned.len(), 1);

      let mut writer = begin(&cluster, cfg.clone()).await?;
      match op {
        "insert-far" => store.insert(&mut writer, &Handle::Int(1500), &row(1500, "far"))?,
        "insert-adjacent" => store.insert(&mut writer, &Handle::Int(11), &row(11, "edge"))?,
        "update-far" => {
          store
            .update(&mut writer, &Handle::Int(1000), &row(1000, "updated"))
            .await?;
        }
        "delete-far" => {
          assert!(store.delete(&mut writer, &Handle::Int(1500)).await?);
        }
        _ => unreachable!(),
      }
      writer.commit().await?;
      reader.commit().await?;
    }
    Ok(())
  })
}

#[test]
fn intersecting_row_range_writes_trigger_40001() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let store = TableStore::new(table_meta(None), ColId::new(1))?;
    let cfg = SqlTxnCfg::new()
      .optimistic()
      .with_isolation(IsolationLevel::Serializable);

    let mut setup = begin(&cluster, cfg.clone()).await?;
    store.insert(&mut setup, &Handle::Int(5), &row(5, "five"))?;
    store.insert(&mut setup, &Handle::Int(7), &row(7, "seven"))?;
    setup.commit().await?;

    let lo = Handle::Int(1).encode_handle();
    let hi = Handle::Int(11).encode_handle();

    for op in ["insert-inside", "update-inside", "delete-inside"] {
      let mut reader = begin(&cluster, cfg.clone()).await?;
      let _ = store
        .scan_raw_dir(&mut reader, (Some(&lo), Some(&hi)), 16, false)
        .await?;

      let mut writer = begin(&cluster, cfg.clone()).await?;
      match op {
        "insert-inside" => store.insert(&mut writer, &Handle::Int(6), &row(6, "six"))?,
        "update-inside" => {
          store
            .update(&mut writer, &Handle::Int(5), &row(5, "five-new"))
            .await?;
        }
        "delete-inside" => {
          assert!(store.delete(&mut writer, &Handle::Int(7)).await?);
        }
        _ => unreachable!(),
      }
      writer.commit().await?;

      let err = reader
        .commit()
        .await
        .err()
        .ok_or("expected serialization failure")?;
      assert_eq!(err.sqlstate(), "40001");
    }
    Ok(())
  })
}

#[test]
fn secondary_index_range_distinguishes_disjoint_and_intersecting_writes() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let meta = indexed_meta(None);
    let index = meta.index_li[0].clone();
    let store = TableStore::new(meta, ColId::new(1))?;
    let cfg = SqlTxnCfg::new()
      .optimistic()
      .with_isolation(IsolationLevel::Serializable);

    let mut setup = begin(&cluster, cfg.clone()).await?;
    store.insert(&mut setup, &Handle::Int(1), &row(1, "alpha"))?;
    store.insert(&mut setup, &Handle::Int(2), &row(2, "zulu"))?;
    setup.commit().await?;

    let lo = idx_bound(&store, &index, "a")?;
    let hi = idx_bound(&store, &index, "d")?;

    // Disjoint index insert (`name = 'yankee'`) and update (`'zulu' -> 'zebra'`)
    // must commit cleanly alongside a `name IN ['a', 'd')` scan.
    let mut reader = begin(&cluster, cfg.clone()).await?;
    let hit_li = store
      .scan_index(&mut reader, &index, (Some(&lo), Some(&hi)), 16, false)
      .await?;
    assert_eq!(hit_li.len(), 1);

    let mut disjoint_writer = begin(&cluster, cfg.clone()).await?;
    store.insert(&mut disjoint_writer, &Handle::Int(3), &row(3, "yankee"))?;
    store
      .update(&mut disjoint_writer, &Handle::Int(2), &row(2, "zebra"))
      .await?;
    disjoint_writer.commit().await?;
    reader.commit().await?;

    // Inserting inside `['a', 'd')` triggers `40001`.
    let mut reader_ins = begin(&cluster, cfg.clone()).await?;
    let _ = store
      .scan_index(&mut reader_ins, &index, (Some(&lo), Some(&hi)), 16, false)
      .await?;
    let mut writer_ins = begin(&cluster, cfg.clone()).await?;
    store.insert(&mut writer_ins, &Handle::Int(4), &row(4, "bravo"))?;
    writer_ins.commit().await?;
    assert_eq!(
      reader_ins
        .commit()
        .await
        .err()
        .ok_or("expected insert conflict")?
        .sqlstate(),
      "40001"
    );

    // Updating an entry OUT of `['a', 'd')` deletes its old index key inside the
    // scanned interval and also triggers `40001`.
    let mut reader_upd = begin(&cluster, cfg.clone()).await?;
    let _ = store
      .scan_index(&mut reader_upd, &index, (Some(&lo), Some(&hi)), 16, false)
      .await?;
    let mut writer_upd = begin(&cluster, cfg.clone()).await?;
    store
      .update(&mut writer_upd, &Handle::Int(4), &row(4, "omega"))
      .await?;
    writer_upd.commit().await?;
    assert_eq!(
      reader_upd
        .commit()
        .await
        .err()
        .ok_or("expected update conflict")?
        .sqlstate(),
      "40001"
    );

    // Deleting an entry inside `['a', 'd')` triggers `40001`.
    let mut reader_del = begin(&cluster, cfg.clone()).await?;
    let _ = store
      .scan_index(&mut reader_del, &index, (Some(&lo), Some(&hi)), 16, false)
      .await?;
    let mut writer_del = begin(&cluster, cfg).await?;
    assert!(store.delete(&mut writer_del, &Handle::Int(1)).await?);
    writer_del.commit().await?;
    assert_eq!(
      reader_del
        .commit()
        .await
        .err()
        .ok_or("expected delete conflict")?
        .sqlstate(),
      "40001"
    );
    Ok(())
  })
}

#[test]
fn overlapping_write_skew_across_range_scans_triggers_40001() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let store = TableStore::new(table_meta(None), ColId::new(1))?;
    let cfg = SqlTxnCfg::new()
      .optimistic()
      .with_isolation(IsolationLevel::Serializable);

    let r1_lo = Handle::Int(1).encode_handle();
    let r1_hi = Handle::Int(11).encode_handle();
    let r2_lo = Handle::Int(15).encode_handle();
    let r2_hi = Handle::Int(26).encode_handle();

    // Classic write skew: T1 scans [1, 11) and inserts 20; T2 scans [15, 26) and
    // inserts 5. Both perform disjoint local mutations before either commits;
    // whichever commits second must abort with 40001.
    let mut t1 = begin(&cluster, cfg.clone()).await?;
    let mut t2 = begin(&cluster, cfg).await?;
    assert!(
      store
        .scan_raw_dir(&mut t1, (Some(&r1_lo), Some(&r1_hi)), 16, false)
        .await?
        .is_empty()
    );
    assert!(
      store
        .scan_raw_dir(&mut t2, (Some(&r2_lo), Some(&r2_hi)), 16, false)
        .await?
        .is_empty()
    );

    store.insert(&mut t1, &Handle::Int(20), &row(20, "from-t1"))?;
    store.insert(&mut t2, &Handle::Int(5), &row(5, "from-t2"))?;

    t1.commit().await?;
    let err = t2.commit().await.err().ok_or("expected write-skew 40001")?;
    assert_eq!(err.sqlstate(), "40001");
    Ok(())
  })
}

#[test]
fn single_row_serializable_write_uses_one_pc_even_when_system_table_is_split() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    cluster.set_one_pc(true);
    let codec = cluster.codec("anydb")?;
    // Split system catalog (< 1024) into its own region so if SSI write keys
    // lived in a shared system table, every single-row write would cross regions
    // and lose 1PC.
    assert!(
      cluster
        .split_region(&codec.pack_key(&table_boundary(1024)))
        .is_some()
    );

    let store = TableStore::new(table_meta(None), ColId::new(1))?;
    let cfg = SqlTxnCfg::new()
      .optimistic()
      .with_isolation(IsolationLevel::Serializable);

    let prewrites_before = cluster.prewrite_call_cnt();
    let mut txn_ins = begin(&cluster, cfg.clone()).await?;
    store.insert(&mut txn_ins, &Handle::Int(1), &row_a())?;
    txn_ins.commit().await?;
    assert_eq!(cluster.commit_call_cnt(), 0);
    assert_eq!(cluster.prewrite_call_cnt(), prewrites_before + 1);

    let mut txn_upd = begin(&cluster, cfg.clone()).await?;
    assert!(
      store
        .update(&mut txn_upd, &Handle::Int(1), &row(1, "one-upd"))
        .await?
    );
    txn_upd.commit().await?;
    assert_eq!(cluster.commit_call_cnt(), 0);

    let mut txn_put = begin(&cluster, cfg.clone()).await?;
    store.insert(&mut txn_put, &Handle::Int(2), &row(2, "two"))?;
    txn_put.commit().await?;
    assert_eq!(cluster.commit_call_cnt(), 0);

    let mut txn_del = begin(&cluster, cfg).await?;
    assert!(store.delete(&mut txn_del, &Handle::Int(2)).await?);
    txn_del.commit().await?;
    assert_eq!(cluster.commit_call_cnt(), 0);
    Ok(())
  })
}

#[test]
fn point_get_skips_predicate_epoch_and_detects_same_key_conflict() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let store = TableStore::new(table_meta(None), ColId::new(1))?;
    let cfg = SqlTxnCfg::new()
      .optimistic()
      .with_isolation(IsolationLevel::Serializable);

    let mut reader = begin(&cluster, cfg.clone()).await?;
    assert!(
      store
        .get(&mut reader, &Handle::Int(42), &store.full_projection())
        .await?
        .is_none()
    );
    assert!(reader.range_epoch_li().is_empty());

    let mut other = begin(&cluster, cfg.clone()).await?;
    store.insert(&mut other, &Handle::Int(99), &row(99, "disjoint"))?;
    other.commit().await?;
    reader.commit().await?;

    let mut reader_same = begin(&cluster, cfg.clone()).await?;
    assert!(
      store
        .get(&mut reader_same, &Handle::Int(42), &store.full_projection())
        .await?
        .is_none()
    );
    let mut writer_same = begin(&cluster, cfg).await?;
    store.insert(&mut writer_same, &Handle::Int(42), &row(42, "same"))?;
    writer_same.commit().await?;

    let err = reader_same
      .commit()
      .await
      .err()
      .ok_or("expected same-key conflict")?;
    assert_eq!(err.sqlstate(), "40001");
    Ok(())
  })
}

#[test]
fn incremental_range_primitive_and_full_table_fallback_work_as_expected() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let store = TableStore::new(table_meta(Some(9)), ColId::new(1))?;
    let peer_store = TableStore::new(table_meta(Some(10)), ColId::new(1))?;
    let cfg = SqlTxnCfg::new()
      .optimistic()
      .with_isolation(IsolationLevel::Serializable);

    let lo = store.row_key(&Handle::Int(10));
    let hi = store.row_key(&Handle::Int(20));

    // Scope isolation: scanning scope 9 does not conflict with writes in scope 10.
    let mut reader = begin(&cluster, cfg.clone()).await?;
    reader
      .track_range_epoch(1024, Some(9.into()), &lo, &hi)
      .await?;
    assert_eq!(
      reader.range_epoch_li(),
      &[ssi_range_bounds(1024, Some(9.into()), &lo, &hi)]
    );
    // Overlapping sub-range merges cleanly without duplicating intervals.
    reader
      .track_range_epoch(
        1024,
        Some(9.into()),
        &store.row_key(&Handle::Int(15)),
        &store.row_key(&Handle::Int(25)),
      )
      .await?;
    assert_eq!(reader.range_epoch_li().len(), 1);
    assert_eq!(
      reader.range_epoch_li()[0],
      ssi_range_bounds(1024, Some(9.into()), &lo, &store.row_key(&Handle::Int(25)))
    );

    let mut peer_writer = begin(&cluster, cfg.clone()).await?;
    peer_store.insert(&mut peer_writer, &Handle::Int(12), &row(12, "peer"))?;
    peer_writer.commit().await?;
    reader.commit().await?;

    // Explicit full-scope registration catches any write in that scope.
    let mut full_reader = begin(&cluster, cfg.clone()).await?;
    full_reader
      .track_range_epoch(1024, Some(9.into()), &[], &[])
      .await?;
    let full_range = ssi_scope_range(1024, Some(9.into())).to_kv_bounds();
    assert_eq!(full_reader.range_epoch_li(), &[full_range]);

    let mut writer = begin(&cluster, cfg).await?;
    store.insert(&mut writer, &Handle::Int(999), &row(999, "anywhere"))?;
    writer.commit().await?;

    assert_eq!(
      full_reader
        .commit()
        .await
        .err()
        .ok_or("expected full-scope conflict")?
        .sqlstate(),
      "40001"
    );

    // Every generated SSI write key lies inside its scope range.
    let wkey = ssi_write_key(1024, Some(9.into()), &lo);
    let scope_bounds = ssi_scope_range(1024, Some(9.into())).to_kv_bounds();
    assert!(wkey >= scope_bounds.0 && wkey < scope_bounds.1);
    Ok(())
  })
}

#[test]
fn second_direct_scan_on_uint_tag_mode_b_table_still_tracks_unscoped_epoch() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let store = TableStore::new(table_meta(None), ColId::new(1))?;
    let cfg = SqlTxnCfg::new()
      .optimistic()
      .with_isolation(IsolationLevel::Serializable);

    let mut first_begin = row_prefix(1024, None);
    first_begin.extend_from_slice(&encode_scope_datum(77));
    let first_end = strinc(&first_begin).ok_or("missing first upper bound")?;

    let mut second_begin = row_prefix(1024, None);
    second_begin.extend_from_slice(&encode_scope_datum(88));
    let second_end = strinc(&second_begin).ok_or("missing second upper bound")?;

    // First scan uses an explicit Mode B table scope over a `0x04`-prefixed
    // handle range; second scan uses another disjoint `0x04`-prefixed range
    // inside the same transaction. Direct unscoped `scan` is rejected before
    // any storage read.
    let mode_b = ScanScope::Table {
      phys_table_id: 1024,
      scope_id: None,
    };
    let mut reader = begin(&cluster, cfg.clone()).await?;
    assert!(reader.scan(&first_begin, &first_end, 16).await.is_err());
    reader.rollback().await?;

    let mut reader = begin(&cluster, cfg.clone()).await?;
    assert!(
      reader
        .scan_in_scope(mode_b, (&first_begin, &first_end), 16, false)
        .await?
        .is_empty()
    );
    assert!(
      reader
        .scan_in_scope(mode_b, (&second_begin, &second_end), 16, false)
        .await?
        .is_empty()
    );

    // Concurrent Mode B insert into the SECOND scanned interval registers an
    // unscoped `_s` write key; `reader` must still detect it and abort `40001`.
    let mut writer = begin(&cluster, cfg).await?;
    store.insert(
      &mut writer,
      &Handle::Common(encode_scope_datum(88).to_vec()),
      &row_a(),
    )?;
    writer.commit().await?;

    let err = reader
      .commit()
      .await
      .err()
      .ok_or("expected second-scan unscoped phantom conflict")?;
    assert_eq!(err.sqlstate(), "40001");
    Ok(())
  })
}

#[test]
fn pending_async_commit_lock_in_range_with_low_min_commit_ts_triggers_40001() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let store = TableStore::new(table_meta(None), ColId::new(1))?;
    let cfg = SqlTxnCfg::new()
      .optimistic()
      .with_isolation(IsolationLevel::Serializable);

    let writer_start_ts = cluster.tso_one();
    let mut reader = begin(&cluster, cfg).await?;
    assert!(reader.start_ts() > writer_start_ts);

    let lo = Handle::Int(1).encode_handle();
    let hi = Handle::Int(11).encode_handle();
    assert!(
      store
        .scan_raw_dir(&mut reader, (Some(&lo), Some(&hi)), 16, false)
        .await?
        .is_empty()
    );
    store.insert(&mut reader, &Handle::Int(500), &row(500, "disjoint"))?;

    // Leave a pending async-commit lock inside the scanned `_s` predicate
    // interval whose `min_commit_ts <= reader.start_ts()`.
    let ssi_key = ssi_write_key(1024, None, &store.row_key(&Handle::Int(5)));
    let writer_client = MockTiKvClient::new(cluster.clone(), codec);
    let _resp = writer_client
      .prewrite(PrewriteReq {
        mutation_li: Rc::new(vec![MutationEntry::put(&ssi_key, &1_u64.to_be_bytes())]),
        primary: ssi_key,
        secondary_li: Vec::new(),
        start_ts: writer_start_ts,
        lock_ttl: 3_000,
        txn_size: 1,
        min_commit_ts: writer_start_ts + 1,
        try_one_pc: false,
        use_async_commit: true,
        max_commit_ts: u64::MAX,
        for_update_ts: 0,
        txn_source: 0,
        budget: TimeoutBudget::empty(),
        now: Instant::now(),
        request_source: None,
      })
      .await?;

    let err = reader
      .commit()
      .await
      .err()
      .ok_or("expected predicate lock conflict for async-commit lock")?;
    assert_eq!(err.sqlstate(), "40001");
    Ok(())
  })
}
