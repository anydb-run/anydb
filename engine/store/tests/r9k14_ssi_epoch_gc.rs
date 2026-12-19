//! Serializable epoch key reclamation below the active-transaction watermark (`0_base_r9k14`).

use std::{error, time::Instant};

use anydb_base::{ColId, OwnedDatum, TimeoutBudget};
use anydb_index::Handle;
use anydb_kv::{GetReq, KvClient, ReadMode};
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_store::{IsolationLevel, SqlTxnCfg, TableStore, ssi_write_key};
use hio::MockRuntime;

mod support;

use support::{TestResult, begin, gc_ssi_epoch_all, table_meta};

const PHYS_TABLE: i64 = 1024;
const BATCH_ROWS: i64 = 600;
const ROW_PER_TXN: i64 = 200;

fn row(id: i64, name: &str) -> Vec<(ColId, OwnedDatum)> {
  vec![
    (ColId::new(1), OwnedDatum::Int8(id)),
    (ColId::new(2), OwnedDatum::Text(name.into())),
  ]
}

async fn raw_get(
  client: &MockTiKvClient,
  key: &[u8],
) -> Result<Option<Vec<u8>>, Box<dyn error::Error>> {
  let ts = client.tso().await?;
  let value_li = client
    .get(GetReq {
      key_li: vec![key.to_vec()],
      ts,
      mode: ReadMode::Leader,
      budget: TimeoutBudget::empty(),
      now: Instant::now(),
      request_source: None,
    })
    .await?;
  Ok(value_li.into_iter().next().flatten())
}

fn serializable_cfg() -> SqlTxnCfg {
  SqlTxnCfg::new()
    .optimistic()
    .with_isolation(IsolationLevel::Serializable)
}

#[test]
fn r9k14_historical_epoch_keys_reclaimed_in_batches_after_watermark() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let client = MockTiKvClient::new(cluster.clone(), codec);
    let store = TableStore::new(table_meta(None), ColId::new(1))?;
    let cfg = serializable_cfg();

    // An older serializable snapshot pins every row written after it.
    let mut early_reader = begin(&cluster, cfg.clone()).await?;
    let early_watermark = early_reader.start_ts();

    for batch in 0..(BATCH_ROWS / ROW_PER_TXN) {
      let mut txn = begin(&cluster, cfg.clone()).await?;
      for offset in 1..=ROW_PER_TXN {
        let id = batch * ROW_PER_TXN + offset;
        store.insert(&mut txn, &Handle::Int(id), &row(id, "v"))?;
      }
      txn.commit().await?;
    }

    let key_li: Vec<Vec<u8>> = (1..=BATCH_ROWS)
      .map(|id| ssi_write_key(PHYS_TABLE, None, &store.row_key(&Handle::Int(id))))
      .collect();
    for key in &key_li {
      assert!(
        raw_get(&client, key).await?.is_some(),
        "setup must persist one epoch key per written row"
      );
    }

    let gc = begin(&cluster, SqlTxnCfg::new()).await?;
    // The watermark predates every write, so nothing is historical yet.
    assert_eq!(
      gc_ssi_epoch_all(&gc, PHYS_TABLE, None, Some(early_watermark)).await?,
      0
    );
    for key in &key_li {
      assert!(
        raw_get(&client, key).await?.is_some(),
        "a key changed after the watermark must survive a sweep"
      );
    }

    early_reader.rollback().await?;
    let safe_ts = cluster.tso_one();
    let prewrites_before = cluster.prewrite_call_cnt();
    assert_eq!(
      gc_ssi_epoch_all(&gc, PHYS_TABLE, None, Some(safe_ts)).await?,
      BATCH_ROWS as usize
    );
    assert!(
      cluster.prewrite_call_cnt() >= prewrites_before + (BATCH_ROWS / ROW_PER_TXN) as u64,
      "reclamation must commit in bounded pages instead of one unbounded transaction"
    );
    for key in &key_li {
      assert!(
        raw_get(&client, key).await?.is_none(),
        "historical epoch key must be reclaimed after the watermark advances"
      );
    }
    Ok(())
  })
}

#[test]
fn r9k14_in_flight_conflicts_survive_epoch_gc() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    for op in ["insert", "update", "delete"] {
      let cluster = MockCluster::new();
      let codec = cluster.codec("anydb")?;
      let client = MockTiKvClient::new(cluster.clone(), codec);
      let store = TableStore::new(table_meta(None), ColId::new(1))?;
      let cfg = serializable_cfg();

      let mut setup = begin(&cluster, cfg.clone()).await?;
      store.insert(&mut setup, &Handle::Int(5), &row(5, "five"))?;
      store.insert(&mut setup, &Handle::Int(7), &row(7, "seven"))?;
      setup.commit().await?;

      let lo = Handle::Int(1).encode_handle();
      let hi = Handle::Int(11).encode_handle();
      let mut reader = begin(&cluster, cfg.clone()).await?;
      assert!(
        !store
          .scan_raw_dir(&mut reader, (Some(&lo), Some(&hi)), 16, false)
          .await?
          .is_empty()
      );

      let old_key = ssi_write_key(PHYS_TABLE, None, &store.row_key(&Handle::Int(5)));
      assert!(raw_get(&client, &old_key).await?.is_some());
      let gc = begin(&cluster, SqlTxnCfg::new()).await?;
      // Reclaim historical epochs while the reader is still in flight.
      assert!(
        gc_ssi_epoch_all(&gc, PHYS_TABLE, None, Some(reader.start_ts())).await?
          >= 2
      );
      assert!(raw_get(&client, &old_key).await?.is_none());

      let mut writer = begin(&cluster, cfg.clone()).await?;
      match op {
        "insert" => store.insert(&mut writer, &Handle::Int(6), &row(6, "six"))?,
        "update" => {
          store
            .update(&mut writer, &Handle::Int(5), &row(5, "five-new"))
            .await?;
        }
        "delete" => {
          assert!(store.delete(&mut writer, &Handle::Int(7)).await?);
        }
        _ => unreachable!(),
      }
      writer.commit().await?;

      let err = reader
        .commit()
        .await
        .err()
        .ok_or_else(|| format!("expected conflict after epoch GC for {op}"))?;
      assert_eq!(err.sqlstate(), "40001", "wrong conflict for {op}");
    }
    Ok(())
  })
}

#[test]
fn r9k14_keys_newer_than_active_watermark_are_kept_and_still_conflict() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let client = MockTiKvClient::new(cluster.clone(), codec);
    let store = TableStore::new(table_meta(None), ColId::new(1))?;
    let cfg = serializable_cfg();

    let mut setup = begin(&cluster, cfg.clone()).await?;
    store.insert(&mut setup, &Handle::Int(5), &row(5, "five"))?;
    setup.commit().await?;

    let lo = Handle::Int(1).encode_handle();
    let hi = Handle::Int(11).encode_handle();
    let mut reader = begin(&cluster, cfg.clone()).await?;
    let _ = store
      .scan_raw_dir(&mut reader, (Some(&lo), Some(&hi)), 16, false)
      .await?;

    // This write commits after the reader's snapshot and must stay visible to
    // conflict validation.
    let mut writer = begin(&cluster, cfg.clone()).await?;
    store.insert(&mut writer, &Handle::Int(6), &row(6, "six"))?;
    writer.commit().await?;

    let old_key = ssi_write_key(PHYS_TABLE, None, &store.row_key(&Handle::Int(5)));
    let new_key = ssi_write_key(PHYS_TABLE, None, &store.row_key(&Handle::Int(6)));
    let gc = begin(&cluster, SqlTxnCfg::new()).await?;
    assert_eq!(
      gc_ssi_epoch_all(&gc, PHYS_TABLE, None, Some(reader.start_ts())).await?,
      1
    );
    assert!(raw_get(&client, &old_key).await?.is_none());
    assert!(
      raw_get(&client, &new_key).await?.is_some(),
      "a key changed after the oldest active snapshot must not be collected"
    );

    let err = reader
      .commit()
      .await
      .err()
      .ok_or("expected the active reader to conflict with the newer epoch")?;
    assert_eq!(err.sqlstate(), "40001");
    Ok(())
  })
}

#[test]
fn r10k12_gc_historical_epoch_does_not_abort_serializable_reader() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    for read_write in [false, true] {
      let cluster = MockCluster::new();
      let codec = cluster.codec("anydb")?;
      let client = MockTiKvClient::new(cluster.clone(), codec);
      let store = TableStore::new(table_meta(None), ColId::new(1))?;
      let cfg = serializable_cfg();

      let mut setup = begin(&cluster, cfg.clone()).await?;
      store.insert(&mut setup, &Handle::Int(5), &row(5, "five"))?;
      setup.commit().await?;

      let lo = Handle::Int(1).encode_handle();
      let hi = Handle::Int(11).encode_handle();
      let mut reader = begin(&cluster, cfg.clone()).await?;
      let _ = store
        .scan_raw_dir(&mut reader, (Some(&lo), Some(&hi)), 16, false)
        .await?;

      let old_key = ssi_write_key(PHYS_TABLE, None, &store.row_key(&Handle::Int(5)));
      let gc = begin(&cluster, SqlTxnCfg::new()).await?;
      assert!(
        gc_ssi_epoch_all(&gc, PHYS_TABLE, None, Some(reader.start_ts())).await?
          >= 1,
        "historical epoch key must be reclaimed"
      );
      assert!(raw_get(&client, &old_key).await?.is_none());

      if read_write {
        // A write outside the scanned interval exercises the read-set lock
        // path without introducing a real predicate conflict.
        store.insert(&mut reader, &Handle::Int(100), &row(100, "out"))?;
      }
      reader.commit().await.map_err(|err| {
        format!("reader must commit after epoch GC (read_write={read_write}): {err}")
      })?;
    }
    Ok(())
  })
}

#[test]
fn r10k12_gc_still_detects_concurrent_predicate_write() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    for read_write in [false, true] {
      for op in ["insert", "update"] {
        let cluster = MockCluster::new();
        let codec = cluster.codec("anydb")?;
        let client = MockTiKvClient::new(cluster.clone(), codec);
        let store = TableStore::new(table_meta(None), ColId::new(1))?;
        let cfg = serializable_cfg();

        let mut setup = begin(&cluster, cfg.clone()).await?;
        store.insert(&mut setup, &Handle::Int(5), &row(5, "five"))?;
        setup.commit().await?;

        let lo = Handle::Int(1).encode_handle();
        let hi = Handle::Int(11).encode_handle();
        let mut reader = begin(&cluster, cfg.clone()).await?;
        let _ = store
          .scan_raw_dir(&mut reader, (Some(&lo), Some(&hi)), 16, false)
          .await?;

        let old_key = ssi_write_key(PHYS_TABLE, None, &store.row_key(&Handle::Int(5)));
        let gc = begin(&cluster, SqlTxnCfg::new()).await?;
        assert!(
          gc_ssi_epoch_all(&gc, PHYS_TABLE, None, Some(reader.start_ts())).await?
            >= 1
        );
        assert!(raw_get(&client, &old_key).await?.is_none());

        // A concurrent writer commits inside the scanned interval after the
        // historical epoch key was reclaimed, so validation must still fail.
        let mut writer = begin(&cluster, cfg.clone()).await?;
        match op {
          "insert" => store.insert(&mut writer, &Handle::Int(6), &row(6, "six"))?,
          "update" => {
            store
              .update(&mut writer, &Handle::Int(5), &row(5, "five-new"))
              .await?;
          }
          _ => unreachable!(),
        }
        writer.commit().await?;

        if read_write {
          store.insert(&mut reader, &Handle::Int(100), &row(100, "out"))?;
        }
        let err = reader.commit().await.err().ok_or_else(|| {
          format!("expected conflict after epoch GC (read_write={read_write}, op={op})")
        })?;
        assert_eq!(
          err.sqlstate(),
          "40001",
          "wrong conflict (read_write={read_write}, op={op})"
        );
      }
    }
    Ok(())
  })
}
