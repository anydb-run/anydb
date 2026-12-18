//! Serializable commit surfaces `scan_lock` failures (`0_base_r9k14b`).

use anydb_base::{ColId, OwnedDatum};
use anydb_index::Handle;
use anydb_kv::KvError;
use anydb_kv_mock::MockCluster;
use anydb_store::{Error, IsolationLevel, SqlTxnCfg, TableStore};
use hio::MockRuntime;

mod support;

use support::{TestResult, begin, table_meta};

fn row(id: i64, name: &str) -> Vec<(ColId, OwnedDatum)> {
  vec![
    (ColId::new(1), OwnedDatum::Int8(id)),
    (ColId::new(2), OwnedDatum::Text(name.into())),
  ]
}

fn serializable_cfg() -> SqlTxnCfg {
  SqlTxnCfg::new()
    .optimistic()
    .with_isolation(IsolationLevel::Serializable)
}

#[test]
fn r9k14b_unsupported_scan_lock_fails_serializable_commit() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let store = TableStore::new(table_meta(None), ColId::new(1))?;
    let cfg = serializable_cfg();

    let mut reader = begin(&cluster, cfg.clone()).await?;
    let lo = Handle::Int(1).encode_handle();
    let hi = Handle::Int(11).encode_handle();
    let _ = store
      .scan_raw_dir(&mut reader, (Some(&lo), Some(&hi)), 16, false)
      .await?;

    cluster.inject_scan_lock_error(KvError::RegionError("scan_lock is not supported"));
    let err = reader
      .commit()
      .await
      .err()
      .ok_or("unsupported scan_lock must not be swallowed")?;
    assert!(matches!(
      err,
      Error::Kv(KvError::RegionError("scan_lock is not supported"))
    ));
    Ok(())
  })
}

#[test]
fn r9k14b_real_lock_conflict_still_reports_serialization() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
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

    let mut writer = begin(&cluster, cfg).await?;
    store.insert(&mut writer, &Handle::Int(6), &row(6, "six"))?;
    writer.commit().await?;

    let err = reader
      .commit()
      .await
      .err()
      .ok_or("expected lock conflict serialization failure")?;
    assert_eq!(err.sqlstate(), "40001");
    assert!(matches!(err, Error::Serialization(_)));
    Ok(())
  })
}

#[test]
fn r9k14b_conflict_free_serializable_commit_succeeds() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let store = TableStore::new(table_meta(None), ColId::new(1))?;
    let cfg = serializable_cfg();

    let lo = Handle::Int(1).encode_handle();
    let hi = Handle::Int(11).encode_handle();
    let mut reader = begin(&cluster, cfg.clone()).await?;
    let _ = store
      .scan_raw_dir(&mut reader, (Some(&lo), Some(&hi)), 16, false)
      .await?;

    let mut writer = begin(&cluster, cfg).await?;
    store.insert(&mut writer, &Handle::Int(20), &row(20, "twenty"))?;
    writer.commit().await?;
    reader.commit().await?;
    Ok(())
  })
}
