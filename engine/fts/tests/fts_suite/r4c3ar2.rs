//! r4c3ar2 regressions: range-end reporting with active and newer generations
//! and delta key versioning.

use anydb_base::{IndexId, TimeoutBudget};
use anydb_fts::{
  error::Error as GinError,
  gin::{ShardedGin, write::CompactReport},
  key::GinConfig,
  store::KvGinStore,
};
use anydb_mock_kv::spi::MockKvCluster;

use crate::support::{
  TestError, allocator, begin, generation_start, handle, run, scan::delta_row_li, write_at,
};

/// The version byte right after the delta tag is the only accepted layout.
#[test]
fn unknown_delta_key_version_is_rejected() -> Result<(), TestError> {
  run(async || {
    let cluster = MockKvCluster::new();
    let gin = ShardedGin::new(GinConfig::new(5004, IndexId::new(74)))?;
    let mut key = gin.key().delta_key(7, "hot", 0, 1)?;
    // Layout after the version byte: `ordkey::encode_bytes` term (`len + 2`) +
    // the fixed 14-byte suffix.
    let version_idx = key.len() - 1 - (14 + "hot".len() + 2);
    key[version_idx] = 2;
    match gin.key().parse_delta(&key) {
      Err(GinError::DeltaKeyVersion(2)) => {}
      other => panic!("expected DeltaKeyVersion(2), got {other:?}"),
    }
    let _ = cluster;
    Ok(())
  })
}

/// `done` reports the range end even when every row belongs to the active or a
/// newer generation; the skipped rows stay visible as `pending_cnt` and are
/// never deleted.
#[test]
fn range_end_reports_newer_rows_as_pending() -> Result<(), TestError> {
  run(async || {
    let cluster = MockKvCluster::new();
    let gin = ShardedGin::new(GinConfig::new(5005, IndexId::new(75)))?;
    let alloc = allocator(&cluster)?;
    let mut txn = begin(&cluster).await?;
    let mut store = KvGinStore::new(&mut txn);
    gin
      .insert_text(
        &mut store,
        &alloc,
        write_at(generation_start(10), TimeoutBudget::empty()),
        &handle(0),
        "hot word",
      )
      .await?;
    let older = gin
      .compact_at(
        &mut KvGinStore::new(&mut txn),
        10,
        4,
        None,
        TimeoutBudget::empty(),
      )
      .await?;
    assert_eq!(
      older.delta_cnt, 0,
      "the active generation is not closed and must not be merged"
    );
    assert!(
      older.pending_cnt >= 1,
      "newer rows must be reported as pending, got {:?}",
      older
    );
    assert!(
      older.done,
      "a pass that scanned the whole range reports done"
    );
    let newer = gin
      .compact_at(
        &mut KvGinStore::new(&mut txn),
        11,
        4,
        None,
        TimeoutBudget::empty(),
      )
      .await?;
    assert!(
      newer.delta_cnt >= 1,
      "the row folds once the generation is closed, got {:?}",
      newer
    );
    assert_eq!(newer.pending_cnt, 0);
    let row_li = delta_row_li(&gin, &mut txn, "hot", 4).await?;
    assert!(row_li.is_empty(), "the folded row must be deleted");
    txn.commit().await?;
    Ok(())
  })
}

/// Compaction reports always carry the range-end flag after a full pass.
#[test]
fn full_pass_reports_done_after_draining() -> Result<(), TestError> {
  run(async || {
    let cluster = MockKvCluster::new();
    let gin = ShardedGin::new(GinConfig::new(5006, IndexId::new(76)))?;
    let mut txn = begin(&cluster).await?;
    let report: CompactReport = gin
      .compact_at(
        &mut KvGinStore::new(&mut txn),
        1,
        4,
        None,
        TimeoutBudget::empty(),
      )
      .await?;
    assert!(report.done, "an empty range still reports the end");
    assert_eq!(report.delta_cnt, 0);
    assert_eq!(report.pending_cnt, 0);
    txn.commit().await?;
    Ok(())
  })
}
