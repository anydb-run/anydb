//! Regression tests for GV1_28 key-only `delete_range` paging over count and byte budgets.

#[path = "support/t06_env.rs"]
mod t06_env;

use std::fs;

use anydb_kv_txn::{ScanProjection, ScanWindow, scan_shard_mvcc_window};
use anydb_mock_obj::MemObjStore;
use anydb_spi_kv::{
  KeyRange, KvErr, KvStore, KvTxn, LockMode, LockWaitPolicy, WriteCond, WriteItem, WriteOp,
};
use anydb_spi_type::ShardId;
use t06_env::{collect_fences, next_dir, open_store};

const VAL_LEN: usize = 8 * 1024;

async fn seed_and_delete(
  tag: &str,
  key_li: Vec<Vec<u8>>,
  start: &[u8],
  end: &[u8],
  val_len: usize,
) {
  let dir = next_dir(tag);
  let obj = MemObjStore::new();
  let store = open_store(&dir, 4, 1, obj, 30_000).await;
  let fences = collect_fences(&store, 4);
  let item_li: Vec<WriteItem> = key_li
    .into_iter()
    .map(|key| WriteItem {
      key,
      op: WriteOp::Put(vec![b'v'; val_len]),
      cond: WriteCond::None,
    })
    .collect();
  let expected = u64::try_from(item_li.len()).expect("key count fits u64");
  let _ = store.write_batch(&fences, &item_li, None).await.unwrap();

  let start_fence = store.shard_fence(start).unwrap();
  let deleted = store
    .delete_range(&[start_fence], start, end, None)
    .await
    .unwrap();
  assert_eq!(deleted, expected);

  let remaining = store
    .scan(&KeyRange::forward(start, end, 2048), None, None)
    .await
    .unwrap();
  assert!(remaining.is_empty());
  let _ = fs::remove_dir_all(&dir);
}

#[hio::test]
async fn gv1_28_delete_range_pages_by_key_count() {
  let key_li: Vec<Vec<u8>> = (0..1_100_u32)
    .map(|i| format!("dr:{i:05}").into_bytes())
    .collect();
  seed_and_delete("gv1-28-dr-count", key_li, b"dr:", b"dr;", VAL_LEN).await;
}

#[hio::test]
async fn gv1_28_delete_range_pages_by_key_bytes() {
  let key_li: Vec<Vec<u8>> = (0..700_u32)
    .map(|i| {
      let mut key = format!("dl:{i:05}").into_bytes();
      key.resize(128, b'p');
      key
    })
    .collect();
  seed_and_delete("gv1-28-dr-bytes", key_li, b"dl:", b"dl;", VAL_LEN).await;
}

#[hio::test]
async fn gv1_28_delete_range_key_projection_skips_value_copies() {
  let dir = next_dir("gv1-28-dr-proj");
  let obj = MemObjStore::new();
  let store = open_store(&dir, 4, 1, obj, 50_000).await;
  let fences = collect_fences(&store, 4);
  let key_li: Vec<Vec<u8>> = (0..64_u32)
    .map(|i| format!("kp:{i:04}").into_bytes())
    .collect();
  let item_li: Vec<WriteItem> = key_li
    .iter()
    .map(|key| WriteItem {
      key: key.clone(),
      op: WriteOp::Put(vec![b'v'; VAL_LEN]),
      cond: WriteCond::None,
    })
    .collect();
  let seed_ts = store.write_batch(&fences, &item_li, None).await.unwrap();

  // The version window must expose the same keys without copying business values.
  let shard0_key_li: Vec<Vec<u8>> = key_li
    .iter()
    .filter(|key| store.shard_fence(key).unwrap().shard == ShardId(0))
    .cloned()
    .collect();
  assert!(!shard0_key_li.is_empty());
  let window_limit = shard0_key_li.len() + 1;
  let shard = store.shard(0).expect("shard 0");
  for reverse in [false, true] {
    let (key_rows, more, lock) = scan_shard_mvcc_window(
      shard,
      ScanWindow {
        start: b"kp:",
        end: b"kp;",
        read_ts: seed_ts,
        reverse,
        limit: window_limit,
        projection: ScanProjection::Keys,
      },
    )
    .await
    .unwrap();
    assert!(lock.is_none());
    assert!(!more);
    assert_eq!(key_rows.len(), shard0_key_li.len());
    assert!(key_rows.iter().all(|(_, val)| val.is_empty()));
    let (value_rows, ..) = scan_shard_mvcc_window(
      shard,
      ScanWindow {
        start: b"kp:",
        end: b"kp;",
        read_ts: seed_ts,
        reverse,
        limit: window_limit,
        projection: ScanProjection::Values,
      },
    )
    .await
    .unwrap();
    assert_eq!(
      key_rows
        .iter()
        .map(|(key, _)| key.clone())
        .collect::<Vec<_>>(),
      value_rows
        .iter()
        .map(|(key, _)| key.clone())
        .collect::<Vec<_>>()
    );
    assert!(value_rows.iter().all(|(_, val)| val.len() == VAL_LEN));
  }

  // A historical snapshot keeps every business value across the range deletion.
  let hist_before = store
    .scan(&KeyRange::forward(b"kp:", b"kp;", 128), Some(seed_ts), None)
    .await
    .unwrap();
  assert_eq!(hist_before.len(), key_li.len());
  assert!(hist_before.iter().all(|pair| pair.val.len() == VAL_LEN));

  // A pessimistic lock inside the range still rejects the deletion.
  let mut locked = store.begin(None).await.unwrap();
  locked
    .lock_keys(
      &[key_li[0].as_slice()],
      LockMode::Exclusive,
      LockWaitPolicy::NoWait,
      None,
    )
    .await
    .unwrap();
  let del_err = store
    .delete_range(&fences, b"kp:", b"kp;", None)
    .await
    .expect_err("locked range must fail");
  assert_eq!(del_err, KvErr::KeyLocked);
  locked.rollback().await.unwrap();

  let deleted = store
    .delete_range(&fences, b"kp:", b"kp;", None)
    .await
    .unwrap();
  assert_eq!(deleted, u64::try_from(key_li.len()).unwrap());
  assert!(
    store
      .scan(&KeyRange::forward(b"kp:", b"kp;", 128), None, None)
      .await
      .unwrap()
      .is_empty()
  );
  let hist_after = store
    .scan(&KeyRange::forward(b"kp:", b"kp;", 128), Some(seed_ts), None)
    .await
    .unwrap();
  assert_eq!(hist_after, hist_before);
  let _ = fs::remove_dir_all(&dir);
}
