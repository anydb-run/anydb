//! Regression tests for GV1_28 zero-clone multi-shard scan merge and transaction overlays.

#[path = "support/t06_env.rs"]
mod t06_env;

use core::error::Error;
use std::fs;

use anydb_mock_obj::MemObjStore;
use anydb_spi_kv::{
  KeyRange, KvBatch, KvPair, KvStore, KvTxn, ScanStatus, WriteCond, WriteItem, WriteOp,
};
use hio::Runtime;
use t06_env::{collect_fences, next_dir, open_store};

type TestResult<T = ()> = Result<T, Box<dyn Error>>;

#[test]
fn gv1_28_multi_shard_scan_merge_and_txn_overlay_forward_reverse() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async move {
    let dir = next_dir("gv1-28-scan");
    let obj = MemObjStore::new();
    let store = open_store(&dir, 4, 1, obj, 40_000).await;
    let fences = collect_fences(&store, 4);

    // Seed 60 keys across 4 shards, then update a subset to exercise reverse multi-version paging.
    let seed: Vec<WriteItem> = (0..60_u32)
      .map(|i| WriteItem {
        key: format!("k:{i:04}").into_bytes(),
        op: WriteOp::Put(format!("v1:{i:04}").into_bytes()),
        cond: WriteCond::None,
      })
      .collect();
    let _ = store.write_batch(&fences, &seed, None).await?;

    let updates: Vec<WriteItem> = (0..60_u32)
      .step_by(3)
      .map(|i| WriteItem {
        key: format!("k:{i:04}").into_bytes(),
        op: WriteOp::Put(format!("v2:{i:04}").into_bytes()),
        cond: WriteCond::None,
      })
      .collect();
    let _ = store.write_batch(&fences, &updates, None).await?;

    // Verify full forward scan (`PairsSink`) and `scan_into` (`BatchSink`) agree bit-for-bit.
    let fwd = store
      .scan(&KeyRange::forward(b"k:", b"k:~", 100), None, None)
      .await?;
    assert_eq!(fwd.len(), 60);
    for (i, pair) in fwd.iter().enumerate() {
      let expected_val = if i % 3 == 0 {
        format!("v2:{i:04}").into_bytes()
      } else {
        format!("v1:{i:04}").into_bytes()
      };
      assert_eq!(pair.key, format!("k:{i:04}").into_bytes());
      assert_eq!(pair.val, expected_val);
    }

    let mut batch = KvBatch::new();
    let status = store
      .scan_into(
        &KeyRange::forward(b"k:", b"k:~", 100),
        None,
        &mut batch,
        None,
      )
      .await?;
    assert_eq!(status, ScanStatus::Exhausted);
    let batch_pairs: Vec<KvPair> = batch
      .iter()
      .map(|(k, v)| KvPair {
        key: k.to_vec(),
        val: v.to_vec(),
      })
      .collect();
    assert_eq!(batch_pairs, fwd);

    // Reverse scan with tight limit verifies boundary resolution without key clones.
    let rev = store
      .scan(&KeyRange::reverse(b"k:", b"k:~", 25), None, None)
      .await?;
    assert_eq!(rev.len(), 25);
    for (idx, pair) in rev.iter().enumerate() {
      let i = 59 - idx;
      let expected_val = if i % 3 == 0 {
        format!("v2:{i:04}").into_bytes()
      } else {
        format!("v1:{i:04}").into_bytes()
      };
      assert_eq!(pair.key, format!("k:{i:04}").into_bytes());
      assert_eq!(pair.val, expected_val);
    }

    // Transaction overlay adding new key, overwriting existing key, and tombstoning another.
    let mut txn = store.begin(None).await?;
    txn.put(b"k:0001".to_vec(), b"ov-put".to_vec())?;
    txn.delete(b"k:0002".to_vec())?;
    txn.put(b"k:0001a".to_vec(), b"ov-insert".to_vec())?;

    let ov_fwd = txn
      .scan(&KeyRange::forward(b"k:0000", b"k:0004", 10), None)
      .await?;
    assert_eq!(
      ov_fwd,
      vec![
        KvPair {
          key: b"k:0000".to_vec(),
          val: b"v2:0000".to_vec(),
        },
        KvPair {
          key: b"k:0001".to_vec(),
          val: b"ov-put".to_vec(),
        },
        KvPair {
          key: b"k:0001a".to_vec(),
          val: b"ov-insert".to_vec(),
        },
        KvPair {
          key: b"k:0003".to_vec(),
          val: b"v2:0003".to_vec(),
        },
      ]
    );

    let ov_rev = txn
      .scan(&KeyRange::reverse(b"k:0000", b"k:0004", 10), None)
      .await?;
    let mut expected_rev = ov_fwd;
    expected_rev.reverse();
    assert_eq!(ov_rev, expected_rev);

    let _ = fs::remove_dir_all(&dir);
    Ok(())
  }))
}
