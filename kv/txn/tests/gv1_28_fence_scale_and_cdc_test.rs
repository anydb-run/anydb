//! Regression tests for GV1_28 O(F + S) fence verification, KvBatch delete_range, and zero-clone CDC merge.

#[path = "support/t06_cdc.rs"]
mod t06_cdc;
#[path = "support/t06_env.rs"]
mod t06_env;

use std::fs;

use anydb_mock_obj::MemObjStore;
use anydb_spi_kv::{
  CdcCursor, CdcOp, KeyRange, KvErr, KvStore, KvTxn, ShardFence, WriteCond, WriteItem, WriteOp,
};
use anydb_spi_type::{Epoch, NodeId, ShardId};
use t06_cdc::drain_all;
use t06_env::{collect_fences, next_dir, open_store};

#[hio::test]
async fn gv1_28_many_shard_fences_delete_range_and_zero_clone_cdc() {
  let shard_cnt = 16_u64;
  let dir = next_dir("gv1-28-16s");
  let obj = MemObjStore::new();
  let store = open_store(&dir, shard_cnt, 1, obj, 30_000).await;
  let fences = collect_fences(&store, shard_cnt as usize);
  assert_eq!(fences.len(), shard_cnt as usize);

  // Batch write 160 keys spanning all 16 shards (exercises the > 8 HashSet fence path).
  let mut items = Vec::with_capacity(160);
  for i in 0..160_u32 {
    items.push(WriteItem {
      key: format!("g:{i:04}").into_bytes(),
      op: WriteOp::Put(format!("val:{i:04}").into_bytes()),
      cond: WriteCond::None,
    });
  }
  let _ = store.write_batch(&fences, &items, None).await.unwrap();

  // Explicitly probe a key on the omitted last shard fence; missing fence must fail with StaleEpoch.
  let omitted_shard = fences[fences.len() - 1].shard;
  let omitted_key = (0..1024_u32)
    .map(|i| format!("om:{i}").into_bytes())
    .find(|k| store.shard_fence(k).unwrap().shard == omitted_shard)
    .expect("probe key for omitted shard");
  let err_missing = store
    .write_batch(
      &fences[..fences.len() - 1],
      &[WriteItem {
        key: omitted_key.clone(),
        op: WriteOp::Put(b"v".to_vec()),
        cond: WriteCond::None,
      }],
      None,
    )
    .await
    .unwrap_err();
  assert!(matches!(
    err_missing,
    KvErr::StaleEpoch {
      actual: Epoch(0),
      ..
    }
  ));

  // Wrong owner in fences must fail with NotOwner.
  let mut bad_owner_fences = fences.clone();
  bad_owner_fences[0].owner = NodeId::new(999);
  let err_owner = store
    .write_batch(
      &bad_owner_fences,
      &[WriteItem {
        key: omitted_key,
        op: WriteOp::Put(b"v".to_vec()),
        cond: WriteCond::None,
      }],
      None,
    )
    .await
    .unwrap_err();
  assert!(matches!(err_owner, KvErr::NotOwner { .. }));

  // delete_range via KvBatch must delete half of the written keys cleanly.
  let deleted = store
    .delete_range(&fences, b"g:0000", b"g:0080", None)
    .await
    .unwrap();
  assert_eq!(deleted, 80);
  let remaining = store
    .scan(&KeyRange::forward(b"g:", b"g:~", 1024), None, None)
    .await
    .unwrap();
  assert_eq!(remaining.len(), 80);
  assert_eq!(remaining[0].key, b"g:0080");

  // Extra unowned shard fence in fence_li with valid owned shards must still be ignored safely.
  let mut extra_fences = fences.clone();
  extra_fences.push(ShardFence::new(
    ShardId::new(99_999),
    NodeId::new(999),
    Epoch::new(42),
  ));
  let mut tx = store.begin(None).await.unwrap();
  tx.put(b"g:0160".to_vec(), b"tail".to_vec()).unwrap();
  let _ = tx.commit(&extra_fences, None).await.unwrap();

  // Multi-shard CDC drain with page size 17 exercises same-TS/multi-TS zero-clone merge + cursor resume.
  let events = drain_all(&store, CdcCursor::ZERO, 17).await;
  let put_cnt = events.iter().filter(|e| e.op == CdcOp::Put).count();
  let del_cnt = events.iter().filter(|e| e.op == CdcOp::Delete).count();
  assert_eq!(put_cnt, 161);
  assert_eq!(del_cnt, 80);

  let _ = fs::remove_dir_all(&dir);
}
