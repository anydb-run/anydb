#[path = "support/t06_cdc.rs"]
mod t06_cdc;
#[path = "support/t06_env.rs"]
mod t06_env;
#[path = "support/t06_pause.rs"]
mod t06_pause;

use std::{collections::BTreeMap, fs};

use anydb_kv_txn::{
  PrepareItem, PrepareReq, participant_abort_with_gate, participant_prepare_with_gate,
};
use anydb_mock_kv::{MockWallClock, conformance::verify_cdc_source_with_writes};
use anydb_mock_obj::MemObjStore;
use anydb_spi_kv::{
  CdcCursor, CdcOp, CdcSource, KvErr, KvStore, KvTxn, WriteCond, WriteItem, WriteOp,
};
use hio::spawn_local;
use hio_exec::yield_now;
use hlc_clock::HlcClock;
use t06_cdc::drain_all;
use t06_env::{collect_fences, next_dir, open_store};
use t06_pause::PauseWalObj;

#[hio::test]
async fn t06_lsm_kv_store_passes_cdc_spi_conformance() {
  for (tag, shard_cnt) in [("single", 1_u64), ("multi", 4_u64)] {
    let dir = next_dir(tag);
    let obj = MemObjStore::new();
    let store = open_store(&dir, shard_cnt, 1, obj, 10_000).await;
    verify_cdc_source_with_writes(&store).await.unwrap();
    let _ = fs::remove_dir_all(&dir);
  }
}

#[hio::test]
async fn t06_retention_4095_4096_4097_restart_overwrite_delete_range_and_rollback() {
  let dir = next_dir("ret");
  let obj = MemObjStore::new();
  let store1 = open_store(&dir, 4, 1, obj.clone(), 20_000).await;
  let fences = collect_fences(&store1, 4);

  type EventTuple = (u8, CdcOp, Vec<u8>, Option<Vec<u8>>);
  let mut expected: Vec<EventTuple> = Vec::new();

  // Write 4095 + 4096 + 4097 across batches, plus overwrites and txn_source tag.
  for batch_sz in [4095_u32, 4096, 4097] {
    let mut tx = store1.begin(None).await.unwrap();
    let src = if batch_sz == 4096 { 9_u64 } else { 0_u64 };
    tx.set_txn_source(src);
    let mut batch_map = BTreeMap::new();
    for i in 0..batch_sz {
      let k = format!("k:{batch_sz}:{i:05}").into_bytes();
      let v = format!("v:{batch_sz}:{i:05}").into_bytes();
      tx.put(k.clone(), v.clone()).unwrap();
      batch_map.insert(k, v);
    }
    tx.commit(&fences, None).await.unwrap();
    for (k, v) in batch_map {
      expected.push((src as u8, CdcOp::Put, k, Some(v)));
    }
  }

  // Same-key overwrite + delete_range + rollback (must produce 0 CDC events & 0 leaked intents).
  store1
    .write_batch(
      &fences,
      &[
        WriteItem {
          key: b"k:4095:00001".to_vec(),
          op: WriteOp::Put(b"overwritten-1".to_vec()),
          cond: WriteCond::None,
        },
        WriteItem {
          key: b"k:4095:00002".to_vec(),
          op: WriteOp::Put(b"overwritten-2".to_vec()),
          cond: WriteCond::None,
        },
      ],
      None,
    )
    .await
    .unwrap();
  expected.push((
    0,
    CdcOp::Put,
    b"k:4095:00001".to_vec(),
    Some(b"overwritten-1".to_vec()),
  ));
  expected.push((
    0,
    CdcOp::Put,
    b"k:4095:00002".to_vec(),
    Some(b"overwritten-2".to_vec()),
  ));

  let mut tx_rb = store1.begin(None).await.unwrap();
  tx_rb.put(b"rb:key".to_vec(), b"never".to_vec()).unwrap();
  tx_rb.rollback().await.unwrap();

  // Aborted 2PC participant prepare must also leak 0 intents and 0 CDC events.
  let s0 = store1.shard(0).unwrap();
  let p_clock = HlcClock::new(MockWallClock::new(25_000), 500).unwrap();
  let p_ts = p_clock.now().unwrap();
  participant_prepare_with_gate(
    s0,
    &p_clock,
    PrepareReq {
      txn_id: 909,
      start_ts: p_ts,
      primary_key: b"abort:pk".to_vec(),
      is_primary: true,
      lock_ttl_ms: 5_000,
      item_li: vec![PrepareItem {
        key: b"abort:pk".to_vec(),
        op: WriteOp::Put(b"bad".to_vec()),
        cond: WriteCond::None,
        txn_source: 0,
        conflict_ts: p_ts,
      }],
    },
    store1.key_gates(),
  )
  .await
  .unwrap();
  participant_abort_with_gate(s0, 909, p_ts, b"abort:pk", store1.key_gates())
    .await
    .unwrap();

  // delete_range on 3 keys.
  let del_cnt = store1
    .delete_range(&fences, b"k:4095:00000", b"k:4095:00003", None)
    .await
    .unwrap();
  assert_eq!(del_cnt, 3);
  for i in 0..3 {
    expected.push((
      0,
      CdcOp::Delete,
      format!("k:4095:{i:05}").into_bytes(),
      None,
    ));
  }

  // Read first half before restart, then close all engines, reopen at epoch 2, resume with cursor!
  let mut cursor = CdcCursor::ZERO;
  let mut actual = Vec::new();
  for _ in 0..500 {
    let p = store1.poll_cdc(cursor, 7, None).await.unwrap();
    assert!(p.event_li.len() <= 7);
    cursor = p.next_cursor;
    actual.extend(p.event_li);
    if !p.has_more {
      break;
    }
  }
  for idx in 0..4 {
    store1.shard(idx).unwrap().close().await.unwrap();
  }

  let store2 = open_store(&dir, 4, 2, obj.clone(), 30_000).await;
  assert_eq!(store2.durable_intent_cnt().await.unwrap(), 0);
  actual.extend(drain_all(&store2, cursor, 7).await);

  let actual_tuples: Vec<EventTuple> = actual
    .into_iter()
    .map(|e| (e.txn_source, e.op, e.key, e.val))
    .collect();
  assert_eq!(actual_tuples.len(), expected.len());
  assert_eq!(actual_tuples, expected);

  let _ = fs::remove_dir_all(&dir);
}

#[hio::test]
async fn t06_out_of_order_commits_gated_by_resolved_ts_zero_skips() {
  let dir = next_dir("ooo");
  let obj = PauseWalObj::new();
  let store = open_store(&dir, 2, 1, obj.clone(), 40_000).await;
  let k_a = (0..1024_u32)
    .map(|i| format!("k_a:{i}").into_bytes())
    .find(|k| store.shard_fence(k).unwrap().shard.0 == 1)
    .unwrap();
  let k_b = (0..1024_u32)
    .map(|i| format!("k_b:{i}").into_bytes())
    .find(|k| store.shard_fence(k).unwrap().shard.0 == 0)
    .unwrap();
  let k_after = (0..1024_u32)
    .map(|i| format!("k_after:{i}").into_bytes())
    .find(|k| store.shard_fence(k).unwrap().shard.0 == 0)
    .unwrap();
  let f_a = [store.shard_fence(&k_a).unwrap()];
  let f_b = [store.shard_fence(&k_b).unwrap()];

  // Commit A gets earlier commit_ts on Shard 1 and pauses on WAL Put (independent group_commit).
  obj.arm_pause_next_wal();
  let store_a = store.clone();
  let k_a_put = k_a.clone();
  let h_a = spawn_local(async move {
    let mut tx = store_a.begin(None).await.unwrap();
    tx.put(k_a_put, b"va".to_vec()).unwrap();
    tx.commit(&f_a, None).await.unwrap().commit_ts
  });
  obj.wait_paused().await;

  // Commit B gets later commit_ts on Shard 0 and completes WAL Put BEFORE Commit A!
  let mut tx_b = store.begin(None).await.unwrap();
  tx_b.put(k_b.clone(), b"vb".to_vec()).unwrap();
  let ts_b = tx_b.commit(&f_b, None).await.unwrap().commit_ts;

  // While Commit A is in flight, resolved_ts blocks Commit B so cursor never jumps over Commit A!
  let mid_page = store.poll_cdc(CdcCursor::ZERO, 10, None).await.unwrap();
  assert!(
    mid_page.event_li.is_empty(),
    "resolved_ts must hold back Commit B while earlier Commit A is in flight"
  );
  assert_eq!(mid_page.next_cursor, CdcCursor::ZERO);

  // Release Commit A; now both A and B appear in strict commit_ts order!
  obj.release();
  let ts_a = h_a.await.unwrap();
  assert!(ts_a < ts_b);

  let final_page = store
    .poll_cdc(mid_page.next_cursor, 10, None)
    .await
    .unwrap();
  assert_eq!(final_page.event_li.len(), 2);
  assert_eq!(final_page.event_li[0].commit_ts, ts_a);
  assert_eq!(final_page.event_li[0].key, k_a);
  assert_eq!(final_page.event_li[1].commit_ts, ts_b);
  assert_eq!(final_page.event_li[1].key, k_b);

  // Also test 2PC pending intent blocking later single-shard commit until intent commits/aborts.
  let s0 = store.shard(0).unwrap();
  let p_clock = HlcClock::new(MockWallClock::new(39_900), 500).unwrap();
  let intent_start = p_clock.now().unwrap();
  participant_prepare_with_gate(
    s0,
    &p_clock,
    PrepareReq {
      txn_id: 77,
      start_ts: intent_start,
      primary_key: b"k_intent".to_vec(),
      is_primary: true,
      lock_ttl_ms: 5_000,
      item_li: vec![PrepareItem {
        key: b"k_intent".to_vec(),
        op: WriteOp::Put(b"vi".to_vec()),
        cond: WriteCond::None,
        txn_source: 0,
        conflict_ts: intent_start,
      }],
    },
    store.key_gates(),
  )
  .await
  .unwrap();

  let ts_after = store
    .write_batch(
      &f_b,
      &[WriteItem {
        key: k_after.clone(),
        op: WriteOp::Put(b"vafter".to_vec()),
        cond: WriteCond::None,
      }],
      None,
    )
    .await
    .unwrap();
  assert!(ts_after > intent_start);
  let gated = store
    .poll_cdc(final_page.next_cursor, 10, None)
    .await
    .unwrap();
  assert!(gated.event_li.is_empty());

  participant_abort_with_gate(s0, 77, intent_start, b"k_intent", store.key_gates())
    .await
    .unwrap();
  let released = store
    .poll_cdc(final_page.next_cursor, 10, None)
    .await
    .unwrap();
  assert_eq!(released.event_li.len(), 1);
  assert_eq!(released.event_li[0].key, k_after);
  assert_eq!(store.durable_intent_cnt().await.unwrap(), 0);

  yield_now().await;
  let _ = fs::remove_dir_all(&dir);
}

#[hio::test]
async fn t06_expired_cursor_errors_without_advancing_and_recovers_after_restart() {
  let dir = next_dir("exp");
  let obj = MemObjStore::new();
  let store1 = open_store(&dir, 1, 1, obj.clone(), 50_000).await;
  let fence = [store1.shard_fence(b"k1").unwrap()];

  let mut ts_li = Vec::new();
  for i in 1..=5_u32 {
    let ts = store1
      .write_batch(
        &fence,
        &[WriteItem {
          key: format!("k:{i}").into_bytes(),
          op: WriteOp::Put(vec![i as u8]),
          cond: WriteCond::None,
        }],
        None,
      )
      .await
      .unwrap();
    ts_li.push(ts);
  }

  // Truncate wal/1..=2 so retained window starts at seq 3 (ts_li[2]).
  assert_eq!(
    store1
      .shard(0)
      .unwrap()
      .truncate_wal_before(3)
      .await
      .unwrap(),
    2
  );

  // ZERO and lagged cursor ts_li[0] must fail without advancing.
  let expected_earliest = CdcCursor::new(ts_li[2], 1);
  for cur in [
    CdcCursor::ZERO,
    CdcCursor::new(ts_li[0], 1),
    CdcCursor::new(ts_li[2], 0),
  ] {
    let err = store1
      .poll_cdc(cur, 10, None)
      .await
      .expect_err("lagged or zero cursor must return expired error");
    assert_eq!(
      err,
      KvErr::CdcCursorExpired {
        earliest: Box::new(expected_earliest)
      },
      "unexpected poll_cdc error: {err:?}"
    );
  }

  // Contiguous boundary cursor (ts_li[2], 1) succeeds and resumes after restart!
  let boundary = CdcCursor::new(ts_li[2], 1);
  let p1 = store1.poll_cdc(boundary, 1, None).await.unwrap();
  assert_eq!(p1.event_li.len(), 1);
  assert_eq!(p1.event_li[0].key, b"k:4");
  store1.shard(0).unwrap().close().await.unwrap();

  let store2 = open_store(&dir, 1, 2, obj, 51_000).await;
  let err2 = store2
    .poll_cdc(CdcCursor::ZERO, 10, None)
    .await
    .expect_err("zero cursor after restart must return expired error");
  assert_eq!(
    err2,
    KvErr::CdcCursorExpired {
      earliest: Box::new(expected_earliest)
    },
    "unexpected restart poll_cdc error: {err2:?}"
  );
  let p2 = store2.poll_cdc(p1.next_cursor, 10, None).await.unwrap();
  assert_eq!(p2.event_li.len(), 1);
  assert_eq!(p2.event_li[0].key, b"k:5");
  assert_eq!(store2.get(b"k:1", None, None).await.unwrap(), Some(vec![1]));

  let _ = fs::remove_dir_all(&dir);
}
