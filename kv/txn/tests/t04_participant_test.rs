#[path = "support/t04_env.rs"]
mod t04_env;

use std::fs;

use anydb_kv_txn::{
  KeyGateMgr, LsmKvStore, PrepareItem, PrepareReq, TxnDecision, TxnStatus, UnlockGateReq,
  participant_abort_with_gate, participant_commit_with_gate, participant_prepare_with_gate,
  participant_status, participant_unlock_with_gate,
};
use anydb_mock_kv::MockWallClock;
use anydb_mock_obj::MemObjStore;
use anydb_spi_kv::{KeyRange, KvErr, KvStore, KvTxn, WriteCond, WriteOp};
use hlc_clock::{HlcClock, HlcTs};
use t04_env::{next_dir, open_lsm};

#[hio::test]
async fn t04_participant_3x_idempotent_crash_restart_mutual_exclusion_and_hlc_merge() {
  let dir = next_dir("idemp");
  let obj = MemObjStore::new();
  let mut epoch = 1_u64;
  let clock = HlcClock::new(MockWallClock::new(10_000), 500).unwrap();
  let gates = KeyGateMgr::new();

  let eng = open_lsm(&dir, 0, epoch, obj.clone()).await;
  let start_ts = HlcTs::new(10_050, 7);
  let req = PrepareReq {
    txn_id: 101,
    start_ts,
    primary_key: b"pk".to_vec(),
    is_primary: true,
    lock_ttl_ms: 4_950,
    item_li: vec![
      PrepareItem {
        key: b"pk".to_vec(),
        op: WriteOp::Put(b"v_pk".to_vec()),
        cond: WriteCond::IfAbsent,
        txn_source: 0,
        conflict_ts: start_ts,
      },
      PrepareItem {
        key: b"vk".to_vec(),
        op: WriteOp::Put(b"v_vk".to_vec()),
        cond: WriteCond::None,
        txn_source: 0,
        conflict_ts: start_ts,
      },
    ],
  };

  // Remote timestamp merge strictly monotonic across 3x prepare retries.
  let obs1 = participant_prepare_with_gate(&eng, &clock, req.clone(), &gates)
    .await
    .unwrap();
  let obs2 = participant_prepare_with_gate(&eng, &clock, req.clone(), &gates)
    .await
    .unwrap();
  let obs3 = participant_prepare_with_gate(&eng, &clock, req.clone(), &gates)
    .await
    .unwrap();
  assert!(obs1 > start_ts);
  assert!(obs2 > obs1);
  assert!(obs3 > obs2);
  assert!(clock.now().unwrap() > obs3);

  // Status 3x idempotent while pending.
  for _ in 0..3 {
    assert_eq!(
      participant_status(&eng, 101, start_ts).await.unwrap(),
      TxnStatus::Pending {
        expire_ms: 15_000,
        primary_key: b"pk".to_vec(),
      }
    );
  }

  // Crash & failover to new epoch before commit: pending values are NOT visible on reads.
  eng.close().await.unwrap();
  epoch += 1;
  let eng = open_lsm(&dir, 0, epoch, obj.clone()).await;
  let store = LsmKvStore::new(
    HlcClock::new(MockWallClock::new(10_100), 500).unwrap(),
    vec![eng.clone()],
    epoch,
  )
  .unwrap();
  assert_eq!(
    store.get(b"pk", Some(HlcTs::new(12_000, 0)), None).await,
    Err(KvErr::KeyLocked)
  );
  assert_eq!(
    store
      .scan(
        &KeyRange::forward(b"p", b"z", 10),
        Some(HlcTs::new(12_000, 0)),
        None
      )
      .await,
    Err(KvErr::KeyLocked)
  );
  // Snapshot older than start_ts still sees nothing (never pending value).
  assert_eq!(
    store
      .get(b"pk", Some(HlcTs::new(10_000, 0)), None)
      .await
      .unwrap(),
    None
  );

  // Commit 3x idempotent & surviving restart; abort afterwards is mutually exclusive.
  let commit_ts = clock.now().unwrap();
  for _ in 0..3 {
    let res = participant_commit_with_gate(&eng, &clock, 101, start_ts, commit_ts, &gates)
      .await
      .unwrap();
    assert_eq!(res.commit_ts, commit_ts);
  }
  assert_eq!(
    participant_abort_with_gate(&eng, 101, start_ts, b"pk", &gates).await,
    Err(KvErr::Conflict)
  );
  let unlock_pk = [b"pk".to_vec()];
  assert_eq!(
    participant_unlock_with_gate(
      &eng,
      &clock,
      UnlockGateReq {
        txn_id: 101,
        start_ts,
        key_li: &unlock_pk,
        decision_hint: Some(TxnDecision::Aborted),
      },
      &gates,
    )
    .await,
    Err(KvErr::Conflict)
  );

  // Restart after commit -> status, unlock, and reads stay identical.
  eng.close().await.unwrap();
  epoch += 1;
  let eng = open_lsm(&dir, 0, epoch, obj.clone()).await;
  for _ in 0..3 {
    assert_eq!(
      participant_status(&eng, 101, start_ts).await.unwrap(),
      TxnStatus::Committed { commit_ts }
    );
    let unlock_both = [b"pk".to_vec(), b"vk".to_vec()];
    participant_unlock_with_gate(
      &eng,
      &clock,
      UnlockGateReq {
        txn_id: 101,
        start_ts,
        key_li: &unlock_both,
        decision_hint: Some(TxnDecision::Committed { commit_ts }),
      },
      &gates,
    )
    .await
    .unwrap();
  }
  let store2 = LsmKvStore::new(
    HlcClock::new(MockWallClock::new(12_000), 500).unwrap(),
    vec![eng.clone()],
    epoch,
  )
  .unwrap();
  assert_eq!(
    store2.get(b"pk", None, None).await.unwrap(),
    Some(b"v_pk".to_vec())
  );
  assert_eq!(
    store2.get(b"vk", None, None).await.unwrap(),
    Some(b"v_vk".to_vec())
  );
  assert_eq!(store2.durable_intent_cnt().await.unwrap(), 0);

  // Separate txn aborted 3x -> commit afterwards rejected (mutually exclusive).
  let s2 = clock.now().unwrap();
  let req2 = PrepareReq {
    txn_id: 102,
    start_ts: s2,
    primary_key: b"k_ab".to_vec(),
    is_primary: true,
    lock_ttl_ms: 5_000,
    item_li: vec![PrepareItem {
      key: b"k_ab".to_vec(),
      op: WriteOp::Put(b"never".to_vec()),
      cond: WriteCond::None,
      txn_source: 0,
      conflict_ts: s2,
    }],
  };
  participant_prepare_with_gate(&eng, &clock, req2, &gates)
    .await
    .unwrap();
  for _ in 0..3 {
    participant_abort_with_gate(&eng, 102, s2, b"k_ab", &gates)
      .await
      .unwrap();
  }
  assert_eq!(
    participant_commit_with_gate(&eng, &clock, 102, s2, clock.now().unwrap(), &gates).await,
    Err(KvErr::Conflict)
  );
  assert_eq!(
    participant_status(&eng, 102, s2).await.unwrap(),
    TxnStatus::Aborted
  );
  assert_eq!(store2.get(b"k_ab", None, None).await.unwrap(), None);
  assert_eq!(store2.durable_intent_cnt().await.unwrap(), 0);

  let _ = fs::remove_dir_all(&dir);
}

#[hio::test]
async fn t04_read_encounters_lock_resolves_committed_and_expired_across_failover() {
  let dir = next_dir("read-resolve");
  let obj = MemObjStore::new();
  let clock = HlcClock::new(MockWallClock::new(20_000), 500).unwrap();
  let gates = KeyGateMgr::new();

  let eng0 = open_lsm(&dir, 0, 1, obj.clone()).await;
  let eng1 = open_lsm(&dir, 1, 1, obj.clone()).await;
  let store_init = LsmKvStore::new(
    HlcClock::new(MockWallClock::new(20_000), 500).unwrap(),
    vec![eng0.clone(), eng1.clone()],
    1,
  )
  .unwrap();

  // Find two keys landing on shard 0 and shard 1 respectively.
  let mut k_s0 = Vec::new();
  let mut k_s1 = Vec::new();
  for i in 0..200_u32 {
    let k = format!("key-{i:03}").into_bytes();
    match store_init.shard_for(&k).unwrap() {
      0 if k_s0.is_empty() => k_s0 = k,
      1 if k_s1.is_empty() => k_s1 = k,
      _ => {}
    }
    if !k_s0.is_empty() && !k_s1.is_empty() {
      break;
    }
  }
  assert!(!k_s0.is_empty() && !k_s1.is_empty());
  let (primary_k, secondary_k, p_shard, s_shard) = if k_s0 < k_s1 {
    (k_s0, k_s1, 0_u64, 1_u64)
  } else {
    (k_s1, k_s0, 1_u64, 0_u64)
  };
  let p_eng = if p_shard == 0 { &eng0 } else { &eng1 };
  let s_eng = if s_shard == 0 { &eng0 } else { &eng1 };

  // Prewrite both shards, commit ONLY primary, then crash & reopen both shards at epoch 2.
  let start_ts = clock.now().unwrap();
  participant_prepare_with_gate(
    p_eng,
    &clock,
    PrepareReq {
      txn_id: 7,
      start_ts,
      primary_key: primary_k.clone(),
      is_primary: true,
      lock_ttl_ms: 5_000,
      item_li: vec![PrepareItem {
        key: primary_k.clone(),
        op: WriteOp::Put(b"pval".to_vec()),
        cond: WriteCond::None,
        txn_source: 0,
        conflict_ts: start_ts,
      }],
    },
    &gates,
  )
  .await
  .unwrap();
  participant_prepare_with_gate(
    s_eng,
    &clock,
    PrepareReq {
      txn_id: 7,
      start_ts,
      primary_key: primary_k.clone(),
      is_primary: false,
      lock_ttl_ms: 5_000,
      item_li: vec![PrepareItem {
        key: secondary_k.clone(),
        op: WriteOp::Put(b"sval".to_vec()),
        cond: WriteCond::None,
        txn_source: 0,
        conflict_ts: start_ts,
      }],
    },
    &gates,
  )
  .await
  .unwrap();
  let commit_ts = clock.now().unwrap();
  participant_commit_with_gate(p_eng, &clock, 7, start_ts, commit_ts, &gates)
    .await
    .unwrap();

  eng0.close().await.unwrap();
  eng1.close().await.unwrap();

  let eng0_r = open_lsm(&dir, 0, 2, obj.clone()).await;
  let eng1_r = open_lsm(&dir, 1, 2, obj.clone()).await;
  let recovered = LsmKvStore::new(
    HlcClock::new(MockWallClock::new(21_000), 500).unwrap(),
    vec![eng0_r, eng1_r],
    2,
  )
  .unwrap();

  // Reading secondary key sees the durable intent, queries primary, rolls forward, and returns sval.
  assert_eq!(
    recovered.get(&secondary_k, None, None).await.unwrap(),
    Some(b"sval".to_vec())
  );
  assert_eq!(recovered.durable_intent_cnt().await.unwrap(), 0);

  // Also test cross-shard KvStore transaction preserves SI and clears all intents.
  let f0 = recovered.shard_fence(&primary_k).unwrap();
  let f1 = recovered.shard_fence(&secondary_k).unwrap();
  let mut tx = recovered.begin(None).await.unwrap();
  tx.put(primary_k.clone(), b"p2".to_vec()).unwrap();
  tx.put(secondary_k.clone(), b"s2".to_vec()).unwrap();
  tx.commit(&[f0, f1], None).await.unwrap();
  assert_eq!(
    recovered.get(&primary_k, None, None).await.unwrap(),
    Some(b"p2".to_vec())
  );
  assert_eq!(
    recovered.get(&secondary_k, None, None).await.unwrap(),
    Some(b"s2".to_vec())
  );
  assert_eq!(recovered.durable_intent_cnt().await.unwrap(), 0);

  let _ = fs::remove_dir_all(&dir);
}
