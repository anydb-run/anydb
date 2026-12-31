//! Regression tests for Gate 2 review defects: metadata key separation, cleanup safe point
//! capping, Phase 1 rollback confirmation, exact WAL sequence gating, and secondary cleanup.

#[path = "support/t04_env.rs"]
mod t04_env;

use core::cell::Cell;
use std::{fs, rc::Rc};

use anydb_kv_format::WalOp;
use anydb_kv_lsm::{DurabilityMode, LsmEngine};
use anydb_kv_txn::{
  ConfirmStatus, KeyGateMgr, LsmKvStore, PrepareItem, PrepareReq, TXN_FLOOR_KEY, TxnCleanupFloor,
  TxnCleanupSafePoint, TxnDecision, TxnRecord, TxnStatus, TxnTrackRecord, decode_txn_record,
  encode_txn_cleanup_floor, encode_txn_key, encode_txn_record, encode_txn_track,
  encode_txn_track_key, participant_abort_with_gate, participant_cleanup_floor,
  participant_cleanup_txns_with_gate, participant_commit_with_gate,
  participant_confirm_shards_with_gate, participant_pending_shards,
  participant_prepare_tracked_with_gate, participant_prepare_with_gate, participant_status,
  prev_ts,
};
use anydb_mock_obj::MemObjStore;
use anydb_spi_kv::{KeyRange, KvErr, KvStore, KvTxn, WriteCond, WriteOp};
use hlc_clock::{HlcClock, HlcTs, WallClock};
use t04_env::{next_dir, open_lsm};

type TestEngine = LsmEngine<MemObjStore, hio::PlatDriver>;

#[derive(Clone)]
struct TestClock(Rc<Cell<u64>>);

impl TestClock {
  fn new(now_ms: u64) -> Self {
    Self(Rc::new(Cell::new(now_ms)))
  }

  fn set(&self, now_ms: u64) {
    self.0.set(now_ms);
  }
}

impl WallClock for TestClock {
  fn now_ms(&self) -> u64 {
    self.0.get()
  }
}

fn prepare_req(txn_id: u64, start_ts: HlcTs, key: &[u8], is_primary: bool) -> PrepareReq {
  PrepareReq {
    txn_id,
    start_ts,
    primary_key: key.to_vec(),
    is_primary,
    lock_ttl_ms: 5_000,
    item_li: vec![PrepareItem {
      key: key.to_vec(),
      op: WriteOp::Put(b"st1_11-val".to_vec()),
      cond: WriteCond::None,
      txn_source: 0,
      conflict_ts: start_ts,
    }],
  }
}

async fn commit_tracked_primary(
  engine: &TestEngine,
  clock: &HlcClock<TestClock>,
  gate: &KeyGateMgr,
  txn_id: u64,
  key: &[u8],
) -> (HlcTs, HlcTs) {
  let start = clock.now().unwrap();
  participant_prepare_tracked_with_gate(
    engine,
    clock,
    prepare_req(txn_id, start, key, true),
    &[],
    gate,
  )
  .await
  .unwrap();
  let commit = clock.now().unwrap();
  participant_commit_with_gate(engine, clock, txn_id, start, commit, gate)
    .await
    .unwrap();
  (start, commit)
}

fn meta_end(prefix: [u8; 2]) -> Vec<u8> {
  let mut end = prefix.to_vec();
  end.extend_from_slice(&[0xFF; 21]);
  end
}

async fn txn_record_key_li(engine: &TestEngine) -> Vec<Vec<u8>> {
  engine
    .scan(
      &encode_txn_key(HlcTs::ZERO, 0),
      &meta_end([0x00, 0x02]),
      false,
      64,
    )
    .await
    .unwrap()
    .into_iter()
    .map(|(key, _)| key)
    .collect()
}

#[hio::test]
async fn st1_11_floor_key_is_disjoint_from_short_user_keys() {
  let dir = next_dir("st1-11-floor-key");
  let obj = MemObjStore::new();
  let shard = open_lsm(&dir, 7, 1, obj).await;
  let clock = HlcClock::new(TestClock::new(20_000), 500).unwrap();
  let meta_ts = clock.now().unwrap();
  let store = LsmKvStore::new(clock, vec![shard.clone()], 1).unwrap();
  let keys: [&[u8]; 3] = [b"\x00\x04", b"\x00\x03", b"\x00\x02"];
  let fence = store.shard_fence(keys[0]).unwrap();
  for (idx, key) in keys.iter().enumerate() {
    let mut tx = store.begin(None).await.unwrap();
    tx.put((*key).to_vec(), format!("before-{idx}").into_bytes())
      .unwrap();
    tx.commit(&[fence], None).await.unwrap();
  }
  for (idx, key) in keys.iter().enumerate() {
    assert_eq!(
      store.get(key, None, None).await.unwrap(),
      Some(format!("before-{idx}").into_bytes())
    );
  }
  let range = KeyRange::forward(b"\x00", b"\x00\x05", 16);
  let scan = store.scan(&range, None, None).await.unwrap();
  assert_eq!(scan.len(), 3);
  assert_eq!(scan[0].key, keys[2].to_vec());
  assert_eq!(scan[2].key, keys[0].to_vec());

  let txn_rec = TxnRecord {
    txn_id: 900,
    start_ts: meta_ts,
    primary_key: b"\x00\x04".to_vec(),
    is_primary: true,
    decision: TxnDecision::Pending,
    key_li: vec![b"\x00\x04".to_vec()],
  };
  let track = TxnTrackRecord {
    txn_id: 900,
    start_ts: meta_ts,
    min_wal_seq: 1,
    pending_shard_li: vec![7],
  };
  let floor = TxnCleanupFloor {
    safe_ts: meta_ts,
    absorbed_seq: 1,
    reclaimed_cnt: 0,
  };
  shard
    .write_batch(
      vec![
        WalOp::put(
          encode_txn_key(meta_ts, 900),
          encode_txn_record(&txn_rec).unwrap(),
        ),
        WalOp::put(
          encode_txn_track_key(meta_ts, 900),
          encode_txn_track(&track).unwrap(),
        ),
        WalOp::put(
          TXN_FLOOR_KEY.to_vec(),
          encode_txn_cleanup_floor(&floor).unwrap(),
        ),
      ],
      Some(DurabilityMode::SyncWal),
    )
    .await
    .unwrap();

  for (idx, key) in keys.iter().enumerate() {
    assert_eq!(
      store.get(key, None, None).await.unwrap(),
      Some(format!("before-{idx}").into_bytes())
    );
  }
  let scan = store.scan(&range, None, None).await.unwrap();
  assert_eq!(scan.len(), 3);
  let mut tx = store.begin(None).await.unwrap();
  tx.put(keys[0].to_vec(), b"after".to_vec()).unwrap();
  tx.commit(&[fence], None).await.unwrap();
  assert_eq!(
    store.get(keys[0], None, None).await.unwrap(),
    Some(b"after".to_vec())
  );
  drop(store);
  fs::remove_dir_all(dir).unwrap();
}

#[hio::test]
async fn st1_11_floor_stays_below_retained_txn() {
  let dir = next_dir("st1-11-floor-retained");
  let obj = MemObjStore::new();
  let shard = open_lsm(&dir, 7, 1, obj).await;
  let gate = KeyGateMgr::new();
  let clock = HlcClock::new(TestClock::new(30_000), 500).unwrap();
  commit_tracked_primary(&shard, &clock, &gate, 1, b"k1").await;
  let pending_start = clock.now().unwrap();
  participant_prepare_tracked_with_gate(
    &shard,
    &clock,
    prepare_req(2, pending_start, b"k2", true),
    &[],
    &gate,
  )
  .await
  .unwrap();
  let (start3, commit3) = commit_tracked_primary(&shard, &clock, &gate, 3, b"k3").await;

  let stats = participant_cleanup_txns_with_gate(
    &shard,
    TxnCleanupSafePoint {
      safe_ts: HlcTs::new(u64::MAX, u32::MAX),
      absorbed_seq: None,
      batch_limit: 0,
    },
    &gate,
  )
  .await
  .unwrap();
  assert_eq!(stats.cleaned_cnt, 1);
  assert_eq!(stats.retained_cnt, 1);
  assert!(!stats.has_more);
  let expected = prev_ts(pending_start);
  assert_eq!(stats.persisted_safe_ts, expected);
  assert!(stats.persisted_safe_ts < pending_start);
  assert_eq!(
    participant_cleanup_floor(&shard)
      .await
      .unwrap()
      .unwrap()
      .safe_ts,
    expected
  );
  assert_eq!(
    participant_status(&shard, 2, pending_start).await.unwrap(),
    TxnStatus::Pending {
      expire_ms: 35_000,
      primary_key: b"k2".to_vec(),
    }
  );
  assert_eq!(
    participant_status(&shard, 3, start3).await.unwrap(),
    TxnStatus::Committed { commit_ts: commit3 }
  );
  assert_eq!(
    participant_abort_with_gate(&shard, 3, start3, b"k3", &gate).await,
    Err(KvErr::Conflict)
  );
  drop(shard);
  fs::remove_dir_all(dir).unwrap();
}

#[hio::test]
async fn st1_11_floor_stays_below_unscanned_txn_on_batch_limit() {
  let dir = next_dir("st1-11-floor-batch");
  let obj = MemObjStore::new();
  let shard = open_lsm(&dir, 7, 1, obj).await;
  let gate = KeyGateMgr::new();
  let clock = HlcClock::new(TestClock::new(40_000), 500).unwrap();
  let (start1, _) = commit_tracked_primary(&shard, &clock, &gate, 1, b"b1").await;
  let (start2, commit2) = commit_tracked_primary(&shard, &clock, &gate, 2, b"b2").await;

  let stats = participant_cleanup_txns_with_gate(
    &shard,
    TxnCleanupSafePoint {
      safe_ts: commit2,
      absorbed_seq: None,
      batch_limit: 1,
    },
    &gate,
  )
  .await
  .unwrap();
  assert_eq!(stats.cleaned_cnt, 1);
  assert!(stats.has_more);
  assert_eq!(stats.persisted_safe_ts, prev_ts(start2));
  assert!(stats.persisted_safe_ts < start2);
  assert_eq!(
    participant_status(&shard, 1, start1).await.unwrap(),
    TxnStatus::Unknown
  );
  assert_eq!(
    participant_status(&shard, 2, start2).await.unwrap(),
    TxnStatus::Committed { commit_ts: commit2 }
  );

  let stats = participant_cleanup_txns_with_gate(
    &shard,
    TxnCleanupSafePoint {
      safe_ts: commit2,
      absorbed_seq: None,
      batch_limit: 0,
    },
    &gate,
  )
  .await
  .unwrap();
  assert_eq!(stats.cleaned_cnt, 1);
  assert!(!stats.has_more);
  assert_eq!(stats.persisted_safe_ts, commit2);
  assert_eq!(
    participant_status(&shard, 2, start2).await.unwrap(),
    TxnStatus::Unknown
  );
  drop(shard);
  fs::remove_dir_all(dir).unwrap();
}

#[hio::test]
async fn st1_11_expired_secondary_unknown_primary_unlocks_aborted() {
  let dir = next_dir("st1-11-unknown-primary");
  let obj = MemObjStore::new();
  let shard0 = open_lsm(&dir, 0, 1, obj.clone()).await;
  let shard1 = open_lsm(&dir, 1, 1, obj).await;
  let wall = TestClock::new(10_000);
  let clock = HlcClock::new(wall.clone(), 500).unwrap();
  let store = LsmKvStore::new(
    HlcClock::new(wall.clone(), 500).unwrap(),
    vec![shard0.clone(), shard1.clone()],
    1,
  )
  .unwrap()
  .with_lock_ttl_ms(100)
  .unwrap();
  let mut k_p = Vec::new();
  let mut k_s = Vec::new();
  for i in 0..200_u32 {
    let cand = format!("unk-{i:03}").into_bytes();
    match store.shard_for(&cand).unwrap() {
      0 if k_p.is_empty() => k_p = cand,
      1 if k_s.is_empty() => k_s = cand,
      _ => {}
    }
    if !k_p.is_empty() && !k_s.is_empty() {
      break;
    }
  }
  let gate = store.key_gates();
  let secondary_req = |txn_id: u64, start_ts: HlcTs| PrepareReq {
    txn_id,
    start_ts,
    primary_key: k_p.clone(),
    is_primary: false,
    lock_ttl_ms: 100,
    item_li: vec![PrepareItem {
      key: k_s.clone(),
      op: WriteOp::Put(b"orphan".to_vec()),
      cond: WriteCond::None,
      txn_source: 0,
      conflict_ts: start_ts,
    }],
  };
  // Pre-floor Unknown primary: an expired orphan secondary unlocks as Aborted.
  let pre_start = clock.now().unwrap();
  participant_prepare_with_gate(&shard1, &clock, secondary_req(40, pre_start), gate)
    .await
    .unwrap();
  wall.set(11_000);
  assert_eq!(store.get(&k_s, None, None).await.unwrap(), None);
  assert_eq!(
    participant_status(&shard1, 40, pre_start).await.unwrap(),
    TxnStatus::Aborted
  );
  assert_eq!(store.durable_intent_cnt().await.unwrap(), 0);

  // Post-floor Unknown primary: floor covers intent.start_ts, so resolution refuses.
  wall.set(20_000);
  let start_secondary = clock.now().unwrap();
  participant_prepare_with_gate(&shard1, &clock, secondary_req(50, start_secondary), gate)
    .await
    .unwrap();
  let later_start = clock.now().unwrap();
  participant_prepare_tracked_with_gate(
    &shard0,
    &clock,
    prepare_req(60, later_start, &k_p, true),
    &[],
    gate,
  )
  .await
  .unwrap();
  let later_commit = clock.now().unwrap();
  participant_commit_with_gate(&shard0, &clock, 60, later_start, later_commit, gate)
    .await
    .unwrap();
  shard0.flush_wal().await.unwrap();
  participant_cleanup_txns_with_gate(
    &shard0,
    TxnCleanupSafePoint {
      safe_ts: later_commit,
      absorbed_seq: None,
      batch_limit: 0,
    },
    gate,
  )
  .await
  .unwrap();
  let floor = participant_cleanup_floor(&shard0).await.unwrap().unwrap();
  assert!(floor.safe_ts >= start_secondary);

  wall.set(21_000);
  assert_eq!(
    store.get(&k_s, None, None).await.unwrap_err(),
    KvErr::Conflict
  );
  assert!(matches!(
    participant_status(&shard1, 50, start_secondary)
      .await
      .unwrap(),
    TxnStatus::Pending { .. }
  ));
  assert_eq!(store.durable_intent_cnt().await.unwrap(), 1);
  drop(store);
  fs::remove_dir_all(dir).unwrap();
}

#[hio::test]
async fn st1_11_phase1_secondary_prepare_failure_reclaims_primary_records() {
  let dir = next_dir("st1-11-phase1-fail");
  let obj = MemObjStore::new();
  let shard0 = open_lsm(&dir, 0, 1, obj.clone()).await;
  let shard1 = open_lsm(&dir, 1, 1, obj).await;
  let wall = TestClock::new(50_000);
  let clock = HlcClock::new(wall.clone(), 500).unwrap();
  let store = LsmKvStore::new(
    HlcClock::new(wall, 500).unwrap(),
    vec![shard0.clone(), shard1.clone()],
    1,
  )
  .unwrap();
  let mut keys_s0 = Vec::new();
  let mut keys_s1 = Vec::new();
  for i in 0..200_u32 {
    let cand = format!("ph-{i:03}").into_bytes();
    match store.shard_for(&cand).unwrap() {
      0 => keys_s0.push(cand),
      1 => keys_s1.push(cand),
      _ => {}
    }
    if !keys_s0.is_empty() && !keys_s1.is_empty() {
      break;
    }
  }
  let (primary_key, secondary_key, secondary_engine) = if keys_s0[0] < keys_s1[0] {
    (keys_s0[0].clone(), keys_s1[0].clone(), shard1.clone())
  } else {
    (keys_s1[0].clone(), keys_s0[0].clone(), shard0.clone())
  };
  let primary_idx = store.shard_for(&primary_key).unwrap();
  let secondary_idx = store.shard_for(&secondary_key).unwrap();
  let fence_li = [
    store.shard_fence(&primary_key).unwrap(),
    store.shard_fence(&secondary_key).unwrap(),
  ];
  let gate = store.key_gates();

  let conflict_start = clock.now().unwrap();
  participant_prepare_with_gate(
    &secondary_engine,
    &clock,
    PrepareReq {
      txn_id: 700,
      start_ts: conflict_start,
      primary_key: secondary_key.clone(),
      is_primary: true,
      lock_ttl_ms: 5_000,
      item_li: vec![PrepareItem {
        key: secondary_key.clone(),
        op: WriteOp::Put(b"holder".to_vec()),
        cond: WriteCond::None,
        txn_source: 0,
        conflict_ts: conflict_start,
      }],
    },
    gate,
  )
  .await
  .unwrap();

  let mut tx = store.begin(None).await.unwrap();
  let tx_start = tx.start_ts();
  tx.put(primary_key.clone(), b"p".to_vec()).unwrap();
  tx.put(secondary_key.clone(), b"s".to_vec()).unwrap();
  assert_eq!(tx.commit(&fence_li, None).await, Err(KvErr::KeyLocked));

  let primary = store.shard(primary_idx).unwrap();
  let secondary = store.shard(secondary_idx).unwrap();
  let rec_keys = txn_record_key_li(primary).await;
  assert_eq!(rec_keys.len(), 1);
  let rec = decode_txn_record(&primary.get(&rec_keys[0]).await.unwrap().unwrap()).unwrap();
  assert_eq!(rec.txn_id, 1);
  assert_eq!(rec.decision, TxnDecision::Aborted);
  assert_eq!(rec.start_ts, tx_start);
  assert_eq!(
    participant_pending_shards(primary, rec.txn_id, rec.start_ts)
      .await
      .unwrap(),
    Some(vec![secondary.shard_id()])
  );
  primary.flush_wal().await.unwrap();
  secondary.flush_wal().await.unwrap();
  let stats = store
    .cleanup_confirmed_txns(rec.start_ts, None)
    .await
    .unwrap();
  assert!(stats.cleaned_cnt >= 1);
  assert!(txn_record_key_li(primary).await.is_empty());
  assert_eq!(
    participant_pending_shards(primary, rec.txn_id, rec.start_ts)
      .await
      .unwrap(),
    None
  );
  assert_eq!(
    primary
      .get(&encode_txn_track_key(rec.start_ts, rec.txn_id))
      .await
      .unwrap(),
    None
  );
  drop(store);
  fs::remove_dir_all(dir).unwrap();
}

#[hio::test]
async fn st1_11_exact_wal_seq_gates_cleanup() {
  let dir = next_dir("st1-11-exact-seq");
  let obj = MemObjStore::new();
  let shard = open_lsm(&dir, 7, 1, obj).await;
  let gate = KeyGateMgr::new();
  let clock = HlcClock::new(TestClock::new(60_000), 500).unwrap();
  let start = clock.now().unwrap();
  participant_prepare_tracked_with_gate(
    &shard,
    &clock,
    prepare_req(1, start, b"seq-key", true),
    &[],
    &gate,
  )
  .await
  .unwrap();
  let prepare_seq = shard.durable_wal_seq();
  let commit = clock.now().unwrap();
  participant_commit_with_gate(&shard, &clock, 1, start, commit, &gate)
    .await
    .unwrap();
  let commit_seq = shard.durable_wal_seq();
  assert!(commit_seq > prepare_seq);

  let unabsorbed = participant_cleanup_txns_with_gate(
    &shard,
    TxnCleanupSafePoint {
      safe_ts: commit,
      absorbed_seq: Some(prepare_seq),
      batch_limit: 0,
    },
    &gate,
  )
  .await
  .unwrap();
  assert_eq!(unabsorbed.cleaned_cnt, 0);
  assert_eq!(unabsorbed.retained_cnt, 1);
  assert_eq!(participant_cleanup_floor(&shard).await.unwrap(), None);
  assert_eq!(
    participant_status(&shard, 1, start).await.unwrap(),
    TxnStatus::Committed { commit_ts: commit }
  );

  let absorbed = participant_cleanup_txns_with_gate(
    &shard,
    TxnCleanupSafePoint {
      safe_ts: commit,
      absorbed_seq: Some(commit_seq),
      batch_limit: 0,
    },
    &gate,
  )
  .await
  .unwrap();
  assert_eq!(absorbed.cleaned_cnt, 1);
  assert_eq!(absorbed.retained_cnt, 0);
  assert_eq!(absorbed.persisted_safe_ts, commit);
  assert_eq!(
    participant_status(&shard, 1, start).await.unwrap(),
    TxnStatus::Unknown
  );

  let (start2, commit2) = commit_tracked_primary(&shard, &clock, &gate, 2, b"seq-key-2").await;
  let fresh_gate = KeyGateMgr::new();
  let fresh_unabsorbed = participant_cleanup_txns_with_gate(
    &shard,
    TxnCleanupSafePoint {
      safe_ts: commit2,
      absorbed_seq: Some(prepare_seq),
      batch_limit: 0,
    },
    &fresh_gate,
  )
  .await
  .unwrap();
  assert_eq!(fresh_unabsorbed.cleaned_cnt, 0);
  assert_eq!(fresh_unabsorbed.retained_cnt, 1);
  assert!(matches!(
    participant_status(&shard, 2, start2).await.unwrap(),
    TxnStatus::Committed { .. }
  ));
  let fresh_absorbed = participant_cleanup_txns_with_gate(
    &shard,
    TxnCleanupSafePoint {
      safe_ts: commit2,
      absorbed_seq: None,
      batch_limit: 0,
    },
    &fresh_gate,
  )
  .await
  .unwrap();
  assert_eq!(fresh_absorbed.cleaned_cnt, 1);
  assert_eq!(
    participant_status(&shard, 2, start2).await.unwrap(),
    TxnStatus::Unknown
  );
  drop(shard);
  fs::remove_dir_all(dir).unwrap();
}

#[hio::test]
async fn st1_11_secondary_cleanup_waits_for_primary_confirmation() {
  let dir = next_dir("st1-11-secondary-clean");
  let obj = MemObjStore::new();
  let shard0 = open_lsm(&dir, 0, 1, obj.clone()).await;
  let shard1 = open_lsm(&dir, 1, 1, obj).await;
  let wall = TestClock::new(70_000);
  let clock = HlcClock::new(wall.clone(), 500).unwrap();
  let store = LsmKvStore::new(
    HlcClock::new(wall, 500).unwrap(),
    vec![shard0.clone(), shard1.clone()],
    1,
  )
  .unwrap();
  let mut k_p = Vec::new();
  let mut k_s = Vec::new();
  for i in 0..200_u32 {
    let cand = format!("tsec-{i:03}").into_bytes();
    match store.shard_for(&cand).unwrap() {
      0 if k_p.is_empty() => k_p = cand,
      1 if k_s.is_empty() => k_s = cand,
      _ => {}
    }
    if !k_p.is_empty() && !k_s.is_empty() {
      break;
    }
  }
  let gate = store.key_gates();
  let primary = store.shard(0).unwrap().clone();
  let secondary = store.shard(1).unwrap().clone();
  let sid_p = primary.shard_id();
  let sid_s = secondary.shard_id();
  let start = clock.now().unwrap();
  participant_prepare_tracked_with_gate(
    &primary,
    &clock,
    prepare_req(11, start, &k_p, true),
    &[sid_p, sid_s],
    gate,
  )
  .await
  .unwrap();
  participant_prepare_tracked_with_gate(
    &secondary,
    &clock,
    PrepareReq {
      txn_id: 11,
      start_ts: start,
      primary_key: k_p.clone(),
      is_primary: false,
      lock_ttl_ms: 5_000,
      item_li: vec![PrepareItem {
        key: k_s.clone(),
        op: WriteOp::Put(b"sec-val".to_vec()),
        cond: WriteCond::None,
        txn_source: 0,
        conflict_ts: start,
      }],
    },
    &[sid_p, sid_s],
    gate,
  )
  .await
  .unwrap();
  let commit = clock.now().unwrap();
  participant_commit_with_gate(&primary, &clock, 11, start, commit, gate)
    .await
    .unwrap();
  participant_commit_with_gate(&secondary, &clock, 11, start, commit, gate)
    .await
    .unwrap();
  primary.flush_wal().await.unwrap();
  secondary.flush_wal().await.unwrap();
  assert_eq!(
    participant_pending_shards(&primary, 11, start)
      .await
      .unwrap(),
    Some(vec![sid_s])
  );

  let retained = store.cleanup_confirmed_txns(commit, None).await.unwrap();
  assert_eq!(retained.cleaned_cnt, 0);
  assert!(retained.retained_cnt >= 1);
  assert_eq!(
    participant_status(&secondary, 11, start).await.unwrap(),
    TxnStatus::Committed { commit_ts: commit }
  );
  assert_eq!(
    participant_status(&primary, 11, start).await.unwrap(),
    TxnStatus::Committed { commit_ts: commit }
  );

  assert_eq!(
    participant_confirm_shards_with_gate(&primary, 11, start, &[sid_s], gate)
      .await
      .unwrap(),
    ConfirmStatus::AllConfirmed
  );
  primary.flush_wal().await.unwrap();
  secondary.flush_wal().await.unwrap();
  let reclaimed = store.cleanup_confirmed_txns(commit, None).await.unwrap();
  assert_eq!(reclaimed.cleaned_cnt, 2);
  assert_eq!(reclaimed.retained_cnt, 0);
  assert_eq!(
    participant_status(&primary, 11, start).await.unwrap(),
    TxnStatus::Unknown
  );
  assert_eq!(
    participant_status(&secondary, 11, start).await.unwrap(),
    TxnStatus::Unknown
  );
  assert_eq!(
    participant_pending_shards(&primary, 11, start)
      .await
      .unwrap(),
    None
  );
  drop(store);
  fs::remove_dir_all(dir).unwrap();
}
