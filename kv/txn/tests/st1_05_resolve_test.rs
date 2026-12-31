//! Resolving a residual intent without a decision hint must protect the durable commit timestamp.

#[path = "support/t04_env.rs"]
mod t04_env;

use core::{
  future::Future,
  pin::pin,
  task::{Context, Waker},
};
use std::fs;

use anydb_kv_format::WalOp;
use anydb_kv_lsm::{DurabilityMode, LsmEngine};
use anydb_kv_txn::{
  ConfirmStatus, KeyGateMgr, LsmKvStore, PrepareItem, PrepareReq, TxnCleanupFloor,
  TxnCleanupSafePoint, TxnStatus, UnlockGateReq, decode_mvcc_val, decode_txn_track,
  encode_intent_key, encode_mvcc_key, encode_txn_key, encode_txn_track_key,
  participant_abort_with_gate, participant_cleanup_floor, participant_cleanup_txns_with_gate,
  participant_commit_with_gate, participant_confirm_shards_with_gate, participant_pending_shards,
  participant_prepare_tracked_with_gate, participant_prepare_with_gate, participant_status,
  participant_unlock_with_gate,
};
use anydb_mock_kv::MockWallClock;
use anydb_mock_obj::MemObjStore;
use anydb_spi_kv::{KvErr, KvStore, KvTxn, WriteCond, WriteOp};
use hlc_clock::{HlcClock, HlcTs};
use t04_env::{next_dir, open_lsm};

#[hio::test]
async fn st1_05_hintless_unlock_tracks_the_persisted_decision() {
  const SHARD: u64 = 7;
  const TXN: u64 = 42;
  const KEY: &[u8] = b"a\0";
  const VALUE: &[u8] = b"recovered";
  let dir = next_dir("hintless-unlock");
  let obj = MemObjStore::new();
  let gates = KeyGateMgr::new();
  let clock = HlcClock::new(MockWallClock::new(30_000), 500).unwrap();
  let start = clock.now().unwrap();
  let commit = HlcTs::new(30_100, 3);
  let intent = encode_intent_key(KEY);
  let data = encode_mvcc_key(KEY, commit);
  {
    let eng = open_lsm(&dir, SHARD, 1, obj.clone()).await;
    participant_prepare_with_gate(
      &eng,
      &clock,
      PrepareReq {
        txn_id: TXN,
        start_ts: start,
        primary_key: KEY.to_vec(),
        is_primary: true,
        lock_ttl_ms: 5_000,
        item_li: vec![PrepareItem {
          key: KEY.to_vec(),
          op: WriteOp::Put(VALUE.to_vec()),
          cond: WriteCond::IfAbsent,
          txn_source: 0,
          conflict_ts: start,
        }],
      },
      &gates,
    )
    .await
    .unwrap();
    let pending = eng.get(&intent).await.unwrap().unwrap();
    participant_commit_with_gate(&eng, &clock, TXN, start, commit, &gates)
      .await
      .unwrap();
    // Reconstruct a residual intent next to a durable decision. Normal 2PC publishes both
    // the decision and the version atomically and does not create this recovery state.
    eng
      .write_batch(
        vec![
          WalOp::delete(data.clone()),
          WalOp::put(intent.clone(), pending),
        ],
        Some(DurabilityMode::SyncWal),
      )
      .await
      .unwrap();
  }

  let eng = open_lsm(&dir, SHARD, 2, obj).await;
  let recovery_clock = HlcClock::new(MockWallClock::new(30_000), 500).unwrap();
  assert_eq!(
    participant_status(&eng, TXN, start).await.unwrap(),
    TxnStatus::Committed { commit_ts: commit }
  );
  assert_eq!(eng.get(&data).await.unwrap(), None);
  assert!(eng.get(&intent).await.unwrap().is_some());
  let unlock = || {
    participant_unlock_with_gate(
      &eng,
      &recovery_clock,
      UnlockGateReq {
        txn_id: TXN,
        start_ts: start,
        // Only the persisted transaction record supplies the key and the timestamp.
        key_li: &[],
        decision_hint: None,
      },
      &gates,
    )
  };
  let base = eng.durable_wal_seq();
  let held = gates.acquire_key_gate_li(SHARD, &[KEY.to_vec()]).await;
  {
    let mut pending = pin!(unlock());
    assert!(
      pending
        .as_mut()
        .poll(&mut Context::from_waker(Waker::noop()))
        .is_pending()
    );
    assert_eq!(
      eng.min_in_flight_commit_ts(),
      Some((commit.physical_ms, commit.logical))
    );
    assert!(recovery_clock.last() > commit);
  }
  assert_eq!(eng.min_in_flight_commit_ts(), None);
  assert_eq!(eng.durable_wal_seq(), base);
  assert!(eng.get(&intent).await.unwrap().is_some());
  drop(held);
  unlock().await.unwrap();
  assert_eq!(eng.durable_wal_seq(), base + 1);
  assert_eq!(eng.get(&intent).await.unwrap(), None);
  let value = eng.get(&data).await.unwrap().unwrap();
  assert_eq!(decode_mvcc_val(&value), Some(Some(VALUE)));
  assert_eq!(eng.min_in_flight_commit_ts(), None);
  unlock().await.unwrap();
  assert_eq!(eng.durable_wal_seq(), base + 1);
  assert_eq!(
    participant_abort_with_gate(&eng, TXN, start, KEY, &gates).await,
    Err(KvErr::Conflict)
  );
  assert_eq!(
    participant_status(&eng, TXN, start).await.unwrap(),
    TxnStatus::Committed { commit_ts: commit }
  );
  drop(eng);
  fs::remove_dir_all(dir).unwrap();
}

type TestEngine = LsmEngine<MemObjStore, hio::PlatDriver>;

const PREPARED_VAL: &[u8] = b"st1_11-value";

fn prepare_req(
  txn_id: u64,
  start_ts: HlcTs,
  primary_key: &[u8],
  item_key: &[u8],
  is_primary: bool,
) -> PrepareReq {
  PrepareReq {
    txn_id,
    start_ts,
    primary_key: primary_key.to_vec(),
    is_primary,
    lock_ttl_ms: 5_000,
    item_li: vec![PrepareItem {
      key: item_key.to_vec(),
      op: WriteOp::Put(PREPARED_VAL.to_vec()),
      cond: WriteCond::None,
      txn_source: 0,
      conflict_ts: start_ts,
    }],
  }
}

fn meta_key_end(prefix: [u8; 2]) -> Vec<u8> {
  let mut end = prefix.to_vec();
  end.extend_from_slice(&[0xFF; 21]);
  end
}

async fn meta_record_li(engine: &TestEngine, prefix: [u8; 2]) -> Vec<Vec<u8>> {
  let start = if prefix == [0x00, 0x02] {
    encode_txn_key(HlcTs::ZERO, 0)
  } else {
    encode_txn_track_key(HlcTs::ZERO, 0)
  };
  engine
    .scan(&start, &meta_key_end(prefix), false, 64)
    .await
    .unwrap()
    .into_iter()
    .map(|(key, _)| key)
    .collect()
}

async fn txn_record_li(engine: &TestEngine) -> Vec<Vec<u8>> {
  meta_record_li(engine, [0x00, 0x02]).await
}

async fn track_record_li(engine: &TestEngine) -> Vec<Vec<u8>> {
  meta_record_li(engine, [0x00, 0x03]).await
}

#[hio::test]
async fn st1_11_confirmed_txns_reclaimed_after_absorbed_safe_point() {
  const PRIMARY_SHARD: u64 = 7;
  const SECONDARY_SHARD: u64 = 8;
  const TXN: u64 = 11;
  const KEY: &[u8] = b"st1_11/confirmed\0";
  let dir = next_dir("st1-11-confirmed");
  let obj = MemObjStore::new();
  let gates = KeyGateMgr::new();
  let clock = HlcClock::new(MockWallClock::new(40_000), 500).unwrap();
  let start = clock.now().unwrap();
  let commit = HlcTs::new(40_100, 2);
  let absorbed_seq;
  {
    let primary = open_lsm(&dir, PRIMARY_SHARD, 1, obj.clone()).await;
    participant_prepare_tracked_with_gate(
      &primary,
      &clock,
      prepare_req(TXN, start, KEY, KEY, true),
      &[PRIMARY_SHARD, SECONDARY_SHARD],
      &gates,
    )
    .await
    .unwrap();
    assert_eq!(
      participant_pending_shards(&primary, TXN, start)
        .await
        .unwrap(),
      Some(vec![PRIMARY_SHARD, SECONDARY_SHARD])
    );
    participant_commit_with_gate(&primary, &clock, TXN, start, commit, &gates)
      .await
      .unwrap();
    assert_eq!(
      participant_pending_shards(&primary, TXN, start)
        .await
        .unwrap(),
      Some(vec![SECONDARY_SHARD])
    );
    assert_eq!(
      participant_confirm_shards_with_gate(&primary, TXN, start, &[SECONDARY_SHARD], &gates,)
        .await
        .unwrap(),
      ConfirmStatus::AllConfirmed
    );
    assert_eq!(
      participant_pending_shards(&primary, TXN, start)
        .await
        .unwrap(),
      Some(Vec::new())
    );
    // Wall-clock advance alone and an unabsorbed zero sequence must not reclaim.
    let later_clock = HlcClock::new(MockWallClock::new(41_000), 500).unwrap();
    let _ = later_clock.now().unwrap();
    let zero_absorbed = participant_cleanup_txns_with_gate(
      &primary,
      TxnCleanupSafePoint {
        safe_ts: HlcTs::new(u64::MAX, u32::MAX),
        absorbed_seq: Some(0),
        batch_limit: 0,
      },
      &gates,
    )
    .await
    .unwrap();
    assert_eq!(zero_absorbed.cleaned_cnt, 0);
    assert!(!zero_absorbed.has_more);
    assert_eq!(
      participant_status(&primary, TXN, start).await.unwrap(),
      TxnStatus::Committed { commit_ts: commit }
    );
    let below_decision = participant_cleanup_txns_with_gate(
      &primary,
      TxnCleanupSafePoint {
        safe_ts: start,
        absorbed_seq: None,
        batch_limit: 0,
      },
      &gates,
    )
    .await
    .unwrap();
    assert_eq!(below_decision.cleaned_cnt, 0);
    assert_eq!(
      participant_pending_shards(&primary, TXN, start)
        .await
        .unwrap(),
      Some(Vec::new())
    );
    primary.flush_wal().await.unwrap();
    absorbed_seq = primary.durable_wal_seq();
    let cleaned = participant_cleanup_txns_with_gate(
      &primary,
      TxnCleanupSafePoint {
        safe_ts: commit,
        absorbed_seq: Some(absorbed_seq),
        batch_limit: 0,
      },
      &gates,
    )
    .await
    .unwrap();
    assert_eq!(cleaned.cleaned_cnt, 1);
    assert_eq!(cleaned.retained_cnt, 0);
    assert_eq!(cleaned.persisted_safe_ts, commit);
    assert!(!cleaned.has_more);
    assert_eq!(
      participant_status(&primary, TXN, start).await.unwrap(),
      TxnStatus::Unknown
    );
    assert_eq!(
      primary.get(&encode_txn_key(start, TXN)).await.unwrap(),
      None
    );
    assert_eq!(
      primary
        .get(&encode_txn_track_key(start, TXN))
        .await
        .unwrap(),
      None
    );
    assert_eq!(
      participant_cleanup_floor(&primary).await.unwrap(),
      Some(TxnCleanupFloor {
        safe_ts: commit,
        absorbed_seq,
        reclaimed_cnt: 1,
      })
    );
    // Old snapshot data versions remain intact after metadata reclamation.
    let data = primary
      .get(&encode_mvcc_key(KEY, commit))
      .await
      .unwrap()
      .unwrap();
    assert_eq!(decode_mvcc_val(&data), Some(Some(PREPARED_VAL)));
    primary.flush().await.unwrap();
  }
  let primary = open_lsm(&dir, PRIMARY_SHARD, 2, obj).await;
  let gates = KeyGateMgr::new();
  assert!(txn_record_li(&primary).await.is_empty());
  assert!(track_record_li(&primary).await.is_empty());
  let data = primary
    .get(&encode_mvcc_key(KEY, commit))
    .await
    .unwrap()
    .unwrap();
  assert_eq!(decode_mvcc_val(&data), Some(Some(PREPARED_VAL)));
  assert_eq!(
    participant_cleanup_floor(&primary).await.unwrap(),
    Some(TxnCleanupFloor {
      safe_ts: commit,
      absorbed_seq,
      reclaimed_cnt: 1,
    })
  );
  let base = primary.durable_wal_seq();
  assert_eq!(
    participant_confirm_shards_with_gate(&primary, TXN, start, &[SECONDARY_SHARD], &gates)
      .await
      .unwrap(),
    ConfirmStatus::AlreadyCleaned
  );
  assert_eq!(
    participant_prepare_tracked_with_gate(
      &primary,
      &clock,
      prepare_req(TXN, start, KEY, b"st1_11/late\0", true),
      &[PRIMARY_SHARD, SECONDARY_SHARD],
      &gates,
    )
    .await
    .unwrap_err(),
    KvErr::Conflict
  );
  assert_eq!(
    participant_commit_with_gate(&primary, &clock, TXN, start, commit, &gates)
      .await
      .unwrap_err(),
    KvErr::Conflict
  );
  assert_eq!(
    participant_abort_with_gate(&primary, TXN, start, KEY, &gates)
      .await
      .unwrap_err(),
    KvErr::Conflict
  );
  let key_li = [KEY.to_vec()];
  assert_eq!(
    participant_unlock_with_gate(
      &primary,
      &clock,
      UnlockGateReq {
        txn_id: TXN,
        start_ts: start,
        key_li: &key_li,
        decision_hint: None,
      },
      &gates,
    )
    .await
    .unwrap_err(),
    KvErr::Conflict
  );
  assert_eq!(
    participant_unlock_with_gate(
      &primary,
      &clock,
      UnlockGateReq {
        txn_id: TXN,
        start_ts: start,
        key_li: &[],
        decision_hint: None,
      },
      &gates,
    )
    .await
    .unwrap_err(),
    KvErr::Conflict
  );
  assert_eq!(primary.durable_wal_seq(), base);
  assert_eq!(
    primary.get(&encode_txn_key(start, TXN)).await.unwrap(),
    None
  );
  assert_eq!(
    participant_status(&primary, TXN, start).await.unwrap(),
    TxnStatus::Unknown
  );
  drop(primary);
  fs::remove_dir_all(dir).unwrap();
}

#[hio::test]
async fn st1_11_missing_secondary_confirmation_retains_and_later_reclaims() {
  const PRIMARY_SHARD: u64 = 7;
  const SECONDARY_SHARD: u64 = 8;
  const TXN_PENDING: u64 = 21;
  const TXN_CONFIRMED: u64 = 22;
  const KEY_PENDING: &[u8] = b"st1_11/pending\0";
  const KEY_CONFIRMED: &[u8] = b"st1_11/confirmed\0";
  let dir = next_dir("st1-11-missing");
  let obj = MemObjStore::new();
  let gates = KeyGateMgr::new();
  let clock = HlcClock::new(MockWallClock::new(50_000), 500).unwrap();
  let start_pending = clock.now().unwrap();
  let commit_pending = HlcTs::new(50_100, 1);
  let start_confirmed = clock.now().unwrap();
  let commit_confirmed = HlcTs::new(50_200, 1);
  let shard_li = [PRIMARY_SHARD, SECONDARY_SHARD];
  {
    let primary = open_lsm(&dir, PRIMARY_SHARD, 1, obj.clone()).await;
    let secondary = open_lsm(&dir, SECONDARY_SHARD, 1, obj.clone()).await;
    participant_prepare_tracked_with_gate(
      &primary,
      &clock,
      prepare_req(TXN_PENDING, start_pending, KEY_PENDING, KEY_PENDING, true),
      &shard_li,
      &gates,
    )
    .await
    .unwrap();
    participant_prepare_tracked_with_gate(
      &secondary,
      &clock,
      prepare_req(TXN_PENDING, start_pending, KEY_PENDING, KEY_PENDING, false),
      &shard_li,
      &gates,
    )
    .await
    .unwrap();
    participant_commit_with_gate(
      &primary,
      &clock,
      TXN_PENDING,
      start_pending,
      commit_pending,
      &gates,
    )
    .await
    .unwrap();
    participant_prepare_tracked_with_gate(
      &primary,
      &clock,
      prepare_req(
        TXN_CONFIRMED,
        start_confirmed,
        KEY_CONFIRMED,
        KEY_CONFIRMED,
        true,
      ),
      &shard_li,
      &gates,
    )
    .await
    .unwrap();
    participant_prepare_tracked_with_gate(
      &secondary,
      &clock,
      prepare_req(
        TXN_CONFIRMED,
        start_confirmed,
        KEY_CONFIRMED,
        KEY_CONFIRMED,
        false,
      ),
      &shard_li,
      &gates,
    )
    .await
    .unwrap();
    participant_commit_with_gate(
      &primary,
      &clock,
      TXN_CONFIRMED,
      start_confirmed,
      commit_confirmed,
      &gates,
    )
    .await
    .unwrap();
    participant_commit_with_gate(
      &secondary,
      &clock,
      TXN_CONFIRMED,
      start_confirmed,
      commit_confirmed,
      &gates,
    )
    .await
    .unwrap();
    assert_eq!(
      participant_confirm_shards_with_gate(
        &primary,
        TXN_CONFIRMED,
        start_confirmed,
        &[SECONDARY_SHARD],
        &gates,
      )
      .await
      .unwrap(),
      ConfirmStatus::AllConfirmed
    );
    primary.flush_wal().await.unwrap();
    secondary.flush_wal().await.unwrap();
    let absorbed = primary.durable_wal_seq();
    let primary_stats = participant_cleanup_txns_with_gate(
      &primary,
      TxnCleanupSafePoint {
        safe_ts: commit_confirmed,
        absorbed_seq: Some(absorbed),
        batch_limit: 0,
      },
      &gates,
    )
    .await
    .unwrap();
    assert_eq!(primary_stats.cleaned_cnt, 0);
    assert_eq!(primary_stats.retained_cnt, 1);
    assert_eq!(
      participant_status(&primary, TXN_PENDING, start_pending)
        .await
        .unwrap(),
      TxnStatus::Committed {
        commit_ts: commit_pending
      }
    );
    assert_eq!(
      participant_status(&primary, TXN_CONFIRMED, start_confirmed)
        .await
        .unwrap(),
      TxnStatus::Committed {
        commit_ts: commit_confirmed
      }
    );
    assert_eq!(
      participant_abort_with_gate(
        &primary,
        TXN_CONFIRMED,
        start_confirmed,
        KEY_CONFIRMED,
        &gates
      )
      .await,
      Err(KvErr::Conflict)
    );
    assert_eq!(
      participant_pending_shards(&primary, TXN_PENDING, start_pending)
        .await
        .unwrap(),
      Some(vec![SECONDARY_SHARD])
    );
    let secondary_stats = participant_cleanup_txns_with_gate(
      &secondary,
      TxnCleanupSafePoint {
        safe_ts: commit_confirmed,
        absorbed_seq: None,
        batch_limit: 0,
      },
      &gates,
    )
    .await
    .unwrap();
    assert_eq!(secondary_stats.cleaned_cnt, 0);
    assert_eq!(secondary_stats.retained_cnt, 1);
    assert!(matches!(
      participant_status(&secondary, TXN_PENDING, start_pending)
        .await
        .unwrap(),
      TxnStatus::Pending { .. }
    ));
    assert_eq!(
      participant_status(&secondary, TXN_CONFIRMED, start_confirmed)
        .await
        .unwrap(),
      TxnStatus::Committed {
        commit_ts: commit_confirmed
      }
    );
  }
  let primary = open_lsm(&dir, PRIMARY_SHARD, 2, obj.clone()).await;
  let secondary = open_lsm(&dir, SECONDARY_SHARD, 2, obj).await;
  assert_eq!(
    participant_status(&primary, TXN_PENDING, start_pending)
      .await
      .unwrap(),
    TxnStatus::Committed {
      commit_ts: commit_pending
    }
  );
  assert_eq!(
    participant_pending_shards(&primary, TXN_PENDING, start_pending)
      .await
      .unwrap(),
    Some(vec![SECONDARY_SHARD])
  );
  let clock2 = HlcClock::new(MockWallClock::new(50_000), 500).unwrap();
  participant_commit_with_gate(
    &secondary,
    &clock2,
    TXN_PENDING,
    start_pending,
    commit_pending,
    &gates,
  )
  .await
  .unwrap();
  assert_eq!(
    participant_status(&secondary, TXN_PENDING, start_pending)
      .await
      .unwrap(),
    TxnStatus::Committed {
      commit_ts: commit_pending
    }
  );
  assert_eq!(
    participant_confirm_shards_with_gate(
      &primary,
      TXN_PENDING,
      start_pending,
      &[SECONDARY_SHARD],
      &gates,
    )
    .await
    .unwrap(),
    ConfirmStatus::AllConfirmed
  );
  primary.flush_wal().await.unwrap();
  let absorbed = primary.durable_wal_seq();
  let reclaimed = participant_cleanup_txns_with_gate(
    &primary,
    TxnCleanupSafePoint {
      safe_ts: commit_pending,
      absorbed_seq: Some(absorbed),
      batch_limit: 0,
    },
    &gates,
  )
  .await
  .unwrap();
  assert_eq!(reclaimed.cleaned_cnt, 1);
  assert_eq!(reclaimed.retained_cnt, 1);
  assert!(reclaimed.persisted_safe_ts < start_confirmed);
  assert_eq!(
    participant_status(&primary, TXN_PENDING, start_pending)
      .await
      .unwrap(),
    TxnStatus::Unknown
  );
  assert_eq!(
    participant_status(&primary, TXN_CONFIRMED, start_confirmed)
      .await
      .unwrap(),
    TxnStatus::Committed {
      commit_ts: commit_confirmed
    }
  );
  assert_eq!(
    participant_pending_shards(&primary, TXN_CONFIRMED, start_confirmed)
      .await
      .unwrap(),
    Some(Vec::new())
  );
  assert_eq!(
    participant_pending_shards(&primary, TXN_PENDING, start_pending)
      .await
      .unwrap(),
    None
  );
  assert_eq!(
    primary
      .get(&encode_txn_track_key(start_pending, TXN_PENDING))
      .await
      .unwrap(),
    None
  );
  drop(primary);
  drop(secondary);
  fs::remove_dir_all(dir).unwrap();
}

#[hio::test]
async fn st1_11_store_2pc_confirms_and_cleans_up_respecting_local_reader() {
  let dir = next_dir("st1-11-store");
  let obj = MemObjStore::new();
  let shard0 = open_lsm(&dir, 0, 1, obj.clone()).await;
  let shard1 = open_lsm(&dir, 1, 1, obj).await;
  let clock = HlcClock::new(MockWallClock::new(60_000), 500).unwrap();
  let store = LsmKvStore::new(clock, vec![shard0, shard1], 1).unwrap();
  let k_a = b"acct:0".to_vec();
  let s_a = store.shard_for(&k_a).unwrap();
  let mut k_b = b"acct:1".to_vec();
  for i in 1..100 {
    let cand = format!("acct:{i}").into_bytes();
    if store.shard_for(&cand).unwrap() != s_a {
      k_b = cand;
      break;
    }
  }
  assert_ne!(
    store.shard_for(&k_a).unwrap(),
    store.shard_for(&k_b).unwrap()
  );
  let fences = [
    store.shard_fence(&k_a).unwrap(),
    store.shard_fence(&k_b).unwrap(),
  ];
  let pinned = store.begin(None).await.unwrap();
  let pinned_ts = pinned.start_ts();
  let mut tx = store.begin(None).await.unwrap();
  let tx_start = tx.start_ts();
  tx.put(k_a.clone(), b"100".to_vec()).unwrap();
  tx.put(k_b.clone(), b"200".to_vec()).unwrap();
  let res = tx.commit(&fences, None).await.unwrap();
  assert!(res.commit_ts > tx_start);
  let primary_hold = if k_a < k_b { &k_a } else { &k_b };
  let primary_idx = store.shard_for(primary_hold).unwrap();
  let primary = store.shard(primary_idx).unwrap();
  let secondary_sid = store.shard(1 - primary_idx).unwrap().shard_id();
  let track_li = track_record_li(primary).await;
  assert_eq!(track_li.len(), 1);
  let track = decode_txn_track(&primary.get(&track_li[0]).await.unwrap().unwrap()).unwrap();
  assert_eq!(track.start_ts, tx_start);
  assert_eq!(track.pending_shard_li, vec![secondary_sid]);
  assert_eq!(txn_record_li(store.shard(0).unwrap()).await.len(), 1);
  assert_eq!(txn_record_li(store.shard(1).unwrap()).await.len(), 1);
  let pinned_stats = store
    .cleanup_confirmed_txns(res.commit_ts, None)
    .await
    .unwrap();
  assert_eq!(pinned_stats.cleaned_cnt, 0);
  assert_eq!(txn_record_li(store.shard(0).unwrap()).await.len(), 1);
  assert_eq!(txn_record_li(store.shard(1).unwrap()).await.len(), 1);
  assert!(pinned_ts < res.commit_ts);
  drop(pinned);
  let stats = store
    .cleanup_confirmed_txns(res.commit_ts, None)
    .await
    .unwrap();
  assert_eq!(stats.cleaned_cnt, 2);
  assert_eq!(stats.retained_cnt, 0);
  assert!(!stats.has_more);
  assert!(txn_record_li(store.shard(0).unwrap()).await.is_empty());
  assert!(txn_record_li(store.shard(1).unwrap()).await.is_empty());
  assert!(track_record_li(primary).await.is_empty());
  assert_eq!(
    store.get(&k_a, None, None).await.unwrap(),
    Some(b"100".to_vec())
  );
  assert_eq!(
    store.get(&k_b, None, None).await.unwrap(),
    Some(b"200".to_vec())
  );
  drop(store);
  fs::remove_dir_all(dir).unwrap();
}
