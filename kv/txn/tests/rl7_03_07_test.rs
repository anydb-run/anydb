//! Regression tests for RL7_03 bounded range-intent scans and RL7_07 single-shard key-gate convergence.

use core::cell::Cell;
use std::{
  env, fs,
  path::PathBuf,
  process,
  rc::Rc,
  time::{SystemTime, UNIX_EPOCH},
};

use anydb_cache_hybrid::{HybridCache, open_region_cache};
use anydb_kv_lsm::{LsmCfg, LsmEngine};
use anydb_kv_txn::{
  IntentOp, IntentReadAction, IntentRecord, LsmKvStore, PessAcquireCtx, PessLockClock, PessLockMgr,
  PessTryAcquire, PrepareItem, PrepareReq, check_intent_for_read, encode_intent_key,
  encode_intent_record, find_blocking_intent_in_window, participant_commit, participant_prepare,
  participant_prepare_with_gate, scan_intents_page,
};
use anydb_mock_obj::MemObjStore;
use anydb_spi_kv::{KeyRange, KvErr, KvStore, KvTxn, LockMode, LockWaitPolicy, WriteCond, WriteOp};
use anydb_spi_type::{Epoch, ShardId};
use hio::spawn_local;
use hio_cache::RegionCfg;
use hlc_clock::{HlcClock, HlcTs, WallClock};

#[derive(Clone)]
struct SharedWallClock(Rc<Cell<u64>>);

impl WallClock for SharedWallClock {
  fn now_ms(&self) -> u64 {
    self.0.get()
  }
}

thread_local! {
  static TMP_SEQ: Cell<u64> = const { Cell::new(0) };
}

fn next_dir(tag: &str) -> PathBuf {
  let seq = TMP_SEQ.with(|c| {
    let n = c.get() + 1;
    c.set(n);
    n
  });
  let nonce = SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map_or(0, |d| d.as_nanos());
  let dir = env::temp_dir().join(format!("anydb-rl7-{tag}-{}-{nonce}-{seq}", process::id()));
  let _ = fs::remove_dir_all(&dir);
  let _ = fs::create_dir_all(&dir);
  dir
}

async fn open_store(
  tag: &str,
  shard_cnt: usize,
  now_ms: Rc<Cell<u64>>,
) -> (
  PathBuf,
  LsmKvStore<MemObjStore, SharedWallClock, hio::PlatDriver>,
) {
  let dir = next_dir(tag);
  let driver = hio::try_current_driver().expect("active hio driver");
  let obj = MemObjStore::new();
  let disk = open_region_cache(driver, RegionCfg::new(&dir, 2, 16 * 1024))
    .await
    .unwrap();
  let cache = HybridCache::new(512 * 1024, disk, obj.clone());
  let mut shards = Vec::with_capacity(shard_cnt);
  for sid in 0..shard_cnt {
    let cfg = LsmCfg::new(sid as u64 + 1, Epoch::new(1));
    shards.push(
      LsmEngine::open_with_cache(cfg, obj.clone(), cache.clone())
        .await
        .unwrap(),
    );
  }
  let clock = HlcClock::new(SharedWallClock(now_ms), 5_000).unwrap();
  (dir, LsmKvStore::new(clock, shards, 1).unwrap())
}

#[hio::test]
async fn rl7_03_lsm_kv_store_scan_ignores_tail_locks_and_bounds_intent_pages() {
  let now_ms = Rc::new(Cell::new(1_000));
  let (dir, store) = open_store("scan-tail", 1, Rc::clone(&now_ms)).await;
  let shard = store.shard(0).unwrap();
  let fence = store.shard_fence(b"a").unwrap();

  // Commit head and tail user rows inside one shard.
  let mut init_txn = store.begin(None).await.unwrap();
  for i in 1..=5_u8 {
    init_txn
      .put(
        format!("a_{i:02}").into_bytes(),
        format!("va_{i:02}").into_bytes(),
      )
      .unwrap();
    init_txn
      .put(
        format!("z_{i:02}").into_bytes(),
        format!("vz_{i:02}").into_bytes(),
      )
      .unwrap();
  }
  let commit_res = init_txn.commit(&[fence], None).await.unwrap();

  // Plant 10_000 active uncommitted intents (`start_ts <= read_ts`) past the head rows
  // with long TTL so any touch by `scan` would return `KvErr::KeyLocked`.
  let active_start = commit_res.commit_ts;
  let mut tail_ops = Vec::with_capacity(10_000);
  for idx in 0..10_000_usize {
    let key = format!("m_{idx:05}").into_bytes();
    let rec = IntentRecord {
      txn_id: 90_000 + idx as u64,
      start_ts: active_start,
      primary_key: key.clone(),
      op: IntentOp::Put(b"locked".to_vec()),
      txn_source: 0,
      expire_ms: now_ms.get() + 60_000,
    };
    tail_ops.push(anydb_kv_format::WalOp::put(
      encode_intent_key(&key),
      encode_intent_record(&rec).unwrap(),
    ));
  }
  shard
    .write_batch(tail_ops, Some(anydb_kv_lsm::DurabilityMode::SyncWal))
    .await
    .unwrap();

  // Forward limit=2 returns [a_01, a_02] without touching the 10_000 middle/tail intents.
  let read_ts = HlcTs::new(active_start.physical_ms + 1, 0);
  let fwd = store
    .scan(
      &KeyRange {
        start: b"a".to_vec(),
        end: b"z_99".to_vec(),
        reverse: false,
        limit: 2,
      },
      Some(read_ts),
      None,
    )
    .await
    .unwrap();
  assert_eq!(
    fwd.iter().map(|p| p.key.clone()).collect::<Vec<_>>(),
    vec![b"a_01".to_vec(), b"a_02".to_vec()]
  );

  // Reverse limit=2 returns [z_05, z_04] without touching the 10_000 m_* intents or head locks.
  let rev = store
    .scan(
      &KeyRange {
        start: b"a".to_vec(),
        end: b"z_99".to_vec(),
        reverse: true,
        limit: 2,
      },
      Some(read_ts),
      None,
    )
    .await
    .unwrap();
  assert_eq!(
    rev.iter().map(|p| p.key.clone()).collect::<Vec<_>>(),
    vec![b"z_05".to_vec(), b"z_04".to_vec()]
  );

  // Verify bounded pagination helper fetches only O(limit) intents instead of all 10_000.
  let (page1, has_more) = scan_intents_page(shard, b"a", b"z_99", false, 1)
    .await
    .unwrap();
  assert_eq!(page1.len(), 1);
  assert!(has_more);
  let first_lock = find_blocking_intent_in_window(shard, b"m_00000", b"z_99", read_ts, false, 1)
    .await
    .unwrap()
    .unwrap();
  assert_eq!(first_lock.0, b"m_00000");

  // First-write intent with NO committed MVCC version at `a_00` must block forward limit=1.
  let head_rec = IntentRecord {
    txn_id: 77_777,
    start_ts: active_start,
    primary_key: b"a_00".to_vec(),
    op: IntentOp::Put(b"first-write".to_vec()),
    txn_source: 0,
    expire_ms: now_ms.get() + 60_000,
  };
  shard
    .put(
      encode_intent_key(b"a_00"),
      encode_intent_record(&head_rec).unwrap(),
    )
    .await
    .unwrap();
  let blocked_err = store
    .scan(
      &KeyRange {
        start: b"a".to_vec(),
        end: b"z_99".to_vec(),
        reverse: false,
        limit: 1,
      },
      Some(read_ts),
      None,
    )
    .await
    .unwrap_err();
  assert_eq!(blocked_err, KvErr::KeyLocked);

  drop(store);
  let _ = fs::remove_dir_all(&dir);
}

#[hio::test]
async fn rl7_07_isolated_key_gates_do_not_block_independent_stores_on_same_shard_id() {
  let now_ms = Rc::new(Cell::new(1_000));
  let (dir_a, store_a) = open_store("gate-iso-a", 1, Rc::clone(&now_ms)).await;
  let (dir_b, store_b) = open_store("gate-iso-b", 1, Rc::clone(&now_ms)).await;

  let shard_id = store_a.shard(0).unwrap().shard_id();
  assert_eq!(shard_id, store_b.shard(0).unwrap().shard_id());

  // Hold exclusive key gate on `store_a` for `shared_key`.
  let _guard_a = store_a
    .key_gates()
    .acquire_key_gate_li(shard_id, &[b"shared_key".to_vec()])
    .await;

  // `store_b` on the exact same thread and shard_id must acquire its own gate & commit without blocking.
  let fence_b = store_b.shard_fence(b"shared_key").unwrap();
  let mut txn_b = store_b.begin(None).await.unwrap();
  txn_b
    .put(b"shared_key".to_vec(), b"val_b".to_vec())
    .unwrap();
  txn_b.commit(&[fence_b], None).await.unwrap();
  assert_eq!(
    store_b.get(b"shared_key", None, None).await.unwrap(),
    Some(b"val_b".to_vec())
  );

  drop(_guard_a);
  drop(store_a);
  drop(store_b);
  let _ = fs::remove_dir_all(&dir_a);
  let _ = fs::remove_dir_all(&dir_b);
}

#[hio::test]
async fn sf12_compact_intent_omits_primary_key_and_resolves_via_txn_record() {
  let now_ms = Rc::new(Cell::new(1_000));
  let (dir, store) = open_store("sf12-compact", 1, Rc::clone(&now_ms)).await;
  let shard = store.shard(0).unwrap().clone();
  let clock = Rc::new(HlcClock::new(SharedWallClock(Rc::clone(&now_ms)), 5_000).unwrap());

  let start_ts = clock.now().unwrap();
  let primary_key = b"primary_route_key_0123456789abcdef".to_vec();
  participant_prepare(
    &shard,
    &clock,
    PrepareReq {
      txn_id: 901,
      start_ts,
      primary_key: primary_key.clone(),
      is_primary: false,
      lock_ttl_ms: 5_000,
      item_li: vec![
        PrepareItem {
          key: b"sec_k1".to_vec(),
          op: WriteOp::Put(b"v1".to_vec()),
          cond: WriteCond::None,
          txn_source: 0,
          conflict_ts: start_ts,
        },
        PrepareItem {
          key: b"sec_k2".to_vec(),
          op: WriteOp::Put(b"v2".to_vec()),
          cond: WriteCond::None,
          txn_source: 0,
          conflict_ts: start_ts,
        },
      ],
    },
  )
  .await
  .unwrap();

  // Stored intent value must be compact (40B fixed header + 2B val, zero duplicated primary_key).
  let raw_intent = shard
    .get(&encode_intent_key(b"sec_k1"))
    .await
    .unwrap()
    .unwrap();
  assert_eq!(raw_intent.len(), 40 + 2);

  // `check_intent_for_read` and `scan_intents_page` still recover the full `primary_key` from `TxnRecord`.
  let read_ts = clock.now().unwrap();
  let IntentReadAction::Resolve(resolved) = check_intent_for_read(&shard, b"sec_k1", read_ts)
    .await
    .unwrap()
  else {
    panic!("expected Resolve intent");
  };
  assert_eq!(resolved.primary_key, primary_key);
  let (page, has_more) = scan_intents_page(&shard, b"sec_k", b"sec_z", false, 8)
    .await
    .unwrap();
  assert!(!has_more);
  assert_eq!(page.len(), 2);
  assert_eq!(page[0].1.primary_key, primary_key);
  assert_eq!(page[1].1.primary_key, primary_key);

  let commit_ts = clock.now().unwrap();
  participant_commit(&shard, &clock, 901, start_ts, commit_ts)
    .await
    .unwrap();
  assert_eq!(
    store.get(b"sec_k1", Some(commit_ts), None).await.unwrap(),
    Some(b"v1".to_vec())
  );
  assert_eq!(
    store.get(b"sec_k2", Some(commit_ts), None).await.unwrap(),
    Some(b"v2".to_vec())
  );

  drop(store);
  let _ = fs::remove_dir_all(&dir);
}

#[hio::test]
async fn rl7_07_single_shard_fast_path_serializes_with_key_gate_and_purges_expired_locks() {
  let now_ms = Rc::new(Cell::new(1_000));
  let (dir, store) = open_store("key-gate", 1, Rc::clone(&now_ms)).await;
  let shard = store.shard(0).unwrap().clone();
  let fence = store.shard_fence(b"a").unwrap();
  let clock = Rc::new(HlcClock::new(SharedWallClock(Rc::clone(&now_ms)), 5_000).unwrap());

  // Case 1: Concurrent LsmKvTxn::commit vs PrepareReq::single_commit on the same key with same start_ts.
  // With key_gate convergence, at most ONE transaction can win First-Committer-Wins!
  for round in 0..10_u64 {
    now_ms.set(now_ms.get() + 10);
    let key = format!("race_sc_{round}").into_bytes();
    let start_ts = clock.now().unwrap();
    let mut t1 = store.begin(None).await.unwrap();
    t1.put(key.clone(), b"from_lsm_txn".to_vec()).unwrap();

    let commit_ts2 = HlcTs::new(start_ts.physical_ms + 1, start_ts.logical + 1);
    let shard2 = shard.clone();
    let clock2 = Rc::clone(&clock);
    let gate2 = store.key_gates().clone();
    let key2 = key.clone();
    let f1 = spawn_local(async move { t1.commit(&[fence], None).await });
    let f2 = spawn_local(async move {
      PrepareReq::single_commit_with_gate(
        &shard2,
        &clock2,
        start_ts,
        commit_ts2,
        vec![PrepareItem {
          key: key2,
          op: WriteOp::Put(b"from_prepare_single".to_vec()),
          cond: WriteCond::None,
          txn_source: 0,
          conflict_ts: start_ts,
        }],
        &gate2,
      )
      .await
    });

    let r1 = f1.await.unwrap();
    let r2 = f2.await.unwrap();
    let ok_cnt = usize::from(r1.is_ok()) + usize::from(r2.is_ok());
    assert_eq!(
      ok_cnt, 1,
      "round {round}: both single-shard writers cannot commit at same start_ts: r1={r1:?}, r2={r2:?}"
    );
    let err = r1.err().or_else(|| r2.err()).unwrap();
    assert!(
      matches!(err, KvErr::Conflict | KvErr::KeyLocked),
      "expected Conflict/KeyLocked, got {err:?}"
    );
  }

  // Case 2: Concurrent LsmKvTxn::commit vs participant_prepare on the same key with same start_ts.
  for round in 0..10_u64 {
    now_ms.set(now_ms.get() + 10);
    let key = format!("race_prep_{round}").into_bytes();
    let start_ts = clock.now().unwrap();
    let mut t1 = store.begin(None).await.unwrap();
    t1.put(key.clone(), b"from_lsm_txn".to_vec()).unwrap();

    let shard2 = shard.clone();
    let clock2 = Rc::clone(&clock);
    let gate2 = store.key_gates().clone();
    let key2 = key.clone();
    let f1 = spawn_local(async move { t1.commit(&[fence], None).await });
    let f2 = spawn_local(async move {
      participant_prepare_with_gate(
        &shard2,
        &clock2,
        PrepareReq {
          txn_id: 50_000 + round,
          start_ts,
          primary_key: key2.clone(),
          is_primary: true,
          lock_ttl_ms: 5_000,
          item_li: vec![PrepareItem {
            key: key2,
            op: WriteOp::Put(b"from_2pc".to_vec()),
            cond: WriteCond::None,
            txn_source: 0,
            conflict_ts: start_ts,
          }],
        },
        &gate2,
      )
      .await
    });

    let r1 = f1.await.unwrap();
    let r2 = f2.await.unwrap();
    let ok_cnt = usize::from(r1.is_ok()) + usize::from(r2.is_ok());
    assert_eq!(
      ok_cnt, 1,
      "round {round}: LsmKvTxn and participant_prepare violated SI exclusivity: r1={r1:?}, r2={r2:?}"
    );
    let err = r1.err().or_else(|| r2.err()).unwrap();
    assert!(
      matches!(err, KvErr::Conflict | KvErr::KeyLocked),
      "expected Conflict/KeyLocked, got {err:?}"
    );
  }

  // Case 3: try_reserve_exclusive_sorted purges expired TTL locks on ShardId(0).
  let lock_clk = Rc::new(Cell::new(1_000_u64));
  let lock_mgr = PessLockMgr::with_clock(PessLockClock::Custom(Rc::clone(&lock_clk)));
  let ttl_ctx = PessAcquireCtx {
    shard: ShardId(0),
    epoch: None,
    txn_id: 1,
    key: b"ttl_key",
    primary: b"ttl_key",
    mode: LockMode::Exclusive,
    wait: LockWaitPolicy::NoWait,
    lease_ttl_ms: Some(50),
  };
  assert!(matches!(
    lock_mgr.try_acquire_key(&ttl_ctx, None, None),
    PessTryAcquire::Granted(None)
  ));
  assert_eq!(
    lock_mgr.try_reserve_exclusive_sorted(2, &[b"ttl_key".to_vec()], b"ttl_key"),
    Err(KvErr::KeyLocked)
  );

  // Advance clock past TTL (50ms) and verify try_reserve_exclusive_sorted purges and succeeds.
  lock_clk.set(1_100);
  lock_mgr
    .try_reserve_exclusive_sorted(2, &[b"ttl_key".to_vec()], b"ttl_key")
    .unwrap();
  assert_eq!(lock_mgr.active_lock_cnt(), 1);

  drop(store);
  let _ = fs::remove_dir_all(&dir);
}

#[hio::test]
async fn rl7_07_isolated_key_gates_do_not_block_independent_stores_on_same_shard_id() {
  let now_ms = Rc::new(Cell::new(1_000));
  let (dir_a, store_a) = open_store("gate-iso-a", 1, Rc::clone(&now_ms)).await;
  let (dir_b, store_b) = open_store("gate-iso-b", 1, Rc::clone(&now_ms)).await;

  let shard_id = store_a.shard(0).unwrap().shard_id();
  assert_eq!(shard_id, store_b.shard(0).unwrap().shard_id());

  // Hold exclusive key gate on `store_a` for `shared_key`.
  let _guard_a = store_a
    .key_gates()
    .acquire_key_gate_li(shard_id, &[b"shared_key".to_vec()])
    .await;

  // `store_b` on the exact same thread and shard_id must acquire its own gate & commit without blocking.
  let fence_b = store_b.shard_fence(b"shared_key").unwrap();
  let mut txn_b = store_b.begin(None).await.unwrap();
  txn_b
    .put(b"shared_key".to_vec(), b"val_b".to_vec())
    .unwrap();
  txn_b.commit(&[fence_b], None).await.unwrap();
  assert_eq!(
    store_b.get(b"shared_key", None, None).await.unwrap(),
    Some(b"val_b".to_vec())
  );

  drop(_guard_a);
  drop(store_a);
  drop(store_b);
  let _ = fs::remove_dir_all(&dir_a);
  let _ = fs::remove_dir_all(&dir_b);
}

#[hio::test]
async fn sf12_compact_intent_omits_primary_key_and_resolves_via_txn_record() {
  let now_ms = Rc::new(Cell::new(1_000));
  let (dir, store) = open_store("sf12-compact", 1, Rc::clone(&now_ms)).await;
  let shard = store.shard(0).unwrap().clone();
  let clock = Rc::new(HlcClock::new(SharedWallClock(Rc::clone(&now_ms)), 5_000).unwrap());

  let start_ts = clock.now().unwrap();
  let primary_key = b"primary_route_key_0123456789abcdef".to_vec();
  participant_prepare(
    &shard,
    &clock,
    PrepareReq {
      txn_id: 901,
      start_ts,
      primary_key: primary_key.clone(),
      is_primary: false,
      lock_ttl_ms: 5_000,
      item_li: vec![
        PrepareItem {
          key: b"sec_k1".to_vec(),
          op: WriteOp::Put(b"v1".to_vec()),
          cond: WriteCond::None,
          txn_source: 0,
          conflict_ts: start_ts,
        },
        PrepareItem {
          key: b"sec_k2".to_vec(),
          op: WriteOp::Put(b"v2".to_vec()),
          cond: WriteCond::None,
          txn_source: 0,
          conflict_ts: start_ts,
        },
      ],
    },
  )
  .await
  .unwrap();

  // Stored intent value must be compact (40B fixed header + 2B val, zero duplicated primary_key).
  let raw_intent = shard
    .get(&encode_intent_key(b"sec_k1"))
    .await
    .unwrap()
    .unwrap();
  assert_eq!(raw_intent.len(), 40 + 2);

  // `check_intent_for_read` and `scan_intents_page` still recover the full `primary_key` from `TxnRecord`.
  let read_ts = clock.now().unwrap();
  let IntentReadAction::Resolve(resolved) = check_intent_for_read(&shard, b"sec_k1", read_ts)
    .await
    .unwrap()
  else {
    panic!("expected Resolve intent");
  };
  assert_eq!(resolved.primary_key, primary_key);
  let (page, has_more) = scan_intents_page(&shard, b"sec_k", b"sec_z", false, 8)
    .await
    .unwrap();
  assert!(!has_more);
  assert_eq!(page.len(), 2);
  assert_eq!(page[0].1.primary_key, primary_key);
  assert_eq!(page[1].1.primary_key, primary_key);

  let commit_ts = clock.now().unwrap();
  participant_commit(&shard, &clock, 901, start_ts, commit_ts)
    .await
    .unwrap();
  assert_eq!(
    store.get(b"sec_k1", Some(commit_ts), None).await.unwrap(),
    Some(b"v1".to_vec())
  );
  assert_eq!(
    store.get(b"sec_k2", Some(commit_ts), None).await.unwrap(),
    Some(b"v2".to_vec())
  );

  drop(store);
  let _ = fs::remove_dir_all(&dir);
}
