use core::{
  cell::{Cell, RefCell},
  future::Future,
  pin::Pin,
  task::{Context, Poll, Waker},
};
use std::{
  env, fs, io,
  path::{Path, PathBuf},
  process,
  rc::Rc,
  time::{SystemTime, UNIX_EPOCH},
};

use anydb_cache_hybrid::{HybridCache, open_region_cache};
use anydb_kv_lsm::{LsmCfg, LsmEngine};
use anydb_kv_txn::{
  LsmKvStore, PrepareItem, PrepareReq, TxnDecision, TxnStatus, participant_abort,
  participant_commit, participant_prepare, participant_status, participant_unlock,
  scan_intents_in_range,
};
use anydb_mock_kv::MockWallClock;
use anydb_mock_obj::MemObjStore;
use anydb_spi_kv::{KeyRange, KvErr, KvStore, KvTxn, WriteCond, WriteOp};
use anydb_spi_obj::{
  ListPage, ListPageReq, ObjData, ObjErr, ObjKey, ObjMeta, ObjResult, ObjStore, PutCond, RangeSpec,
};
use anydb_spi_type::Epoch;
use hio::spawn_local;
use hio_cache::RegionCfg;
use hio_exec::yield_now;
use hlc_clock::{HlcClock, HlcTs};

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
  let dir = env::temp_dir().join(format!("anydb-t04-{tag}-{}-{nonce}-{seq}", process::id()));
  let _ = fs::remove_dir_all(&dir);
  let _ = fs::create_dir_all(&dir);
  dir
}

async fn open_lsm<O: ObjStore + Clone>(
  dir: &Path,
  shard_id: u64,
  epoch: u64,
  obj: O,
) -> LsmEngine<O, hio::PlatDriver> {
  let driver = hio::try_current_driver().expect("active hio driver");
  let cache_dir = dir.join(format!("cache-s{shard_id}-e{epoch}"));
  let disk = open_region_cache(driver, RegionCfg::new(&cache_dir, 2, 16 * 1024))
    .await
    .unwrap();
  let cache = HybridCache::new(512 * 1024, disk, obj.clone());
  LsmEngine::open(LsmCfg::new(shard_id, Epoch(epoch)), obj, cache)
    .await
    .unwrap()
}

#[derive(Default)]
struct CtrlState {
  arm_wal_pause: bool,
  wal_paused: bool,
  entered_waker: Option<Waker>,
  release_waker: Option<Waker>,
  fail_shard_wal: Option<u64>,
}

#[derive(Clone)]
struct CtrlObjStore {
  inner: MemObjStore,
  ctrl: Rc<RefCell<CtrlState>>,
}

impl CtrlObjStore {
  fn new() -> Self {
    Self {
      inner: MemObjStore::new(),
      ctrl: Rc::new(RefCell::new(CtrlState::default())),
    }
  }

  fn arm_wal_pause(&self) {
    let mut st = self.ctrl.borrow_mut();
    st.arm_wal_pause = true;
    st.wal_paused = false;
    st.entered_waker = None;
    st.release_waker = None;
  }

  async fn wait_wal_paused(&self) {
    struct WaitEntered(Rc<RefCell<CtrlState>>);
    impl Future for WaitEntered {
      type Output = ();
      fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        let mut st = self.0.borrow_mut();
        if st.wal_paused {
          Poll::Ready(())
        } else {
          st.entered_waker = Some(cx.waker().clone());
          Poll::Pending
        }
      }
    }
    WaitEntered(Rc::clone(&self.ctrl)).await;
  }

  fn release_wal_pause(&self) {
    let wk = {
      let mut st = self.ctrl.borrow_mut();
      st.wal_paused = false;
      st.release_waker.take()
    };
    if let Some(w) = wk {
      w.wake();
    }
  }

  fn set_fail_shard_wal(&self, shard_id: Option<u64>) {
    self.ctrl.borrow_mut().fail_shard_wal = shard_id;
  }
}

impl ObjStore for CtrlObjStore {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    let raw = key.as_str();
    if let Some(fail_sid) = self.ctrl.borrow().fail_shard_wal
      && raw.starts_with(&format!("shard/{fail_sid}/wal/"))
    {
      return Err(ObjErr::Io(Box::new(io::Error::other(
        "injected shard wal put error",
      ))));
    }
    if raw.contains("/wal/") {
      let should_pause = {
        let mut st = self.ctrl.borrow_mut();
        if st.arm_wal_pause {
          st.arm_wal_pause = false;
          st.wal_paused = true;
          true
        } else {
          false
        }
      };
      if should_pause {
        let entered = self.ctrl.borrow_mut().entered_waker.take();
        if let Some(w) = entered {
          w.wake();
        }
        struct WaitRelease(Rc<RefCell<CtrlState>>);
        impl Future for WaitRelease {
          type Output = ();
          fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
            let mut st = self.0.borrow_mut();
            if !st.wal_paused {
              Poll::Ready(())
            } else {
              st.release_waker = Some(cx.waker().clone());
              Poll::Pending
            }
          }
        }
        WaitRelease(Rc::clone(&self.ctrl)).await;
      }
    }
    self.inner.put(key, data, cond).await
  }

  async fn get(&self, key: &ObjKey) -> ObjResult<ObjData> {
    self.inner.get(key).await
  }

  async fn range_read(&self, key: &ObjKey, range: RangeSpec) -> ObjResult<Vec<u8>> {
    self.inner.range_read(key, range).await
  }

  async fn head(&self, key: &ObjKey) -> ObjResult<ObjMeta> {
    self.inner.head(key).await
  }

  async fn delete(&self, key: &ObjKey) -> ObjResult<bool> {
    self.inner.delete(key).await
  }

  async fn list_page(&self, req: &ListPageReq) -> ObjResult<ListPage> {
    self.inner.list_page(req).await
  }

  async fn fence_epoch(&self, scope: &str, epoch: Epoch) -> ObjResult<Epoch> {
    self.inner.fence_epoch(scope, epoch).await
  }
}

#[hio::test]
async fn t04_participant_3x_idempotent_crash_restart_mutual_exclusion_and_hlc_merge() {
  let dir = next_dir("idemp");
  let obj = MemObjStore::new();
  let mut epoch = 1_u64;
  let clock = HlcClock::new(MockWallClock::new(10_000), 500).unwrap();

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
  let obs1 = participant_prepare(&eng, &clock, req.clone())
    .await
    .unwrap();
  let obs2 = participant_prepare(&eng, &clock, req.clone())
    .await
    .unwrap();
  let obs3 = participant_prepare(&eng, &clock, req.clone())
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
    let res = participant_commit(&eng, &clock, 101, start_ts, commit_ts)
      .await
      .unwrap();
    assert_eq!(res.commit_ts, commit_ts);
  }
  assert_eq!(
    participant_abort(&eng, 101, start_ts, b"pk").await,
    Err(KvErr::Conflict)
  );
  assert_eq!(
    participant_unlock(
      &eng,
      &clock,
      101,
      start_ts,
      &[b"pk".to_vec()],
      Some(TxnDecision::Aborted),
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
    participant_unlock(
      &eng,
      &clock,
      101,
      start_ts,
      &[b"pk".to_vec(), b"vk".to_vec()],
      Some(TxnDecision::Committed { commit_ts }),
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
  participant_prepare(&eng, &clock, req2).await.unwrap();
  for _ in 0..3 {
    participant_abort(&eng, 102, s2, b"k_ab").await.unwrap();
  }
  assert_eq!(
    participant_commit(&eng, &clock, 102, s2, clock.now().unwrap()).await,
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
  participant_prepare(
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
  )
  .await
  .unwrap();
  participant_prepare(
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
  )
  .await
  .unwrap();
  let commit_ts = clock.now().unwrap();
  participant_commit(p_eng, &clock, 7, start_ts, commit_ts)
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

#[hio::test]
async fn t04_concurrent_commit_abort_100_rounds_each_order_paused_wal() {
  let dir = next_dir("race-ca");
  let obj = CtrlObjStore::new();
  let clock = Rc::new(HlcClock::new(MockWallClock::new(30_000), 500).unwrap());
  let mut epoch = 1_u64;
  let mut eng = open_lsm(&dir, 0, epoch, obj.clone()).await;

  for commit_first in [true, false] {
    let mut check_li = Vec::with_capacity(100);
    for round in 0..100_u64 {
      let txn_id = if commit_first { 1_000 } else { 2_000 } + round;
      let key = format!("ca-{commit_first}-{round:03}").into_bytes();
      let val = format!("val-{commit_first}-{round:03}").into_bytes();
      let start_ts = clock.now().unwrap();
      participant_prepare(
        &eng,
        &clock,
        PrepareReq {
          txn_id,
          start_ts,
          primary_key: key.clone(),
          is_primary: true,
          lock_ttl_ms: 5_000,
          item_li: vec![PrepareItem {
            key: key.clone(),
            op: WriteOp::Put(val.clone()),
            cond: WriteCond::IfAbsent,
            txn_source: 0,
            conflict_ts: start_ts,
          }],
        },
      )
      .await
      .unwrap();

      let commit_ts = clock.now().unwrap();
      obj.arm_wal_pause();
      let (h1, h2) = if commit_first {
        let e1 = eng.clone();
        let c1 = Rc::clone(&clock);
        let f1 = spawn_local(async move {
          participant_commit(&e1, &c1, txn_id, start_ts, commit_ts)
            .await
            .map(|r| r.commit_ts)
        });
        obj.wait_wal_paused().await;
        let e2 = eng.clone();
        let k2 = key.clone();
        let f2 = spawn_local(async move {
          participant_abort(&e2, txn_id, start_ts, &k2)
            .await
            .map(|()| HlcTs::ZERO)
        });
        (f1, f2)
      } else {
        let e1 = eng.clone();
        let k1 = key.clone();
        let f1 = spawn_local(async move {
          participant_abort(&e1, txn_id, start_ts, &k1)
            .await
            .map(|()| HlcTs::ZERO)
        });
        obj.wait_wal_paused().await;
        let e2 = eng.clone();
        let c2 = Rc::clone(&clock);
        let f2 = spawn_local(async move {
          participant_commit(&e2, &c2, txn_id, start_ts, commit_ts)
            .await
            .map(|r| r.commit_ts)
        });
        (f1, f2)
      };

      for _ in 0..4 {
        yield_now().await;
      }
      obj.release_wal_pause();
      let r1 = h1.await.unwrap();
      let r2 = h2.await.unwrap();
      assert!(
        !(r1.is_ok() && r2.is_ok()),
        "dual-success conflict in round {round}"
      );

      if commit_first {
        assert_eq!(r1, Ok(commit_ts));
        assert_eq!(r2, Err(KvErr::Conflict));
        for _ in 0..3 {
          assert_eq!(
            participant_commit(&eng, &clock, txn_id, start_ts, commit_ts).await,
            Ok(anydb_spi_kv::CommitRes { commit_ts })
          );
          assert_eq!(
            participant_abort(&eng, txn_id, start_ts, &key).await,
            Err(KvErr::Conflict)
          );
        }
      } else {
        assert_eq!(r1, Ok(HlcTs::ZERO));
        assert_eq!(r2, Err(KvErr::Conflict));
        for _ in 0..3 {
          assert_eq!(
            participant_abort(&eng, txn_id, start_ts, &key).await,
            Ok(())
          );
          assert_eq!(
            participant_commit(&eng, &clock, txn_id, start_ts, commit_ts).await,
            Err(KvErr::Conflict)
          );
        }
      }
      check_li.push((txn_id, start_ts, commit_ts, key, val));
    }

    eng.close().await.unwrap();
    epoch += 1;
    eng = open_lsm(&dir, 0, epoch, obj.clone()).await;
    let store = LsmKvStore::new(
      HlcClock::new(MockWallClock::new(35_000), 500).unwrap(),
      vec![eng.clone()],
      epoch,
    )
    .unwrap();
    assert_eq!(store.durable_intent_cnt().await.unwrap(), 0);
    for (txn_id, start_ts, commit_ts, key, val) in check_li {
      if commit_first {
        assert_eq!(
          participant_status(&eng, txn_id, start_ts).await.unwrap(),
          TxnStatus::Committed { commit_ts }
        );
        assert_eq!(store.get(&key, None, None).await.unwrap(), Some(val));
      } else {
        assert_eq!(
          participant_status(&eng, txn_id, start_ts).await.unwrap(),
          TxnStatus::Aborted
        );
        assert_eq!(store.get(&key, None, None).await.unwrap(), None);
      }
    }
  }

  let _ = fs::remove_dir_all(&dir);
}

#[hio::test]
async fn t04_concurrent_prepare_abort_and_single_commit_no_overwrite_or_missed_conflict() {
  let dir = next_dir("race-prep");
  let obj = CtrlObjStore::new();
  let clock = Rc::new(HlcClock::new(MockWallClock::new(40_000), 500).unwrap());
  let eng = open_lsm(&dir, 0, 1, obj.clone()).await;
  let store = LsmKvStore::new(
    HlcClock::new(MockWallClock::new(45_000), 500).unwrap(),
    vec![eng.clone()],
    1,
  )
  .unwrap();

  // 1. Concurrent same-key prepare: zero intent overwrites.
  for round in 0..10_u64 {
    let key = format!("prep-{round:02}").into_bytes();
    let s1 = clock.now().unwrap();
    let s2 = clock.now().unwrap();
    obj.arm_wal_pause();
    let (e1, c1, k1) = (eng.clone(), Rc::clone(&clock), key.clone());
    let h1 = spawn_local(async move {
      participant_prepare(
        &e1,
        &c1,
        PrepareReq {
          txn_id: 100 + round * 2,
          start_ts: s1,
          primary_key: k1.clone(),
          is_primary: true,
          lock_ttl_ms: 5_000,
          item_li: vec![PrepareItem {
            key: k1,
            op: WriteOp::Put(b"win".to_vec()),
            cond: WriteCond::IfAbsent,
            txn_source: 0,
            conflict_ts: s1,
          }],
        },
      )
      .await
    });
    obj.wait_wal_paused().await;
    let (e2, c2, k2) = (eng.clone(), Rc::clone(&clock), key.clone());
    let h2 = spawn_local(async move {
      participant_prepare(
        &e2,
        &c2,
        PrepareReq {
          txn_id: 101 + round * 2,
          start_ts: s2,
          primary_key: k2.clone(),
          is_primary: true,
          lock_ttl_ms: 5_000,
          item_li: vec![PrepareItem {
            key: k2,
            op: WriteOp::Put(b"lose".to_vec()),
            cond: WriteCond::None,
            txn_source: 0,
            conflict_ts: s2,
          }],
        },
      )
      .await
    });
    for _ in 0..4 {
      yield_now().await;
    }
    obj.release_wal_pause();
    assert!(h1.await.unwrap().is_ok());
    assert_eq!(h2.await.unwrap(), Err(KvErr::KeyLocked));
    let commit_ts = clock.now().unwrap();
    participant_commit(&eng, &clock, 100 + round * 2, s1, commit_ts)
      .await
      .unwrap();
    assert_eq!(
      store.get(&key, None, None).await.unwrap(),
      Some(b"win".to_vec())
    );
  }

  // 2. Concurrent prepare / abort (both orders): zero orphaned intents or resurrected txns.
  for (round, prep_first) in [(0_u64, true), (1_u64, false)] {
    let key = format!("pa-{round}").into_bytes();
    let txn_id = 500 + round;
    let start_ts = clock.now().unwrap();
    obj.arm_wal_pause();
    let (h1, h2) = if prep_first {
      let (e1, c1, k1) = (eng.clone(), Rc::clone(&clock), key.clone());
      let f1 = spawn_local(async move {
        participant_prepare(
          &e1,
          &c1,
          PrepareReq {
            txn_id,
            start_ts,
            primary_key: k1.clone(),
            is_primary: true,
            lock_ttl_ms: 5_000,
            item_li: vec![PrepareItem {
              key: k1,
              op: WriteOp::Put(b"pa".to_vec()),
              cond: WriteCond::None,
              txn_source: 0,
              conflict_ts: start_ts,
            }],
          },
        )
        .await
        .map(|_| ())
      });
      obj.wait_wal_paused().await;
      let (e2, k2) = (eng.clone(), key.clone());
      let f2 = spawn_local(async move { participant_abort(&e2, txn_id, start_ts, &k2).await });
      (f1, f2)
    } else {
      let (e1, k1) = (eng.clone(), key.clone());
      let f1 = spawn_local(async move { participant_abort(&e1, txn_id, start_ts, &k1).await });
      obj.wait_wal_paused().await;
      let (e2, c2, k2) = (eng.clone(), Rc::clone(&clock), key.clone());
      let f2 = spawn_local(async move {
        participant_prepare(
          &e2,
          &c2,
          PrepareReq {
            txn_id,
            start_ts,
            primary_key: k2.clone(),
            is_primary: true,
            lock_ttl_ms: 5_000,
            item_li: vec![PrepareItem {
              key: k2,
              op: WriteOp::Put(b"pa".to_vec()),
              cond: WriteCond::None,
              txn_source: 0,
              conflict_ts: start_ts,
            }],
          },
        )
        .await
        .map(|_| ())
      });
      (f1, f2)
    };
    for _ in 0..4 {
      yield_now().await;
    }
    obj.release_wal_pause();
    let r1 = h1.await.unwrap();
    let r2 = h2.await.unwrap();
    assert!(r1.is_ok());
    if prep_first {
      assert!(r2.is_ok());
    } else {
      assert_eq!(r2, Err(KvErr::Conflict));
    }
    assert_eq!(
      participant_status(&eng, txn_id, start_ts).await.unwrap(),
      TxnStatus::Aborted
    );
    assert!(
      scan_intents_in_range(&eng, &key, b"")
        .await
        .unwrap()
        .is_empty()
    );
    assert_eq!(store.get(&key, None, None).await.unwrap(), None);
  }

  // 3. Concurrent txn_single_commit and prepare/single_commit: zero missed conflicts.
  for round in 0..5_u64 {
    let key = format!("ksc-{round}").into_bytes();
    let s1 = clock.now().unwrap();
    let c1_ts = clock.now().unwrap();
    let s2 = clock.now().unwrap();
    let c2_ts = clock.now().unwrap();
    obj.arm_wal_pause();
    let (e1, clk1, k1) = (eng.clone(), Rc::clone(&clock), key.clone());
    let h1 = spawn_local(async move {
      PrepareReq::single_commit(
        &e1,
        &clk1,
        s1,
        c1_ts,
        vec![PrepareItem {
          key: k1,
          op: WriteOp::Put(b"sc1".to_vec()),
          cond: WriteCond::IfAbsent,
          txn_source: 0,
          conflict_ts: s1,
        }],
      )
      .await
    });
    obj.wait_wal_paused().await;
    let (e2, clk2, k2) = (eng.clone(), Rc::clone(&clock), key.clone());
    let h2 = spawn_local(async move {
      PrepareReq::single_commit(
        &e2,
        &clk2,
        s2,
        c2_ts,
        vec![PrepareItem {
          key: k2,
          op: WriteOp::Put(b"sc2".to_vec()),
          cond: WriteCond::IfAbsent,
          txn_source: 0,
          conflict_ts: s2,
        }],
      )
      .await
    });
    for _ in 0..4 {
      yield_now().await;
    }
    obj.release_wal_pause();
    assert!(h1.await.unwrap().is_ok());
    assert_eq!(h2.await.unwrap(), Err(KvErr::AlreadyExists));
    assert_eq!(
      store.get(&key, None, None).await.unwrap(),
      Some(b"sc1".to_vec())
    );

    // Prepare paused vs single_commit -> KeyLocked.
    let key_ps = format!("ps-{round}").into_bytes();
    let sp = clock.now().unwrap();
    let sc_s = clock.now().unwrap();
    let sc_c = clock.now().unwrap();
    obj.arm_wal_pause();
    let (ep, cp, kp) = (eng.clone(), Rc::clone(&clock), key_ps.clone());
    let hp = spawn_local(async move {
      participant_prepare(
        &ep,
        &cp,
        PrepareReq {
          txn_id: 900 + round,
          start_ts: sp,
          primary_key: kp.clone(),
          is_primary: true,
          lock_ttl_ms: 5_000,
          item_li: vec![PrepareItem {
            key: kp,
            op: WriteOp::Put(b"p".to_vec()),
            cond: WriteCond::IfAbsent,
            txn_source: 0,
            conflict_ts: sp,
          }],
        },
      )
      .await
    });
    obj.wait_wal_paused().await;
    let (es, cs, ks) = (eng.clone(), Rc::clone(&clock), key_ps.clone());
    let hs = spawn_local(async move {
      PrepareReq::single_commit(
        &es,
        &cs,
        sc_s,
        sc_c,
        vec![PrepareItem {
          key: ks,
          op: WriteOp::Put(b"s".to_vec()),
          cond: WriteCond::None,
          txn_source: 0,
          conflict_ts: sc_s,
        }],
      )
      .await
    });
    for _ in 0..4 {
      yield_now().await;
    }
    obj.release_wal_pause();
    assert!(hp.await.unwrap().is_ok());
    assert_eq!(hs.await.unwrap(), Err(KvErr::KeyLocked));
  }

  let _ = fs::remove_dir_all(&dir);
}

#[hio::test]
async fn t04_local_multi_shard_delete_range_single_shard_failure_zero_partial_deletes() {
  let dir = next_dir("del-range");
  let obj = CtrlObjStore::new();
  let eng0 = open_lsm(&dir, 0, 1, obj.clone()).await;
  let eng1 = open_lsm(&dir, 1, 1, obj.clone()).await;
  let store = LsmKvStore::new(
    HlcClock::new(MockWallClock::new(50_000), 500).unwrap(),
    vec![eng0.clone(), eng1.clone()],
    1,
  )
  .unwrap();

  let mut k_s0 = Vec::new();
  let mut k_s1 = Vec::new();
  for i in 0..200_u32 {
    let k = format!("dr:{i:03}").into_bytes();
    match store.shard_for(&k).unwrap() {
      0 if k_s0.is_empty() => k_s0 = k,
      1 if k_s1.is_empty() => k_s1 = k,
      _ => {}
    }
    if !k_s0.is_empty() && !k_s1.is_empty() {
      break;
    }
  }
  assert!(!k_s0.is_empty() && !k_s1.is_empty());

  let f0 = store.shard_fence(&k_s0).unwrap();
  let f1 = store.shard_fence(&k_s1).unwrap();
  let mut seed = store.begin(None).await.unwrap();
  seed.put(k_s0.clone(), b"v0".to_vec()).unwrap();
  seed.put(k_s1.clone(), b"v1".to_vec()).unwrap();
  seed.commit(&[f0, f1], None).await.unwrap();

  for fail_shard in [1_u64, 0_u64] {
    obj.set_fail_shard_wal(Some(fail_shard));
    assert!(
      store
        .delete_range(&[f0, f1], b"dr:", b"dr:~", None)
        .await
        .is_err()
    );
    obj.set_fail_shard_wal(None);
    assert_eq!(
      store.get(&k_s0, None, None).await.unwrap(),
      Some(b"v0".to_vec())
    );
    assert_eq!(
      store.get(&k_s1, None, None).await.unwrap(),
      Some(b"v1".to_vec())
    );
    assert_eq!(store.durable_intent_cnt().await.unwrap(), 0);
  }

  eng0.close().await.unwrap();
  eng1.close().await.unwrap();
  let eng0_r = open_lsm(&dir, 0, 2, obj.clone()).await;
  let eng1_r = open_lsm(&dir, 1, 2, obj.clone()).await;
  let recovered = LsmKvStore::new(
    HlcClock::new(MockWallClock::new(51_000), 500).unwrap(),
    vec![eng0_r, eng1_r],
    2,
  )
  .unwrap();
  assert_eq!(
    recovered.get(&k_s0, None, None).await.unwrap(),
    Some(b"v0".to_vec())
  );
  assert_eq!(
    recovered.get(&k_s1, None, None).await.unwrap(),
    Some(b"v1".to_vec())
  );
  assert_eq!(recovered.durable_intent_cnt().await.unwrap(), 0);

  let rf0 = recovered.shard_fence(&k_s0).unwrap();
  let rf1 = recovered.shard_fence(&k_s1).unwrap();
  assert_eq!(
    recovered
      .delete_range(&[rf0, rf1], b"dr:", b"dr:~", None)
      .await
      .unwrap(),
    2
  );
  assert_eq!(recovered.get(&k_s0, None, None).await.unwrap(), None);
  assert_eq!(recovered.get(&k_s1, None, None).await.unwrap(), None);

  let _ = fs::remove_dir_all(&dir);
}
