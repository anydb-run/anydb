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
  KeyGateMgr, LsmKvStore, PrepareItem, PrepareReq, TxnStatus, participant_abort_with_gate,
  participant_prepare_with_gate, participant_status,
};
use anydb_mock_obj::MemObjStore;
use anydb_spi_kv::{KvErr, KvStore, KvTxn, WriteCond, WriteOp};
use anydb_spi_obj::{
  DeleteCond, ListPage, ListPageReq, ObjData, ObjErr, ObjKey, ObjMeta, ObjResult, ObjStore,
  ObjStreamStore, PutCond, RangeSpec, StreamGetReq, StreamPutInit, UnsupportedPinned,
};
use anydb_spi_type::Epoch;
use hio::buf::io_align;
use hio_cache::RegionCfg;
use hlc_clock::{HlcClock, WallClock};

#[derive(Clone)]
struct SharedWallClock(Rc<Cell<u64>>);

impl WallClock for SharedWallClock {
  fn now_ms(&self) -> u64 {
    self.0.get()
  }
}

#[derive(Default)]
struct FaultCtrl {
  fail_shard_wal: Option<u64>,
  fail_commit_shard: Option<u64>,
  pause_wal_prefix: Option<String>,
  paused: bool,
  release_waker: Option<Waker>,
}

#[derive(Clone)]
struct FaultObjStore {
  inner: MemObjStore,
  ctrl: Rc<RefCell<FaultCtrl>>,
}

impl FaultObjStore {
  fn new() -> Self {
    Self {
      inner: MemObjStore::new(),
      ctrl: Rc::new(RefCell::new(FaultCtrl::default())),
    }
  }

  fn set_fail_shard_wal(&self, shard: Option<u64>) {
    self.ctrl.borrow_mut().fail_shard_wal = shard;
  }
}

impl ObjStreamStore for FaultObjStore {
  type PinnedFile = UnsupportedPinned;

  async fn put_stream<F, Fut>(&self, init: StreamPutInit, next_chunk: F) -> ObjResult<ObjMeta>
  where
    F: FnMut() -> Fut,
    Fut: Future<Output = ObjResult<Option<Vec<u8>>>>,
  {
    self.inner.put_stream(init, next_chunk).await
  }

  async fn get_stream<F, Fut>(&self, req: StreamGetReq, on_chunk: F) -> ObjResult<u64>
  where
    F: FnMut(Vec<u8>) -> Fut,
    Fut: Future<Output = ObjResult<()>>,
  {
    self.inner.get_stream(req, on_chunk).await
  }
}

impl ObjStore for FaultObjStore {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    let raw = key.as_str();
    if let Some(fail_sid) = self.ctrl.borrow().fail_shard_wal
      && raw.starts_with(&format!("shard/{fail_sid}/wal/"))
    {
      return Err(ObjErr::Io(Box::new(io::Error::other(
        "injected shard wal err",
      ))));
    }
    if let Some(fail_sid) = self.ctrl.borrow().fail_commit_shard
      && raw.starts_with(&format!("shard/{fail_sid}/wal/"))
    {
      return Err(ObjErr::Io(Box::new(io::Error::other(
        "injected commit wal err",
      ))));
    }
    let prefix_opt = self.ctrl.borrow().pause_wal_prefix.clone();
    if let Some(prefix) = prefix_opt
      && raw.starts_with(&prefix)
    {
      self.ctrl.borrow_mut().paused = true;
      struct WaitRel(Rc<RefCell<FaultCtrl>>);
      impl Future for WaitRel {
        type Output = ();
        fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
          let mut st = self.0.borrow_mut();
          if !st.paused {
            Poll::Ready(())
          } else {
            st.release_waker = Some(cx.waker().clone());
            Poll::Pending
          }
        }
      }
      WaitRel(Rc::clone(&self.ctrl)).await;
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

  async fn delete(&self, key: &ObjKey, cond: DeleteCond) -> ObjResult<bool> {
    self.inner.delete(key, cond).await
  }

  async fn list_page(&self, req: &ListPageReq) -> ObjResult<ListPage> {
    self.inner.list_page(req).await
  }

  async fn fence_epoch(&self, scope: &str, epoch: Epoch) -> ObjResult<Epoch> {
    self.inner.fence_epoch(scope, epoch).await
  }
}

fn next_dir(tag: &str) -> PathBuf {
  let nonce = SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map_or(0, |d| d.as_nanos());
  let dir = env::temp_dir().join(format!("anydb-if101-{tag}-{}-{nonce}", process::id()));
  let _ = fs::remove_dir_all(&dir);
  let _ = fs::create_dir_all(&dir);
  dir
}

async fn open_lsm<O: ObjStore + ObjStreamStore + Clone + 'static>(
  dir: &Path,
  shard_id: u64,
  epoch: u64,
  obj: O,
) -> LsmEngine<O, hio::PlatDriver> {
  let driver = hio::try_current_driver().expect("active hio driver");
  let cache_dir = dir.join(format!("cache-s{shard_id}-e{epoch}"));
  let disk = open_region_cache(driver, RegionCfg::new(&cache_dir, 2, 4 * io_align() as u64))
    .await
    .unwrap();
  let cache = HybridCache::new(512 * 1024, disk);
  LsmEngine::open(LsmCfg::mvcc(shard_id, Epoch(epoch)), obj, cache)
    .await
    .unwrap()
}

#[hio::test]
async fn if101_local_2pc_primary_err_reconcile_100_rounds_anchors_primary_before_secondary() {
  let dir = next_dir("local-reconcile");
  let obj = FaultObjStore::new();
  let wall_ms = Rc::new(Cell::new(10_000_u64));
  let mut epoch = 1_u64;
  let mut eng0 = open_lsm(&dir, 0, epoch, obj.clone()).await;
  let mut eng1 = open_lsm(&dir, 1, epoch, obj.clone()).await;
  let mut store = LsmKvStore::new(
    HlcClock::new(SharedWallClock(Rc::clone(&wall_ms)), 500).unwrap(),
    vec![eng0.clone(), eng1.clone()],
    epoch,
  )
  .unwrap()
  .with_lock_ttl_ms(200)
  .unwrap();

  let mut k_s0 = Vec::new();
  let mut k_s1 = Vec::new();
  for i in 0..200_u32 {
    let k = format!("k-{i:03}").into_bytes();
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
  let (primary_k, secondary_k, p_shard) = if k_s0 < k_s1 {
    (k_s0, k_s1, 0_u64)
  } else {
    (k_s1, k_s0, 1_u64)
  };
  let mut f0 = store.shard_fence(&primary_k).unwrap();
  let mut f1 = store.shard_fence(&secondary_k).unwrap();

  for round in 0..100_u32 {
    let v = format!("round-{round:03}").into_bytes();
    let mut tx = store.begin(None).await.unwrap();
    tx.put(primary_k.clone(), v.clone()).unwrap();
    tx.put(secondary_k.clone(), v.clone()).unwrap();

    // Inject primary WAL failure on even rounds to trigger fail-closed `unregistered_uncertain`
    // (`lr2_41`), verify zero partial commits or lingering intents, then perform a higher-epoch
    // fenced reopen before continuing with the next round.
    if round % 2 == 0 {
      obj.set_fail_shard_wal(Some(p_shard));
      let commit_err = tx.commit(&[f0, f1], None).await.unwrap_err();
      assert!(
        matches!(commit_err, KvErr::Internal(ref msg) if msg.contains("injected shard wal err")),
        "round {round} unexpected commit error: {commit_err:?}"
      );
      obj.set_fail_shard_wal(None);
    } else {
      tx.commit(&[f0, f1], None).await.unwrap();
    }

    let p_val = store.get(&primary_k, None, None).await.unwrap();
    let s_val = store.get(&secondary_k, None, None).await.unwrap();
    assert_eq!(p_val, s_val, "round {round} torn state");
    assert_eq!(store.durable_intent_cnt().await.unwrap(), 0);

    if round % 2 == 0 {
      eng0.close().await.unwrap();
      eng1.close().await.unwrap();
      epoch += 1;
      wall_ms.set(wall_ms.get().saturating_add(1));
      eng0 = open_lsm(&dir, 0, epoch, obj.clone()).await;
      eng1 = open_lsm(&dir, 1, epoch, obj.clone()).await;
      store = LsmKvStore::new(
        HlcClock::new(SharedWallClock(Rc::clone(&wall_ms)), 500).unwrap(),
        vec![eng0.clone(), eng1.clone()],
        epoch,
      )
      .unwrap()
      .with_lock_ttl_ms(200)
      .unwrap();
      f0 = store.shard_fence(&primary_k).unwrap();
      f1 = store.shard_fence(&secondary_k).unwrap();
      assert_eq!(store.get(&primary_k, None, None).await.unwrap(), p_val);
      assert_eq!(store.get(&secondary_k, None, None).await.unwrap(), s_val);
      assert_eq!(store.durable_intent_cnt().await.unwrap(), 0);
    }
  }

  let _ = fs::remove_dir_all(&dir);
}

#[hio::test]
async fn if150_participant_prepare_computes_hlc_expire_from_ttl() {
  let dir = next_dir("hlc-ttl");
  let obj = MemObjStore::new();
  let wall_ms = Rc::new(Cell::new(50_000_u64));
  let clock = HlcClock::new(SharedWallClock(Rc::clone(&wall_ms)), 500).unwrap();
  let eng = open_lsm(&dir, 0, 1, obj).await;

  let gates = KeyGateMgr::new();
  let start_ts = clock.now().unwrap();
  let obs = participant_prepare_with_gate(
    &eng,
    &clock,
    PrepareReq {
      txn_id: 77,
      start_ts,
      primary_key: b"k1".to_vec(),
      is_primary: true,
      lock_ttl_ms: 5_000,
      item_li: vec![PrepareItem {
        key: b"k1".to_vec(),
        op: WriteOp::Put(b"v1".to_vec()),
        cond: WriteCond::None,
        txn_source: 0,
        conflict_ts: start_ts,
      }],
    },
    &gates,
  )
  .await
  .unwrap();
  assert_eq!(
    participant_status(&eng, 77, start_ts).await.unwrap(),
    TxnStatus::Pending {
      expire_ms: obs.physical_ms + 5_000,
      primary_key: b"k1".to_vec(),
    }
  );
  participant_abort_with_gate(&eng, 77, start_ts, b"k1", &gates)
    .await
    .unwrap();
  let _ = fs::remove_dir_all(&dir);
}
