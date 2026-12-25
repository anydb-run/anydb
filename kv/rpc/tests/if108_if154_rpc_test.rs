use core::{
  cell::{Cell, RefCell},
  future::Future,
  pin::Pin,
  task::{Context, Poll, Waker},
};
use std::{
  env, fs,
  path::{Path, PathBuf},
  process,
  rc::Rc,
  time::{SystemTime, UNIX_EPOCH},
};

use anydb_cache_hybrid::{HybridCache, open_region_cache};
use anydb_kv_rpc::{
  KV_WIRE_VERSION, KvLocalStore, KvRpcErr, KvTxnAbortReq, KvTxnLockReq, KvTxnPrepareItem,
  KvTxnPrepareReq, KvTxnUnlockPessReq, LOCK_MODE_EXCLUSIVE, LOCK_WAIT_BLOCK, LOCK_WAIT_NO_WAIT,
  ShardKvStore,
};
use anydb_kv_shard::{HotCfg, ShardLeaseClient, ShardMgr};
use anydb_mock_cluster::{MemConsensusCluster, MemConsensusDriver};
use anydb_mock_obj::MemObjStore;
use anydb_spi_cluster::{
  ConsensusDriver, ConsensusEvent, DriverResult, LeaseSpi, ProposalTicket, Slot,
};
use anydb_spi_kv::{WriteCond, WriteOp};
use anydb_spi_obj::{
  ListPage, ListPageReq, ObjData, ObjKey, ObjMeta, ObjResult, ObjStore, PutCond, RangeSpec,
};
use anydb_spi_type::{Epoch, NodeId, ShardId};
use hio::{PlatDriver, spawn_local};
use hio_cache::RegionCfg;
use hio_exec::yield_now;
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
  let dir = env::temp_dir().join(format!(
    "anydb-if108-154-{tag}-{}-{nonce}-{seq}",
    process::id()
  ));
  let _ = fs::remove_dir_all(&dir);
  let _ = fs::create_dir_all(&dir);
  dir
}

struct AutoPumpDriver {
  cluster: MemConsensusCluster,
  inner: MemConsensusDriver,
}

impl ConsensusDriver for AutoPumpDriver {
  async fn propose(&mut self, payload: &[u8]) -> DriverResult<ProposalTicket> {
    let ticket = self.inner.propose(payload).await?;
    self.cluster.pump();
    Ok(ticket)
  }

  fn drain_events(&mut self) -> Vec<ConsensusEvent> {
    self.cluster.pump();
    self.inner.drain_events()
  }

  fn committed_slot(&self) -> Option<Slot> {
    self.inner.committed_slot()
  }

  async fn compact_through(&mut self, through: Slot, state_byte: &[u8]) -> DriverResult<()> {
    self.inner.compact_through(through, state_byte).await
  }

  fn fence(&mut self) {
    self.inner.fence();
  }

  fn is_fenced(&self) -> bool {
    self.inner.is_fenced()
  }
}

#[derive(Default)]
struct WalPauseState {
  arm_wal_pause: bool,
  wal_paused: bool,
  entered_waker: Option<Waker>,
  release_waker: Option<Waker>,
}

#[derive(Clone)]
struct PausingObjStore {
  inner: MemObjStore,
  st: Rc<RefCell<WalPauseState>>,
}

impl PausingObjStore {
  fn new() -> Self {
    Self {
      inner: MemObjStore::new(),
      st: Rc::new(RefCell::new(WalPauseState::default())),
    }
  }

  fn arm_wal_pause(&self) {
    let mut s = self.st.borrow_mut();
    s.arm_wal_pause = true;
    s.wal_paused = false;
    s.entered_waker = None;
    s.release_waker = None;
  }

  async fn wait_wal_paused(&self) {
    struct WaitEntered(Rc<RefCell<WalPauseState>>);
    impl Future for WaitEntered {
      type Output = ();
      fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        let mut s = self.0.borrow_mut();
        if s.wal_paused {
          Poll::Ready(())
        } else {
          s.entered_waker = Some(cx.waker().clone());
          Poll::Pending
        }
      }
    }
    WaitEntered(Rc::clone(&self.st)).await;
  }

  fn release_wal_pause(&self) {
    let wk = {
      let mut s = self.st.borrow_mut();
      s.wal_paused = false;
      s.release_waker.take()
    };
    if let Some(w) = wk {
      w.wake();
    }
  }
}

impl ObjStore for PausingObjStore {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    if key.as_str().contains("/wal/") {
      let should_pause = {
        let mut s = self.st.borrow_mut();
        if s.arm_wal_pause {
          s.arm_wal_pause = false;
          s.wal_paused = true;
          true
        } else {
          false
        }
      };
      if should_pause {
        if let Some(w) = self.st.borrow_mut().entered_waker.take() {
          w.wake();
        }
        struct WaitRel(Rc<RefCell<WalPauseState>>);
        impl Future for WaitRel {
          type Output = ();
          fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
            let mut s = self.0.borrow_mut();
            if !s.wal_paused {
              Poll::Ready(())
            } else {
              s.release_waker = Some(cx.waker().clone());
              Poll::Pending
            }
          }
        }
        WaitRel(Rc::clone(&self.st)).await;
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

async fn make_shard_mgr<O: ObjStore + Clone>(
  dir: &Path,
  node_id: u64,
  obj: O,
  clock_ms: Rc<Cell<u64>>,
) -> Rc<ShardMgr<O, PlatDriver>> {
  let driver = hio::try_current_driver().expect("active hio driver");
  let cache_dir = dir.join(format!("cache-n{node_id}"));
  let disk = open_region_cache(driver, RegionCfg::new(&cache_dir, 2, 16 * 1024))
    .await
    .unwrap();
  let cache = HybridCache::new(512 * 1024, disk, obj.clone());
  Rc::new(
    ShardMgr::new(NodeId(node_id), 1_000_000, obj, cache, HotCfg::default())
      .unwrap()
      .with_clock_ms(clock_ms),
  )
}

#[hio::test]
async fn if108_key_gate_serializes_single_commit_prepare_and_lock_wakeup_100_rounds() {
  let dir = next_dir("if108-gate");
  let obj = PausingObjStore::new();
  let wall_ms = Rc::new(Cell::new(10_000_u64));
  let hlc = Rc::new(HlcClock::new(SharedWallClock(Rc::clone(&wall_ms)), 500).unwrap());
  let cluster = MemConsensusCluster::new(&[NodeId(1)]);
  let mgr = make_shard_mgr(&dir, 1, obj.clone(), Rc::clone(&wall_ms)).await;
  let mut lease_cli = ShardLeaseClient::new(
    Rc::clone(&mgr),
    AutoPumpDriver {
      cluster: cluster.clone(),
      inner: cluster.driver(NodeId(1)).unwrap(),
    },
  );
  let grant = lease_cli.acquire(ShardId(0)).await.unwrap();
  let store = ShardKvStore::with_clock(Rc::clone(&mgr), Rc::clone(&hlc), Rc::clone(&wall_ms));
  let k1 = b"gate:k1".to_vec();

  // 1. 100 rounds: txn_single_commit paused in SyncWal vs concurrent txn_lock(NoWait).
  for r in 0..100_u64 {
    let start_ts = hlc.now().unwrap();
    let commit_ts = hlc.now().unwrap();
    let s1 = store.clone();
    let k1_c = k1.clone();
    obj.arm_wal_pause();
    let f_write = spawn_local(async move {
      s1.txn_single_commit(
        ShardId(0),
        Some(grant.epoch),
        KvTxnPrepareReq {
          shard_id: 0,
          epoch: Some(grant.epoch.0),
          txn_id: 1000 + r * 2,
          start_ms: start_ts.physical_ms,
          start_log: start_ts.logical,
          primary_key: k1_c.clone(),
          is_primary: true,
          lock_ttl_ms: 5_000,
          item_li: vec![KvTxnPrepareItem::from_parts(
            k1_c,
            WriteOp::Put(format!("v-{r}").into_bytes()),
            WriteCond::None,
            0,
            start_ts,
          )],
        },
        commit_ts,
      )
      .await
    });
    obj.wait_wal_paused().await;

    let s2 = store.clone();
    let k2_c = k1.clone();
    let f_lock = spawn_local(async move {
      s2.txn_lock(
        ShardId(0),
        Some(grant.epoch),
        KvTxnLockReq {
          wire_ver: KV_WIRE_VERSION,
          shard_id: 0,
          epoch: Some(grant.epoch.0),
          txn_id: 1001 + r * 2,
          key_li: vec![k2_c.clone()],
          primary_key: k2_c,
          mode: LOCK_MODE_EXCLUSIVE,
          wait: LOCK_WAIT_NO_WAIT,
          lease_ttl_ms: 5_000,
        },
        None,
      )
      .await
    });
    for _ in 0..4 {
      yield_now().await;
    }
    assert_eq!(store.active_lock_cnt(), 0);
    obj.release_wal_pause();
    assert!(f_write.await.unwrap().is_ok());
    let lock_resp = f_lock.await.unwrap().unwrap();
    assert!(HlcTs::new(lock_resp.lock_ms, lock_resp.lock_log) > commit_ts);
    store
      .txn_unlock_pess(
        ShardId(0),
        Some(grant.epoch),
        KvTxnUnlockPessReq {
          wire_ver: KV_WIRE_VERSION,
          shard_id: 0,
          epoch: Some(grant.epoch.0),
          txn_id: 1001 + r * 2,
          key_li: vec![k1.clone()],
        },
      )
      .await
      .unwrap();
  }

  // 2. 100 rounds: txn_prepare paused in SyncWal vs txn_lock(NoWait).
  for r in 0..100_u64 {
    let txn_p = 5000 + r * 2;
    let start_ts = hlc.now().unwrap();
    let s1 = store.clone();
    let kp = format!("prep-gate:{r}").into_bytes();
    let kp_c = kp.clone();
    obj.arm_wal_pause();
    let f_prep = spawn_local(async move {
      s1.txn_prepare(
        ShardId(0),
        Some(grant.epoch),
        KvTxnPrepareReq {
          shard_id: 0,
          epoch: Some(grant.epoch.0),
          txn_id: txn_p,
          start_ms: start_ts.physical_ms,
          start_log: start_ts.logical,
          primary_key: kp_c.clone(),
          is_primary: true,
          lock_ttl_ms: 5_000,
          item_li: vec![KvTxnPrepareItem::from_parts(
            kp_c,
            WriteOp::Put(b"p".to_vec()),
            WriteCond::None,
            0,
            start_ts,
          )],
        },
      )
      .await
    });
    obj.wait_wal_paused().await;
    let s2 = store.clone();
    let kl_c = kp.clone();
    let f_lock = spawn_local(async move {
      s2.txn_lock(
        ShardId(0),
        Some(grant.epoch),
        KvTxnLockReq {
          wire_ver: KV_WIRE_VERSION,
          shard_id: 0,
          epoch: Some(grant.epoch.0),
          txn_id: txn_p + 1,
          key_li: vec![kl_c.clone()],
          primary_key: kl_c,
          mode: LOCK_MODE_EXCLUSIVE,
          wait: LOCK_WAIT_NO_WAIT,
          lease_ttl_ms: 5_000,
        },
        None,
      )
      .await
    });
    for _ in 0..4 {
      yield_now().await;
    }
    assert_eq!(store.active_lock_cnt(), 0);
    obj.release_wal_pause();
    assert!(f_prep.await.unwrap().is_ok());
    assert_eq!(f_lock.await.unwrap(), Err(KvRpcErr::KeyLocked));
    assert_eq!(store.active_lock_cnt(), 0);
    store
      .txn_abort(
        ShardId(0),
        Some(grant.epoch),
        KvTxnAbortReq {
          shard_id: 0,
          epoch: Some(grant.epoch.0),
          txn_id: txn_p,
          start_ms: start_ts.physical_ms,
          start_log: start_ts.logical,
          primary_key: kp,
        },
      )
      .await
      .unwrap();
  }

  // 3. 100 rounds: blocked LockWaitFut wakeup race with intent preparation.
  for r in 0..100_u64 {
    let kw = format!("wake-race:{r}").into_bytes();
    store
      .txn_lock(
        ShardId(0),
        Some(grant.epoch),
        KvTxnLockReq {
          wire_ver: KV_WIRE_VERSION,
          shard_id: 0,
          epoch: Some(grant.epoch.0),
          txn_id: 9000 + r * 3,
          key_li: vec![kw.clone()],
          primary_key: kw.clone(),
          mode: LOCK_MODE_EXCLUSIVE,
          wait: LOCK_WAIT_NO_WAIT,
          lease_ttl_ms: 5_000,
        },
        None,
      )
      .await
      .unwrap();
    let sw = store.clone();
    let kw_c = kw.clone();
    let waiter = spawn_local(async move {
      sw.txn_lock(
        ShardId(0),
        Some(grant.epoch),
        KvTxnLockReq {
          wire_ver: KV_WIRE_VERSION,
          shard_id: 0,
          epoch: Some(grant.epoch.0),
          txn_id: 9001 + r * 3,
          key_li: vec![kw_c.clone()],
          primary_key: kw_c,
          mode: LOCK_MODE_EXCLUSIVE,
          wait: LOCK_WAIT_BLOCK,
          lease_ttl_ms: 5_000,
        },
        None,
      )
      .await
    });
    for _ in 0..3 {
      yield_now().await;
    }
    assert_eq!(store.active_waiter_cnt(), 1);
    store
      .txn_unlock_pess(
        ShardId(0),
        Some(grant.epoch),
        KvTxnUnlockPessReq {
          wire_ver: KV_WIRE_VERSION,
          shard_id: 0,
          epoch: Some(grant.epoch.0),
          txn_id: 9000 + r * 3,
          key_li: vec![kw.clone()],
        },
      )
      .await
      .unwrap();
    let s_ts = hlc.now().unwrap();
    store
      .txn_prepare(
        ShardId(0),
        Some(grant.epoch),
        KvTxnPrepareReq {
          shard_id: 0,
          epoch: Some(grant.epoch.0),
          txn_id: 9002 + r * 3,
          start_ms: s_ts.physical_ms,
          start_log: s_ts.logical,
          primary_key: kw.clone(),
          is_primary: true,
          lock_ttl_ms: 5_000,
          item_li: vec![KvTxnPrepareItem::from_parts(
            kw.clone(),
            WriteOp::Put(b"race".to_vec()),
            WriteCond::None,
            0,
            s_ts,
          )],
        },
      )
      .await
      .unwrap();
    assert_eq!(waiter.await.unwrap(), Err(KvRpcErr::KeyLocked));
    assert_eq!(store.active_lock_cnt(), 0);
    assert_eq!(store.active_waiter_cnt(), 0);
    store
      .txn_abort(
        ShardId(0),
        Some(grant.epoch),
        KvTxnAbortReq {
          shard_id: 0,
          epoch: Some(grant.epoch.0),
          txn_id: 9002 + r * 3,
          start_ms: s_ts.physical_ms,
          start_log: s_ts.logical,
          primary_key: kw,
        },
      )
      .await
      .unwrap();
  }

  let _ = fs::remove_dir_all(&dir);
}

#[hio::test]
async fn if154_10000_active_locks_o_k_writes_and_locks_with_exact_expiry() {
  let dir = next_dir("if154-perf");
  let obj = MemObjStore::new();
  let wall_ms = Rc::new(Cell::new(10_000_u64));
  let hlc = Rc::new(HlcClock::new(SharedWallClock(Rc::clone(&wall_ms)), 500).unwrap());
  let cluster = MemConsensusCluster::new(&[NodeId(1)]);
  let mgr = make_shard_mgr(&dir, 1, obj, Rc::clone(&wall_ms)).await;
  let mut lease_cli = ShardLeaseClient::new(
    Rc::clone(&mgr),
    AutoPumpDriver {
      cluster: cluster.clone(),
      inner: cluster.driver(NodeId(1)).unwrap(),
    },
  );
  let grant = lease_cli.acquire(ShardId(0)).await.unwrap();
  let store = ShardKvStore::with_clock(Rc::clone(&mgr), Rc::clone(&hlc), Rc::clone(&wall_ms));

  let mut seed_keys = Vec::with_capacity(10_000);
  for i in 0..10_000_u32 {
    seed_keys.push(format!("bg-lock-{i:05}").into_bytes());
  }
  store
    .txn_lock(
      ShardId(0),
      Some(grant.epoch),
      KvTxnLockReq {
        wire_ver: KV_WIRE_VERSION,
        shard_id: 0,
        epoch: Some(grant.epoch.0),
        txn_id: 42,
        key_li: seed_keys,
        primary_key: b"bg-lock-00000".to_vec(),
        mode: LOCK_MODE_EXCLUSIVE,
        wait: LOCK_WAIT_NO_WAIT,
        lease_ttl_ms: 500,
      },
      None,
    )
    .await
    .unwrap();
  assert_eq!(store.active_lock_cnt(), 10_000);

  let probes_before = store.lock_probe_cnt();
  for i in 0..1_000_u32 {
    let k = format!("hot-{i:04}").into_bytes();
    let s_ts = hlc.now().unwrap();
    let c_ts = hlc.now().unwrap();
    store
      .txn_single_commit(
        ShardId(0),
        Some(grant.epoch),
        KvTxnPrepareReq {
          shard_id: 0,
          epoch: Some(grant.epoch.0),
          txn_id: 100 + u64::from(i),
          start_ms: s_ts.physical_ms,
          start_log: s_ts.logical,
          primary_key: k.clone(),
          is_primary: true,
          lock_ttl_ms: 5_000,
          item_li: vec![KvTxnPrepareItem::from_parts(
            k.clone(),
            WriteOp::Put(b"v".to_vec()),
            WriteCond::None,
            0,
            s_ts,
          )],
        },
        c_ts,
      )
      .await
      .unwrap();

    store
      .txn_lock(
        ShardId(0),
        Some(grant.epoch),
        KvTxnLockReq {
          wire_ver: KV_WIRE_VERSION,
          shard_id: 0,
          epoch: Some(grant.epoch.0),
          txn_id: 2000 + u64::from(i),
          key_li: vec![k.clone()],
          primary_key: k.clone(),
          mode: LOCK_MODE_EXCLUSIVE,
          wait: LOCK_WAIT_NO_WAIT,
          lease_ttl_ms: 5_000,
        },
        None,
      )
      .await
      .unwrap();

    store
      .txn_unlock_pess(
        ShardId(0),
        Some(grant.epoch),
        KvTxnUnlockPessReq {
          wire_ver: KV_WIRE_VERSION,
          shard_id: 0,
          epoch: Some(grant.epoch.0),
          txn_id: 2000 + u64::from(i),
          key_li: vec![k],
        },
      )
      .await
      .unwrap();
  }
  let probe_delta = store.lock_probe_cnt() - probes_before;
  assert!(
    probe_delta < 10_000,
    "expected O(K) probes for 1000 write+lock+unlock ops, got {probe_delta}"
  );

  wall_ms.set(wall_ms.get() + 500);
  store.purge_stale_locks();
  assert_eq!(store.active_lock_cnt(), 0);
  assert_eq!(store.active_waiter_cnt(), 0);

  let _ = fs::remove_dir_all(&dir);
}
