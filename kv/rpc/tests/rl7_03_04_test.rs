//! Regression tests for RL7_03 bounded ShardKvStore::txn_scan and RL7_04 pessimistic lock epoch & clock rollback.

use core::cell::Cell;
use std::{env, fs, path::PathBuf, process, rc::Rc, time::Duration};

use anydb_cache_hybrid::{HybridCache, open_region_cache};
use anydb_kv_format::WalOp;
use anydb_kv_lsm::DurabilityMode;
use anydb_kv_rpc::{
  KV_WIRE_VERSION, KvLocalStore, KvRpcErr, KvTxnLockReq, KvTxnPrepareItem, KvTxnPrepareReq,
  KvTxnScanReq, LOCK_MODE_EXCLUSIVE, LOCK_WAIT_NO_WAIT, ShardKvStore, TXN_SCAN_LOCKED, TXN_SCAN_OK,
};
use anydb_kv_shard::{HotCfg, ShardLeaseClient, ShardMgr};
use anydb_kv_txn::{IntentOp, IntentRecord, encode_intent_key, encode_intent_record};
use anydb_mock_cluster::{MemConsensusCluster, MemConsensusDriver};
use anydb_mock_obj::MemObjStore;
use anydb_spi_cluster::{
  ConsensusDriver, ConsensusEvent, DriverResult, LeaseSpi, ProposalTicket, Slot,
};
use anydb_spi_type::{Epoch, NodeId, ShardId};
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
  let dir = env::temp_dir().join(format!("anydb-rl7-rpc-{tag}-{}-{seq}", process::id()));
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
    let t = self.inner.propose(payload).await?;
    self.cluster.pump();
    Ok(t)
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

struct TestEnv {
  dir: PathBuf,
  mgr: Rc<ShardMgr<MemObjStore, hio::PlatDriver>>,
  store: ShardKvStore<MemObjStore, hio::PlatDriver, SharedWallClock>,
  lease_cli: ShardLeaseClient<
    MemObjStore,
    hio::PlatDriver,
    HybridCache<MemObjStore, hio::PlatDriver>,
    AutoPumpDriver,
  >,
  hlc: Rc<HlcClock<SharedWallClock>>,
  epoch: Epoch,
}

async fn setup_shard_store(tag: &str, now_ms: Rc<Cell<u64>>, shard: ShardId) -> TestEnv {
  let dir = next_dir(tag);
  let driver = hio::try_current_driver().expect("active hio driver");
  let obj = MemObjStore::new();
  let disk = open_region_cache(driver, RegionCfg::new(&dir, 2, 16 * 1024))
    .await
    .unwrap();
  let cache = HybridCache::new(512 * 1024, disk, obj.clone());
  let mgr = Rc::new(
    ShardMgr::new(NodeId(1), 1_000, obj, cache, HotCfg::default())
      .unwrap()
      .with_clock_ms(Rc::clone(&now_ms)),
  );
  let cluster = MemConsensusCluster::new(&[NodeId(1)]);
  let drv = AutoPumpDriver {
    inner: cluster.driver(NodeId(1)).unwrap(),
    cluster,
  };
  let mut lease_cli =
    ShardLeaseClient::new(Rc::clone(&mgr), drv).with_quorum_timeout(Duration::from_millis(500));
  let grant = lease_cli.acquire(shard).await.unwrap();
  let hlc = Rc::new(HlcClock::new(SharedWallClock(Rc::clone(&now_ms)), 5_000).unwrap());
  let store = ShardKvStore::with_clock(Rc::clone(&mgr), Rc::clone(&hlc), now_ms);
  TestEnv {
    dir,
    mgr,
    store,
    lease_cli,
    hlc,
    epoch: grant.epoch,
  }
}

#[hio::test]
async fn rl7_03_shard_txn_scan_isolates_tail_locks_and_checks_first_write_intents() {
  let now_ms = Rc::new(Cell::new(1_000));
  let shard = ShardId(73);
  let env = setup_shard_store("scan", Rc::clone(&now_ms), shard).await;

  let start_ts = env.hlc.now().unwrap();
  let commit_ts = env.hlc.now().unwrap();
  let mut item_li = Vec::new();
  for i in 1..=5_u8 {
    item_li.push(KvTxnPrepareItem {
      key: format!("a_{i:02}").into_bytes(),
      op_kind: 1,
      val: format!("va_{i:02}").into_bytes(),
      cond_kind: 0,
      cond_ms: 0,
      cond_log: 0,
      txn_source: 0,
      conflict_ms: start_ts.physical_ms,
      conflict_log: start_ts.logical,
    });
    item_li.push(KvTxnPrepareItem {
      key: format!("z_{i:02}").into_bytes(),
      op_kind: 1,
      val: format!("vz_{i:02}").into_bytes(),
      cond_kind: 0,
      cond_ms: 0,
      cond_log: 0,
      txn_source: 0,
      conflict_ms: start_ts.physical_ms,
      conflict_log: start_ts.logical,
    });
  }
  env
    .store
    .txn_single_commit(
      shard,
      Some(env.epoch),
      KvTxnPrepareReq {
        shard_id: shard.0,
        epoch: Some(env.epoch.0),
        txn_id: 1,
        start_ms: start_ts.physical_ms,
        start_log: start_ts.logical,
        primary_key: b"a_01".to_vec(),
        is_primary: true,
        lock_ttl_ms: 5_000,
        item_li,
      },
      commit_ts,
    )
    .await
    .unwrap();

  // Plant active intent at `z_tail` and `a_head` (plus 10_000 `m_*` intents in the middle).
  let eng = env.mgr.engine(shard, now_ms.get()).unwrap();
  let mut ops = Vec::with_capacity(10_001);
  for idx in 0..10_000_usize {
    let k = format!("m_{idx:05}").into_bytes();
    let rec = IntentRecord {
      txn_id: 50_000 + idx as u64,
      start_ts,
      primary_key: k.clone(),
      op: IntentOp::Put(b"mid".to_vec()),
      txn_source: 0,
      expire_ms: now_ms.get() + 60_000,
    };
    ops.push(WalOp::put(
      encode_intent_key(&k),
      encode_intent_record(&rec).unwrap(),
    ));
  }
  let tail_rec = IntentRecord {
    txn_id: 80_001,
    start_ts,
    primary_key: b"z_tail".to_vec(),
    op: IntentOp::Put(b"tail".to_vec()),
    txn_source: 0,
    expire_ms: now_ms.get() + 60_000,
  };
  ops.push(WalOp::put(
    encode_intent_key(b"z_tail"),
    encode_intent_record(&tail_rec).unwrap(),
  ));
  eng
    .write_batch(ops, Some(DurabilityMode::SyncWal))
    .await
    .unwrap();

  let read_ts = env.hlc.now().unwrap();
  // 1. Forward limit=2 ignores `m_*` and `z_tail` intents and returns TXN_SCAN_OK with [a_01, a_02].
  let fwd_resp = env
    .store
    .txn_scan(
      shard,
      Some(env.epoch),
      KvTxnScanReq {
        wire_ver: KV_WIRE_VERSION,
        shard_id: shard.0,
        epoch: Some(env.epoch.0),
        start: b"a".to_vec(),
        end: b"z_zz".to_vec(),
        reverse: false,
        limit: 2,
        read_ms: read_ts.physical_ms,
        read_log: read_ts.logical,
      },
    )
    .await
    .unwrap();
  assert_eq!(fwd_resp.state, TXN_SCAN_OK);
  assert_eq!(
    fwd_resp
      .item_li
      .iter()
      .map(|i| i.key.clone())
      .collect::<Vec<_>>(),
    vec![b"a_01".to_vec(), b"a_02".to_vec()]
  );

  // 2. Plant `a_head` active intent and verify reverse limit=2 over `[a, z_06)` ignores `a_head` & `m_*`.
  let head_rec = IntentRecord {
    txn_id: 80_002,
    start_ts,
    primary_key: b"a_head".to_vec(),
    op: IntentOp::Put(b"head".to_vec()),
    txn_source: 0,
    expire_ms: now_ms.get() + 60_000,
  };
  eng
    .put(
      encode_intent_key(b"a_head"),
      encode_intent_record(&head_rec).unwrap(),
    )
    .await
    .unwrap();
  let rev_resp = env
    .store
    .txn_scan(
      shard,
      Some(env.epoch),
      KvTxnScanReq {
        wire_ver: KV_WIRE_VERSION,
        shard_id: shard.0,
        epoch: Some(env.epoch.0),
        start: b"a".to_vec(),
        end: b"z_06".to_vec(),
        reverse: true,
        limit: 2,
        read_ms: read_ts.physical_ms,
        read_log: read_ts.logical,
      },
    )
    .await
    .unwrap();
  assert_eq!(rev_resp.state, TXN_SCAN_OK);
  assert_eq!(
    rev_resp
      .item_li
      .iter()
      .map(|i| i.key.clone())
      .collect::<Vec<_>>(),
    vec![b"z_05".to_vec(), b"z_04".to_vec()]
  );

  // 3. First-write intent at `a_00` (no MVCC committed row yet) blocks forward limit=1 scan with `lock_key = a_00`.
  let first_write_rec = IntentRecord {
    txn_id: 80_003,
    start_ts,
    primary_key: b"a_00".to_vec(),
    op: IntentOp::Put(b"new".to_vec()),
    txn_source: 0,
    expire_ms: now_ms.get() + 60_000,
  };
  eng
    .put(
      encode_intent_key(b"a_00"),
      encode_intent_record(&first_write_rec).unwrap(),
    )
    .await
    .unwrap();
  let locked_resp = env
    .store
    .txn_scan(
      shard,
      Some(env.epoch),
      KvTxnScanReq {
        wire_ver: KV_WIRE_VERSION,
        shard_id: shard.0,
        epoch: Some(env.epoch.0),
        start: b"a".to_vec(),
        end: b"z_06".to_vec(),
        reverse: false,
        limit: 1,
        read_ms: read_ts.physical_ms,
        read_log: read_ts.logical,
      },
    )
    .await
    .unwrap();
  assert_eq!(locked_resp.state, TXN_SCAN_LOCKED);
  assert_eq!(locked_resp.lock_key, b"a_00".to_vec());

  let _ = fs::remove_dir_all(&env.dir);
}

#[hio::test]
async fn rl7_04_pess_lock_rolls_back_on_clock_failure_and_evicts_on_epoch_bump() {
  let now_ms = Rc::new(Cell::new(1_000));
  let shard = ShardId(74);
  let mut env = setup_shard_store("lock-rollback", Rc::clone(&now_ms), shard).await;

  // 1. Lease bump evicts old-epoch pessimistic locks via purge_stale_locks.
  env
    .store
    .txn_lock(
      shard,
      Some(env.epoch),
      KvTxnLockReq {
        wire_ver: KV_WIRE_VERSION,
        shard_id: shard.0,
        epoch: Some(env.epoch.0),
        txn_id: 100,
        key_li: vec![b"k_epoch".to_vec()],
        primary_key: b"k_epoch".to_vec(),
        mode: LOCK_MODE_EXCLUSIVE,
        wait: LOCK_WAIT_NO_WAIT,
        lease_ttl_ms: 60_000,
      },
      None,
    )
    .await
    .unwrap();
  assert_eq!(env.store.active_lock_cnt(), 1);

  now_ms.set(now_ms.get() + 2_000);
  let grant2 = env.lease_cli.acquire(shard).await.unwrap();
  assert!(grant2.epoch > env.epoch);
  env.store.purge_stale_locks();
  assert_eq!(env.store.active_lock_cnt(), 0);

  let st2 = env.hlc.now().unwrap();
  let ct2 = env.hlc.now().unwrap();
  env
    .store
    .txn_single_commit(
      shard,
      Some(grant2.epoch),
      KvTxnPrepareReq {
        shard_id: shard.0,
        epoch: Some(grant2.epoch.0),
        txn_id: 101,
        start_ms: st2.physical_ms,
        start_log: st2.logical,
        primary_key: b"k_epoch".to_vec(),
        is_primary: true,
        lock_ttl_ms: 5_000,
        item_li: vec![KvTxnPrepareItem {
          key: b"k_epoch".to_vec(),
          op_kind: 1,
          val: b"epoch2_ok".to_vec(),
          cond_kind: 0,
          cond_ms: 0,
          cond_log: 0,
          txn_source: 0,
          conflict_ms: st2.physical_ms,
          conflict_log: st2.logical,
        }],
      },
      ct2,
    )
    .await
    .unwrap();

  // 2. Clock failure during txn_lock_impl MUST atomically roll back batch_guard without leaking locks.
  // Push HLC logical counter to u32::MAX at current physical_ms so next `clock.now()` fails with LogicalOverflow.
  env
    .hlc
    .observe(HlcTs::new(now_ms.get(), u32::MAX - 1))
    .unwrap();
  let err = env
    .store
    .txn_lock(
      shard,
      Some(grant2.epoch),
      KvTxnLockReq {
        wire_ver: KV_WIRE_VERSION,
        shard_id: shard.0,
        epoch: Some(grant2.epoch.0),
        txn_id: 102,
        key_li: vec![b"k_leak_1".to_vec(), b"k_leak_2".to_vec()],
        primary_key: b"k_leak_1".to_vec(),
        mode: LOCK_MODE_EXCLUSIVE,
        wait: LOCK_WAIT_NO_WAIT,
        lease_ttl_ms: 60_000,
      },
      None,
    )
    .await
    .unwrap_err();
  assert!(
    matches!(&err, KvRpcErr::Internal(msg) if msg.contains("logical")),
    "expected clock failure error, got: {err:?}"
  );
  assert_eq!(
    env.store.active_lock_cnt(),
    0,
    "pessimistic locks leaked on clock failure"
  );

  let _ = fs::remove_dir_all(&env.dir);
}
