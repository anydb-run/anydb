//! Regression tests for SY1_22 unifying `ShardKvStore::{get, put, delete}` onto MVCC `txn_get` and `txn_single_commit`.

use core::cell::Cell;
use std::{error::Error, fs, path::PathBuf, rc::Rc, time::Duration};

use anydb_cache_hybrid::{HybridCache, open_region_cache};
use anydb_kv_rpc::{
  CDC_OP_DELETE, CDC_OP_PUT, KV_WIRE_VERSION, KvLocalStore, KvPollCdcReq, KvRpcErr, KvScanItem,
  KvScanReq, KvTxnAbortReq, KvTxnGetReq, KvTxnLockReq, KvTxnPrepareItem, KvTxnPrepareReq,
  KvTxnScanReq, KvTxnUnlockPessReq, KvTxnUnlockReq, LOCK_MODE_EXCLUSIVE, LOCK_MODE_SHARED,
  LOCK_WAIT_NO_WAIT, ShardKvStore, TXN_DECISION_ABORTED, TXN_GET_OK, TXN_SCAN_OK,
};
use anydb_kv_shard::{HotCfg, ShardLeaseClient, ShardMgr};
use anydb_mock_cluster::MemConsensusCluster;
use anydb_mock_obj::MemObjStore;
use anydb_spi_cluster::LeaseSpi;
use anydb_spi_kv::{WriteCond, WriteOp};
use anydb_spi_type::{Epoch, NodeId, ShardId};
use hio::{PlatDriver, spawn_local};
use hio_cache::RegionCfg;
use hlc_clock::HlcClock;

#[path = "support/cluster.rs"]
mod cluster_support;
#[path = "support/dir.rs"]
mod dir_support;

use cluster_support::{AutoPumpDriver, SharedWallClock};
use dir_support::next_test_dir;

type TestResult<T = ()> = Result<T, Box<dyn Error>>;

struct TestEnv {
  dir: PathBuf,
  store: ShardKvStore<MemObjStore, PlatDriver, SharedWallClock>,
  hlc: Rc<HlcClock<SharedWallClock>>,
  epoch: Epoch,
  _lease_cli:
    ShardLeaseClient<MemObjStore, PlatDriver, HybridCache<MemObjStore, PlatDriver>, AutoPumpDriver>,
}

async fn setup_shard_store(
  tag: &str,
  now_ms: Rc<Cell<u64>>,
  shard: ShardId,
) -> TestResult<TestEnv> {
  let dir = next_test_dir(tag);
  let driver = hio::try_current_driver().ok_or("missing active hio driver")?;
  let obj = MemObjStore::new();
  let disk = open_region_cache(driver, RegionCfg::new(&dir, 2, 16 * 1024)).await?;
  let cache = HybridCache::new(512 * 1024, disk, obj.clone());
  let mgr = Rc::new(
    ShardMgr::new(NodeId(1), 1_000_000, obj, cache, HotCfg::default())?
      .with_clock_ms(Rc::clone(&now_ms)),
  );
  let cluster = MemConsensusCluster::new(&[NodeId(1)]);
  let drv = AutoPumpDriver {
    inner: cluster
      .driver(NodeId(1))
      .ok_or("missing node 1 consensus driver")?,
    cluster,
  };
  let mut lease_cli =
    ShardLeaseClient::new(Rc::clone(&mgr), drv).with_quorum_timeout(Duration::from_millis(500));
  let grant = lease_cli.acquire(shard).await?;
  let hlc = Rc::new(HlcClock::new(SharedWallClock(Rc::clone(&now_ms)), 5_000)?);
  let store = ShardKvStore::with_clock(Rc::clone(&mgr), Rc::clone(&hlc), now_ms);
  Ok(TestEnv {
    dir,
    store,
    hlc,
    epoch: grant.epoch,
    _lease_cli: lease_cli,
  })
}

fn scan_req(shard: ShardId, epoch: Epoch, start: &[u8], end: &[u8], limit: u32) -> KvScanReq {
  KvScanReq {
    shard_id: shard.0,
    epoch: Some(epoch.0),
    start: start.to_vec(),
    end: end.to_vec(),
    reverse: false,
    limit,
  }
}

#[hio::test]
async fn sy1_22_put_delete_and_txn_single_commit_share_single_mvcc_keyspace() -> TestResult {
  let now_ms = Rc::new(Cell::new(10_000));
  let shard = ShardId(22);
  let env = setup_shard_store("sy1-22-mvcc", Rc::clone(&now_ms), shard).await?;

  // 1. Write via `ShardKvStore::put`; verify `get`, `scan`, `txn_get`, `txn_scan`, and `poll_cdc`
  // all read the exact MVCC keyspace with zero decode errors.
  env
    .store
    .put(shard, Some(env.epoch), b"k1".to_vec(), b"v1".to_vec())
    .await?;
  env
    .store
    .put(shard, Some(env.epoch), b"k2".to_vec(), b"v2".to_vec())
    .await?;

  assert_eq!(
    env.store.get(shard, Some(env.epoch), b"k1").await?,
    Some(b"v1".to_vec())
  );
  assert_eq!(
    env.store.get(shard, Some(env.epoch), b"k2").await?,
    Some(b"v2".to_vec())
  );
  assert_eq!(
    env
      .store
      .scan(
        shard,
        Some(env.epoch),
        &scan_req(shard, env.epoch, b"k0", b"k9", 10)
      )
      .await?,
    vec![
      KvScanItem {
        key: b"k1".to_vec(),
        val: b"v1".to_vec(),
      },
      KvScanItem {
        key: b"k2".to_vec(),
        val: b"v2".to_vec(),
      },
    ]
  );

  let read_ts_1 = env.hlc.now()?;
  let txn_get_1 = env
    .store
    .txn_get(
      shard,
      Some(env.epoch),
      KvTxnGetReq {
        wire_ver: KV_WIRE_VERSION,
        shard_id: shard.0,
        epoch: Some(env.epoch.0),
        key: b"k1".to_vec(),
        read_ms: read_ts_1.physical_ms,
        read_log: read_ts_1.logical,
      },
    )
    .await?;
  assert_eq!(txn_get_1.state, TXN_GET_OK);
  assert!(txn_get_1.found);
  assert_eq!(txn_get_1.val, b"v1".to_vec());
  assert!(txn_get_1.ver_ms >= 10_000);

  let txn_scan_1 = env
    .store
    .txn_scan(
      shard,
      Some(env.epoch),
      KvTxnScanReq {
        wire_ver: KV_WIRE_VERSION,
        shard_id: shard.0,
        epoch: Some(env.epoch.0),
        start: b"k0".to_vec(),
        end: b"k9".to_vec(),
        reverse: false,
        limit: 10,
        read_ms: read_ts_1.physical_ms,
        read_log: read_ts_1.logical,
      },
    )
    .await?;
  assert_eq!(txn_scan_1.state, TXN_SCAN_OK);
  assert_eq!(
    txn_scan_1.item_li,
    vec![
      KvScanItem {
        key: b"k1".to_vec(),
        val: b"v1".to_vec(),
      },
      KvScanItem {
        key: b"k2".to_vec(),
        val: b"v2".to_vec(),
      },
    ]
  );

  let cdc_1 = env
    .store
    .poll_cdc(
      shard,
      Some(env.epoch),
      KvPollCdcReq {
        wire_ver: KV_WIRE_VERSION,
        shard_id: shard.0,
        epoch: Some(env.epoch.0),
        after_ms: 0,
        after_log: 0,
        after_seq: 0,
        limit: 16,
        include_same_ts: false,
      },
    )
    .await?;
  assert_eq!(cdc_1.event_li.len(), 2);
  assert_eq!(cdc_1.event_li[0].op_kind, CDC_OP_PUT);
  assert_eq!(cdc_1.event_li[0].key, b"k1".to_vec());
  assert_eq!(cdc_1.event_li[0].val, b"v1".to_vec());
  assert_eq!(cdc_1.event_li[1].op_kind, CDC_OP_PUT);
  assert_eq!(cdc_1.event_li[1].key, b"k2".to_vec());
  assert_eq!(cdc_1.event_li[1].val, b"v2".to_vec());

  // 2. Write via `txn_single_commit`; verify `get` and `scan` observe the newest committed values
  // while historical `txn_get` at `read_ts_1` retains snapshot isolation.
  let start_ts = env.hlc.now()?;
  let commit_ts = env.hlc.now()?;
  env
    .store
    .txn_single_commit(
      shard,
      Some(env.epoch),
      KvTxnPrepareReq {
        shard_id: shard.0,
        epoch: Some(env.epoch.0),
        txn_id: 77,
        start_ms: start_ts.physical_ms,
        start_log: start_ts.logical,
        primary_key: b"k1".to_vec(),
        is_primary: true,
        lock_ttl_ms: 5_000,
        item_li: vec![
          KvTxnPrepareItem::from_parts(
            b"k1".to_vec(),
            WriteOp::Put(b"v1_txn".to_vec()),
            WriteCond::None,
            0,
            start_ts,
          ),
          KvTxnPrepareItem::from_parts(
            b"k3".to_vec(),
            WriteOp::Put(b"v3_txn".to_vec()),
            WriteCond::None,
            0,
            start_ts,
          ),
        ],
      },
      commit_ts,
    )
    .await?;

  assert_eq!(
    env.store.get(shard, Some(env.epoch), b"k1").await?,
    Some(b"v1_txn".to_vec())
  );
  assert_eq!(
    env.store.get(shard, Some(env.epoch), b"k3").await?,
    Some(b"v3_txn".to_vec())
  );
  assert_eq!(
    env
      .store
      .scan(
        shard,
        Some(env.epoch),
        &scan_req(shard, env.epoch, b"k0", b"k9", 10)
      )
      .await?,
    vec![
      KvScanItem {
        key: b"k1".to_vec(),
        val: b"v1_txn".to_vec(),
      },
      KvScanItem {
        key: b"k2".to_vec(),
        val: b"v2".to_vec(),
      },
      KvScanItem {
        key: b"k3".to_vec(),
        val: b"v3_txn".to_vec(),
      },
    ]
  );

  let snap_before_txn = env
    .store
    .txn_get(
      shard,
      Some(env.epoch),
      KvTxnGetReq {
        wire_ver: KV_WIRE_VERSION,
        shard_id: shard.0,
        epoch: Some(env.epoch.0),
        key: b"k1".to_vec(),
        read_ms: read_ts_1.physical_ms,
        read_log: read_ts_1.logical,
      },
    )
    .await?;
  assert_eq!(snap_before_txn.state, TXN_GET_OK);
  assert!(snap_before_txn.found);
  assert_eq!(snap_before_txn.val, b"v1".to_vec());

  // 3. Delete `k1` via `ShardKvStore::delete`; verify MVCC tombstone semantics across `get`, `scan`,
  // `txn_get`, `txn_scan`, and `poll_cdc`.
  let read_ts_before_del = env.hlc.now()?;
  env
    .store
    .delete(shard, Some(env.epoch), b"k1".to_vec())
    .await?;

  assert_eq!(env.store.get(shard, Some(env.epoch), b"k1").await?, None);
  assert_eq!(
    env
      .store
      .scan(
        shard,
        Some(env.epoch),
        &scan_req(shard, env.epoch, b"k0", b"k9", 10)
      )
      .await?,
    vec![
      KvScanItem {
        key: b"k2".to_vec(),
        val: b"v2".to_vec(),
      },
      KvScanItem {
        key: b"k3".to_vec(),
        val: b"v3_txn".to_vec(),
      },
    ]
  );

  let read_ts_after_del = env.hlc.now()?;
  let txn_get_deleted = env
    .store
    .txn_get(
      shard,
      Some(env.epoch),
      KvTxnGetReq {
        wire_ver: KV_WIRE_VERSION,
        shard_id: shard.0,
        epoch: Some(env.epoch.0),
        key: b"k1".to_vec(),
        read_ms: read_ts_after_del.physical_ms,
        read_log: read_ts_after_del.logical,
      },
    )
    .await?;
  assert_eq!(txn_get_deleted.state, TXN_GET_OK);
  assert!(!txn_get_deleted.found);

  let snap_before_del = env
    .store
    .txn_get(
      shard,
      Some(env.epoch),
      KvTxnGetReq {
        wire_ver: KV_WIRE_VERSION,
        shard_id: shard.0,
        epoch: Some(env.epoch.0),
        key: b"k1".to_vec(),
        read_ms: read_ts_before_del.physical_ms,
        read_log: read_ts_before_del.logical,
      },
    )
    .await?;
  assert_eq!(snap_before_del.state, TXN_GET_OK);
  assert!(snap_before_del.found);
  assert_eq!(snap_before_del.val, b"v1_txn".to_vec());

  let cdc_2 = env
    .store
    .poll_cdc(
      shard,
      Some(env.epoch),
      KvPollCdcReq {
        wire_ver: KV_WIRE_VERSION,
        shard_id: shard.0,
        epoch: Some(env.epoch.0),
        after_ms: cdc_1.next_ms,
        after_log: cdc_1.next_log,
        after_seq: cdc_1.next_seq,
        limit: 16,
        include_same_ts: false,
      },
    )
    .await?;
  assert_eq!(cdc_2.event_li.len(), 3);
  assert_eq!(cdc_2.event_li[2].op_kind, CDC_OP_DELETE);
  assert_eq!(cdc_2.event_li[2].key, b"k1".to_vec());

  let _ = fs::remove_dir_all(&env.dir);
  Ok(())
}

#[hio::test]
async fn sy1_22_put_delete_rejected_by_active_pessimistic_lock_and_intent() -> TestResult {
  let now_ms = Rc::new(Cell::new(20_000));
  let shard = ShardId(23);
  let env = setup_shard_store("sy1-22-lock", Rc::clone(&now_ms), shard).await?;

  env
    .store
    .put(shard, Some(env.epoch), b"lk".to_vec(), b"init".to_vec())
    .await?;
  env
    .store
    .put(shard, Some(env.epoch), b"sk".to_vec(), b"shared".to_vec())
    .await?;

  // 1. Exclusive pessimistic lock rejects `put` and `delete` with `KeyLocked`.
  env
    .store
    .txn_lock(
      shard,
      Some(env.epoch),
      KvTxnLockReq {
        wire_ver: KV_WIRE_VERSION,
        shard_id: shard.0,
        epoch: Some(env.epoch.0),
        txn_id: 101,
        key_li: vec![b"lk".to_vec()],
        primary_key: b"lk".to_vec(),
        mode: LOCK_MODE_EXCLUSIVE,
        wait: LOCK_WAIT_NO_WAIT,
        lease_ttl_ms: 60_000,
      },
      None,
    )
    .await?;

  assert_eq!(
    env
      .store
      .put(
        shard,
        Some(env.epoch),
        b"lk".to_vec(),
        b"overwrite".to_vec()
      )
      .await,
    Err(KvRpcErr::KeyLocked)
  );
  assert_eq!(
    env
      .store
      .delete(shard, Some(env.epoch), b"lk".to_vec())
      .await,
    Err(KvRpcErr::KeyLocked)
  );
  assert_eq!(
    env.store.get(shard, Some(env.epoch), b"lk").await?,
    Some(b"init".to_vec())
  );

  // 2. Shared pessimistic lock also rejects `put` and `delete` with `KeyLocked`.
  env
    .store
    .txn_lock(
      shard,
      Some(env.epoch),
      KvTxnLockReq {
        wire_ver: KV_WIRE_VERSION,
        shard_id: shard.0,
        epoch: Some(env.epoch.0),
        txn_id: 102,
        key_li: vec![b"sk".to_vec()],
        primary_key: b"sk".to_vec(),
        mode: LOCK_MODE_SHARED,
        wait: LOCK_WAIT_NO_WAIT,
        lease_ttl_ms: 60_000,
      },
      None,
    )
    .await?;
  assert_eq!(
    env
      .store
      .put(shard, Some(env.epoch), b"sk".to_vec(), b"bad".to_vec())
      .await,
    Err(KvRpcErr::KeyLocked)
  );
  assert_eq!(
    env
      .store
      .delete(shard, Some(env.epoch), b"sk".to_vec())
      .await,
    Err(KvRpcErr::KeyLocked)
  );

  // 3. Stale epoch is fenced before any clock/WAL mutation.
  let stale_ep = Epoch(env.epoch.0 + 99);
  assert!(matches!(
    env
      .store
      .put(shard, Some(stale_ep), b"lk".to_vec(), b"stale".to_vec())
      .await,
    Err(KvRpcErr::StaleEpoch { expected, .. }) if expected == env.epoch
  ));
  assert!(matches!(
    env
      .store
      .delete(shard, Some(stale_ep), b"lk".to_vec())
      .await,
    Err(KvRpcErr::StaleEpoch { expected, .. }) if expected == env.epoch
  ));

  // 4. Releasing the exclusive lock allows `put` and `delete` to proceed normally.
  env
    .store
    .txn_unlock_pess(
      shard,
      Some(env.epoch),
      KvTxnUnlockPessReq {
        wire_ver: KV_WIRE_VERSION,
        shard_id: shard.0,
        epoch: Some(env.epoch.0),
        txn_id: 101,
        key_li: vec![b"lk".to_vec()],
      },
    )
    .await?;
  env
    .store
    .put(
      shard,
      Some(env.epoch),
      b"lk".to_vec(),
      b"after_unlock".to_vec(),
    )
    .await?;
  assert_eq!(
    env.store.get(shard, Some(env.epoch), b"lk").await?,
    Some(b"after_unlock".to_vec())
  );
  env
    .store
    .delete(shard, Some(env.epoch), b"lk".to_vec())
    .await?;
  assert_eq!(env.store.get(shard, Some(env.epoch), b"lk").await?, None);

  // 5. Active 2PC prepared intent rejects `put`, `delete`, `get`, and `scan` with `KeyLocked`.
  let prep_ts = env.hlc.now()?;
  env
    .store
    .txn_prepare(
      shard,
      Some(env.epoch),
      KvTxnPrepareReq {
        shard_id: shard.0,
        epoch: Some(env.epoch.0),
        txn_id: 202,
        start_ms: prep_ts.physical_ms,
        start_log: prep_ts.logical,
        primary_key: b"ik".to_vec(),
        is_primary: true,
        lock_ttl_ms: 60_000,
        item_li: vec![KvTxnPrepareItem::from_parts(
          b"ik".to_vec(),
          WriteOp::Put(b"pending".to_vec()),
          WriteCond::None,
          0,
          prep_ts,
        )],
      },
    )
    .await?;

  assert_eq!(
    env
      .store
      .put(shard, Some(env.epoch), b"ik".to_vec(), b"clash".to_vec())
      .await,
    Err(KvRpcErr::KeyLocked)
  );
  assert_eq!(
    env
      .store
      .delete(shard, Some(env.epoch), b"ik".to_vec())
      .await,
    Err(KvRpcErr::KeyLocked)
  );
  assert_eq!(
    env.store.get(shard, Some(env.epoch), b"ik").await,
    Err(KvRpcErr::KeyLocked)
  );
  assert_eq!(
    env
      .store
      .scan(
        shard,
        Some(env.epoch),
        &scan_req(shard, env.epoch, b"ik", b"il", 10)
      )
      .await,
    Err(KvRpcErr::KeyLocked)
  );

  env
    .store
    .txn_abort(
      shard,
      Some(env.epoch),
      KvTxnAbortReq {
        shard_id: shard.0,
        epoch: Some(env.epoch.0),
        txn_id: 202,
        start_ms: prep_ts.physical_ms,
        start_log: prep_ts.logical,
        primary_key: b"ik".to_vec(),
      },
    )
    .await?;
  env
    .store
    .txn_unlock(
      shard,
      Some(env.epoch),
      KvTxnUnlockReq {
        shard_id: shard.0,
        epoch: Some(env.epoch.0),
        txn_id: 202,
        start_ms: prep_ts.physical_ms,
        start_log: prep_ts.logical,
        key_li: vec![b"ik".to_vec()],
        decision_kind: TXN_DECISION_ABORTED,
        commit_ms: 0,
        commit_log: 0,
      },
    )
    .await?;

  env
    .store
    .put(
      shard,
      Some(env.epoch),
      b"ik".to_vec(),
      b"after_abort".to_vec(),
    )
    .await?;
  assert_eq!(
    env.store.get(shard, Some(env.epoch), b"ik").await?,
    Some(b"after_abort".to_vec())
  );

  let _ = fs::remove_dir_all(&env.dir);
  Ok(())
}

#[hio::test]
async fn sy1_22_concurrent_put_delete_under_pessimistic_lock() -> TestResult {
  let now_ms = Rc::new(Cell::new(30_000));
  let shard = ShardId(24);
  let env = setup_shard_store("sy1-22-conc", Rc::clone(&now_ms), shard).await?;

  env
    .store
    .put(shard, Some(env.epoch), b"ck".to_vec(), b"base".to_vec())
    .await?;
  env
    .store
    .txn_lock(
      shard,
      Some(env.epoch),
      KvTxnLockReq {
        wire_ver: KV_WIRE_VERSION,
        shard_id: shard.0,
        epoch: Some(env.epoch.0),
        txn_id: 303,
        key_li: vec![b"ck".to_vec()],
        primary_key: b"ck".to_vec(),
        mode: LOCK_MODE_EXCLUSIVE,
        wait: LOCK_WAIT_NO_WAIT,
        lease_ttl_ms: 60_000,
      },
      None,
    )
    .await?;

  let s1 = env.store.clone();
  let ep = env.epoch;
  let put_task = spawn_local(async move {
    s1.put(shard, Some(ep), b"ck".to_vec(), b"raced_put".to_vec())
      .await
  });
  let s2 = env.store.clone();
  let del_task = spawn_local(async move { s2.delete(shard, Some(ep), b"ck".to_vec()).await });

  assert_eq!(put_task.await?, Err(KvRpcErr::KeyLocked));
  assert_eq!(del_task.await?, Err(KvRpcErr::KeyLocked));
  assert_eq!(
    env.store.get(shard, Some(env.epoch), b"ck").await?,
    Some(b"base".to_vec())
  );

  let _ = fs::remove_dir_all(&env.dir);
  Ok(())
}
