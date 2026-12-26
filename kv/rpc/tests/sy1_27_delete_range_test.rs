//! Regression tests for SY1_27 implementing MVCC range deletion in `ShardKvStore::txn_delete_range`.

use core::cell::Cell;
use std::{error::Error, fs, path::PathBuf, rc::Rc, time::Duration};

use anydb_cache_hybrid::{HybridCache, open_region_cache};
use anydb_kv_rpc::{
  CDC_OP_DELETE, KV_WIRE_VERSION, KvLocalStore, KvPollCdcReq, KvRpcErr, KvScanItem, KvScanReq,
  KvTxnDeleteRangeReq, KvTxnGetReq, KvTxnLockReq, KvTxnUnlockPessReq, LOCK_MODE_EXCLUSIVE,
  LOCK_WAIT_NO_WAIT, ShardKvStore, TXN_GET_OK,
};
use anydb_kv_shard::{HotCfg, ShardLeaseClient, ShardMgr};
use anydb_mock_cluster::MemConsensusCluster;
use anydb_mock_obj::MemObjStore;
use anydb_spi_cluster::LeaseSpi;
use anydb_spi_type::{Epoch, NodeId, ShardId};
use hio::PlatDriver;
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

fn delete_range_req(
  shard: ShardId,
  epoch: Epoch,
  start: &[u8],
  end: &[u8],
  check_only: bool,
) -> KvTxnDeleteRangeReq {
  KvTxnDeleteRangeReq {
    wire_ver: KV_WIRE_VERSION,
    shard_id: shard.0,
    epoch: Some(epoch.0),
    start: start.to_vec(),
    end: end.to_vec(),
    check_only,
  }
}

#[hio::test]
async fn sy1_27_txn_delete_range_deletes_mvcc_range_and_preserves_snapshot() -> TestResult {
  let now_ms = Rc::new(Cell::new(10_000));
  let shard = ShardId(27);
  let env = setup_shard_store("sy1-27-del-range", Rc::clone(&now_ms), shard).await?;

  for (k, v) in [
    (b"a0".as_slice(), b"va0".as_slice()),
    (b"b1", b"vb1"),
    (b"b2", b"vb2"),
    (b"b3", b"vb3"),
    (b"c0", b"vc0"),
  ] {
    env
      .store
      .put(shard, Some(env.epoch), k.to_vec(), v.to_vec())
      .await?;
  }

  let snap_ts = env.hlc.now()?;

  // `check_only: true` validates the range without tombstoning rows.
  let check_resp = env
    .store
    .txn_delete_range(
      shard,
      Some(env.epoch),
      delete_range_req(shard, env.epoch, b"b", b"c", true),
    )
    .await?;
  assert_eq!(check_resp.deleted, 0);
  assert_eq!(
    env.store.get(shard, Some(env.epoch), b"b2").await?,
    Some(b"vb2".to_vec())
  );

  // `check_only: false` tombstones `[b"b", b"c")` via MVCC point deletes.
  let del_resp = env
    .store
    .txn_delete_range(
      shard,
      Some(env.epoch),
      delete_range_req(shard, env.epoch, b"b", b"c", false),
    )
    .await?;
  assert_eq!(del_resp.deleted, 3);

  let remaining = env
    .store
    .scan(
      shard,
      Some(env.epoch),
      &KvScanReq {
        shard_id: shard.0,
        epoch: Some(env.epoch.0),
        start: b"a0".to_vec(),
        end: b"z0".to_vec(),
        reverse: false,
        limit: 10,
      },
    )
    .await?;
  assert_eq!(
    remaining,
    vec![
      KvScanItem {
        key: b"a0".to_vec(),
        val: b"va0".to_vec(),
      },
      KvScanItem {
        key: b"c0".to_vec(),
        val: b"vc0".to_vec(),
      },
    ]
  );

  // Earlier MVCC snapshot retains pre-delete visibility.
  let snap_read = env
    .store
    .txn_get(
      shard,
      Some(env.epoch),
      KvTxnGetReq {
        wire_ver: KV_WIRE_VERSION,
        shard_id: shard.0,
        epoch: Some(env.epoch.0),
        key: b"b1".to_vec(),
        read_ms: snap_ts.physical_ms,
        read_log: snap_ts.logical,
      },
    )
    .await?;
  assert_eq!(snap_read.state, TXN_GET_OK);
  assert!(snap_read.found);
  assert_eq!(snap_read.val, b"vb1".to_vec());

  let cdc = env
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
        limit: 32,
        include_same_ts: false,
      },
    )
    .await?;
  let del_keys: Vec<Vec<u8>> = cdc
    .event_li
    .into_iter()
    .filter(|e| e.op_kind == CDC_OP_DELETE)
    .map(|e| e.key)
    .collect();
  assert_eq!(
    del_keys,
    vec![b"b1".to_vec(), b"b2".to_vec(), b"b3".to_vec()]
  );

  let _ = fs::remove_dir_all(&env.dir);
  Ok(())
}

#[hio::test]
async fn sy1_27_txn_delete_range_validates_range_epoch_and_pess_locks() -> TestResult {
  let now_ms = Rc::new(Cell::new(20_000));
  let shard = ShardId(28);
  let env = setup_shard_store("sy1-27-del-locks", Rc::clone(&now_ms), shard).await?;

  for (k, v) in [
    (b"d1".as_slice(), b"vd1".as_slice()),
    (b"d2", b"vd2"),
    (b"d3", b"vd3"),
  ] {
    env
      .store
      .put(shard, Some(env.epoch), k.to_vec(), v.to_vec())
      .await?;
  }

  assert_eq!(
    env
      .store
      .txn_delete_range(
        shard,
        Some(env.epoch),
        delete_range_req(shard, env.epoch, b"z", b"a", false),
      )
      .await,
    Err(KvRpcErr::InvalidRange)
  );

  let stale_epoch = Epoch(env.epoch.0 + 77);
  assert!(matches!(
    env
      .store
      .txn_delete_range(
        shard,
        Some(stale_epoch),
        delete_range_req(shard, stale_epoch, b"d0", b"d9", false),
      )
      .await,
    Err(KvRpcErr::StaleEpoch { .. })
  ));

  env
    .store
    .txn_lock(
      shard,
      Some(env.epoch),
      KvTxnLockReq {
        wire_ver: KV_WIRE_VERSION,
        shard_id: shard.0,
        epoch: Some(env.epoch.0),
        txn_id: 901,
        key_li: vec![b"d2".to_vec()],
        primary_key: b"d2".to_vec(),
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
      .txn_delete_range(
        shard,
        Some(env.epoch),
        delete_range_req(shard, env.epoch, b"d0", b"d9", true),
      )
      .await,
    Err(KvRpcErr::KeyLocked)
  );
  assert_eq!(
    env
      .store
      .txn_delete_range(
        shard,
        Some(env.epoch),
        delete_range_req(shard, env.epoch, b"d0", b"d9", false),
      )
      .await,
    Err(KvRpcErr::KeyLocked)
  );
  assert_eq!(
    env.store.get(shard, Some(env.epoch), b"d1").await?,
    Some(b"vd1".to_vec())
  );

  env
    .store
    .txn_unlock_pess(
      shard,
      Some(env.epoch),
      KvTxnUnlockPessReq {
        wire_ver: KV_WIRE_VERSION,
        shard_id: shard.0,
        epoch: Some(env.epoch.0),
        txn_id: 901,
        key_li: vec![b"d2".to_vec()],
      },
    )
    .await?;

  let resp = env
    .store
    .txn_delete_range(
      shard,
      Some(env.epoch),
      delete_range_req(shard, env.epoch, b"d0", b"d9", false),
    )
    .await?;
  assert_eq!(resp.deleted, 3);
  assert_eq!(env.store.get(shard, Some(env.epoch), b"d2").await?, None);

  let _ = fs::remove_dir_all(&env.dir);
  Ok(())
}
