use core::mem::size_of;
use std::{
  env, fs,
  path::PathBuf,
  process,
  time::{SystemTime, UNIX_EPOCH},
};

use anydb_cache_hybrid::{HybridCache, open_region_cache};
use anydb_cluster_topo::{OverrideReason, TopoOp};
use anydb_kv_lsm::LsmErr;
use anydb_kv_shard::{HotCfg, ShardErr, ShardMgr};
use anydb_mock_obj::MemObjStore;
use anydb_spi_type::Epoch;
use hio_cache::RegionCfg;
use memento_hash::{NodeId, ShardId};

async fn make_mgr(
  tag: &str,
  node: NodeId,
  obj: MemObjStore,
  hot_cfg: HotCfg,
) -> (PathBuf, ShardMgr<MemObjStore, hio::PlatDriver>) {
  let nonce = SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map_or(0, |d| d.as_nanos());
  let dir = env::temp_dir().join(format!("anydb-shard-{tag}-{}-{nonce}", process::id()));
  let _ = fs::remove_dir_all(&dir);
  let _ = fs::create_dir_all(&dir);
  let driver = hio::try_current_driver().expect("active hio driver");
  let disk = open_region_cache(driver, RegionCfg::new(&dir, 2, 16 * 1024))
    .await
    .unwrap();
  let cache = HybridCache::new(512 * 1024, disk, obj.clone());
  let mgr = ShardMgr::new(node, 1_000, obj, cache, hot_cfg).unwrap();
  (dir, mgr)
}

#[hio::test]
async fn lease_renew_expiry_takeover_fence_and_drain() {
  assert!(size_of::<ShardErr>() <= 96);

  let obj = MemObjStore::new();
  let (dir1, mgr1) = make_mgr("n1", NodeId(1), obj.clone(), HotCfg::default()).await;
  let (dir2, mgr2) = make_mgr("n2", NodeId(2), obj.clone(), HotCfg::default()).await;

  let shard = ShardId(7);
  let lease1 = mgr1
    .acquire_or_takeover(shard, Epoch(1), 100)
    .await
    .unwrap();
  assert_eq!(lease1.owner, NodeId(1));
  assert_eq!(lease1.expire_ms, 1_100);

  let renewed = mgr1.renew_lease(shard, 500).unwrap();
  assert_eq!(renewed.expire_ms, 1_500);
  assert_eq!(
    mgr1.renew_lease(shard, 1_500).unwrap_err(),
    ShardErr::LeaseExpired(shard)
  );

  let eng1 = mgr1.engine(shard, 600).unwrap();
  eng1.put(b"k".to_vec(), b"v1".to_vec()).await.unwrap();
  eng1.flush_wal().await.unwrap();

  // Node 2 takes over with higher epoch, fencing node 1 and recovering WAL.
  let lease2 = mgr2
    .acquire_or_takeover(shard, Epoch(2), 1_600)
    .await
    .unwrap();
  assert_eq!(lease2.owner, NodeId(2));
  let eng2 = mgr2.engine(shard, 1_700).unwrap();
  assert_eq!(eng2.get(b"k").await.unwrap(), Some(b"v1".to_vec()));

  // Old owner write rejected by atomic EpochFence.
  let err = eng1
    .write_batch(
      vec![anydb_kv_format::WalOp::put(
        b"k".to_vec(),
        b"stale".to_vec(),
      )],
      Some(anydb_kv_lsm::DurabilityMode::SyncWal),
    )
    .await
    .unwrap_err();
  assert!(matches!(
    err,
    LsmErr::Fenced {
      expected: Epoch(2),
      actual: Epoch(1),
    }
  ));

  // Graceful drain flushes SST and removes shard locally.
  eng2.put(b"k2".to_vec(), b"v2".to_vec()).await.unwrap();
  mgr2.drain_shard(shard).await.unwrap();
  assert!(matches!(
    mgr2.engine(shard, 1_800),
    Err(ShardErr::ShardNotHeld(_))
  ));

  let _ = fs::remove_dir_all(&dir1);
  let _ = fs::remove_dir_all(&dir2);
}

#[hio::test]
async fn hot_prefix_detection_and_split_plan_generation() {
  let obj = MemObjStore::new();
  let hot_cfg = HotCfg {
    window_ms: 1_000,
    op_threshold: 3,
    byte_threshold: 10_000,
    prefix_len: 7,
  };
  let (dir, mgr) = make_mgr("hot", NodeId(1), obj, hot_cfg).await;

  mgr.record_access(b"tenantA:row1", 64, 100);
  mgr.record_access(b"tenantA:row2", 64, 200);
  assert!(
    mgr
      .plan_hot_split(ShardId(1), ShardId(9), NodeId(3), Epoch(10), 250)
      .is_none()
  );

  mgr.record_access(b"tenantA:row3", 64, 300);
  let plan = mgr
    .plan_hot_split(ShardId(1), ShardId(9), NodeId(3), Epoch(10), 350)
    .unwrap();
  assert_eq!(plan.prefix, b"tenantA");
  assert_eq!(plan.new_owner, NodeId(3));
  assert_eq!(plan.target_shard, ShardId(9));
  match plan.topo_op {
    TopoOp::SetPrefixOverride {
      prefix,
      target_shard,
      entry,
    } => {
      assert_eq!(prefix, b"tenantA");
      assert_eq!(target_shard, anydb_spi_type::ShardId(9));
      assert_eq!(entry.owner, anydb_spi_type::NodeId(3));
      assert_eq!(entry.epoch, anydb_spi_type::Epoch(10));
      assert_eq!(entry.reason, OverrideReason::HotSplit);
    }
    other => panic!("unexpected topo op: {other:?}"),
  }

  // Once window expires, prefix is no longer hot.
  assert!(
    mgr
      .plan_hot_split(ShardId(1), ShardId(9), NodeId(3), Epoch(11), 1_500)
      .is_none()
  );

  let _ = fs::remove_dir_all(&dir);
}
