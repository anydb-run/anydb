use std::{
  env, fs,
  path::PathBuf,
  process,
  time::{SystemTime, UNIX_EPOCH},
};

use anydb_cache_hybrid::{HybridCache, open_region_cache};
use anydb_kv_shard::{HotCfg, ShardMgr};
use anydb_mock_cluster::conformance::verify_lease_spi;
use anydb_mock_obj::MemObjStore;
use anydb_spi_cluster::{DriverErr, LeaseSpi};
use anydb_spi_obj::Epoch;
use anydb_spi_type::{DeadlineMs, Epoch as SpiEpoch, NodeId as SpiNodeId, ShardId as SpiShardId};
use hio_cache::RegionCfg;
use memento_hash::{NodeId, ShardId};

async fn make_mgr(tag: &str, node: NodeId, obj: MemObjStore) -> (PathBuf, ShardMgr<MemObjStore>) {
  let nonce = SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map_or(0, |d| d.as_nanos());
  let dir = env::temp_dir().join(format!("anydb-shard-spi-{tag}-{}-{nonce}", process::id()));
  let _ = fs::remove_dir_all(&dir);
  let _ = fs::create_dir_all(&dir);
  let disk = open_region_cache(RegionCfg::new(&dir, 2, 16 * 1024))
    .await
    .unwrap();
  let cache = HybridCache::new(512 * 1024, disk, obj.clone());
  let mgr = ShardMgr::new(node, 500, obj, cache, HotCfg::default()).unwrap();
  (dir, mgr)
}

#[hio::test]
async fn shard_mgr_passes_lease_spi_conformance() {
  let obj = MemObjStore::new();
  let (dir, mut mgr) = make_mgr("conformance", NodeId(1), obj).await;

  verify_lease_spi(&mut mgr, SpiShardId(7), SpiNodeId(1), SpiNodeId(2))
    .await
    .unwrap();

  let _ = fs::remove_dir_all(&dir);
}

#[hio::test]
async fn lease_spi_fenced_takeover_and_stale_epoch_rejection() {
  let obj = MemObjStore::new();
  let (dir1, mut mgr1) = make_mgr("takeover-n1", NodeId(1), obj.clone()).await;
  let (dir2, mut mgr2) = make_mgr("takeover-n2", NodeId(2), obj).await;

  let shard = SpiShardId(11);
  let raw_shard = ShardId(shard.0);

  // Node 1 acquires epoch 1, writes a key, and flushes WAL.
  let info1 = mgr1
    .acquire(shard, SpiNodeId(1), DeadlineMs(100), 500)
    .await
    .unwrap();
  assert_eq!(info1.epoch, SpiEpoch(1));
  let eng1 = mgr1.engine(raw_shard, 150).unwrap();
  eng1.put(b"k".to_vec(), b"v1".to_vec()).await.unwrap();
  eng1.flush_wal().await.unwrap();
  // Leave an unflushed write so revoke must hit the object-store fence.
  eng1.put(b"k".to_vec(), b"stale".to_vec()).await.unwrap();

  // Node 2 attempting acquire at stale local epoch 1 is rejected by EpochFence.
  let stale_acquire = mgr2
    .acquire(shard, SpiNodeId(2), DeadlineMs(200), 500)
    .await;
  assert_eq!(
    stale_acquire,
    Err(DriverErr::StaleEpoch {
      expected: SpiEpoch(2),
      actual: SpiEpoch(1),
    })
  );

  // Node 2 takes over with epoch 2, fencing node 1 and recovering durable state.
  let lease2 = mgr2
    .acquire_or_takeover(raw_shard, Epoch(2), 700)
    .await
    .unwrap();
  assert_eq!(lease2.epoch, Epoch(2));
  let eng2 = mgr2.engine(raw_shard, 750).unwrap();
  assert_eq!(eng2.get(b"k").await.unwrap(), Some(b"v1".to_vec()));

  // Node 1 trying to re-acquire at local epoch 2 is rejected as stale.
  assert_eq!(
    mgr1
      .acquire(shard, SpiNodeId(1), DeadlineMs(800), 500)
      .await,
    Err(DriverErr::StaleEpoch {
      expected: SpiEpoch(3),
      actual: SpiEpoch(2),
    })
  );

  // Node 1 revoke with mismatched epoch reports StaleEpoch from local lease.
  assert_eq!(
    mgr1.revoke(shard, SpiEpoch(99)).await,
    Err(DriverErr::StaleEpoch {
      expected: SpiEpoch(1),
      actual: SpiEpoch(99),
    })
  );

  // Node 1 revoke with epoch 1 fails WAL flush against object-store fence epoch 2.
  assert_eq!(
    mgr1.revoke(shard, SpiEpoch(1)).await,
    Err(DriverErr::StaleEpoch {
      expected: SpiEpoch(2),
      actual: SpiEpoch(1),
    })
  );

  // After a failed drain, check_epoch treats the draining shard as fenced.
  assert_eq!(
    mgr1.check_epoch(shard, SpiEpoch(1), DeadlineMs(300)).await,
    Err(DriverErr::Fenced)
  );

  // Node 2 renew checks owner, epoch, and expiry.
  assert_eq!(
    mgr2
      .renew(shard, SpiNodeId(1), SpiEpoch(2), DeadlineMs(800), 500)
      .await,
    Err(DriverErr::NotLeader {
      hint: Some(SpiNodeId(2)),
    })
  );
  assert_eq!(
    mgr2
      .renew(shard, SpiNodeId(2), SpiEpoch(1), DeadlineMs(800), 500)
      .await,
    Err(DriverErr::StaleEpoch {
      expected: SpiEpoch(2),
      actual: SpiEpoch(1),
    })
  );
  assert_eq!(
    mgr2
      .renew(shard, SpiNodeId(2), SpiEpoch(2), DeadlineMs(1_200), 500)
      .await,
    Err(DriverErr::LeaseExpired)
  );

  // Node 2 cleanly revokes epoch 2, then re-acquires epoch 3 monotonically.
  mgr2.revoke(shard, SpiEpoch(2)).await.unwrap();
  assert!(matches!(
    mgr2.check_epoch(shard, SpiEpoch(2), DeadlineMs(800)).await,
    Err(DriverErr::NotFound(_))
  ));
  let info3 = mgr2
    .acquire(shard, SpiNodeId(2), DeadlineMs(1_300), 600)
    .await
    .unwrap();
  assert_eq!(info3.epoch, SpiEpoch(3));
  assert_eq!(info3.expire_ms, DeadlineMs(1_900));
  let eng3 = mgr2.engine(raw_shard, 1_400).unwrap();
  assert_eq!(eng3.get(b"k").await.unwrap(), Some(b"v1".to_vec()));

  let _ = fs::remove_dir_all(&dir1);
  let _ = fs::remove_dir_all(&dir2);
}

#[hio::test]
async fn lease_spi_rejects_foreign_owner_and_tracks_reacquire_expiry() {
  let obj = MemObjStore::new();
  let (dir, mut mgr) = make_mgr("reacquire", NodeId(1), obj).await;
  let shard = SpiShardId(21);

  assert_eq!(
    mgr
      .acquire(shard, SpiNodeId(2), DeadlineMs(100), 500)
      .await,
    Err(DriverErr::NotLeader { hint: None })
  );

  let first = mgr
    .acquire(shard, SpiNodeId(1), DeadlineMs(100), 500)
    .await
    .unwrap();
  assert_eq!(first.epoch, SpiEpoch(1));

  let second = mgr
    .acquire(shard, SpiNodeId(1), DeadlineMs(200), 500)
    .await
    .unwrap();
  assert_eq!(second.epoch, SpiEpoch(2));

  assert_eq!(
    mgr.check_epoch(shard, first.epoch, DeadlineMs(250)).await,
    Err(DriverErr::StaleEpoch {
      expected: SpiEpoch(2),
      actual: SpiEpoch(1),
    })
  );
  assert_eq!(
    mgr.check_epoch(shard, second.epoch, DeadlineMs(700)).await,
    Err(DriverErr::LeaseExpired)
  );

  let _ = fs::remove_dir_all(&dir);
}
