use std::{
  cell::Cell,
  env, fs,
  path::PathBuf,
  process,
  rc::Rc,
  time::{SystemTime, UNIX_EPOCH},
};

use anydb_cache_hybrid::{HybridCache, open_region_cache};
use anydb_kv_shard::{HotCfg, ShardMgr};
use anydb_mock_obj::MemObjStore;
use anydb_spi_cluster::{DriverErr, LeaseSpi};
use anydb_spi_type::{DeadlineMs, Epoch as SpiEpoch, NodeId as SpiNodeId, ShardId as SpiShardId};
use hio_cache::RegionCfg;
use memento_hash::{NodeId, ShardId};

async fn make_mgr(
  tag: &str,
  node: NodeId,
  obj: MemObjStore,
  clock_ms: Rc<Cell<u64>>,
) -> (PathBuf, ShardMgr<MemObjStore, hio::PlatDriver>) {
  let nonce = SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map_or(0, |d| d.as_nanos());
  let dir = env::temp_dir().join(format!("anydb-shard-spi-{tag}-{}-{nonce}", process::id()));
  let _ = fs::remove_dir_all(&dir);
  let _ = fs::create_dir_all(&dir);
  let driver = hio::try_current_driver().expect("active hio driver");
  let disk = open_region_cache(driver, RegionCfg::new(&dir, 2, 16 * 1024))
    .await
    .unwrap();
  let cache = HybridCache::new(512 * 1024, disk, obj.clone());
  let mgr = ShardMgr::new(node, 500, obj, cache, HotCfg::default())
    .unwrap()
    .with_clock_ms(clock_ms);
  (dir, mgr)
}

#[hio::test]
async fn lease_spi_multi_node_takeover_replay_and_fencing() {
  let obj = MemObjStore::new();
  let clock = Rc::new(Cell::new(100_u64));
  let (dir1, mut mgr1) = make_mgr("takeover-n1", NodeId(1), obj.clone(), Rc::clone(&clock)).await;
  let (dir2, mut mgr2) = make_mgr("takeover-n2", NodeId(2), obj, Rc::clone(&clock)).await;

  let shard = SpiShardId(11);
  let raw_shard = ShardId(shard.0);

  // Node 1 acquires epoch 1 via LeaseSpi, writes a key, and flushes WAL.
  let grant1 = mgr1.acquire(shard, SpiNodeId(1)).await.unwrap();
  assert_eq!(grant1.owner, SpiNodeId(1));
  assert_eq!(grant1.epoch, SpiEpoch(1));
  assert_eq!(grant1.expire_ms, DeadlineMs(600));
  assert_eq!(mgr1.verify(grant1).await.unwrap(), grant1);

  let eng1 = mgr1.engine(raw_shard, 150).unwrap();
  eng1.put(b"k".to_vec(), b"v1".to_vec()).await.unwrap();
  eng1.flush_wal().await.unwrap();
  // Leave an unflushed write so stale revoke would hit the object-store fence.
  eng1.put(b"k".to_vec(), b"stale".to_vec()).await.unwrap();

  // Node 2 cannot acquire while grant1 is active.
  clock.set(200);
  assert_eq!(
    mgr2.acquire(shard, SpiNodeId(2)).await,
    Err(DriverErr::NotLeader {
      hint: Some(SpiNodeId(1)),
    })
  );

  // Node 1 renews grant1 -> grant1_r; replaying old grant1 is rejected.
  let grant1_r = mgr1.renew(grant1).await.unwrap();
  assert_eq!(grant1_r.epoch, SpiEpoch(1));
  assert_eq!(grant1_r.expire_ms, DeadlineMs(700));
  assert!(matches!(
    mgr1.renew(grant1).await,
    Err(DriverErr::InvalidInput(_))
  ));
  assert!(matches!(
    mgr1.revoke(grant1).await,
    Err(DriverErr::InvalidInput(_))
  ));

  // Advance past expiry; Node 2 takes over purely through LeaseSpi::acquire (epoch 2).
  clock.set(700);
  assert_eq!(mgr1.renew(grant1_r).await, Err(DriverErr::LeaseExpired));
  let grant2 = mgr2.acquire(shard, SpiNodeId(2)).await.unwrap();
  assert_eq!(grant2.owner, SpiNodeId(2));
  assert_eq!(grant2.epoch, SpiEpoch(2));
  let eng2 = mgr2.engine(raw_shard, 750).unwrap();
  assert_eq!(eng2.get(b"k").await.unwrap(), Some(b"v1".to_vec()));

  // Node 1 cannot steal active grant2, and stale grant1_r is rejected with StaleEpoch.
  assert_eq!(
    mgr1.acquire(shard, SpiNodeId(1)).await,
    Err(DriverErr::NotLeader {
      hint: Some(SpiNodeId(2)),
    })
  );
  assert_eq!(
    mgr1.renew(grant1_r).await,
    Err(DriverErr::StaleEpoch {
      expected: SpiEpoch(2),
      actual: SpiEpoch(1),
    })
  );
  assert_eq!(
    mgr1.verify(grant1_r).await,
    Err(DriverErr::StaleEpoch {
      expected: SpiEpoch(2),
      actual: SpiEpoch(1),
    })
  );
  assert_eq!(
    mgr1.revoke(grant1_r).await,
    Err(DriverErr::StaleEpoch {
      expected: SpiEpoch(2),
      actual: SpiEpoch(1),
    })
  );

  // Node 2 revokes grant2 cleanly; re-acquiring bumps monotonically to epoch 3.
  mgr2.revoke(grant2).await.unwrap();
  assert!(matches!(
    mgr2.verify(grant2).await,
    Err(DriverErr::NotFound(_))
  ));

  clock.set(1_300);
  let grant3 = mgr2.acquire(shard, SpiNodeId(2)).await.unwrap();
  assert_eq!(grant3.epoch, SpiEpoch(3));
  assert_eq!(grant3.expire_ms, DeadlineMs(1_800));
  let eng3 = mgr2.engine(raw_shard, 1_400).unwrap();
  assert_eq!(eng3.get(b"k").await.unwrap(), Some(b"v1".to_vec()));

  let _ = fs::remove_dir_all(&dir1);
  let _ = fs::remove_dir_all(&dir2);
}

#[hio::test]
async fn lease_spi_allows_delegated_owner_and_tracks_reacquire() {
  let obj = MemObjStore::new();
  let clock = Rc::new(Cell::new(100_u64));
  let (dir, mut mgr) = make_mgr("reacquire", NodeId(1), obj, Rc::clone(&clock)).await;
  let shard = SpiShardId(21);

  // LeaseSpi::acquire supports acquiring for a target owner other than self_node.
  let delegated = mgr.acquire(shard, SpiNodeId(2)).await.unwrap();
  assert_eq!(delegated.owner, SpiNodeId(2));
  assert_eq!(delegated.epoch, SpiEpoch(1));

  // After expiry, self_node takes over at strictly higher epoch 2.
  clock.set(700);
  let self_grant = mgr.acquire(shard, SpiNodeId(1)).await.unwrap();
  assert_eq!(self_grant.owner, SpiNodeId(1));
  assert_eq!(self_grant.epoch, SpiEpoch(2));

  assert_eq!(
    mgr.verify(delegated).await,
    Err(DriverErr::StaleEpoch {
      expected: SpiEpoch(2),
      actual: SpiEpoch(1),
    })
  );

  let _ = fs::remove_dir_all(&dir);
}
