pub mod common;

use core::{
  cell::Cell,
  future::{Future, poll_fn},
  pin::pin,
  task::Poll,
};
use std::{
  env, fs,
  path::PathBuf,
  process,
  rc::Rc,
  time::{Duration, SystemTime, UNIX_EPOCH},
};

use anydb_cache_hybrid::{HybridCache, open_region_cache};
use anydb_cluster_topo::{OverrideReason, TopoOp};
use anydb_kv_lsm::LsmErr;
use anydb_kv_shard::{HotCfg, ShardErr, ShardLeaseClient, ShardMgr};
use anydb_mock_cluster::{MemConsensusCluster, MemConsensusDriver};
use anydb_mock_obj::MemObjStore;
use anydb_spi_cluster::{
  ConsensusDriver, ConsensusEvent, DriverErr, DriverResult, LeaseSpi, ProposalTicket, Slot,
};
use anydb_spi_obj::{DeleteCond, ListPageReq, ObjErr, ObjKey, ObjStore, PutCond};
use anydb_spi_type::{DeadlineMs, Epoch, HlcTs, NodeId, ShardId};
use common::{FaultObjStore, GuardFault};
use hio::{buf::io_align, yield_now};
use hio_cache::RegionCfg;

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

async fn make_mgr(
  tag: &str,
  node: NodeId,
  obj: MemObjStore,
  clock_ms: Rc<Cell<u64>>,
  hot_cfg: HotCfg,
) -> (PathBuf, Rc<ShardMgr<MemObjStore, hio::PlatDriver>>) {
  let nonce = SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map_or(0, |d| d.as_nanos());
  let dir = env::temp_dir().join(format!("anydb-shard-{tag}-{}-{nonce}", process::id()));
  let _ = fs::remove_dir_all(&dir);
  let _ = fs::create_dir_all(&dir);
  let driver = hio::try_current_driver().expect("active hio driver");
  let disk = open_region_cache(driver, RegionCfg::new(&dir, 2, 4 * io_align() as u64))
    .await
    .unwrap();
  let cache = HybridCache::new(512 * 1024, disk);
  let mgr = Rc::new(
    ShardMgr::new(node, 1_000, obj, cache, hot_cfg)
      .unwrap()
      .with_clock_ms(Rc::clone(&clock_ms))
      .with_wall_clock_ms(clock_ms),
  );
  (dir, mgr)
}

#[hio::test]
async fn lease_renew_expiry_takeover_fence_and_drain() {
  let obj = MemObjStore::new();
  let clock_ms = Rc::new(Cell::new(100));
  let (dir1, mgr1) = make_mgr(
    "n1",
    NodeId(1),
    obj.clone(),
    Rc::clone(&clock_ms),
    HotCfg::default(),
  )
  .await;
  let (dir2, mgr2) = make_mgr(
    "n2",
    NodeId(2),
    obj.clone(),
    Rc::clone(&clock_ms),
    HotCfg::default(),
  )
  .await;

  let cluster = MemConsensusCluster::new(&[NodeId(1), NodeId(2), NodeId(3)]);
  let mut c1 = ShardLeaseClient::new(
    Rc::clone(&mgr1),
    AutoPumpDriver {
      cluster: cluster.clone(),
      inner: cluster.driver(NodeId(1)).unwrap(),
    },
  )
  .with_quorum_timeout(Duration::from_millis(80));
  let mut c2 = ShardLeaseClient::new(
    Rc::clone(&mgr2),
    AutoPumpDriver {
      cluster: cluster.clone(),
      inner: cluster.driver(NodeId(2)).unwrap(),
    },
  )
  .with_quorum_timeout(Duration::from_millis(80));

  let shard = ShardId(7);
  let grant1 = c1.acquire(shard).await.unwrap();
  assert_eq!(grant1.owner, NodeId(1));
  assert_eq!(grant1.epoch, Epoch(1));
  assert!(grant1.expire_ms > DeadlineMs(100) && grant1.expire_ms <= DeadlineMs(1_100));

  let key = ObjKey::parse("shard/7/read.guard").unwrap();
  let first = obj.get(&key).await.unwrap();
  assert_eq!(first.meta.epoch, grant1.epoch);
  assert_eq!(&first.data[..4], b"ARG3");
  assert_eq!(first.data.len(), 84);
  assert_eq!(&first.data[12..], &[0; 72]);
  let old = mgr1
    .admit_read(shard, grant1.epoch, HlcTs::ZERO, 100)
    .unwrap();

  clock_ms.set(500);
  let renewed = c1.renew(grant1).await.unwrap();
  assert!(renewed.expire_ms > grant1.expire_ms);
  mgr1.validate_read(&old, grant1.expire_ms.0).unwrap();
  assert_eq!(
    mgr1.validate_read(&old, renewed.expire_ms.0),
    Err(ShardErr::LeaseExpired(shard))
  );
  let _ = c2.authoritative_view(shard).unwrap();

  let eng1 = mgr1.engine(shard, 600).unwrap();
  eng1.put(b"k".to_vec(), b"v1".to_vec()).await.unwrap();
  eng1.flush_wal().await.unwrap();

  // Isolated Node 1 cannot renew locally (NoQuorum) while {2, 3} retain majority.
  cluster.isolate(&[NodeId(1)], &[NodeId(2), NodeId(3)]);
  clock_ms.set(1_200);
  assert_eq!(c1.renew(renewed).await, Err(DriverErr::NoQuorum));

  // Node 2 takes over across majority {2, 3} once Node 1's lease expires.
  clock_ms.set(1_600);
  // Simulate pre-upgrade data with a manifest and WAL but no coverage record.
  assert!(
    obj
      .delete(&key, DeleteCond::if_version(first.meta.version))
      .await
      .unwrap()
  );
  let grant2 = c2.acquire(shard).await.unwrap();
  assert_eq!(grant2.owner, NodeId(2));
  assert_eq!(grant2.epoch, Epoch(2));
  let second = obj.get(&key).await.unwrap();
  assert_eq!(second.data, first.data);
  assert_eq!(second.meta.epoch, grant2.epoch);
  assert!(matches!(
    mgr2.validate_read(&old, 1_700),
    Err(ShardErr::Fenced { .. })
  ));
  let fresh = mgr2
    .admit_read(shard, grant2.epoch, HlcTs::ZERO, 1_700)
    .unwrap();
  mgr2.validate_read(&fresh, 1_700).unwrap();
  let eng2 = mgr2.engine(shard, 1_700).unwrap();
  assert_eq!(eng2.get(b"k").await.unwrap(), Some(b"v1".to_vec()));

  // Old owner write rejected by atomic EpochFence even before c1 detects lease revocation.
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

  // Healed Node 1 is fenced at StaleEpoch (closing eng1), and expired grant2 cannot renew.
  cluster.heal();
  assert_eq!(
    c1.renew(renewed).await,
    Err(DriverErr::StaleEpoch {
      expected: Epoch(2),
      actual: Epoch(1),
    })
  );
  assert!(eng1.is_closed());
  clock_ms.set(grant2.expire_ms.0);
  assert_eq!(c2.renew(grant2).await, Err(DriverErr::LeaseExpired));
  assert!(
    mgr2.lease(shard).is_none(),
    "expired lease must be evicted from ShardMgr"
  );

  // Re-acquire fresh epoch before graceful drain, then flush SST and remove shard locally.
  clock_ms.set(grant2.expire_ms.0 + 100);
  let grant3 = c2.acquire(shard).await.unwrap();
  assert_eq!(grant3.epoch, Epoch(3));
  let now = clock_ms.get();
  let third = obj.get(&key).await.unwrap();
  assert_eq!(third.data, second.data);
  assert_eq!(third.meta.epoch, grant3.epoch);
  assert!(matches!(
    mgr2.validate_read(&fresh, now),
    Err(ShardErr::Fenced { .. })
  ));
  assert!(matches!(
    mgr2.admit_read(shard, grant2.epoch, HlcTs::ZERO, now),
    Err(ShardErr::Fenced { .. })
  ));
  let at_floor = mgr2
    .admit_read(shard, grant3.epoch, HlcTs::ZERO, now)
    .unwrap();
  let also = mgr2
    .admit_read(shard, grant3.epoch, HlcTs::ZERO, now)
    .unwrap();
  drop(also);
  mgr2.validate_read(&at_floor, now).unwrap();
  for ms in [100, 500] {
    let read = mgr2
      .admit_read(shard, grant3.epoch, HlcTs::new(ms, 0), now)
      .unwrap();
    mgr2.validate_read(&read, now).unwrap();
  }
  let latest = mgr2
    .admit_read(shard, grant3.epoch, HlcTs::new(u64::MAX, u32::MAX), now)
    .unwrap();
  mgr2.validate_read(&latest, now).unwrap();
  assert!(matches!(
    obj
      .put(
        &key,
        &first.data,
        PutCond::if_version(third.meta.version).with_fence("shard:7", grant2.epoch)
      )
      .await,
    Err(ObjErr::StaleEpoch { .. })
  ));
  assert!(matches!(
    obj
      .put(
        &key,
        &first.data,
        PutCond::if_version(second.meta.version).with_fence("shard:7", grant3.epoch)
      )
      .await,
    Err(ObjErr::VersionConflict { .. })
  ));
  assert_eq!(obj.get(&key).await.unwrap(), third);
  let eng2 = mgr2.engine(shard, grant2.expire_ms.0 + 150).unwrap();
  eng2.put(b"k2".to_vec(), b"v2".to_vec()).await.unwrap();
  mgr2.drain_shard(shard).await.unwrap();
  assert_eq!(
    mgr2.validate_read(&at_floor, now),
    Err(ShardErr::ShardNotHeld(shard))
  );
  assert!(matches!(
    mgr2.engine(shard, grant2.expire_ms.0 + 200),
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
  let clock_ms = Rc::new(Cell::new(100));
  let (dir, mgr) = make_mgr("hot", NodeId(1), obj, clock_ms, hot_cfg).await;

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
      assert_eq!(target_shard, ShardId(9));
      assert_eq!(entry.owner, NodeId(3));
      assert_eq!(entry.epoch, Epoch(10));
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

#[hio::test]
async fn os3_05_open_shard_enables_bg_wal_flusher_without_manual_flush() {
  let obj = MemObjStore::new();
  let clock_ms = Rc::new(Cell::new(100));
  let (dir, mgr) = make_mgr(
    "bg-wal",
    NodeId(1),
    obj.clone(),
    Rc::clone(&clock_ms),
    HotCfg::default(),
  )
  .await;

  let cluster = MemConsensusCluster::new(&[NodeId(1), NodeId(2), NodeId(3)]);
  let mut cli = ShardLeaseClient::new(
    Rc::clone(&mgr),
    AutoPumpDriver {
      cluster: cluster.clone(),
      inner: cluster.driver(NodeId(1)).unwrap(),
    },
  )
  .with_quorum_timeout(Duration::from_millis(80));

  let shard = ShardId(9);
  let _grant = cli.acquire(shard).await.unwrap();
  let eng = mgr.engine(shard, 100).unwrap();

  // Default LsmCfg `wal_group_max_bytes` is 64 KiB; 64 x 1 KiB puts cross the threshold once.
  let val = vec![b'w'; 1024];
  for i in 0_u32..64 {
    let key = format!("bg_wal_{i:04}").into_bytes();
    let _ = eng.put(key, val.clone()).await.unwrap();
  }
  // Background flusher runs asynchronously rather than inline-stalling the write batch.
  assert_eq!(eng.async_loss_window().durable_seq, 0);

  for _ in 0..32 {
    yield_now().await;
    if eng.durable_wal_seq() >= 64 {
      break;
    }
  }
  assert!(
    eng.durable_wal_seq() >= 64,
    "expected background WAL flusher to persist seq >= 64 without manual flush_wal, got {}",
    eng.durable_wal_seq()
  );
  let wal_page = obj
    .list_page(&ListPageReq::prefix("shard/9/wal/", 32))
    .await
    .unwrap();
  assert!(
    !wal_page.item_li.is_empty(),
    "expected persisted WAL objects under shard/9/wal/"
  );

  mgr.drain_shard(shard).await.unwrap();
  let _ = fs::remove_dir_all(&dir);
}

#[hio::test]
async fn ul1_24_unproven_floor_prevents_service_publication() {
  let obj = MemObjStore::new();
  let clock = Rc::new(Cell::new(100));
  let (dir, mgr) = make_mgr(
    "unproven-floor",
    NodeId(1),
    obj.clone(),
    Rc::clone(&clock),
    HotCfg::default(),
  )
  .await;
  let cluster = MemConsensusCluster::new(&[NodeId(1), NodeId(2), NodeId(3)]);
  let mut client = ShardLeaseClient::new(
    Rc::clone(&mgr),
    AutoPumpDriver {
      cluster: cluster.clone(),
      inner: cluster.driver(NodeId(1)).unwrap(),
    },
  );
  let shard = ShardId(9);
  let key = ObjKey::parse("shard/9/read.guard").unwrap();
  let grant = client.acquire(shard).await.unwrap();
  client.revoke(grant).await.unwrap();
  let mut bad = obj.get(&key).await.unwrap();
  clock.set(grant.expire_ms.0 + 100);
  // Valid checksums and an arbitrary nonzero sequence never prove coverage.
  for (coverage, ms, logical) in [
    (0_u64, 1_u64, 0_u32),
    (42, 500, 0),
    (u64::MAX, 0, 1),
    (42, 0, 0),
  ] {
    bad.data[12..20].copy_from_slice(&coverage.to_be_bytes());
    bad.data[20..28].copy_from_slice(&ms.to_be_bytes());
    bad.data[28..32].copy_from_slice(&logical.to_be_bytes());
    let epoch = client
      .authoritative_view(shard)
      .unwrap()
      .unwrap()
      .fenced_epoch;
    bad.meta = obj
      .put(
        &key,
        &bad.data,
        PutCond::if_version(bad.meta.version).with_fence("shard:9", epoch),
      )
      .await
      .unwrap();
    assert!(matches!(client.acquire(shard).await, Err(DriverErr::Io(_))));
    assert!(mgr.lease(shard).is_none());
    assert!(
      client
        .authoritative_view(shard)
        .unwrap()
        .unwrap()
        .serviceable
        .is_none()
    );
    assert_eq!(obj.get(&key).await.unwrap(), bad);
  }
  let _ = fs::remove_dir_all(&dir);
}

#[hio::test]
async fn ul1_24_incomplete_guard_evidence_blocks_publication_until_reacquired() {
  let store = MemObjStore::new();
  let obj = FaultObjStore::new(store.clone());
  let clock = Rc::new(Cell::new(100));
  let (dir, mgr) = common::make_mgr(
    "guard-receipt",
    NodeId(1),
    1_000,
    obj.clone(),
    Rc::clone(&clock),
  )
  .await;
  let cluster = MemConsensusCluster::new(&[NodeId(1), NodeId(2), NodeId(3)]);
  let mut client = ShardLeaseClient::new(
    Rc::clone(&mgr),
    AutoPumpDriver {
      cluster: cluster.clone(),
      inner: cluster.driver(NodeId(1)).unwrap(),
    },
  );
  let shard = ShardId(24);
  let key = ObjKey::parse("shard/24/read.guard").unwrap();
  // `ShardMgr` enforces `UserKeyPrefix`, so persisted SST keys carry a 13-byte MVCC trailer.
  let data_key: &[u8] = b"key\xff\xff\xff\xff\xff\xff\xff\xfe\xff\xff\xff\xff\x01";
  let grant = client.acquire(shard).await.unwrap();
  let old = mgr
    .admit_read(shard, grant.epoch, HlcTs::new(100, 0), clock.get())
    .unwrap();
  mgr
    .engine_live(shard)
    .unwrap()
    .put(data_key.to_vec(), b"before".to_vec())
    .await
    .unwrap();
  client.revoke(grant).await.unwrap();
  clock.set(grant.expire_ms.0 + 100);
  let mut previous = store.get(&key).await.unwrap();
  let published = client.published_serviceable_cnt();
  for fault in [
    GuardFault::ReadSize,
    GuardFault::ReplyVersion(previous.meta.version),
    GuardFault::ReplyVersion(u64::MAX),
    GuardFault::ReplySize,
    GuardFault::ReplyChecksum,
    GuardFault::LostReply,
    GuardFault::ReadbackMissing,
    GuardFault::ReadbackEpoch,
    GuardFault::ReadbackNewOwner,
    GuardFault::ReadbackPayload,
  ] {
    obj.guard_fault.set(Some(fault));
    let result = client.acquire(shard).await;
    assert_eq!(obj.guard_fault.get(), None);
    assert_eq!(
      client.published_serviceable_cnt(),
      published,
      "{fault:?}: {result:?}"
    );
    assert!(mgr.lease(shard).is_none());
    let view = client
      .authoritative_sync_view(shard)
      .await
      .unwrap()
      .unwrap();
    assert!(view.serviceable.is_none());
    if fault == GuardFault::ReadbackNewOwner {
      assert_eq!(
        result,
        Err(DriverErr::StaleEpoch {
          expected: Epoch(view.fenced_epoch.0 + 1),
          actual: view.fenced_epoch,
        })
      );
    } else {
      assert!(
        matches!(result, Err(DriverErr::Io(_))),
        "{fault:?}: {result:?}"
      );
    }
    let durable = store.get(&key).await.unwrap();
    if fault == GuardFault::ReadSize {
      assert_eq!(durable, previous);
    } else {
      assert_eq!(durable.meta.epoch, view.fenced_epoch);
      assert!(durable.meta.version > previous.meta.version);
      assert_eq!(durable.data, previous.data);
    }
    previous = durable;
  }
  let current = client.acquire(shard).await.unwrap();
  assert_eq!(client.published_serviceable_cnt(), published + 1);
  assert!(current.epoch > previous.meta.epoch);
  assert!(matches!(
    mgr.validate_read(&old, clock.get()),
    Err(ShardErr::Fenced { .. })
  ));
  let guard = mgr
    .admit_read(shard, current.epoch, HlcTs::ZERO, clock.get())
    .unwrap();
  let value = mgr.engine_live(shard).unwrap().get(data_key).await.unwrap();
  mgr.validate_read(&guard, clock.get()).unwrap();
  assert_eq!(value, Some(b"before".to_vec()));
  client.revoke(current).await.unwrap();
  let _ = fs::remove_dir_all(&dir);
}

#[hio::test]
async fn ul1_41_delayed_drain_preserves_reacquired_shard() {
  let obj = common::FaultObjStore::new(MemObjStore::new());
  let clock = Rc::new(Cell::new(100));
  let (dir, mgr) = common::make_mgr(
    "drain-race",
    NodeId(1),
    1_000,
    obj.clone(),
    Rc::clone(&clock),
  )
  .await;
  let cluster = MemConsensusCluster::new(&[NodeId(1), NodeId(2), NodeId(3)]);
  let mut client = ShardLeaseClient::new(
    Rc::clone(&mgr),
    AutoPumpDriver {
      cluster: cluster.clone(),
      inner: cluster.driver(NodeId(1)).unwrap(),
    },
  );
  let shard = ShardId(41);
  // `ShardMgr` enforces `UserKeyPrefix`, so persisted SST keys carry a 13-byte MVCC trailer.
  let data_key: &[u8] = b"key\xff\xff\xff\xff\xff\xff\xff\xfe\xff\xff\xff\xff\x01";
  let first = client.acquire(shard).await.unwrap();
  let old = mgr.engine_live(shard).unwrap();
  let guard = mgr
    .admit_read(shard, first.epoch, HlcTs::ZERO, clock.get())
    .unwrap();
  old
    .put(data_key.to_vec(), b"before".to_vec())
    .await
    .unwrap();
  obj.defer_edit_reply.set(true);
  let mut drain = pin!(mgr.drain_shard(shard));
  poll_fn(|cx| {
    assert!(
      drain.as_mut().poll(cx).is_pending(),
      "drain returned before the deferred reply"
    );
    if obj.defer_edit_reply.get() {
      Poll::Pending
    } else {
      Poll::Ready(())
    }
  })
  .await;
  assert_eq!(
    mgr.validate_read(&guard, clock.get()),
    Err(ShardErr::Draining(shard))
  );
  clock.set(first.expire_ms.0 + 100);
  let next = client.acquire(shard).await.unwrap();
  assert!(next.epoch > first.epoch);
  let fresh = mgr
    .admit_read(shard, next.epoch, HlcTs::ZERO, clock.get())
    .unwrap();
  drain.await.unwrap();
  assert!(old.is_closed());
  assert_eq!(mgr.lease(shard).unwrap().epoch, next.epoch);
  mgr.validate_read(&fresh, clock.get()).unwrap();
  assert!(matches!(
    mgr.validate_read(&guard, clock.get()),
    Err(ShardErr::Fenced { .. })
  ));
  let current = mgr.engine_live(shard).unwrap();
  assert_eq!(
    current.get(data_key).await.unwrap(),
    Some(b"before".to_vec())
  );
  current
    .put(data_key.to_vec(), b"after".to_vec())
    .await
    .unwrap();
  assert_eq!(
    current.get(data_key).await.unwrap(),
    Some(b"after".to_vec())
  );
  mgr.drain_shard(shard).await.unwrap();
  assert!(mgr.lease(shard).is_none());
  let _ = fs::remove_dir_all(&dir);
}

#[path = "shard_test/read_floor.rs"]
mod read_floor;
#[path = "shard_test/read_roster.rs"]
mod read_roster;
#[path = "shard_test/read_roster_faults.rs"]
mod read_roster_faults;
#[path = "shard_test/read_upper.rs"]
mod read_upper;
