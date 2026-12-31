//! Persistent fixed-read bounds across lease changes and incomplete receipts.

use super::*;

#[hio::test]
async fn st1_05_fixed_read_reserves_once_and_cold_owner_inherits_the_ceiling() {
  let obj = MemObjStore::new();
  let clock = Rc::new(Cell::new(100));
  let shard = ShardId(51);
  let key = ObjKey::parse("shard/51/read.guard").unwrap();
  let cluster = MemConsensusCluster::new(&[NodeId(1), NodeId(2), NodeId(3)]);
  let driver = |id| AutoPumpDriver {
    cluster: cluster.clone(),
    inner: cluster.driver(NodeId(id)).unwrap(),
  };
  let (dir, mgr) = make_mgr(
    "reserved",
    NodeId(1),
    obj.clone(),
    Rc::clone(&clock),
    HotCfg::default(),
  )
  .await;
  let mut client = ShardLeaseClient::new(Rc::clone(&mgr), driver(1));
  let first = client.acquire(shard).await.unwrap();
  let guard = |ts| mgr.admit_read(shard, first.epoch, ts, clock.get()).unwrap();
  let initial = obj.get(&key).await.unwrap();
  assert_eq!(&initial.data[..4], b"ARG3");
  assert_eq!(initial.data.len(), 56);
  mgr.reserve_read(&guard(HlcTs::ZERO)).await.unwrap();
  mgr
    .reserve_read(&guard(HlcTs::new(u64::MAX, u32::MAX)))
    .await
    .unwrap();
  assert_eq!(mgr.served_through(shard, first.epoch).unwrap(), HlcTs::ZERO);
  assert_eq!(obj.get(&key).await.unwrap(), initial);

  let fixed = guard(HlcTs::new(150, 9));
  mgr.reserve_read(&fixed).await.unwrap();
  let reserved = obj.get(&key).await.unwrap();
  assert_eq!(&reserved.data[..4], b"ARG3");
  assert_eq!(reserved.data.len(), 56);
  assert_eq!(&reserved.data[4..32], &initial.data[4..32]);
  let ceiling = HlcTs::new(
    u64::from_be_bytes(reserved.data[32..40].try_into().unwrap()),
    0,
  );
  let later = HlcTs::new(150, 10);
  assert!(ceiling > later);
  assert_eq!(
    mgr.served_through(shard, first.epoch).unwrap(),
    HlcTs::new(150, 9)
  );
  mgr.reserve_read(&guard(later)).await.unwrap();
  mgr.reserve_read(&fixed).await.unwrap();
  assert_eq!(mgr.served_through(shard, first.epoch).unwrap(), later);
  assert_eq!(obj.get(&key).await.unwrap(), reserved);

  client.revoke(first).await.unwrap();
  clock.set(first.expire_ms.0 + 100);
  let (dir2, next) = make_mgr(
    "inherit",
    NodeId(2),
    obj.clone(),
    Rc::clone(&clock),
    HotCfg::default(),
  )
  .await;
  let mut successor = ShardLeaseClient::new(Rc::clone(&next), driver(2));
  let second = successor.acquire(shard).await.unwrap();
  assert!(second.epoch > first.epoch);
  assert!(matches!(
    next.reserve_read(&fixed).await,
    Err(ShardErr::Fenced { .. })
  ));
  assert!(matches!(
    next.served_through(shard, first.epoch),
    Err(ShardErr::Fenced { .. })
  ));
  assert_eq!(next.served_through(shard, second.epoch).unwrap(), ceiling);
  let historical = next
    .admit_read(shard, second.epoch, HlcTs::ZERO, clock.get())
    .unwrap();
  next.reserve_read(&historical).await.unwrap();
  assert_eq!(obj.get(&key).await.unwrap().data, reserved.data);
  let beyond = HlcTs::new(ceiling.physical_ms, 1);
  let read = next
    .admit_read(shard, second.epoch, beyond, clock.get())
    .unwrap();
  next.reserve_read(&read).await.unwrap();
  assert_eq!(next.served_through(shard, second.epoch).unwrap(), beyond);
  assert_ne!(obj.get(&key).await.unwrap().data, reserved.data);
  clock.set(second.expire_ms.0);
  assert_eq!(
    next.reserve_read(&read).await,
    Err(ShardErr::LeaseExpired(shard))
  );
  assert_eq!(
    next.served_through(shard, second.epoch),
    Err(ShardErr::LeaseExpired(shard))
  );
  let _ = fs::remove_dir_all(dir);
  let _ = fs::remove_dir_all(dir2);
}

#[hio::test]
async fn st1_05_uncertain_window_cannot_be_overwritten_in_the_same_epoch() {
  let store = MemObjStore::new();
  let obj = FaultObjStore::new(store.clone());
  let clock = Rc::new(Cell::new(100));
  let (dir, mgr) = common::make_mgr(
    "window-fault",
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
      inner: cluster.driver(NodeId(1)).unwrap(),
      cluster,
    },
  );
  let shard = ShardId(52);
  let key = ObjKey::parse("shard/52/read.guard").unwrap();
  for fault in [
    GuardFault::LostReply,
    GuardFault::ReadbackMissing,
    GuardFault::ReplyChecksum,
    GuardFault::ReadbackPayload,
  ] {
    let grant = client.acquire(shard).await.unwrap();
    let previous = mgr.served_through(shard, grant.epoch).unwrap();
    let ts = HlcTs::new(clock.get(), 7);
    assert!(ts > previous);
    let guard = mgr.admit_read(shard, grant.epoch, ts, clock.get()).unwrap();
    obj.guard_fault.set(Some(fault));
    assert!(matches!(
      mgr.reserve_read(&guard).await,
      Err(ShardErr::ReadProtection { .. })
    ));
    assert_eq!(obj.guard_fault.get(), None);
    let written = store.get(&key).await.unwrap();
    assert_eq!(&written.data[..4], b"ARG3");
    assert_eq!(written.data.len(), 56);
    assert_eq!(mgr.served_through(shard, grant.epoch).unwrap(), previous);
    assert!(matches!(
      mgr.reserve_read(&guard).await,
      Err(ShardErr::ReadProtection { .. })
    ));
    assert_eq!(store.get(&key).await.unwrap(), written);
    client.revoke(grant).await.unwrap();
    clock.set(grant.expire_ms.0 + 100);
  }
  let grant = client.acquire(shard).await.unwrap();
  let read = mgr
    .admit_read(shard, grant.epoch, HlcTs::new(clock.get(), 1), clock.get())
    .unwrap();
  obj.arm_put_hang();
  {
    let mut pending = pin!(mgr.reserve_read(&read));
    poll_fn(|cx| {
      assert!(pending.as_mut().poll(cx).is_pending());
      Poll::Ready(())
    })
    .await;
  }
  obj.clear_faults();
  let durable = store.get(&key).await.unwrap();
  assert!(matches!(
    mgr.reserve_read(&read).await,
    Err(ShardErr::ReadProtection { .. })
  ));
  assert_eq!(store.get(&key).await.unwrap(), durable);
  let _ = fs::remove_dir_all(dir);
}

#[hio::test]
async fn st1_05_malformed_read_ceiling_cannot_be_downgraded_or_replaced() {
  let obj = MemObjStore::new();
  let clock = Rc::new(Cell::new(100));
  let (dir, mgr) = make_mgr(
    "bad-ceiling",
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
      inner: cluster.driver(NodeId(1)).unwrap(),
      cluster,
    },
  );
  let shard = ShardId(53);
  let key = ObjKey::parse("shard/53/read.guard").unwrap();
  let first = client.acquire(shard).await.unwrap();
  let read = mgr
    .admit_read(shard, first.epoch, HlcTs::new(100, 3), clock.get())
    .unwrap();
  mgr.reserve_read(&read).await.unwrap();
  client.revoke(first).await.unwrap();
  clock.set(first.expire_ms.0 + 100);
  let mut previous = obj.get(&key).await.unwrap();
  let valid = previous.data.clone();
  // Each mutation carries a valid object checksum. The record itself is invalid.
  for index in [
    None,
    Some(3),
    Some(11),
    Some(12),
    Some(31),
    Some(40),
    Some(48),
  ] {
    let mut bytes = valid.clone();
    match index {
      None => bytes.truncate(32),
      Some(3) => bytes[3] = b'1',
      Some(i) => bytes[i] ^= 1,
    }
    let epoch = client
      .authoritative_view(shard)
      .unwrap()
      .unwrap()
      .fenced_epoch;
    previous.meta = obj
      .put(
        &key,
        &bytes,
        PutCond::if_version(previous.meta.version).with_fence("shard:53", epoch),
      )
      .await
      .unwrap();
    previous.data = bytes;
    assert!(matches!(client.acquire(shard).await, Err(DriverErr::Io(_))));
    assert!(mgr.lease(shard).is_none());
    assert_eq!(obj.get(&key).await.unwrap(), previous);
  }
  let _ = fs::remove_dir_all(dir);
}

#[hio::test]
async fn expired_reader_does_not_discard_a_confirmed_ceiling() {
  use anydb_kv_shard::{CoverageMember, CoverageRoster, ReaderRegReq};

  let obj = FaultObjStore::new(MemObjStore::new());
  let clock = Rc::new(Cell::new(100));
  let (dir, mgr) = common::make_mgr(
    "window-expiry",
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
      inner: cluster.driver(NodeId(1)).unwrap(),
      cluster,
    },
  );
  let shard = ShardId(15);
  let grant = client.acquire(shard).await.unwrap();
  let epoch = grant.epoch;
  let member = CoverageMember {
    node_id: NodeId(1),
    core_id: 0,
    keyspace_id: 1,
  };
  mgr
    .set_coverage_roster(
      shard,
      epoch,
      CoverageRoster {
        coverage_ver: 1,
        member_li: vec![member],
      },
    )
    .await
    .unwrap();
  let lease = mgr
    .register_reader(&ReaderRegReq {
      shard,
      epoch,
      reader_id: 1,
      member,
      read_ts: HlcTs::new(100, 1),
      ttl_ms: 20,
    })
    .await
    .unwrap();
  let read = mgr.admit_registered_read(&lease, clock.get()).unwrap();
  *obj.guard_put_clock_bump.borrow_mut() = Some((Rc::clone(&clock), 20));
  assert_eq!(
    mgr.reserve_read(&read).await,
    Err(ShardErr::LeaseExpired(shard))
  );
  assert_eq!(mgr.served_through(shard, epoch).unwrap(), HlcTs::ZERO);
  let ts = HlcTs::new(130, 1);
  let fresh = mgr.admit_read(shard, epoch, ts, clock.get()).unwrap();
  mgr.reserve_read(&fresh).await.unwrap();
  assert_eq!(mgr.served_through(shard, epoch).unwrap(), ts);
  let _ = fs::remove_dir_all(dir);
}

#[hio::test]
async fn st1_05_legacy_guard_frames_are_rejected_on_takeover() {
  let obj = MemObjStore::new();
  let clock = Rc::new(Cell::new(100));
  let (dir, mgr) = make_mgr(
    "legacy-guard",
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
      inner: cluster.driver(NodeId(1)).unwrap(),
      cluster,
    },
  );
  let shard = ShardId(54);
  let key = ObjKey::parse("shard/54/read.guard").unwrap();
  let first = client.acquire(shard).await.unwrap();
  client.revoke(first).await.unwrap();
  clock.set(first.expire_ms.0 + 100);
  let mut previous = obj.get(&key).await.unwrap();
  // Complete legacy frames: ARG1 without a ceiling, ARG2 with a nonzero ceiling.
  let mut arg1 = vec![0_u8; 32];
  arg1[..4].copy_from_slice(b"ARG1");
  arg1[4..12].copy_from_slice(&shard.0.to_be_bytes());
  let mut arg2 = vec![0_u8; 40];
  arg2[..4].copy_from_slice(b"ARG2");
  arg2[4..12].copy_from_slice(&shard.0.to_be_bytes());
  arg2[32..40].copy_from_slice(&1_u64.to_be_bytes());
  for legacy in [arg1, arg2] {
    let epoch = client
      .authoritative_view(shard)
      .unwrap()
      .unwrap()
      .fenced_epoch;
    previous.meta = obj
      .put(
        &key,
        &legacy,
        PutCond::if_version(previous.meta.version).with_fence("shard:54", epoch),
      )
      .await
      .unwrap();
    previous.data = legacy;
    assert!(matches!(client.acquire(shard).await, Err(DriverErr::Io(_))));
    assert!(mgr.lease(shard).is_none());
    assert_eq!(obj.get(&key).await.unwrap(), previous);
  }
  let _ = fs::remove_dir_all(dir);
}
