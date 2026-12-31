//! In-flight fencing, state tracking, and non-blocking drain fence checks for IF275.

use core::{
  cell::Cell,
  error::Error,
  future::{Future, poll_fn},
  pin::pin,
  task::Poll,
};
use std::{fs, rc::Rc, time::Duration};

use anydb_kv_shard::{ReadGuardLoss, ReadGuardPhase, ReadGuardState, ShardErr, ShardLeaseClient};
use anydb_mock_cluster::MemConsensusCluster;
use anydb_mock_obj::MemObjStore;
use anydb_spi_cluster::{DriverErr, LeaseSpi};
use anydb_spi_type::{Epoch, HlcTs, NodeId, ShardId};

use super::{
  common::{ClusterLeaseHarness, FaultObjStore, GuardFault, SharedWitnessDriver, make_mgr},
  support::{AutoPumpDriver, read_protection_reason},
};

#[hio::test]
async fn if275_inflight_renew_and_verify_fence_on_guard_loss() -> Result<(), Box<dyn Error>> {
  let store = MemObjStore::new();
  let obj = FaultObjStore::new(store.clone());
  let mut h = ClusterLeaseHarness::start(3).await;
  let mut c1 = h
    .make_client(
      "if275-r1",
      0,
      obj.clone(),
      1_000,
      Duration::from_millis(200),
    )
    .await;
  let mgr1 = Rc::clone(c1.shard_mgr());

  // A renew that loses the read guard receipt in flight must fence instead of NoQuorum.
  let shard = ShardId(2790);
  let grant1 = c1.acquire(shard).await?;
  let epoch1 = grant1.epoch;
  let t0 = h.clock_ms.get();
  let read = mgr1.admit_read(shard, epoch1, HlcTs::new(t0, 5), t0)?;
  h.set_isolated(NodeId(1), true);
  // The scoped future keeps the mutable client borrow alive until it resolves.
  let (renew_res, loss) = {
    let mut renew_fut = pin!(c1.renew(grant1));
    poll_fn(|cx| {
      assert!(renew_fut.as_mut().poll(cx).is_pending());
      Poll::Ready(())
    })
    .await;
    obj.guard_fault.set(Some(GuardFault::LostReply));
    assert!(matches!(
      mgr1.reserve_read(&read).await,
      Err(ShardErr::ReadProtection { .. })
    ));
    assert_eq!(obj.guard_fault.get(), None);
    let loss = mgr1
      .unconfirmed_read_guard(shard, epoch1)
      .ok_or("in-flight renew race records loss")?;
    (renew_fut.await, loss)
  };
  assert_eq!(renew_res, Err(DriverErr::Fenced));
  assert_eq!(
    mgr1.lease(shard).ok_or("missing mgr1 lease")?.expire_ms,
    grant1.expire_ms.0
  );
  assert_eq!(
    mgr1.unconfirmed_read_guard(shard, epoch1).as_deref(),
    Some(loss.as_str())
  );
  h.set_isolated(NodeId(1), false);
  let view = c1
    .authoritative_sync_view(shard)
    .await?
    .ok_or("missing c1 sync view")?;
  assert_eq!(
    view.serviceable.map(|s| (s.owner, s.epoch)),
    Some((NodeId(1), epoch1))
  );
  assert_eq!(c1.renew(grant1).await, Err(DriverErr::Fenced));
  assert_eq!(c1.verify(grant1).await, Err(DriverErr::Fenced));

  // A verify whose sync_view loses the read guard receipt must fence too.
  let vshard = ShardId(2791);
  let vgrant = c1.acquire(vshard).await?;
  let vnow = h.clock_ms.get();
  let vread = mgr1.admit_read(vshard, vgrant.epoch, HlcTs::new(vnow, 7), vnow)?;
  let verify_res = {
    let mut verify_fut = pin!(c1.verify(vgrant));
    poll_fn(|cx| {
      assert!(verify_fut.as_mut().poll(cx).is_pending());
      Poll::Ready(())
    })
    .await;
    obj.guard_fault.set(Some(GuardFault::LostReply));
    assert!(matches!(
      mgr1.reserve_read(&vread).await,
      Err(ShardErr::ReadProtection { .. })
    ));
    assert_eq!(obj.guard_fault.get(), None);
    verify_fut.await
  };
  assert_eq!(verify_res, Err(DriverErr::Fenced));
  assert!(mgr1.unconfirmed_read_guard(vshard, vgrant.epoch).is_some());
  assert_eq!(c1.verify(vgrant).await, Err(DriverErr::Fenced));
  h.shutdown().await;
  Ok(())
}

#[hio::test]
async fn if275_read_guard_state_tracks_pending_then_first_loss() -> Result<(), Box<dyn Error>> {
  let store = MemObjStore::new();
  let obj = FaultObjStore::new(store.clone());
  let clock = Rc::new(Cell::new(100));
  let (dir, mgr) = make_mgr(
    "if275-state-view",
    NodeId(1),
    5_000,
    obj.clone(),
    Rc::clone(&clock),
  )
  .await;
  let cluster = MemConsensusCluster::new(&[NodeId(1), NodeId(2), NodeId(3)]);
  let mut client = ShardLeaseClient::new(
    Rc::clone(&mgr),
    AutoPumpDriver {
      cluster: cluster.clone(),
      inner: cluster
        .driver(NodeId(1))
        .ok_or("missing driver for node 1")?,
    },
  );
  let shard = ShardId(2800);
  let grant = client.acquire(shard).await?;
  let epoch = grant.epoch;
  assert_eq!(
    mgr.read_guard_state(shard, epoch),
    Some(ReadGuardState::Ready)
  );
  assert_eq!(mgr.read_guard_state(shard, Epoch(epoch.0 + 1)), None);

  let read = mgr.admit_read(shard, epoch, HlcTs::new(clock.get(), 1), clock.get())?;
  obj.arm_put_hang();
  {
    let mut pending = pin!(mgr.reserve_read(&read));
    poll_fn(|cx| {
      assert!(pending.as_mut().poll(cx).is_pending());
      Poll::Ready(())
    })
    .await;
    assert_eq!(
      mgr.read_guard_state(shard, epoch),
      Some(ReadGuardState::Pending {
        phase: ReadGuardPhase::PublishCeiling,
      })
    );
    assert!(mgr.read_guard_in_flight(shard, epoch));
    assert_eq!(mgr.read_guard_loss(shard, epoch), None);
    assert_eq!(mgr.unconfirmed_read_guard(shard, epoch), None);
  }
  obj.clear_faults();
  let expected = ReadGuardLoss {
    shard,
    epoch,
    phase: ReadGuardPhase::PublishCeiling,
    reason: "cancelled while awaiting read guard receipt".into(),
  };
  assert_eq!(
    mgr.read_guard_state(shard, epoch),
    Some(ReadGuardState::Lost(expected.clone()))
  );
  assert_eq!(mgr.read_guard_loss(shard, epoch), Some(expected.clone()));
  assert!(!mgr.read_guard_in_flight(shard, epoch));
  let loss = mgr
    .unconfirmed_read_guard(shard, epoch)
    .ok_or("missing unconfirmed read guard loss")?;
  assert_eq!(loss, expected.detail());
  let reason = read_protection_reason(
    mgr
      .reserve_read(&read)
      .await
      .err()
      .ok_or("expected unconfirmed ceiling error")?,
  )?;
  assert!(reason.contains("unconfirmed read ceiling"), "{reason}");
  assert!(reason.contains(&loss), "{reason}");
  assert_eq!(
    mgr.read_guard_state(shard, epoch),
    Some(ReadGuardState::Lost(expected))
  );
  let _ = fs::remove_dir_all(dir);
  Ok(())
}

#[hio::test]
async fn if275_renew_fences_immediately_while_drain_stays_blocked() -> Result<(), Box<dyn Error>> {
  let store = MemObjStore::new();
  let obj = FaultObjStore::new(store.clone());
  let h = ClusterLeaseHarness::start(3).await;
  let (dir, mgr) = make_mgr(
    "if275-nonblocking-fence",
    NodeId(1),
    1_000,
    obj.clone(),
    Rc::clone(&h.clock_ms),
  )
  .await;
  let mut c1 = ShardLeaseClient::new(Rc::clone(&mgr), SharedWitnessDriver(Rc::clone(&h.nodes[0])))
    .with_event_notify(h.nodes[0].event_notify());
  let mut c2 = ShardLeaseClient::new(Rc::clone(&mgr), SharedWitnessDriver(Rc::clone(&h.nodes[0])))
    .with_event_notify(h.nodes[0].event_notify());

  let shard = ShardId(2810);
  let grant = c1.acquire(shard).await?;
  let epoch = grant.epoch;
  let now = h.clock_ms.get();
  let read = mgr.admit_read(shard, epoch, HlcTs::new(now, 4), now)?;
  obj.guard_fault.set(Some(GuardFault::LostReply));
  assert!(matches!(
    mgr.reserve_read(&read).await,
    Err(ShardErr::ReadProtection { .. })
  ));
  assert_eq!(obj.guard_fault.get(), None);
  let loss = mgr
    .read_guard_loss(shard, epoch)
    .ok_or("ceiling receipt loss recorded")?;
  assert_eq!(loss.phase, ReadGuardPhase::PublishCeiling);
  assert!(loss.reason.contains("lost guard reply"), "{}", loss.reason);
  let deadline = mgr.lease(shard).ok_or("missing lease")?.expire_ms;

  let drain_eng = mgr.engine_live(shard)?;
  drain_eng
    .put(b"if275-drain-key".to_vec(), b"if275-drain-value".to_vec())
    .await?;
  obj.arm_put_hang();
  {
    let mut drain_fut = pin!(mgr.drain_shard(shard));
    poll_fn(|cx| {
      assert!(
        drain_fut.as_mut().poll(cx).is_pending(),
        "drain must remain blocked on the hung object write"
      );
      Poll::Ready(())
    })
    .await;
    assert!(matches!(mgr.engine_live(shard), Err(ShardErr::Draining(_))));
    let mut renew_fut = pin!(c2.renew(grant));
    let renew_res = poll_fn(|cx| match renew_fut.as_mut().poll(cx) {
      Poll::Ready(res) => Poll::Ready(Ok(res)),
      Poll::Pending => Poll::Ready(Err(
        "renew must not wait for a blocked drain after guard loss",
      )),
    })
    .await?;
    assert_eq!(renew_res, Err(DriverErr::Fenced));
    assert_eq!(mgr.lease(shard).ok_or("missing lease")?.expire_ms, deadline);
    assert_eq!(mgr.read_guard_loss(shard, epoch), Some(loss));
  }
  obj.clear_faults();
  let _ = fs::remove_dir_all(dir);
  h.shutdown().await;
  Ok(())
}
