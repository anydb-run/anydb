use core::{
  future::Future,
  mem::size_of,
  pin::pin,
  slice::from_ref,
  task::{Context, Poll, Waker},
};

use anydb_mock_cluster::{
  CrashPoint, CrashableMemLog, MemConsensusDriver, MemLeaseMgr, MemTopoRouter, conformance,
  frame_checksum,
};
use anydb_spi_cluster::{
  ConsensusDriver, DriverErr, DurableLog, LeaseSpi, LogFrame, MemberInfo, MemberState,
  RouteDecision, RoutePriority, RouteSpi, TopoSpi, TrafficClass,
};
use anydb_spi_type::{DeadlineMs, Epoch, NodeId, ShardId};
use hio_exec::try_wall_clock_us;

fn poll_ready<F: Future>(fut: F) -> F::Output {
  let waker = Waker::noop();
  let mut cx = Context::from_waker(waker);
  let mut pinned = pin!(fut);
  match pinned.as_mut().poll(&mut cx) {
    Poll::Ready(out) => out,
    Poll::Pending => panic!("mock cluster future unexpectedly returned Pending"),
  }
}

fn make_frame(index: u64, epoch: Epoch, payload: &[u8]) -> LogFrame {
  LogFrame {
    index,
    epoch,
    payload: payload.to_vec(),
    checksum: frame_checksum(index, epoch, payload),
  }
}

fn make_member(id: u64, state: MemberState, epoch: u64) -> MemberInfo {
  MemberInfo {
    id: NodeId(id),
    addr: format!("10.0.0.{id}:5432").into(),
    state,
    epoch: Epoch(epoch),
    last_seen_ms: DeadlineMs(100),
  }
}

#[test]
fn driver_err_size_and_hio_exec_sanity() {
  assert!(size_of::<DriverErr>() <= 24);
  let _ = try_wall_clock_us();
}

#[test]
fn crashable_mem_log_crash_points_and_torn_tail_recovery() {
  let mut log = CrashableMemLog::new();
  let f1 = make_frame(1, Epoch(1), b"alpha");
  let f2 = make_frame(2, Epoch(1), b"beta");

  // Sync epoch failure does not advance durable watermark.
  log.arm_crash(CrashPoint::BeforeEpochSync);
  assert!(matches!(
    poll_ready(log.sync_epoch(Epoch(1))),
    Err(DriverErr::Io(_))
  ));
  assert_eq!(log.synced_epoch(), Epoch(0));
  poll_ready(log.sync_epoch(Epoch(1))).unwrap();
  assert_eq!(log.synced_epoch(), Epoch(1));

  // Stale epoch is rejected across write paths.
  assert_eq!(
    poll_ready(log.sync_epoch(Epoch(0))),
    Err(DriverErr::StaleEpoch {
      expected: Epoch(1),
      actual: Epoch(0),
    })
  );
  assert_eq!(
    poll_ready(log.append_batch(&[make_frame(1, Epoch(0), b"old")])),
    Err(DriverErr::StaleEpoch {
      expected: Epoch(1),
      actual: Epoch(0),
    })
  );

  // BeforeWalWrite leaves WAL untouched.
  log.arm_crash(CrashPoint::BeforeWalWrite);
  assert!(matches!(
    poll_ready(log.append_batch(from_ref(&f1))),
    Err(DriverErr::Io(_))
  ));
  assert_eq!(log.wal_len(), 0);

  // Valid write succeeds and returns durable byte offset.
  let len_after_f1 = poll_ready(log.append_batch(from_ref(&f1))).unwrap();
  assert_eq!(len_after_f1 as usize, log.wal_len());

  // TornWalTail writes partial bytes and surfaces exact torn offset.
  log.arm_crash(CrashPoint::TornWalTail);
  assert_eq!(
    poll_ready(log.append_batch(from_ref(&f2))),
    Err(DriverErr::TornLog {
      offset: len_after_f1,
    })
  );
  assert!(log.wal_len() as u64 > len_after_f1);

  // Strict load detects torn tail without mutating WAL until explicit truncate.
  let mut strict_reboot = log.reboot();
  strict_reboot.set_strict_torn(true);
  assert_eq!(
    poll_ready(strict_reboot.load()),
    Err(DriverErr::TornLog {
      offset: len_after_f1,
    })
  );
  assert_eq!(strict_reboot.truncate_torn_tail(), Some(len_after_f1));
  let recovered = poll_ready(strict_reboot.load()).unwrap();
  assert_eq!(recovered.frame_li, vec![f1.clone()]);

  // Manual junk injection caught by non-strict reboot truncation.
  log.inject_torn_tail(&[0xDE, 0xAD, 0xBE, 0xEF]);
  let mut auto_reboot = log.reboot();
  let recovered_auto = poll_ready(auto_reboot.load()).unwrap();
  assert_eq!(auto_reboot.last_torn_offset(), Some(len_after_f1));
  assert_eq!(recovered_auto.frame_li, vec![f1.clone()]);

  // AfterWalSyncBeforeReply fails caller, yet frame IS durable on reboot.
  log.arm_crash(CrashPoint::AfterWalSyncBeforeReply);
  assert!(matches!(
    poll_ready(log.append_batch(from_ref(&f2))),
    Err(DriverErr::Io(_))
  ));
  let mut after_sync = log.reboot();
  let snap_after_sync = poll_ready(after_sync.load()).unwrap();
  assert_eq!(snap_after_sync.frame_li, vec![f1, f2]);

  // BeforeSnapRename leaves checkpoint absent and WAL intact.
  log.arm_crash(CrashPoint::BeforeSnapRename);
  assert!(matches!(
    poll_ready(log.replace_checkpoint(Epoch(2), 2, b"ckpt-2")),
    Err(DriverErr::Io(_))
  ));
  assert!(!log.has_checkpoint());
  assert!(log.wal_len() > 0);

  // AfterSnapRenameBeforeWalTruncate installs checkpoint while leaving WAL for replay/cleanup.
  log.arm_crash(CrashPoint::AfterSnapRenameBeforeWalTruncate);
  assert!(matches!(
    poll_ready(log.replace_checkpoint(Epoch(2), 2, b"ckpt-2")),
    Err(DriverErr::Io(_))
  ));
  assert!(log.has_checkpoint());
  assert!(log.wal_len() > 0);
  let mut after_ckpt = log.reboot();
  let snap_ckpt = poll_ready(after_ckpt.load()).unwrap();
  assert_eq!(snap_ckpt.epoch, Epoch(2));
  assert_eq!(snap_ckpt.checkpoint_index, 2);
  assert_eq!(snap_ckpt.checkpoint, b"ckpt-2");

  // Clean checkpoint replacement truncates WAL.
  poll_ready(after_ckpt.replace_checkpoint(Epoch(3), 5, b"ckpt-3")).unwrap();
  assert_eq!(after_ckpt.wal_len(), 0);
}

#[test]
fn consensus_persist_before_send_partition_fence_and_step_down() {
  let log = CrashableMemLog::new();
  let mut drv = MemConsensusDriver::new(
    NodeId(1),
    vec![NodeId(2), NodeId(3)],
    Epoch(1),
    true,
    log.clone(),
  );

  // Persist-before-send: crash before WAL write emits no messages and keeps commit_index at 0.
  drv.arm_crash(CrashPoint::BeforeWalWrite);
  assert!(matches!(
    poll_ready(drv.propose(b"cmd-0")),
    Err(DriverErr::Io(_))
  ));
  assert_eq!(drv.commit_index(), 0);
  assert_eq!(drv.log().wal_len(), 0);

  // Crash after WAL sync before reply returns error without advancing leader commit state,
  // yet a rebooted driver recovers the durable frame.
  drv.arm_crash(CrashPoint::AfterWalSyncBeforeReply);
  assert!(matches!(
    poll_ready(drv.propose(b"cmd-1")),
    Err(DriverErr::Io(_))
  ));
  assert_eq!(drv.commit_index(), 0);
  let mut rebooted = MemConsensusDriver::new(
    NodeId(1),
    vec![NodeId(2), NodeId(3)],
    Epoch(1),
    true,
    log.reboot(),
  );
  assert_eq!(poll_ready(rebooted.recover()).unwrap(), 1);
  assert_eq!(rebooted.commit_index(), 1);

  // Single peer partition in 3-node cluster keeps quorum and skips isolated peer.
  rebooted.partition_node(NodeId(3));
  let res = poll_ready(rebooted.propose(b"cmd-2")).unwrap();
  assert_eq!(res.index, 2);
  assert_eq!(res.epoch, Epoch(1));
  assert_eq!(res.msg_li.len(), 1);
  assert_eq!(res.msg_li[0].to, NodeId(2));
  assert_eq!(res.msg_li[0].class, TrafficClass::Consensus);
  assert_eq!(
    poll_ready(rebooted.step(NodeId(3), Epoch(1), b"ping")),
    Err(DriverErr::Partitioned(NodeId(3)))
  );

  // Losing quorum rejects propose with Partitioned.
  rebooted.partition_node(NodeId(2));
  assert!(matches!(
    poll_ready(rebooted.propose(b"cmd-3")),
    Err(DriverErr::Partitioned(_))
  ));
  rebooted.heal_partition(NodeId(2));
  rebooted.heal_partition(NodeId(3));
  assert!(!rebooted.is_partitioned(NodeId(2)));

  // Quorum RTT and traffic classes.
  rebooted.set_quorum_rtt_us(Some(420));
  assert_eq!(rebooted.quorum_rtt_us(), Some(420));
  let ctrl_reply = poll_ready(rebooted.step(NodeId(2), Epoch(1), b"ctrl:hb")).unwrap();
  assert_eq!(ctrl_reply[0].class, TrafficClass::Control);
  let bulk_reply = poll_ready(rebooted.step(NodeId(2), Epoch(1), b"bulk:snap")).unwrap();
  assert_eq!(bulk_reply[0].class, TrafficClass::Bulk);

  // Higher inbound epoch persists watermark and forces leader step-down.
  let step_reply = poll_ready(rebooted.step(NodeId(2), Epoch(4), b"ctrl:vote")).unwrap();
  assert_eq!(step_reply[0].epoch, Epoch(4));
  assert_eq!(rebooted.epoch(), Epoch(4));
  assert!(!rebooted.is_leader());
  assert_eq!(rebooted.log().synced_epoch(), Epoch(4));
  assert_eq!(
    poll_ready(rebooted.propose(b"cmd-after-step-down")),
    Err(DriverErr::NotLeader {
      hint: Some(NodeId(2)),
    })
  );

  // Stale inbound epoch is rejected.
  assert_eq!(
    poll_ready(rebooted.step(NodeId(2), Epoch(2), b"old")),
    Err(DriverErr::StaleEpoch {
      expected: Epoch(4),
      actual: Epoch(2),
    })
  );

  // Step-down never regresses epoch.
  rebooted.step_down(Epoch(2));
  assert_eq!(rebooted.epoch(), Epoch(4));

  // Self-fencing fail-stop blocks both propose and step.
  rebooted.set_leader(true, None);
  rebooted.fence();
  assert!(rebooted.is_fenced());
  assert_eq!(
    poll_ready(rebooted.propose(b"blocked")),
    Err(DriverErr::Fenced)
  );
  assert_eq!(
    poll_ready(rebooted.step(NodeId(2), Epoch(4), b"blocked")),
    Err(DriverErr::Fenced)
  );
}

#[test]
fn lease_lifecycle_expiry_and_preemption() {
  let mut mgr = MemLeaseMgr::new();
  let shard = ShardId(7);

  // Missing lease returns NotFound.
  assert!(matches!(
    poll_ready(mgr.check_epoch(shard, Epoch(1), DeadlineMs(10))),
    Err(DriverErr::NotFound(_))
  ));

  // Acquire and reject conflicting holder while active.
  let lease1 = poll_ready(mgr.acquire(shard, NodeId(1), DeadlineMs(100), 500)).unwrap();
  assert_eq!(lease1.epoch, Epoch(1));
  assert_eq!(lease1.expire_ms, DeadlineMs(600));
  assert_eq!(
    poll_ready(mgr.acquire(shard, NodeId(2), DeadlineMs(200), 500)),
    Err(DriverErr::NotLeader {
      hint: Some(NodeId(1)),
    })
  );

  // Renew extends deadline; check_epoch passes before expiry and fails at expiry.
  let renewed =
    poll_ready(mgr.renew(shard, NodeId(1), lease1.epoch, DeadlineMs(300), 500)).unwrap();
  assert_eq!(renewed.expire_ms, DeadlineMs(800));
  assert!(poll_ready(mgr.check_epoch(shard, lease1.epoch, DeadlineMs(799))).is_ok());
  assert_eq!(
    poll_ready(mgr.check_epoch(shard, lease1.epoch, DeadlineMs(800))),
    Err(DriverErr::LeaseExpired)
  );
  assert_eq!(
    poll_ready(mgr.renew(shard, NodeId(1), lease1.epoch, DeadlineMs(800), 500)),
    Err(DriverErr::LeaseExpired)
  );

  // Preemption bumps epoch monotonically and fences old owner.
  let preempted = mgr.preempt(shard, NodeId(2), DeadlineMs(850), 1000);
  assert_eq!(preempted.owner, NodeId(2));
  assert_eq!(preempted.epoch, Epoch(2));
  assert_eq!(
    poll_ready(mgr.check_epoch(shard, lease1.epoch, DeadlineMs(900))),
    Err(DriverErr::StaleEpoch {
      expected: Epoch(2),
      actual: Epoch(1),
    })
  );
  assert_eq!(
    poll_ready(mgr.renew(shard, NodeId(1), lease1.epoch, DeadlineMs(900), 500)),
    Err(DriverErr::StaleEpoch {
      expected: Epoch(2),
      actual: Epoch(1),
    })
  );
  assert_eq!(
    poll_ready(mgr.revoke(shard, lease1.epoch)),
    Err(DriverErr::StaleEpoch {
      expected: Epoch(2),
      actual: Epoch(1),
    })
  );

  // Revoking with current epoch clears the lease.
  poll_ready(mgr.revoke(shard, preempted.epoch)).unwrap();
  assert_eq!(mgr.inspect(shard), None);
}

#[test]
fn topo_and_three_tier_route_priority() {
  let mut router = MemTopoRouter::new(NodeId(1), 64);

  // Empty topology cannot route default hash keys.
  assert!(matches!(
    poll_ready(router.route_key(b"tenant-a:row-1")),
    Err(DriverErr::NotFound(_))
  ));

  router.upsert_member(make_member(3, MemberState::Active, 1));
  router.upsert_member(make_member(1, MemberState::Active, 1));
  router.upsert_member(make_member(2, MemberState::Active, 1));
  assert_eq!(router.topo_ver(), 3);

  let topo = poll_ready(router.get_topo()).unwrap();
  assert_eq!(topo.ver, 3);
  assert_eq!(
    topo.member_li.iter().map(|m| m.id).collect::<Vec<_>>(),
    vec![NodeId(1), NodeId(2), NodeId(3)]
  );
  assert_eq!(
    poll_ready(router.member(NodeId(2))).unwrap().map(|m| m.id),
    Some(NodeId(2))
  );

  // Tier 3: default hash routing.
  let key = b"tenant-hot:order:42";
  let shard = router.shard_for_key(key);
  let (_, prio_default) = poll_ready(router.route_key(key)).unwrap();
  assert_eq!(prio_default, RoutePriority::DefaultHash);

  // Tier 2: shard override beats default hash.
  poll_ready(router.set_shard_override(shard, NodeId(2), Epoch(5))).unwrap();
  assert_eq!(
    poll_ready(router.route_key(key)).unwrap(),
    (
      RouteDecision::Remote {
        shard,
        leader: NodeId(2),
        epoch: Epoch(5),
      },
      RoutePriority::ShardOverride,
    )
  );

  // Tier 1: prefix override beats shard override; longest prefix wins.
  poll_ready(router.set_prefix_override(b"tenant-", NodeId(3), Epoch(6))).unwrap();
  poll_ready(router.set_prefix_override(b"tenant-hot:", NodeId(1), Epoch(7))).unwrap();
  assert_eq!(
    poll_ready(router.route_key(key)).unwrap(),
    (RouteDecision::Local(shard), RoutePriority::PrefixOverride)
  );

  // Marking the longest-prefix target Down falls through to shorter active prefix override.
  router
    .set_member_state(NodeId(1), MemberState::Down, Epoch(8), DeadlineMs(200))
    .unwrap();
  assert_eq!(
    poll_ready(router.route_key(key)).unwrap(),
    (
      RouteDecision::Remote {
        shard,
        leader: NodeId(3),
        epoch: Epoch(6),
      },
      RoutePriority::PrefixOverride,
    )
  );
  assert_eq!(
    router.set_member_state(NodeId(1), MemberState::Active, Epoch(7), DeadlineMs(210)),
    Err(DriverErr::StaleEpoch {
      expected: Epoch(8),
      actual: Epoch(7),
    })
  );

  // Clearing both prefix overrides falls back to ShardOverride, then DefaultHash.
  poll_ready(router.clear_override(Some(b"tenant-hot:"), None)).unwrap();
  poll_ready(router.clear_override(Some(b"tenant-"), None)).unwrap();
  let (_, prio_shard) = poll_ready(router.route_key(key)).unwrap();
  assert_eq!(prio_shard, RoutePriority::ShardOverride);

  poll_ready(router.clear_override(None, Some(shard))).unwrap();
  let (_, prio_fallback) = poll_ready(router.route_key(key)).unwrap();
  assert_eq!(prio_fallback, RoutePriority::DefaultHash);
}

#[test]
fn cluster_conformance_suite() {
  let mut log = CrashableMemLog::new();
  let frame_li = [
    make_frame(1, Epoch(1), b"entry-1"),
    make_frame(2, Epoch(1), b"entry-2"),
  ];
  poll_ready(conformance::verify_durable_log(
    &mut log,
    &frame_li,
    b"snap-v1",
  ))
  .unwrap();

  let mut driver = MemConsensusDriver::new(
    NodeId(1),
    vec![NodeId(2), NodeId(3)],
    Epoch(1),
    true,
    CrashableMemLog::new(),
  );
  poll_ready(conformance::verify_consensus_driver(
    &mut driver,
    NodeId(2),
    b"cmd",
  ))
  .unwrap();

  let mut lease_mgr = MemLeaseMgr::new();
  poll_ready(conformance::verify_lease_spi(
    &mut lease_mgr,
    ShardId(7),
    NodeId(1),
    NodeId(2),
  ))
  .unwrap();

  let mut router = MemTopoRouter::new(NodeId(1), 64);
  router.upsert_member(make_member(1, MemberState::Active, 1));
  router.upsert_member(make_member(2, MemberState::Active, 1));
  router.upsert_member(make_member(3, MemberState::Active, 1));
  poll_ready(conformance::verify_topo_spi(
    &router,
    NodeId(1),
    NodeId(99),
  ))
  .unwrap();
  let key = b"conf:route:item";
  let shard = router.shard_for_key(key);
  poll_ready(conformance::verify_route_spi(
    &mut router,
    conformance::RouteCase {
      key,
      prefix: b"conf:",
      shard,
      leader_a: NodeId(2),
      leader_b: NodeId(3),
      epoch: Epoch(2),
    },
  ))
  .unwrap();
}
