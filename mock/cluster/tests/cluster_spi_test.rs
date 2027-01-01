use std::{
  cell::Cell,
  net::{IpAddr, Ipv4Addr, SocketAddr},
};

use anydb_cluster_consensus::{
  DriverErr as ConsensusDriverErr, DurableLog, SnapPayloadReader, SnapPayloadStore, SnapSpoolStore,
};
use anydb_mock_cluster::{
  CrashableMemLog, MemConsensusCluster, MemConsensusDriver, MemLeaseAuthority, MemTopoRouter,
  conformance::{self, ConsensusTestCtrl, LeaseTestCtrl},
  topo_conformance::{self, TopoRouteCase},
};
use anydb_spi_cluster::{
  ConsensusDriver, ConsensusEvent, DriverErr, DriverResult, DropReason, LeaseSpi, MemberCmd,
  MemberState, NodeRoleMask, OverrideLease, OverrideTarget, RouteDecision, RouteOverrideSpi,
  RoutePriority, RouteSpi, Slot, TopoMutationSpi, TopoSpi,
};
use anydb_spi_type::{
  DeadlineMs, Epoch, Locality, NetClass, NodeEndpointSet, NodeId, PlaneMask, ShardId, TopoVer,
};
use hio_test_support::block_on_once as poll_ready;
use quepaxa_io::{PersistRecord, Slot as QSlot, SnapshotMeta, crc32};

fn ep(last_octet: u8, port: u16) -> NodeEndpointSet {
  let addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(10, 0, 0, last_octet)), port);
  NodeEndpointSet::from_addr(addr, NetClass::Private, PlaneMask::ALL).unwrap()
}

struct MemLeaseCtrl {
  auth: MemLeaseAuthority,
  ttl_ms: u64,
}

impl LeaseTestCtrl for MemLeaseCtrl {
  fn set_isolated(&mut self, node: NodeId, isolated: bool) {
    self.auth.set_isolated(node, isolated);
  }

  fn now_ms(&self) -> u64 {
    self.auth.now_ms().0
  }

  fn advance_ms(&mut self, delta_ms: u64) {
    self.auth.advance_ms(delta_ms);
  }

  fn advance_past_ttl(&mut self) {
    self.auth.advance_ms(self.ttl_ms + 1);
  }
}

struct MemConsensusCtrl<'a> {
  cluster: &'a MemConsensusCluster,
}

impl ConsensusTestCtrl for MemConsensusCtrl<'_> {
  fn isolate(&mut self, group_a: &[NodeId], group_b: &[NodeId]) {
    self.cluster.isolate(group_a, group_b);
  }

  fn heal(&mut self) {
    self.cluster.heal();
  }

  async fn pump(&mut self) {
    self.cluster.pump();
  }

  async fn deliver_invalid(&mut self, target: NodeId) -> DriverResult<()> {
    let mut drv = self
      .cluster
      .driver(target)
      .ok_or_else(|| DriverErr::NotFound("target node".into()))?;
    drv.compact_through(Slot(u64::MAX), b"uncommitted").await
  }

  fn arm_persist_fail(&mut self, node: NodeId) {
    self.cluster.arm_persist_fail(node);
  }
}

#[test]
fn consensus_cluster_partition_contention_restart_and_snapshot() {
  let members = [NodeId(1), NodeId(2), NodeId(3)];
  let cluster = MemConsensusCluster::new(&members);
  let mut nodes = [
    cluster.driver(NodeId(1)).unwrap(),
    cluster.driver(NodeId(2)).unwrap(),
    cluster.driver(NodeId(3)).unwrap(),
  ];
  let mut ctrl = MemConsensusCtrl { cluster: &cluster };

  poll_ready(conformance::verify_consensus_cluster(
    &mut nodes, members, &mut ctrl,
  ))
  .unwrap();

  let [ref mut n1, _, _] = nodes;

  // Verify restart preserves committed watermark on n1.
  let before = n1.committed_slot();
  cluster.restart_node(NodeId(1));
  assert_eq!(n1.committed_slot(), before);
}

#[test]
fn consensus_single_driver_admission_and_fence() {
  let mut single = MemConsensusDriver::single(NodeId(1));
  poll_ready(conformance::verify_consensus_driver(
    &mut single,
    b"single-op",
  ))
  .unwrap();

  // Verify DropReason::Fenced is emitted for pending proposals on fence().
  let cluster = MemConsensusCluster::new(&[NodeId(1), NodeId(2), NodeId(3)]);
  let mut d1 = cluster.driver(NodeId(1)).unwrap();
  cluster.isolate(&[NodeId(1)], &[NodeId(2), NodeId(3)]);
  let ticket = poll_ready(d1.propose(b"pending")).unwrap();
  assert_eq!(d1.committed_slot(), None);
  d1.fence();
  let ev = d1.drain_events();
  assert!(ev.contains(&ConsensusEvent::ProposalDropped {
    key: ticket.key,
    slot: Some(ticket.slot),
    reason: DropReason::Fenced,
  }));
}

#[test]
fn if240_same_node_restart_at_expiry() {
  let auth = MemLeaseAuthority::new(500);
  let node = NodeId(7);
  let shard = ShardId(9);
  let first = poll_ready(auth.client(node).acquire(shard)).unwrap();
  let mut restarted = auth.client(node);
  auth.advance_ms(499);
  assert_eq!(
    poll_ready(restarted.acquire(shard)),
    Err(DriverErr::LeaseActive)
  );
  assert_eq!(auth.inspect(shard), Some(first));
  auth.advance_ms(1);
  let next = poll_ready(restarted.acquire(shard)).unwrap();
  assert_eq!(next.epoch.0, first.epoch.0 + 1);
  assert_eq!(
    poll_ready(restarted.acquire(shard)),
    Err(DriverErr::LeaseActive)
  );
  assert_eq!(auth.inspect(shard), Some(next));
}

#[test]
fn lease_multi_client_partition_expiry_and_replay_rejection() {
  let auth = MemLeaseAuthority::new(500);
  let mut c1 = auth.client(NodeId(1));
  let mut c2 = auth.client(NodeId(2));
  let mut ctrl = MemLeaseCtrl {
    auth: auth.clone(),
    ttl_ms: 500,
  };

  poll_ready(conformance::verify_lease_spi(
    &mut c1,
    &mut c2,
    &mut ctrl,
    ShardId(7),
    NodeId(1),
    NodeId(2),
  ))
  .unwrap();

  // Verify preemption fault-injection bumps epoch monotonically.
  let g1 = poll_ready(c1.acquire(ShardId(8))).unwrap();
  let g2 = auth.preempt(ShardId(8), NodeId(2));
  assert!(g2.epoch > g1.epoch);
  assert_eq!(auth.inspect(ShardId(8)), Some(g2));
  assert!(matches!(
    poll_ready(c1.verify(g1)),
    Err(DriverErr::StaleEpoch { .. })
  ));
}

#[test]
fn topo_and_three_tier_route_priority() {
  let mut router = MemTopoRouter::new(NodeId(1), 64).unwrap();
  let now = DeadlineMs(100);

  // Empty topology cannot route default hash keys.
  assert!(matches!(
    router.route_key(b"tenant-a:row-1", now),
    Err(DriverErr::NotFound(_))
  ));

  for id in [1_u64, 2, 3] {
    let oct = u8::try_from(id).unwrap();
    router
      .apply_member_cmd(MemberCmd::Join {
        node_id: NodeId(id),
        incarnation: 1,
        locality: Locality::default(),
        endpoint_li: ep(oct, 5432),
        roles: NodeRoleMask::DATA,
        now_ms: now,
      })
      .unwrap();
    router
      .apply_member_cmd(MemberCmd::Activate {
        node_id: NodeId(id),
        incarnation: 1,
        ready_roles: NodeRoleMask::DATA,
        now_ms: now,
      })
      .unwrap();
  }
  assert_eq!(router.topo_ver(), TopoVer(6));
  assert_eq!(router.member(NodeId(2)).unwrap().state, MemberState::Active);

  let key = b"tenant-hot:order:42";
  let shard = router.shard_for_key(key).unwrap();
  let (_, prio_default) = router.route_key(key, now).unwrap();
  assert_eq!(prio_default, RoutePriority::DefaultHash);

  router
    .set_shard_override(
      shard,
      OverrideLease {
        owner: NodeId(2),
        epoch: Epoch(5),
        expire_ms: None,
      },
      router.topo_ver(),
    )
    .unwrap();
  let (dec_shard, prio_shard) = router.route_key(key, now).unwrap();
  assert_eq!(prio_shard, RoutePriority::ShardOverride);
  assert_eq!(
    dec_shard,
    RouteDecision {
      shard,
      owner: NodeId(2),
      route_ver: TopoVer(7),
      shard_epoch: Some(Epoch(5)),
      is_local: false,
    }
  );

  let split_shard = ShardId(99);
  router
    .set_prefix_override(
      b"tenant-hot:",
      split_shard,
      OverrideLease {
        owner: NodeId(1),
        epoch: Epoch(7),
        expire_ms: None,
      },
      router.topo_ver(),
    )
    .unwrap();
  let (dec_pref, prio_pref) = router.route_key(key, now).unwrap();
  assert_eq!(prio_pref, RoutePriority::PrefixOverride);
  assert_eq!(dec_pref.shard, split_shard);
  assert!(dec_pref.is_local);

  router
    .clear_override(OverrideTarget::Prefix(b"tenant-hot:"), router.topo_ver())
    .unwrap();
  let (_, after_pref) = router.route_key(key, now).unwrap();
  assert_eq!(after_pref, RoutePriority::ShardOverride);

  router
    .clear_override(OverrideTarget::Shard(shard), router.topo_ver())
    .unwrap();
  let (_, after_shard) = router.route_key(key, now).unwrap();
  assert_eq!(after_shard, RoutePriority::DefaultHash);
}

#[test]
fn cluster_topo_conformance_suite() {
  let mut t1 = MemTopoRouter::new(NodeId(1), 64).unwrap();
  topo_conformance::verify_topo_snapshot(&mut t1, NodeId(1), NodeId(99)).unwrap();

  let mut t3 = MemTopoRouter::new(NodeId(1), 64).unwrap();
  topo_conformance::verify_member_lifecycle(&mut t3, NodeId(1)).unwrap();

  let mut t4 = MemTopoRouter::new(NodeId(1), 64).unwrap();
  t4.apply_member_cmd(MemberCmd::Join {
    node_id: NodeId(1),
    incarnation: 1,
    locality: Locality::default(),
    endpoint_li: ep(1, 5432),
    roles: NodeRoleMask::DATA,
    now_ms: DeadlineMs(10),
  })
  .unwrap();
  t4.apply_member_cmd(MemberCmd::Activate {
    node_id: NodeId(1),
    incarnation: 1,
    ready_roles: NodeRoleMask::DATA,
    now_ms: DeadlineMs(11),
  })
  .unwrap();
  topo_conformance::verify_role_filtering(&mut t4, NodeId(2), NodeId(3), NodeId(4), NodeId(5))
    .unwrap();

  let mut t5 = MemTopoRouter::new(NodeId(1), 64).unwrap();
  let now = DeadlineMs(10);
  for id in [1_u64, 2, 3] {
    let oct = u8::try_from(id).unwrap();
    t5.apply_member_cmd(MemberCmd::Join {
      node_id: NodeId(id),
      incarnation: 1,
      locality: Locality::default(),
      endpoint_li: ep(oct, 5432),
      roles: NodeRoleMask::DATA,
      now_ms: now,
    })
    .unwrap();
    t5.apply_member_cmd(MemberCmd::Activate {
      node_id: NodeId(id),
      incarnation: 1,
      ready_roles: NodeRoleMask::DATA,
      now_ms: now,
    })
    .unwrap();
  }
  let case = TopoRouteCase {
    key: b"conf:route:item",
    prefix: b"conf:",
    prefix_target_shard: ShardId(100),
    local_node: NodeId(1),
    peer_a: NodeId(2),
    peer_b: NodeId(3),
    aux_node: NodeId(4),
  };
  topo_conformance::verify_route_precedence_and_colocation(&mut t5, case).unwrap();
  topo_conformance::verify_route_non_routable(
    &mut t5,
    case.key,
    NodeId(999),
    NodeId(201),
    NodeId(202),
  )
  .unwrap();
  let make_3node_router = |self_id: NodeId| {
    let mut r = MemTopoRouter::new(self_id, 64).unwrap();
    for id in [1_u64, 2, 3] {
      let oct = u8::try_from(id).unwrap();
      r.apply_member_cmd(MemberCmd::Join {
        node_id: NodeId(id),
        incarnation: 1,
        locality: Locality::default(),
        endpoint_li: ep(oct, 5432),
        roles: NodeRoleMask::DATA,
        now_ms: now,
      })
      .unwrap();
      r.apply_member_cmd(MemberCmd::Activate {
        node_id: NodeId(id),
        incarnation: 1,
        ready_roles: NodeRoleMask::DATA,
        now_ms: now,
      })
      .unwrap();
    }
    r
  };
  let mut t5_peer = make_3node_router(NodeId(2));
  let mut t5_remote = make_3node_router(NodeId(1));
  topo_conformance::verify_local_remote_route_parity(
    &mut t5_peer,
    &mut t5_remote,
    b"parity:key:1",
    b"parity:",
    ShardId(700),
    NodeId(2),
  )
  .unwrap();

  let mut t6 = MemTopoRouter::new(NodeId(1), 64).unwrap();
  topo_conformance::verify_heartbeat_preserves_snapshot(&mut t6, 1).unwrap();

  let mut t7 = make_3node_router(NodeId(1));
  topo_conformance::verify_update_endpoints(&mut t7, NodeId(7)).unwrap();
}

#[test]
fn large_topo_routing_and_longest_prefix_with_expired_inner_rule() {
  let mut router = MemTopoRouter::new(NodeId(1), 4096).unwrap();
  let now = DeadlineMs(100);
  for id in 1..=1_000_u64 {
    let ep_set = ep(u8::try_from((id % 250) + 1).unwrap(), 5432);
    router
      .apply_member_cmd(MemberCmd::Join {
        node_id: NodeId(id),
        incarnation: 1,
        locality: Locality::default(),
        endpoint_li: ep_set,
        roles: NodeRoleMask::DATA,
        now_ms: now,
      })
      .unwrap();
    router
      .apply_member_cmd(MemberCmd::Activate {
        node_id: NodeId(id),
        incarnation: 1,
        ready_roles: NodeRoleMask::DATA,
        now_ms: now,
      })
      .unwrap();
  }

  for i in 0..997_u64 {
    let pfx = format!("tenant/{i:04}/");
    router
      .set_prefix_override(
        pfx.as_bytes(),
        ShardId(i + 1),
        OverrideLease {
          owner: NodeId((i % 1_000) + 1),
          epoch: Epoch(1),
          expire_ms: None,
        },
        router.topo_ver(),
      )
      .unwrap();
  }
  router
    .set_prefix_override(
      b"hot/",
      ShardId(3001),
      OverrideLease {
        owner: NodeId(10),
        epoch: Epoch(2),
        expire_ms: None,
      },
      router.topo_ver(),
    )
    .unwrap();
  router
    .set_prefix_override(
      b"hot/sub/",
      ShardId(3002),
      OverrideLease {
        owner: NodeId(11),
        epoch: Epoch(3),
        expire_ms: Some(DeadlineMs(90)),
      },
      router.topo_ver(),
    )
    .unwrap();
  router
    .set_prefix_override(
      b"hot/sub/leaf/",
      ShardId(3003),
      OverrideLease {
        owner: NodeId(12),
        epoch: Epoch(4),
        expire_ms: None,
      },
      router.topo_ver(),
    )
    .unwrap();

  let (dec_leaf, prio_leaf) = router.route_key(b"hot/sub/leaf/item", now).unwrap();
  assert_eq!(prio_leaf, RoutePriority::PrefixOverride);
  assert_eq!(
    (dec_leaf.shard, dec_leaf.owner),
    (ShardId(3003), NodeId(12))
  );

  // Expired inner prefix must fall back to active parent prefix rather than matching stale entry.
  let (dec_parent, prio_parent) = router.route_key(b"hot/sub/other", now).unwrap();
  assert_eq!(prio_parent, RoutePriority::PrefixOverride);
  assert_eq!(
    (dec_parent.shard, dec_parent.owner),
    (ShardId(3001), NodeId(10))
  );

  // Active child prefix beats active parent prefix even when parent appears earlier in list.
  let (dec_active_child, prio_active_child) =
    router.route_key(b"hot/sub/other", DeadlineMs(80)).unwrap();
  assert_eq!(prio_active_child, RoutePriority::PrefixOverride);
  assert_eq!(
    (dec_active_child.shard, dec_active_child.owner),
    (ShardId(3002), NodeId(11))
  );

  let (dec_default, prio_default) = router.route_key(b"unmatched/key", now).unwrap();
  assert_eq!(prio_default, RoutePriority::DefaultHash);
  assert!((1..=1_000).contains(&dec_default.owner.0));
}

#[test]
fn rl3_02_pump_backlog_dedup_and_mutual_quorum_connectivity() {
  let cluster = MemConsensusCluster::new(&[NodeId(1), NodeId(2), NodeId(3), NodeId(4)]);
  let mut n1 = cluster.driver(NodeId(1)).unwrap();
  let mut n2 = cluster.driver(NodeId(2)).unwrap();
  let mut n3 = cluster.driver(NodeId(3)).unwrap();
  let n4 = cluster.driver(NodeId(4)).unwrap();

  // Quorum is 3. Isolate n4 completely and isolate n1<->n3 so n2 reaches {1,2,3} (len 3)
  // without mutual connectivity; no node may commit Slot(0).
  cluster.isolate(&[NodeId(4)], &[NodeId(1), NodeId(2), NodeId(3)]);
  cluster.isolate(&[NodeId(1)], &[NodeId(3)]);
  poll_ready(n2.propose(b"split-quorum")).unwrap();
  cluster.pump();
  assert_eq!(n1.committed_slot(), None);
  assert_eq!(n2.committed_slot(), None);
  assert_eq!(n3.committed_slot(), None);
  assert_eq!(n4.committed_slot(), None);

  // Heal all links so quorum completes, then isolate n3 while {1, 2, 4} decide 1,000 backlog slots.
  cluster.heal();
  cluster.pump();
  assert_eq!(n2.committed_slot(), Some(Slot(0)));
  let _ = n1.drain_events();
  let _ = n2.drain_events();
  let _ = n3.drain_events();

  cluster.isolate(&[NodeId(3)], &[NodeId(1), NodeId(2), NodeId(4)]);
  for i in 0..1_000_u32 {
    poll_ready(n1.propose(&i.to_le_bytes())).unwrap();
  }
  cluster.pump();
  assert_eq!(n1.committed_slot(), Some(Slot(1_000)));
  assert_eq!(n2.committed_slot(), Some(Slot(1_000)));
  assert_eq!(n3.committed_slot(), Some(Slot(0)));

  cluster.heal();
  cluster.pump();
  assert_eq!(n3.committed_slot(), Some(Slot(1_000)));
  assert_eq!(n3.drain_events().len(), 1_000);
}

#[test]
fn r2l3_05_asymmetric_edge_links_do_not_starve_valid_quorum_clique() {
  let members = [NodeId(1), NodeId(2), NodeId(3), NodeId(4), NodeId(5)];
  let cluster = MemConsensusCluster::new(&members);
  let mut n1 = cluster.driver(NodeId(1)).unwrap();
  let mut n2 = cluster.driver(NodeId(2)).unwrap();
  let mut n3 = cluster.driver(NodeId(3)).unwrap();
  let n4 = cluster.driver(NodeId(4)).unwrap();
  let mut n5 = cluster.driver(NodeId(5)).unwrap();

  // Core {1, 2, 3} is fully connected; asymmetric edge links 1-4, 2-4, 3-5 exist,
  // while 3-4, 1-5, 2-5, and 4-5 are broken. Valid quorum clique {1, 2, 3} must decide.
  cluster.isolate(&[NodeId(3)], &[NodeId(4)]);
  cluster.isolate(&[NodeId(1), NodeId(2)], &[NodeId(5)]);
  cluster.isolate(&[NodeId(4)], &[NodeId(5)]);

  let ticket = poll_ready(n2.propose(b"core-clique")).unwrap();
  cluster.pump();
  assert_eq!(n1.committed_slot(), Some(ticket.slot));
  assert_eq!(n2.committed_slot(), Some(ticket.slot));
  assert_eq!(n3.committed_slot(), Some(ticket.slot));
  assert_eq!(n4.committed_slot(), Some(ticket.slot));
  assert!(n1.drain_events().iter().any(|ev| matches!(
    ev,
    ConsensusEvent::Commit(entry) if entry.slot == ticket.slot && entry.payload == b"core-clique"
  )));
  assert!(n2.drain_events().iter().any(|ev| matches!(
    ev,
    ConsensusEvent::Commit(entry) if entry.slot == ticket.slot && entry.payload == b"core-clique"
  )));
  assert!(n3.drain_events().iter().any(|ev| matches!(
    ev,
    ConsensusEvent::Commit(entry) if entry.slot == ticket.slot && entry.payload == b"core-clique"
  )));
  let _ = n5.drain_events();

  // Proposal only on edge node 5 (which only reaches node 3, no 3-node clique) stalls.
  let _edge_ticket = poll_ready(n5.propose(b"edge-only")).unwrap();
  cluster.pump();
  assert_eq!(n5.committed_slot(), Some(ticket.slot));
  assert_eq!(n1.committed_slot(), Some(ticket.slot));
  assert!(n5.drain_events().is_empty());

  // A 5-cycle (1-2-3-4-5-1) gives every node reachable_group.len() == 3 == quorum,
  // yet contains zero 3-node cliques; no proposal may commit.
  let ring = MemConsensusCluster::new(&members);
  let mut r1 = ring.driver(NodeId(1)).unwrap();
  let mut r2 = ring.driver(NodeId(2)).unwrap();
  let mut r3 = ring.driver(NodeId(3)).unwrap();
  let r4 = ring.driver(NodeId(4)).unwrap();
  let r5 = ring.driver(NodeId(5)).unwrap();
  ring.isolate(&[NodeId(1)], &[NodeId(3), NodeId(4)]);
  ring.isolate(&[NodeId(2)], &[NodeId(4), NodeId(5)]);
  ring.isolate(&[NodeId(3)], &[NodeId(5)]);

  poll_ready(r1.propose(b"ring-1")).unwrap();
  poll_ready(r2.propose(b"ring-2")).unwrap();
  poll_ready(r3.propose(b"ring-3")).unwrap();
  ring.pump();
  assert_eq!(r1.committed_slot(), None);
  assert_eq!(r2.committed_slot(), None);
  assert_eq!(r3.committed_slot(), None);
  assert_eq!(r4.committed_slot(), None);
  assert_eq!(r5.committed_slot(), None);
}

fn spool_external_snapshot(
  log: &mut CrashableMemLog,
  through_slot: u64,
  payload: &[u8],
) -> SnapshotMeta {
  let spool = log.snap_spool();
  let mut file = poll_ready(spool.create_spool(payload.len())).unwrap();
  poll_ready(spool.write_chunk(&mut file, payload.to_vec())).unwrap();
  let reader = spool.open_reader(file).unwrap();
  let meta = SnapshotMeta {
    through_slot: QSlot(through_slot),
    total_bytes: payload.len() as u64,
    crc32: crc32(payload),
    voter_cfg: None,
    pending_cfg: None,
    origin_watermarks: Vec::new(),
  };
  let records = [PersistRecord::SnapshotMeta(meta.clone())];
  let cleanup_errs = Cell::new(0);
  poll_ready(log.replace_checkpoint_spooled(&records, reader, &cleanup_errs)).unwrap();
  assert_eq!(cleanup_errs.get(), 0);
  meta
}

#[test]
fn mem_snap_store_prunes_obsolete_and_preserves_kept_or_pinned_epochs() {
  let mut log = CrashableMemLog::new();
  poll_ready(log.load()).unwrap();

  let p1 = b"snap-epoch-1".to_vec();
  let p2 = b"snap-epoch-2".to_vec();
  let p3 = b"snap-epoch-3".to_vec();
  let m1 = spool_external_snapshot(&mut log, 1, &p1);
  let _m2 = spool_external_snapshot(&mut log, 2, &p2);
  let m3 = spool_external_snapshot(&mut log, 3, &p3);
  assert_eq!(DurableLog::epoch(&log), 3);

  let store = log.snap_store();
  poll_ready(store.prune_snapshots(Some(3), &[1])).unwrap();

  assert_eq!(
    poll_ready(store.read_snapshot_async(1, &m1))
      .unwrap()
      .state_byte,
    p1
  );
  assert!(matches!(
    poll_ready(store.open_reader(2)),
    Err(ConsensusDriverErr::CorruptSnapshot)
  ));
  assert_eq!(
    poll_ready(store.read_snapshot_async(3, &m3))
      .unwrap()
      .state_byte,
    p3
  );

  poll_ready(store.prune_snapshots(None, &[])).unwrap();
  assert!(matches!(
    poll_ready(store.open_reader(1)),
    Err(ConsensusDriverErr::CorruptSnapshot)
  ));
  assert!(matches!(
    poll_ready(store.open_reader(3)),
    Err(ConsensusDriverErr::CorruptSnapshot)
  ));

  let p4 = b"snap-epoch-4".to_vec();
  let _m4 = spool_external_snapshot(&mut log, 4, &p4);
  poll_ready(log.replace_checkpoint(&[PersistRecord::Seq { next_seq: 1 }])).unwrap();
  let r4 = poll_ready(store.open_reader(4)).unwrap();
  poll_ready(r4.close());

  let mut rebooted = log.reboot();
  poll_ready(rebooted.load()).unwrap();
  assert!(matches!(
    poll_ready(store.open_reader(4)),
    Err(ConsensusDriverErr::CorruptSnapshot)
  ));
}
