//! Regression tests for IF280: startup announcement grant sanitization and deferred publishing.

#![cfg(feature = "role-kv")]

#[path = "g11_topo_sync_control_plane_test/support/witness_mock.rs"]
mod witness_mock;

use core::{cell::RefCell, time::Duration};
use std::{
  error::Error,
  net::{IpAddr, Ipv4Addr, SocketAddr},
  rc::Rc,
  time::Instant,
};

use anydb_cluster_topo::{OverrideReason, OwnerOverride, TopoSnapshot};
use anydb_net::Shutdown;
use anydb_spi_cluster::{MemberInfo, MemberState, NodeRoleMask};
use anydb_spi_type::{
  DeadlineMs, Epoch, Locality, NetClass, NodeEndpoint, NodeEndpointSet, NodeId, PlaneMask, ShardId,
  TopoVer,
};
use anydb_srv::server::{
  node_kv::KvNodeMesh,
  node_topo::{NodeTopoCoord, WireShardGrant, publish_startup_grants, split_startup_grants},
};
use hio::{
  PlatDriver, Runtime, current_net_core, spawn_local,
  time::{sleep, timeout},
};
use hio_quic_plain::{DcidRoute, PlainCfg, PlainEndpoint, PlainMode};
use witness_mock::{LeaseState, spawn_witness_mock};

const TIMEOUT: Duration = Duration::from_secs(6);
type TestRes = Result<(), Box<dyn Error>>;

fn v4_loopback() -> SocketAddr {
  SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0)
}

fn server_ep(addr: SocketAddr, route: u8) -> Result<PlainEndpoint<PlatDriver>, Box<dyn Error>> {
  Ok(PlainEndpoint::bind(
    current_net_core(),
    addr,
    PlainCfg::new(DcidRoute::new(0, route)).with_mode(PlainMode::Crc32c),
  )?)
}

fn member(id: u64, incarnation: u64, state: MemberState) -> Result<MemberInfo, Box<dyn Error>> {
  let addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 19_511);
  let endpoint = NodeEndpoint::new(addr, NetClass::Private, PlaneMask::ALL, 0, 100)?;
  Ok(MemberInfo {
    id: NodeId(id),
    incarnation,
    locality: Locality::default(),
    endpoint_li: NodeEndpointSet::single(endpoint)?,
    state,
    roles: NodeRoleMask::DATA,
    ready_roles: NodeRoleMask::DATA,
    ver: TopoVer(1),
    last_seen_ms: DeadlineMs(1),
  })
}

fn snapshot(
  member_li: Vec<MemberInfo>,
  override_li: Vec<(ShardId, OwnerOverride, TopoVer)>,
  max_epoch_li: Vec<(ShardId, Epoch)>,
) -> TopoSnapshot {
  TopoSnapshot {
    ver: TopoVer(1),
    tombstone_gc_ver: TopoVer(0),
    ring: None,
    member_li,
    shard_override_li: override_li,
    shard_tombstone_li: Vec::new(),
    prefix_override_li: Vec::new(),
    prefix_tombstone_li: Vec::new(),
    shard_max_epoch_li: max_epoch_li,
  }
}

fn grant(shard_id: u64, owner: u64, epoch: u64) -> WireShardGrant {
  WireShardGrant {
    shard_id,
    owner,
    epoch,
  }
}

fn override_entry(owner: u64, epoch: u64) -> (ShardId, OwnerOverride, TopoVer) {
  (
    ShardId(0),
    OwnerOverride {
      owner: NodeId(owner),
      epoch: Epoch(epoch),
      expire_ms: None,
      reason: OverrideReason::Failover,
    },
    TopoVer(1),
  )
}

#[test]
fn restart_announcement_drops_prior_incarnation_grants() -> TestRes {
  let snap = snapshot(
    vec![member(11, 1, MemberState::Active)?],
    Vec::new(),
    Vec::new(),
  );
  let grants = [grant(0, 11, 4), grant(1, 11, 5)];
  let split = split_startup_grants(&snap, NodeId(11), 2, &grants);
  assert!(split.carry.is_empty(), "restart must not carry grants");
  assert_eq!(split.deferred, grants);
  Ok(())
}

#[test]
fn startup_announcement_drops_grants_at_or_below_published_epoch() -> TestRes {
  let snap = snapshot(
    vec![member(11, 2, MemberState::Active)?],
    vec![override_entry(11, 5)],
    vec![(ShardId(1), Epoch(7))],
  );
  let grants = [
    grant(0, 11, 4),
    grant(0, 11, 5),
    grant(0, 11, 6),
    grant(1, 11, 7),
    grant(1, 11, 8),
  ];
  let split = split_startup_grants(&snap, NodeId(11), 2, &grants);
  let carried = split
    .carry
    .iter()
    .map(|grant| (grant.shard_id, grant.epoch))
    .collect::<Vec<_>>();
  assert_eq!(carried, vec![(0, 6), (1, 8)]);
  assert!(split.deferred.is_empty());
  Ok(())
}

#[test]
fn startup_announcement_drops_grants_held_by_other_owner() -> TestRes {
  let snap = snapshot(
    vec![member(11, 2, MemberState::Active)?],
    vec![override_entry(12, 5)],
    Vec::new(),
  );
  let grants = [grant(0, 11, 5), grant(0, 11, 6), grant(1, 11, 1)];
  let split = split_startup_grants(&snap, NodeId(11), 2, &grants);
  let carried = split
    .carry
    .iter()
    .map(|grant| (grant.shard_id, grant.epoch))
    .collect::<Vec<_>>();
  assert_eq!(carried, vec![(0, 6), (1, 1)]);
  Ok(())
}

#[test]
fn publish_startup_grants_skips_superseded_and_publishes_current() -> TestRes {
  Runtime::new()?.block_on(Box::pin(async {
    let stop = Shutdown::new();
    let witness_coord = NodeTopoCoord::new(4);
    let witness_actor = witness_coord.spawn_actor(&stop)?;
    let leases = Rc::new(RefCell::new(LeaseState::default()));
    let (w_addr, w_stats, w_h) = spawn_witness_mock(
      witness_coord.clone(),
      4,
      Rc::clone(&leases),
      v4_loopback(),
      50,
      &stop,
    )
    .await?;
    witness_coord
      .upsert_shard_grant(ShardId(0), NodeId(12), Epoch(6))
      .await;
    let mesh = KvNodeMesh::new(1, 4);
    let grants = [grant(0, 11, 6), grant(1, 11, 7)];
    publish_startup_grants(&[w_addr], 0, &grants, &mesh, &stop).await?;
    let (_, snap) = witness_coord.snapshot().await?;
    let shard0 = snap
      .shard_override_li
      .iter()
      .find(|&&(s, ..)| s == ShardId(0))
      .map(|&(_, ov, _)| (ov.owner, ov.epoch));
    assert_eq!(shard0, Some((NodeId(12), Epoch(6))));
    let shard1 = snap
      .shard_override_li
      .iter()
      .find(|&&(s, ..)| s == ShardId(1))
      .map(|&(_, ov, _)| (ov.owner, ov.epoch));
    assert_eq!(shard1, Some((NodeId(11), Epoch(7))));
    assert!(w_stats.borrow().shard_op_hits >= 2);
    assert_eq!(
      w_stats.borrow().poll_hits,
      0,
      "grant publishing must not poll snapshots"
    );
    assert_eq!(
      w_stats.borrow().hb_hits,
      0,
      "grant publishing must not refresh heartbeats"
    );
    assert!(
      w_stats.borrow().redirect_reqs.is_empty(),
      "grant publishing must not issue redirects"
    );

    stop.trigger();
    let _ = timeout(TIMEOUT, w_h).await;
    let _ = timeout(TIMEOUT, witness_actor).await;
    Ok::<(), Box<dyn Error>>(())
  }))
}

#[test]
fn publish_startup_grants_retries_transient_errors_until_stop() -> TestRes {
  Runtime::new()?.block_on(Box::pin(async {
    let stop = Shutdown::new();
    let witness_coord = NodeTopoCoord::new(4);
    let witness_actor = witness_coord.spawn_actor(&stop)?;
    let leases = Rc::new(RefCell::new(LeaseState::default()));
    let (w_addr, w_stats, w_h) = spawn_witness_mock(
      witness_coord.clone(),
      4,
      Rc::clone(&leases),
      v4_loopback(),
      51,
      &stop,
    )
    .await?;
    w_stats.borrow_mut().reject_all_topo = true;
    let mesh = KvNodeMesh::new(1, 4);
    let trigger_stop = stop.clone();
    let trigger = spawn_local(async move {
      sleep(Duration::from_millis(400)).await;
      trigger_stop.trigger();
    });
    let start = Instant::now();
    let res = publish_startup_grants(&[w_addr], 0, &[grant(2, 11, 1)], &mesh, &stop).await;
    let elapsed = start.elapsed();
    assert!(res.is_err(), "transient rejection should fail on stop");
    assert!(
      elapsed < Duration::from_secs(3),
      "publish retry must stay bounded: {elapsed:?}"
    );
    assert!(w_stats.borrow().topo_hits > 0);
    let _ = timeout(TIMEOUT, trigger).await;
    let _ = timeout(TIMEOUT, w_h).await;
    let _ = timeout(TIMEOUT, witness_actor).await;
    Ok::<(), Box<dyn Error>>(())
  }))
}

#[test]
fn publish_startup_grants_rejects_unpublished_grant() -> TestRes {
  Runtime::new()?.block_on(Box::pin(async {
    let stop = Shutdown::new();
    let witness_coord = NodeTopoCoord::new(4);
    let witness_actor = witness_coord.spawn_actor(&stop)?;
    let leases = Rc::new(RefCell::new(LeaseState::default()));
    let (w_addr, _w_stats, w_h) = spawn_witness_mock(
      witness_coord.clone(),
      4,
      Rc::clone(&leases),
      v4_loopback(),
      52,
      &stop,
    )
    .await?;
    let addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 19_512);
    let endpoint = NodeEndpoint::new(addr, NetClass::Private, PlaneMask::ALL, 0, 100)?;
    let ep_li = NodeEndpointSet::single(endpoint)?;
    witness_coord
      .allocate_incarnation(
        NodeId(11),
        (Locality::default(), ep_li),
        NodeRoleMask::DATA,
        NodeRoleMask::EMPTY,
        false,
      )
      .await?;
    let mesh = KvNodeMesh::new(1, 4);
    let res = publish_startup_grants(&[w_addr], 0, &[grant(3, 11, 1)], &mesh, &stop).await;
    assert!(
      res.is_err_and(|err| err.to_string().contains("was not published")),
      "inactive owner grant must not report success"
    );

    stop.trigger();
    let _ = timeout(TIMEOUT, w_h).await;
    let _ = timeout(TIMEOUT, witness_actor).await;
    Ok::<(), Box<dyn Error>>(())
  }))
}
