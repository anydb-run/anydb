use core::{
  cell::{Cell, RefCell},
  time::Duration,
};
use std::{collections::BTreeMap, net::SocketAddr, rc::Rc, time::Instant};

use anydb_cluster_route::ClusterRouter;
use anydb_cluster_topo::{OverrideReason, OwnerOverride, TopoView, single_endpoint_set};
use anydb_kv_rpc::{KvRpcClient, KvRpcServer};
use anydb_spi_cluster::{MemberCmd, NodeRoleMask, TopoMutationSpi};
use anydb_spi_type::{
  DeadlineMs, Epoch, NetClass, NodeEndpoint, NodeEndpointSet, NodeId, PlaneMask,
};
use hio::{
  JoinHandle, PlatDriver, current_net_core, spawn_local,
  time::{sleep, timeout},
  udp::UdpSock,
};
use hio_quic_plain::{DcidRoute, PlainCfg, PlainEndpoint, PlainMode};
use hio_rpc::{NetClass as RpcNetClass, PathMeta, PathState, PlaneMask as RpcPlaneMask};

use super::{SharedKvStore, setup_remote_router, v4_loopback, v6_loopback};

struct UdpDelayProxy {
  front_addr: SocketAddr,
  active: Rc<Cell<bool>>,
  tasks: Vec<JoinHandle<()>>,
}

impl Drop for UdpDelayProxy {
  fn drop(&mut self) {
    for task in self.tasks.drain(..) {
      task.abort();
    }
  }
}

fn spawn_delay_proxy(front_bind: SocketAddr, target: SocketAddr, delay: Duration) -> UdpDelayProxy {
  let front = Rc::new(UdpSock::bind(current_net_core(), front_bind).unwrap());
  let front_addr = front.local_addr().unwrap();
  let back_bind = if target.is_ipv6() {
    v6_loopback()
  } else {
    v4_loopback()
  };
  let back = Rc::new(UdpSock::bind(current_net_core(), back_bind).unwrap());
  let active = Rc::new(Cell::new(true));
  let client_addr = Rc::new(Cell::new(None::<SocketAddr>));

  let (f1, b1, act1, ca1) = (
    Rc::clone(&front),
    Rc::clone(&back),
    Rc::clone(&active),
    Rc::clone(&client_addr),
  );
  let t1 = spawn_local(async move {
    let mut buf = vec![0_u8; 4096];
    loop {
      let Ok((res, ret)) = timeout(Duration::from_millis(20), f1.recv_from(buf)).await else {
        buf = vec![0_u8; 4096];
        continue;
      };
      buf = ret;
      let Ok((n, from)) = res else {
        break;
      };
      ca1.set(Some(from));
      if !act1.get() {
        continue;
      }
      let pkt = buf[..n].to_vec();
      if delay.is_zero() {
        let _ = b1.send_to(pkt, target).await;
      } else {
        let b_send = Rc::clone(&b1);
        spawn_local(async move {
          sleep(delay).await;
          let _ = b_send.send_to(pkt, target).await;
        });
      }
    }
  });

  let (f2, b2, act2, ca2) = (
    Rc::clone(&front),
    Rc::clone(&back),
    Rc::clone(&active),
    Rc::clone(&client_addr),
  );
  let t2 = spawn_local(async move {
    let mut buf = vec![0_u8; 4096];
    loop {
      let Ok((res, ret)) = timeout(Duration::from_millis(20), b2.recv_from(buf)).await else {
        buf = vec![0_u8; 4096];
        continue;
      };
      buf = ret;
      let Ok((n, _)) = res else {
        break;
      };
      if act2.get()
        && let Some(cli) = ca2.get()
      {
        let _ = f2.send_to(buf[..n].to_vec(), cli).await;
      }
    }
  });

  UdpDelayProxy {
    front_addr,
    active,
    tasks: vec![t1, t2],
  }
}

#[hio::test]
async fn g11_intra_dc_vs_cross_region_dual_stack_lowest_rtt_selection() {
  let shared = Rc::new(RefCell::new(BTreeMap::new()));
  let ep_dc = PlainEndpoint::bind(
    current_net_core(),
    v6_loopback(),
    PlainCfg::new(DcidRoute::new(0, 41)).with_mode(PlainMode::Crc32c),
  )
  .unwrap();
  let addr_dc = ep_dc.local_addr().unwrap();
  let ep_wan = PlainEndpoint::bind(
    current_net_core(),
    v4_loopback(),
    PlainCfg::new(DcidRoute::new(0, 42)).with_mode(PlainMode::Crc32c),
  )
  .unwrap();
  let addr_wan = ep_wan.local_addr().unwrap();

  let store_dc = SharedKvStore::with_get_delay(Rc::clone(&shared), Duration::ZERO);
  let store_wan = SharedKvStore::with_get_delay(Rc::clone(&shared), Duration::ZERO);
  let dc_puts = Rc::clone(&store_dc.put_calls);
  let dc_gets = Rc::clone(&store_dc.get_calls);
  let wan_puts = Rc::clone(&store_wan.put_calls);
  let wan_gets = Rc::clone(&store_wan.get_calls);
  let _srv_dc = spawn_local(async move {
    let _ = KvRpcServer::new(ep_dc, store_dc).serve().await;
  });
  let _srv_wan = spawn_local(async move {
    let _ = KvRpcServer::new(ep_wan, store_wan).serve().await;
  });

  let proxy_dc = spawn_delay_proxy(v6_loopback(), addr_dc, Duration::ZERO);
  let proxy_wan = spawn_delay_proxy(v4_loopback(), addr_wan, Duration::from_millis(30));

  let key = b"g11-dual-stack-rtt-key".to_vec();
  let client: KvRpcClient<PlatDriver, _> = KvRpcClient::new(
    setup_remote_router(proxy_dc.front_addr, &key),
    SharedKvStore::default(),
    Duration::from_secs(2),
    1,
  );
  let cli_v6 = PlainEndpoint::bind(
    current_net_core(),
    v6_loopback(),
    PlainCfg::new(DcidRoute::new(0, 43)).with_mode(PlainMode::Crc32c),
  )
  .unwrap();
  let cli_v4 = PlainEndpoint::bind(
    current_net_core(),
    v4_loopback(),
    PlainCfg::new(DcidRoute::new(0, 44)).with_mode(PlainMode::Crc32c),
  )
  .unwrap();
  let conn_dc = cli_v6.connect(proxy_dc.front_addr).await.unwrap();
  let conn_wan = cli_v4.connect(proxy_wan.front_addr).await.unwrap();

  // Share nic_group(0) so both reads and writes use `SchedMode::LowestRtt`.
  let meta_wan = PathMeta::new(proxy_wan.front_addr)
    .with_net_class(RpcNetClass::Public)
    .with_planes(RpcPlaneMask::DATA)
    .with_nic_group(0)
    .with_weight(100);
  let meta_dc = PathMeta::new(proxy_dc.front_addr)
    .with_net_class(RpcNetClass::Private)
    .with_planes(RpcPlaneMask::DATA)
    .with_nic_group(0)
    .with_weight(100);
  let _ = client.add_peer_paths(NodeId(2), [(meta_wan, conn_wan), (meta_dc, conn_dc)]);

  // Warm both paths during cold-start probing so RTT telemetry distinguishes Private vs Public.
  client
    .put(key.clone(), b"warm-0".to_vec(), 3_000)
    .await
    .unwrap();
  assert_eq!(
    client.get(&key, 3_001).await.unwrap(),
    Some(b"warm-0".to_vec())
  );

  let views = client.peer_slot_views(NodeId(2));
  assert_eq!(views.len(), 2);
  let dc_view = views
    .iter()
    .find(|v| v.meta.net_class == RpcNetClass::Private)
    .unwrap();
  let wan_view = views
    .iter()
    .find(|v| v.meta.net_class == RpcNetClass::Public)
    .unwrap();
  assert!(
    dc_view.telemetry.srtt_us < wan_view.telemetry.srtt_us,
    "intra-DC IPv6 srtt={}us must beat cross-region IPv4 srtt={}us",
    dc_view.telemetry.srtt_us,
    wan_view.telemetry.srtt_us
  );

  dc_puts.set(0);
  dc_gets.set(0);
  wan_puts.set(0);
  wan_gets.set(0);
  for seq in 0..8_u32 {
    let val = format!("rtt-{seq}").into_bytes();
    client.put(key.clone(), val.clone(), 3_010).await.unwrap();
    assert_eq!(client.get(&key, 3_011).await.unwrap(), Some(val));
  }
  assert_eq!(dc_puts.get(), 8);
  assert_eq!(dc_gets.get(), 8);
  assert_eq!(wan_puts.get(), 0);
  assert_eq!(wan_gets.get(), 0);
}

#[hio::test]
async fn g11_single_path_blackhole_continuous_writes_failover_under_200ms() {
  let shared = Rc::new(RefCell::new(BTreeMap::new()));
  let ep_a = PlainEndpoint::bind(
    current_net_core(),
    v4_loopback(),
    PlainCfg::new(DcidRoute::new(0, 51)).with_mode(PlainMode::Crc32c),
  )
  .unwrap();
  let addr_a = ep_a.local_addr().unwrap();
  let ep_b = PlainEndpoint::bind(
    current_net_core(),
    v4_loopback(),
    PlainCfg::new(DcidRoute::new(0, 52)).with_mode(PlainMode::Crc32c),
  )
  .unwrap();
  let addr_b = ep_b.local_addr().unwrap();

  let store_a = SharedKvStore::with_get_delay(Rc::clone(&shared), Duration::ZERO);
  let store_b = SharedKvStore::with_get_delay(Rc::clone(&shared), Duration::ZERO);
  let b_puts = Rc::clone(&store_b.put_calls);
  let _srv_a = spawn_local(async move {
    let _ = KvRpcServer::new(ep_a, store_a).serve().await;
  });
  let _srv_b = spawn_local(async move {
    let _ = KvRpcServer::new(ep_b, store_b).serve().await;
  });

  let proxy_a = spawn_delay_proxy(v4_loopback(), addr_a, Duration::ZERO);
  let proxy_b = spawn_delay_proxy(v4_loopback(), addr_b, Duration::from_millis(12));

  let key = b"g11-blackhole-write-key".to_vec();
  // Use a realistic multi-second timeout so <200ms failover is proved independent of client timeout.
  let client: KvRpcClient<PlatDriver, _> = KvRpcClient::new(
    setup_remote_router(proxy_a.front_addr, &key),
    SharedKvStore::default(),
    Duration::from_secs(2),
    1,
  );
  let cli_ep = PlainEndpoint::bind(
    current_net_core(),
    v4_loopback(),
    PlainCfg::new(DcidRoute::new(0, 53)).with_mode(PlainMode::Crc32c),
  )
  .unwrap();
  let conn_a = cli_ep.connect(proxy_a.front_addr).await.unwrap();
  let conn_b = cli_ep.connect(proxy_b.front_addr).await.unwrap();

  let meta_a = PathMeta::new(proxy_a.front_addr)
    .with_planes(RpcPlaneMask::DATA)
    .with_nic_group(0)
    .with_weight(200);
  let meta_b = PathMeta::new(proxy_b.front_addr)
    .with_planes(RpcPlaneMask::DATA)
    .with_nic_group(1)
    .with_weight(100);
  let _ = client.add_peer_paths(NodeId(2), [(meta_a, conn_a), (meta_b, conn_b)]);

  // Warm both paths so LowestRtt locks onto fast primary `proxy_a`.
  client
    .put(key.clone(), b"warm-a".to_vec(), 4_000)
    .await
    .unwrap();
  client
    .put(key.clone(), b"warm-b".to_vec(), 4_001)
    .await
    .unwrap();

  b_puts.set(0);
  for seq in 0..3_u32 {
    client
      .put(key.clone(), format!("pre-{seq}").into_bytes(), 4_010)
      .await
      .unwrap();
  }

  // Silently blackhole `proxy_a` mid-stream without closing its socket.
  proxy_a.active.set(false);
  let mut max_failover_dur = Duration::ZERO;
  let mut saw_circuit_open = false;
  for seq in 0..8_u32 {
    let t0 = Instant::now();
    let val = format!("post-{seq}").into_bytes();
    client.put(key.clone(), val, 4_020).await.unwrap();
    max_failover_dur = max_failover_dur.max(t0.elapsed());
    let views = client.peer_slot_views(NodeId(2));
    if views
      .iter()
      .any(|v| v.meta.addr == proxy_a.front_addr && v.state == PathState::CircuitOpen)
    {
      saw_circuit_open = true;
    }
  }
  assert!(
    max_failover_dur < Duration::from_millis(200),
    "blackhole write failover took {max_failover_dur:?}, expected < 200ms"
  );
  assert_eq!(b_puts.get(), 8);
  assert!(
    saw_circuit_open,
    "blackholed primary path must trip into CircuitOpen during continuous writes"
  );
  let views = client.peer_slot_views(NodeId(2));
  assert!(views.iter().any(|v| {
    v.meta.addr == proxy_a.front_addr
      && matches!(v.state, PathState::CircuitOpen | PathState::Standby)
  }));
  assert!(
    views
      .iter()
      .any(|v| v.meta.addr == proxy_b.front_addr && v.state != PathState::CircuitOpen)
  );
  assert_eq!(
    client.get(&key, 4_030).await.unwrap(),
    Some(b"post-7".to_vec())
  );
}

#[hio::test]
async fn g11_update_endpoints_delta_hot_reconcile_via_topo_view() {
  let shared = Rc::new(RefCell::new(BTreeMap::new()));
  let ep_a = PlainEndpoint::bind(
    current_net_core(),
    v4_loopback(),
    PlainCfg::new(DcidRoute::new(0, 61)).with_mode(PlainMode::Crc32c),
  )
  .unwrap();
  let addr_a = ep_a.local_addr().unwrap();
  let ep_b = PlainEndpoint::bind(
    current_net_core(),
    v6_loopback(),
    PlainCfg::new(DcidRoute::new(0, 62)).with_mode(PlainMode::Crc32c),
  )
  .unwrap();
  let addr_b = ep_b.local_addr().unwrap();
  let store_a = SharedKvStore::with_get_delay(Rc::clone(&shared), Duration::ZERO);
  let store_b = SharedKvStore::with_get_delay(Rc::clone(&shared), Duration::ZERO);
  let _srv_a = spawn_local(async move {
    let _ = KvRpcServer::new(ep_a, store_a).serve().await;
  });
  let _srv_b = spawn_local(async move {
    let _ = KvRpcServer::new(ep_b, store_b).serve().await;
  });

  let key = b"g11-update-ep-key".to_vec();
  let mut topo = TopoView::default();
  for id in [NodeId(1), NodeId(2)] {
    let addr = if id == NodeId(2) {
      addr_a
    } else {
      v4_loopback()
    };
    topo
      .join_member(
        id,
        1,
        single_endpoint_set(addr, NetClass::Private, PlaneMask::DATA).unwrap(),
        NodeRoleMask::DATA,
        DeadlineMs(id.0),
      )
      .unwrap();
    topo
      .activate_member(id, 1, NodeRoleMask::DATA, DeadlineMs(id.0 + 10))
      .unwrap();
  }
  let probe = ClusterRouter::new(NodeId(1), 4, topo.clone()).unwrap();
  let shard = probe.shard_for_key(&key).unwrap();
  let ver = topo.ver();
  topo
    .set_shard_override_at_ver(
      shard,
      OwnerOverride {
        owner: NodeId(2),
        epoch: Epoch(1),
        expire_ms: None,
        reason: OverrideReason::Failover,
      },
      ver,
    )
    .unwrap();

  let client: KvRpcClient<PlatDriver, _> = KvRpcClient::new(
    ClusterRouter::new(NodeId(1), 4, topo.clone()).unwrap(),
    SharedKvStore::default(),
    Duration::from_secs(2),
    1,
  );
  let cli_v4 = PlainEndpoint::bind(
    current_net_core(),
    v4_loopback(),
    PlainCfg::new(DcidRoute::new(0, 63)).with_mode(PlainMode::Crc32c),
  )
  .unwrap();
  let cli_v6 = PlainEndpoint::bind(
    current_net_core(),
    v6_loopback(),
    PlainCfg::new(DcidRoute::new(0, 64)).with_mode(PlainMode::Crc32c),
  )
  .unwrap();
  let conn_a = cli_v4.connect(addr_a).await.unwrap();
  let conn_b = cli_v6.connect(addr_b).await.unwrap();

  let meta_a = PathMeta::new(addr_a)
    .with_planes(RpcPlaneMask::DATA)
    .with_nic_group(0)
    .with_weight(200);
  let _ = client.add_peer_paths(NodeId(2), [(meta_a, conn_a)]);

  // Apply MemberCmd::UpdateEndpoints to add IPv6 DATA endpoint and a BULK-only endpoint.
  let bulk_only_addr: SocketAddr = "127.0.0.1:19999".parse().unwrap();
  let added_set = NodeEndpointSet::new([
    NodeEndpoint::new(addr_a, NetClass::Private, PlaneMask::DATA, 0, 200).unwrap(),
    NodeEndpoint::new(addr_b, NetClass::Private, PlaneMask::DATA, 1, 150).unwrap(),
    NodeEndpoint::new(bulk_only_addr, NetClass::Private, PlaneMask::BULK, 2, 100).unwrap(),
  ])
  .unwrap();
  let delta_add = topo
    .update_endpoints(
      NodeId(2),
      1,
      added_set.clone(),
      topo.ver(),
      DeadlineMs(5_000),
    )
    .unwrap()
    .unwrap();
  assert!(client.apply_delta(&delta_add).unwrap());
  let member = client
    .routable_members()
    .into_iter()
    .find(|m| m.id == NodeId(2))
    .unwrap();
  assert_eq!(member.endpoint_li, added_set);
  let data_metas: Vec<PathMeta> = member
    .endpoint_li
    .for_plane(PlaneMask::DATA)
    .map(|ep| {
      PathMeta::new(ep.addr)
        .with_planes(RpcPlaneMask::DATA)
        .with_nic_group(ep.nic_group)
        .with_weight(ep.weight)
    })
    .collect();
  assert_eq!(data_metas.len(), 2);
  assert_eq!(
    client.missing_peer_paths(NodeId(2), &data_metas),
    vec![data_metas[1]]
  );
  assert_eq!(
    client.sync_peer_paths(NodeId(2), &data_metas, &[(addr_b, conn_b)]),
    2
  );

  // Apply MemberCmd::UpdateEndpoints via TopoMutationSpi retiring `addr_a`.
  let retired_set = NodeEndpointSet::single(
    NodeEndpoint::new(addr_b, NetClass::Private, PlaneMask::DATA, 1, 150).unwrap(),
  )
  .unwrap();
  let expected_ver = topo.ver();
  let next_ver = topo
    .apply_member_cmd(MemberCmd::UpdateEndpoints {
      node_id: NodeId(2),
      incarnation: 1,
      endpoint_li: retired_set.clone(),
      expected_ver,
      now_ms: DeadlineMs(5_010),
    })
    .unwrap();
  assert!(next_ver > expected_ver);
  assert!(client.install_snapshot(&topo.snapshot()).unwrap());
  let meta_b = PathMeta::new(addr_b)
    .with_planes(RpcPlaneMask::DATA)
    .with_nic_group(1)
    .with_weight(150);
  assert_eq!(client.sync_peer_paths(NodeId(2), &[meta_b], &[]), 1);
  assert_eq!(client.peer_slot_views(NodeId(2)).len(), 1);
  assert_eq!(client.peer_slot_views(NodeId(2))[0].meta.addr, addr_b);

  client
    .put(key.clone(), b"after-retire".to_vec(), 5_020)
    .await
    .unwrap();
  assert_eq!(
    client.get(&key, 5_021).await.unwrap(),
    Some(b"after-retire".to_vec())
  );
}
