//! Multi-path `BULK`-plane coverage for `ObjPeerConn` path filtering, streaming, and failover.

use core::time::Duration;
use std::{
  cell::RefCell,
  net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr, UdpSocket},
  rc::Rc,
};

use anydb_mock_obj::MemObjStore;
use anydb_obj_server::{BulkClient, ObjPeerConn, ObjRpcServer, PeerObjClient};
use anydb_spi_obj::{
  ObjErr, ObjKey, ObjStore, ObjStreamStore, PutCond, StreamGetReq, StreamPutInit,
};
use anydb_spi_type::{
  NetClass as SpiNetClass, NodeEndpoint, NodeEndpointSet, PlaneMask as SpiPlaneMask,
};
use hio::{PlatDriver, current_net_core, spawn_local};
use hio_quic_plain::{DcidRoute, PlainCfg, PlainConn, PlainEndpoint, PlainMode};
use hio_rpc::{
  MultiPathCfg, MultiPathRpcClient, NetClass, PathMeta, PathState, Plane, PlaneMask, SchedMode,
};

const LIMIT: Duration = Duration::from_secs(2);
const CHUNK_A: usize = 1024;
const CHUNK_B: usize = 512;

fn loopback() -> SocketAddr {
  SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0)
}

fn plain_ep(route: u8) -> PlainEndpoint<PlatDriver> {
  PlainEndpoint::bind(
    current_net_core(),
    loopback(),
    PlainCfg::new(DcidRoute::new(0, route)).with_mode(PlainMode::Crc32c),
  )
  .unwrap()
}

fn plain_ep_with_streams(route: u8, max_streams: u64) -> PlainEndpoint<PlatDriver> {
  PlainEndpoint::bind(
    current_net_core(),
    loopback(),
    PlainCfg::new(DcidRoute::new(0, route))
      .with_mode(PlainMode::Crc32c)
      .with_max_streams_bidi(max_streams),
  )
  .unwrap()
}

fn bulk_endpoint(addr: SocketAddr, nic_group: u8, weight: u16) -> NodeEndpoint {
  NodeEndpoint::new(
    addr,
    SpiNetClass::Private,
    SpiPlaneMask::BULK,
    nic_group,
    weight,
  )
  .unwrap()
}

#[test]
fn bulk_endpoint_filtering_retains_ipv4_ipv6_bulk_paths() {
  let bulk_v4 = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(10, 0, 0, 1)), 9100);
  let bulk_v6 = SocketAddr::new(
    IpAddr::V6(Ipv6Addr::new(0x2001, 0xdb8, 0, 0, 0, 0, 0, 1)),
    9100,
  );
  let control_only = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(10, 0, 0, 2)), 9100);
  let data_only = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(10, 0, 0, 3)), 9100);
  let set = NodeEndpointSet::new([
    bulk_endpoint(bulk_v4, 0, 300),
    NodeEndpoint::new(bulk_v6, SpiNetClass::Public, SpiPlaneMask::BULK, 1, 200).unwrap(),
    NodeEndpoint::new(
      control_only,
      SpiNetClass::Private,
      SpiPlaneMask::CONTROL,
      2,
      100,
    )
    .unwrap(),
    NodeEndpoint::new(data_only, SpiNetClass::Public, SpiPlaneMask::DATA, 3, 100).unwrap(),
  ])
  .unwrap();

  let metas = ObjPeerConn::<PlatDriver>::path_metas_from_endpoint_set(&set).unwrap();
  assert_eq!(
    metas.len(),
    2,
    "CONTROL/DATA-only endpoints must be filtered out"
  );
  assert_eq!(metas[0].addr, bulk_v4);
  assert_eq!(metas[0].net_class, NetClass::Private);
  assert_eq!(metas[0].nic_group, 0);
  assert_eq!(metas[0].weight, 300);
  assert_eq!(metas[0].planes, PlaneMask::BULK);
  assert!(metas[0].planes.contains(Plane::Bulk));
  assert!(!metas[0].planes.contains(Plane::Control));
  assert!(!metas[0].planes.contains(Plane::Data));
  assert_eq!(metas[1].addr, bulk_v6);
  assert_eq!(metas[1].net_class, NetClass::Public);
  assert_eq!(metas[1].nic_group, 1);
  assert_eq!(metas[1].weight, 200);
  assert_eq!(metas[1].planes, PlaneMask::BULK);

  assert_eq!(
    MultiPathCfg::default().sched_for(Plane::Bulk),
    SchedMode::BandwidthWeighted,
    "BULK paths default to bandwidth-weighted scheduling"
  );

  let non_bulk = NodeEndpointSet::new([
    NodeEndpoint::new(
      control_only,
      SpiNetClass::Private,
      SpiPlaneMask::CONTROL,
      2,
      100,
    )
    .unwrap(),
    NodeEndpoint::new(data_only, SpiNetClass::Public, SpiPlaneMask::DATA, 3, 100).unwrap(),
  ])
  .unwrap();
  assert!(matches!(
    ObjPeerConn::<PlatDriver>::path_metas_from_endpoint_set(&non_bulk),
    Err(ObjErr::InvalidArg(_))
  ));
}

#[hio::test]
async fn with_endpoints_filters_non_bulk_and_serves_object_traffic() {
  let backing = MemObjStore::new();
  let ep_a = plain_ep(20);
  let addr_a = ep_a.local_addr().unwrap();
  let srv_a = ObjRpcServer::new(ep_a, backing.clone());
  let _task_a = spawn_local(async move {
    let _ = srv_a.serve().await;
  });
  let ep_b = plain_ep(21);
  let addr_b = ep_b.local_addr().unwrap();
  let srv_b = ObjRpcServer::new(ep_b, backing);
  let _task_b = spawn_local(async move {
    let _ = srv_b.serve().await;
  });

  // Non-BULK endpoints are never dialed; they must be filtered out of the path set.
  let control_only = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(127, 0, 0, 2)), 1);
  let data_only = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(127, 0, 0, 3)), 1);
  let set = NodeEndpointSet::new([
    bulk_endpoint(addr_a, 0, 100),
    bulk_endpoint(addr_b, 1, 100),
    NodeEndpoint::new(
      control_only,
      SpiNetClass::Private,
      SpiPlaneMask::CONTROL,
      2,
      100,
    )
    .unwrap(),
    NodeEndpoint::new(data_only, SpiNetClass::Private, SpiPlaneMask::DATA, 3, 100).unwrap(),
  ])
  .unwrap();

  let cli_ep = Rc::new(plain_ep(22));
  let peer_conn = Rc::new(ObjPeerConn::with_endpoints(Rc::clone(&cli_ep), &set).unwrap());
  let client: PeerObjClient<PlatDriver> =
    PeerObjClient::remote_pool_reconnect(Rc::clone(&peer_conn), LIMIT);

  let key = ObjKey::parse("g11/multipath/obj-0").unwrap();
  client
    .put(&key, b"multipath-payload", PutCond::if_absent())
    .await
    .unwrap();
  assert_eq!(client.get(&key).await.unwrap().data, b"multipath-payload");
  assert_eq!(peer_conn.bulk_path_count(), 2);
  let views = peer_conn.bulk_slot_views();
  assert_eq!(views.len(), 2);
  assert!(views.iter().all(|view| view.meta.planes == PlaneMask::BULK));
  assert!(
    views
      .iter()
      .all(|view| view.state != PathState::CircuitOpen)
  );

  let stream_key = ObjKey::parse("g11/multipath/stream-0").unwrap();
  let chunk_a = vec![0x5A_u8; CHUNK_A];
  let chunk_b = vec![0xA5_u8; CHUNK_B];
  let mut sent = 0_u32;
  client
    .put_stream(
      StreamPutInit::new(stream_key.clone(), PutCond::if_absent()),
      || {
        let out = match sent {
          0 => Some(chunk_a.clone()),
          1 => Some(chunk_b.clone()),
          _ => None,
        };
        sent += 1;
        async move { Ok(out) }
      },
    )
    .await
    .unwrap();

  let received = Rc::new(RefCell::new(Vec::new()));
  let sink = Rc::clone(&received);
  let total = client
    .get_stream(
      StreamGetReq {
        key: stream_key,
        range: None,
        chunk_byte: CHUNK_A,
        max_inflight: 4,
      },
      |chunk| {
        sink.borrow_mut().extend_from_slice(&chunk);
        async { Ok(()) }
      },
    )
    .await
    .unwrap();
  assert_eq!(total as usize, CHUNK_A + CHUNK_B);
  let mut expected = vec![0x5A_u8; CHUNK_A];
  expected.extend_from_slice(&chunk_b);
  assert_eq!(*received.borrow(), expected);
}

#[hio::test]
async fn single_link_close_fails_over_without_peer_reconnect() {
  let backing = MemObjStore::new();
  let ep_a = plain_ep(30);
  let addr_a = ep_a.local_addr().unwrap();
  let srv_a = ObjRpcServer::new(ep_a, backing.clone());
  let _task_a = spawn_local(async move {
    let _ = srv_a.serve().await;
  });
  let ep_b = plain_ep(31);
  let addr_b = ep_b.local_addr().unwrap();
  let srv_b = ObjRpcServer::new(ep_b, backing);
  let _task_b = spawn_local(async move {
    let _ = srv_b.serve().await;
  });

  let cli_ep = Rc::new(plain_ep(32));
  let conn_a = cli_ep.connect(addr_a).await.unwrap();
  let conn_b = cli_ep.connect(addr_b).await.unwrap();
  let meta_a = PathMeta::new(addr_a)
    .with_planes(PlaneMask::BULK)
    .with_nic_group(0)
    .with_weight(100);
  let meta_b = PathMeta::new(addr_b)
    .with_planes(PlaneMask::BULK)
    .with_nic_group(1)
    .with_weight(100);
  let peer_conn = Rc::new(
    ObjPeerConn::with_bulk_conns(
      Rc::clone(&cli_ep),
      vec![(meta_a, conn_a.clone()), (meta_b, conn_b.clone())],
    )
    .unwrap(),
  );
  let client: PeerObjClient<PlatDriver> =
    PeerObjClient::remote_pool_reconnect(Rc::clone(&peer_conn), LIMIT);
  assert!(!peer_conn.needs_reconnect());
  assert_eq!(peer_conn.bulk_path_count(), 2);

  let first = ObjKey::parse("g11/multipath/failover-0").unwrap();
  client
    .put(&first, b"before-failover", PutCond::if_absent())
    .await
    .unwrap();
  assert_eq!(client.get(&first).await.unwrap().data, b"before-failover");

  // Closing one link must leave the peer generation usable across the surviving BULK path.
  conn_a.close().await;
  assert!(
    !peer_conn.needs_reconnect(),
    "one healthy BULK path keeps the peer generation alive"
  );
  let views = peer_conn.bulk_slot_views();
  assert_eq!(views.len(), 2);

  for idx in 0..8_u32 {
    assert_eq!(client.get(&first).await.unwrap().data, b"before-failover");
    let extra = ObjKey::parse(&format!("g11/multipath/failover-loop-{idx}")).unwrap();
    let val = format!("after-failover-{idx}").into_bytes();
    client
      .put(&extra, &val, PutCond::if_absent())
      .await
      .unwrap();
    assert_eq!(client.get(&extra).await.unwrap().data, val);
  }
  let views_after = peer_conn.bulk_slot_views();
  assert_eq!(views_after.len(), 2);
  assert!(
    views_after
      .iter()
      .any(|view| view.state != PathState::CircuitOpen)
  );

  // Streaming traffic must also ride the remaining healthy bulk path.
  let stream_key = ObjKey::parse("g11/multipath/failover-stream").unwrap();
  let payload = vec![0x3C_u8; CHUNK_B];
  let mut sent = 0_u32;
  client
    .put_stream(
      StreamPutInit::new(stream_key.clone(), PutCond::if_absent()),
      || {
        let out = if sent == 0 {
          Some(payload.clone())
        } else {
          None
        };
        sent += 1;
        async move { Ok(out) }
      },
    )
    .await
    .unwrap();
  let received = Rc::new(RefCell::new(Vec::new()));
  let sink = Rc::clone(&received);
  let total = client
    .get_stream(
      StreamGetReq {
        key: stream_key,
        range: None,
        chunk_byte: CHUNK_B,
        max_inflight: 2,
      },
      |chunk| {
        sink.borrow_mut().extend_from_slice(&chunk);
        async { Ok(()) }
      },
    )
    .await
    .unwrap();
  assert_eq!(total as usize, CHUNK_B);
  assert_eq!(received.borrow().len(), CHUNK_B);
  assert!(!peer_conn.needs_reconnect());

  conn_b.close().await;
  assert!(
    peer_conn.needs_reconnect(),
    "closing every bulk path must request a reconnect"
  );
}

#[hio::test]
async fn static_multipath_streams_fail_over_across_bulk_slots() {
  let backing = MemObjStore::new();
  let ep_a = plain_ep_with_streams(50, 1);
  let addr_a = ep_a.local_addr().unwrap();
  let srv_a = ObjRpcServer::new(ep_a, backing.clone());
  let _task_a = spawn_local(async move {
    let _ = srv_a.serve().await;
  });
  let ep_b = plain_ep(51);
  let addr_b = ep_b.local_addr().unwrap();
  let srv_b = ObjRpcServer::new(ep_b, backing);
  let _task_b = spawn_local(async move {
    let _ = srv_b.serve().await;
  });

  let cli_ep = Rc::new(plain_ep(52));
  let conn_a = cli_ep.connect(addr_a).await.unwrap();
  let conn_b = cli_ep.connect(addr_b).await.unwrap();
  // Hold path A's only advertised bidirectional stream so later opens fail on A.
  let _held = conn_a.open_bidi().unwrap();
  let mp = Rc::new(MultiPathRpcClient::<PlainConn<PlatDriver>>::with_default());
  let meta_a = PathMeta::new(addr_a)
    .with_planes(PlaneMask::BULK)
    .with_nic_group(0)
    .with_weight(u16::MAX);
  let meta_b = PathMeta::new(addr_b)
    .with_planes(PlaneMask::BULK)
    .with_nic_group(1)
    .with_weight(1);
  mp.add_path(meta_a, conn_a.clone()).unwrap();
  mp.add_path(meta_b, conn_b.clone()).unwrap();
  let client: PeerObjClient<PlatDriver> = PeerObjClient::remote_multipath(
    Rc::clone(&mp),
    vec![(addr_a, conn_a), (addr_b, conn_b)],
    LIMIT,
  )
  .unwrap();

  let stream_key = ObjKey::parse("g11/multipath/static-failover").unwrap();
  let payload = vec![0x6B_u8; CHUNK_A];
  let mut sent = 0_u32;
  client
    .put_stream(
      StreamPutInit::new(stream_key.clone(), PutCond::if_absent()),
      || {
        let out = if sent == 0 {
          Some(payload.clone())
        } else {
          None
        };
        sent += 1;
        async move { Ok(out) }
      },
    )
    .await
    .unwrap();

  let received = Rc::new(RefCell::new(Vec::new()));
  let sink = Rc::clone(&received);
  let total = client
    .get_stream(
      StreamGetReq {
        key: stream_key,
        range: None,
        chunk_byte: CHUNK_B,
        max_inflight: 2,
      },
      |chunk| {
        sink.borrow_mut().extend_from_slice(&chunk);
        async { Ok(()) }
      },
    )
    .await
    .unwrap();
  assert_eq!(total as usize, CHUNK_A);
  assert_eq!(*received.borrow(), payload);
}

#[hio::test]
async fn bulk_client_path_count_counts_only_bulk_slots() {
  let ep_a = plain_ep(53);
  let addr_a = ep_a.local_addr().unwrap();
  let srv_a = ObjRpcServer::new(ep_a, MemObjStore::new());
  let _task_a = spawn_local(async move {
    let _ = srv_a.serve().await;
  });
  let ep_b = plain_ep(54);
  let addr_b = ep_b.local_addr().unwrap();
  let srv_b = ObjRpcServer::new(ep_b, MemObjStore::new());
  let _task_b = spawn_local(async move {
    let _ = srv_b.serve().await;
  });

  let cli_ep = Rc::new(plain_ep(55));
  let conn_a = cli_ep.connect(addr_a).await.unwrap();
  let conn_b = cli_ep.connect(addr_b).await.unwrap();
  let mp = Rc::new(MultiPathRpcClient::<PlainConn<PlatDriver>>::with_default());
  mp.add_path(
    PathMeta::new(addr_a).with_planes(PlaneMask::BULK),
    conn_a.clone(),
  )
  .unwrap();
  mp.add_path(
    PathMeta::new(addr_b).with_planes(PlaneMask::CONTROL),
    conn_b.clone(),
  )
  .unwrap();
  assert_eq!(mp.path_count(), 2);
  let bulk = BulkClient::from_multipath(mp, vec![(addr_a, conn_a), (addr_b, conn_b)]).unwrap();
  assert_eq!(bulk.path_count(), 1);
  assert_eq!(bulk.slot_views().len(), 1);
  assert!(bulk.slot_views()[0].meta.planes.contains(Plane::Bulk));
  assert!(!bulk.slot_views()[0].meta.planes.contains(Plane::Control));
}

#[hio::test]
async fn set_endpoints_rejects_non_bulk_keeps_live_generation_and_switches_on_change() {
  let backing = MemObjStore::new();
  let ep_a = plain_ep(56);
  let addr_a = ep_a.local_addr().unwrap();
  let srv_a = ObjRpcServer::new(ep_a, backing.clone());
  let _task_a = spawn_local(async move {
    let _ = srv_a.serve().await;
  });
  let ep_b = plain_ep(57);
  let addr_b = ep_b.local_addr().unwrap();
  let srv_b = ObjRpcServer::new(ep_b, backing);
  let _task_b = spawn_local(async move {
    let _ = srv_b.serve().await;
  });
  let dead_sock = UdpSocket::bind(loopback()).unwrap();
  let dead_addr = dead_sock.local_addr().unwrap();

  let initial = NodeEndpointSet::new([
    bulk_endpoint(dead_addr, 0, 200),
    bulk_endpoint(addr_a, 1, 100),
  ])
  .unwrap();
  let cli_ep = Rc::new(
    PlainEndpoint::bind(
      current_net_core(),
      loopback(),
      PlainCfg::new(DcidRoute::new(0, 58))
        .with_mode(PlainMode::Crc32c)
        .with_handshake_timeout(Duration::from_millis(120)),
    )
    .unwrap(),
  );
  let peer_conn = Rc::new(ObjPeerConn::with_endpoints(Rc::clone(&cli_ep), &initial).unwrap());
  let client: PeerObjClient<PlatDriver> =
    PeerObjClient::remote_pool_reconnect(Rc::clone(&peer_conn), LIMIT);

  // One dead BULK candidate + one live BULK candidate connects via the live candidate.
  let key = ObjKey::parse("g11/multipath/set-endpoints").unwrap();
  client
    .put(&key, b"via-live-bulk", PutCond::if_absent())
    .await
    .unwrap();
  assert_eq!(peer_conn.bulk_path_count(), 1);
  assert!(!peer_conn.needs_reconnect());
  assert_eq!(peer_conn.bulk_slot_views()[0].meta.addr, addr_a);

  // Updating with a non-BULK set must fail and preserve the existing healthy connection.
  let control_only =
    NodeEndpointSet::from_addr(addr_b, SpiNetClass::Private, SpiPlaneMask::CONTROL).unwrap();
  assert!(matches!(
    peer_conn.set_endpoints(&control_only),
    Err(ObjErr::InvalidArg(_))
  ));
  assert!(!peer_conn.needs_reconnect());
  assert_eq!(client.get(&key).await.unwrap().data, b"via-live-bulk");

  // Adding only non-BULK endpoints leaves the effective BULK path set unchanged and keeps conn.
  let same_bulk = NodeEndpointSet::new([
    bulk_endpoint(dead_addr, 0, 200),
    bulk_endpoint(addr_a, 1, 100),
    NodeEndpoint::new(addr_b, SpiNetClass::Private, SpiPlaneMask::DATA, 2, 100).unwrap(),
  ])
  .unwrap();
  peer_conn.set_endpoints(&same_bulk).unwrap();
  assert!(!peer_conn.needs_reconnect());

  // Changing the effective BULK path invalidates cached state and reconnects onto the new path.
  let switched = NodeEndpointSet::single(bulk_endpoint(addr_b, 1, 100)).unwrap();
  peer_conn.set_endpoints(&switched).unwrap();
  assert!(peer_conn.needs_reconnect());
  assert_eq!(peer_conn.addr(), addr_b);
  assert_eq!(client.get(&key).await.unwrap().data, b"via-live-bulk");
  assert_eq!(peer_conn.bulk_slot_views()[0].meta.addr, addr_b);
}
