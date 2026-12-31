//! Regression tests for `PlainDualDialer` lazy opposite-family endpoint binding.

use core::time::Duration;
use std::{
  cell::RefCell,
  error::Error,
  net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr},
  rc::Rc,
};

use anydb_mock_obj::MemObjStore;
use anydb_obj_server::{ObjPeerConn, ObjRpcServer, PeerDialer, PeerObjClient, PlainDualDialer};
use anydb_spi_obj::{
  ObjErr, ObjKey, ObjStore, ObjStreamStore, PutCond, StreamGetReq, StreamPutInit,
};
use anydb_spi_type::{
  NetClass as SpiNetClass, NodeEndpoint, NodeEndpointSet, PlaneMask as SpiPlaneMask,
};
use hio::{JoinHandle, PlatDriver, current_net_core, spawn_local};
use hio_quic_plain::{DcidRoute, PlainCfg, PlainEndpoint, PlainMode};
use hio_rpc::NetClass;

const LIMIT: Duration = Duration::from_secs(2);

fn v4_loopback() -> SocketAddr {
  SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0)
}

fn v6_loopback() -> SocketAddr {
  SocketAddr::new(IpAddr::V6(Ipv6Addr::LOCALHOST), 0)
}

fn plain_ep(addr: SocketAddr, route: u8) -> Result<PlainEndpoint<PlatDriver>, Box<dyn Error>> {
  let cfg = PlainCfg::new(DcidRoute::new(0, route))
    .with_mode(PlainMode::Crc32c)
    .with_handshake_timeout(Duration::from_millis(200));
  Ok(PlainEndpoint::bind(current_net_core(), addr, cfg)?)
}

fn try_v6_plain_ep(route: u8) -> Option<PlainEndpoint<PlatDriver>> {
  plain_ep(v6_loopback(), route).ok()
}

fn bulk_endpoint(addr: SocketAddr, nic_group: u8, weight: u16) -> Result<NodeEndpoint, String> {
  NodeEndpoint::new(
    addr,
    SpiNetClass::Private,
    SpiPlaneMask::BULK,
    nic_group,
    weight,
  )
  .map_err(|err| err.to_string())
}

struct ServerGuard {
  addr: SocketAddr,
  srv: Rc<ObjRpcServer<PlatDriver, MemObjStore>>,
  _task: JoinHandle<()>,
}

impl Drop for ServerGuard {
  fn drop(&mut self) {
    self.srv.begin_drain();
  }
}

fn spawn_server(
  ep: PlainEndpoint<PlatDriver>,
  store: MemObjStore,
) -> Result<ServerGuard, Box<dyn Error>> {
  let addr = ep.local_addr()?;
  let srv = Rc::new(ObjRpcServer::new(ep, store));
  let srv_run = Rc::clone(&srv);
  let task = spawn_local(async move {
    let _ = srv_run.serve().await;
  });
  Ok(ServerGuard {
    addr,
    srv,
    _task: task,
  })
}

async fn run_stream_roundtrip(
  client: &PeerObjClient<PlatDriver>,
  key_name: &str,
  payload: &[u8],
) -> Result<(), Box<dyn Error>> {
  let key = ObjKey::parse(key_name).map_err(|err| err.to_string())?;
  let mut sent = false;
  let owned = payload.to_vec();
  client
    .put_stream(
      StreamPutInit::new(key.clone(), PutCond::if_absent()),
      || {
        let out = if !sent {
          sent = true;
          Some(owned.clone())
        } else {
          None
        };
        async move { Ok(out) }
      },
    )
    .await?;

  let received = Rc::new(RefCell::new(Vec::new()));
  let sink = Rc::clone(&received);
  let total = client
    .get_stream(
      StreamGetReq {
        key,
        range: None,
        chunk_byte: payload.len().max(1),
        max_inflight: 4,
      },
      |chunk| {
        sink.borrow_mut().extend_from_slice(&chunk);
        async { Ok(()) }
      },
    )
    .await?;
  assert_eq!(total as usize, payload.len());
  assert_eq!(*received.borrow(), payload);
  Ok(())
}

#[hio::test]
async fn plain_dual_dialer_endpoint_for_never_falls_back_to_primary_family()
-> Result<(), Box<dyn Error>> {
  let primary_cfg = PlainCfg::new(DcidRoute::new(3, 120))
    .with_mode(PlainMode::Crc32c)
    .with_handshake_timeout(Duration::from_millis(80))
    .with_accept_enabled(true);
  let primary_v4 = Rc::new(PlainEndpoint::bind(
    current_net_core(),
    v4_loopback(),
    primary_cfg,
  )?);
  let alt_slot = Rc::new(RefCell::new(None));
  let dialer = PlainDualDialer::new(Rc::clone(&primary_v4), Rc::clone(&alt_slot));

  let v4_target = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 41_001);
  let selected_v4 = dialer.endpoint_for(v4_target)?;
  assert!(Rc::ptr_eq(&selected_v4, &primary_v4));
  assert!(selected_v4.local_addr()?.is_ipv4());
  assert!(alt_slot.borrow().is_none());

  let v6_target_1 = SocketAddr::new(IpAddr::V6(Ipv6Addr::LOCALHOST), 41_002);
  let v6_target_2 = SocketAddr::new(IpAddr::V6(Ipv6Addr::LOCALHOST), 41_003);
  match dialer.endpoint_for(v6_target_1) {
    Ok(alt_1) => {
      assert!(!Rc::ptr_eq(&alt_1, &primary_v4));
      assert!(alt_1.local_addr()?.is_ipv6());
      assert_ne!(alt_1.local_addr()?.port(), 0);
      assert!(!alt_1.cfg().accept_enabled);
      assert_eq!(alt_1.cfg().route, primary_cfg.route);
      assert_eq!(alt_1.cfg().mode, primary_cfg.mode);
      assert_eq!(alt_1.cfg().handshake_timeout, primary_cfg.handshake_timeout);
      assert!(
        alt_slot
          .borrow()
          .as_ref()
          .is_some_and(|ep| Rc::ptr_eq(ep, &alt_1))
      );

      // Second IPv6 address must reuse the same cached alternate endpoint.
      let alt_2 = dialer.endpoint_for(v6_target_2)?;
      assert!(Rc::ptr_eq(&alt_2, &alt_1));

      // A family-mismatched endpoint in `alt_slot` must not be returned for IPv6.
      let bogus_v4 = Rc::new(plain_ep(v4_loopback(), 121)?);
      *alt_slot.borrow_mut() = Some(Rc::clone(&bogus_v4));
      let rebound = dialer.endpoint_for(v6_target_1)?;
      assert!(!Rc::ptr_eq(&rebound, &primary_v4));
      assert!(!Rc::ptr_eq(&rebound, &bogus_v4));
      assert!(rebound.local_addr()?.is_ipv6());
      assert!(!rebound.cfg().accept_enabled);
      assert!(
        alt_slot
          .borrow()
          .as_ref()
          .is_some_and(|ep| Rc::ptr_eq(ep, &rebound))
      );

      // Dialing an IPv6 target must never emit traffic on the primary IPv4 socket.
      let _ = dialer.dial(v6_target_2, NetClass::Private).await;
      assert_eq!(primary_v4.stats().tx_datagrams, 0);
      assert_eq!(primary_v4.tracked_conn_cnt(), 0);
    }
    Err(ObjErr::Backend(_)) => {
      // Hosts without IPv6 must fail explicitly instead of falling back to IPv4.
      assert!(alt_slot.borrow().is_none());
      let dial_res = dialer.dial(v6_target_2, NetClass::Private).await;
      assert!(matches!(dial_res, Err(ObjErr::Backend(_))));
      assert_eq!(primary_v4.stats().tx_datagrams, 0);
      assert_eq!(primary_v4.tracked_conn_cnt(), 0);
    }
    Err(other) => return Err(format!("unexpected endpoint_for error: {other}").into()),
  }

  Ok(())
}

#[hio::test]
async fn ipv4_init_obj_peer_conn_hot_adds_ipv6_and_reuses_alt_endpoint()
-> Result<(), Box<dyn Error>> {
  let Some(ep_v6_a) = try_v6_plain_ep(122) else {
    return Ok(());
  };
  let Some(ep_v6_b) = try_v6_plain_ep(123) else {
    return Ok(());
  };

  let store = MemObjStore::new();
  let srv_v4 = spawn_server(plain_ep(v4_loopback(), 124)?, store.clone())?;
  let srv_v6_a = spawn_server(ep_v6_a, store.clone())?;
  let srv_v6_b = spawn_server(ep_v6_b, store)?;

  // Initialize purely with IPv4 (no `with_alt_endpoint` / `with_endpoints_dual`).
  let cli_v4 = Rc::new(plain_ep(v4_loopback(), 125)?);
  let v4_only = NodeEndpointSet::single(bulk_endpoint(srv_v4.addr, 0, 200)?)?;
  let peer_conn = Rc::new(ObjPeerConn::with_endpoints(Rc::clone(&cli_v4), &v4_only)?);
  let client: PeerObjClient<PlatDriver> =
    PeerObjClient::remote_pool_reconnect(Rc::clone(&peer_conn), LIMIT);

  let k1 = ObjKey::parse("g12/v4-init/unary-0").map_err(|err| err.to_string())?;
  client.put(&k1, b"v4-init-ok", PutCond::if_absent()).await?;
  assert_eq!(client.get(&k1).await?.data, b"v4-init-ok");
  assert_eq!(peer_conn.bulk_path_count(), 1);
  let v4_id = peer_conn.bulk_slot_views()[0].id;
  assert!(peer_conn.bulk_slot_views()[0].meta.addr.is_ipv4());

  // Hot-add first IPv6 BULK endpoint; primary IPv4 slot stays live while IPv6 lazily binds.
  let v4_plus_v6_a = NodeEndpointSet::new([
    bulk_endpoint(srv_v4.addr, 0, 200)?,
    bulk_endpoint(srv_v6_a.addr, 1, 200)?,
  ])?;
  peer_conn.set_endpoints(&v4_plus_v6_a)?;
  assert!(!peer_conn.needs_reconnect());
  assert_eq!(peer_conn.bulk_path_count(), 1);
  assert_eq!(peer_conn.bulk_slot_views()[0].id, v4_id);

  run_stream_roundtrip(&client, "g12/v4-init/stream-0", &[0x4b_u8; 2048]).await?;
  assert_eq!(peer_conn.bulk_path_count(), 2);
  let views_2 = peer_conn.bulk_slot_views();
  assert!(
    views_2
      .iter()
      .any(|v| v.meta.addr == srv_v4.addr && v.id == v4_id)
  );
  let v6_a_id = views_2
    .iter()
    .find(|v| v.meta.addr == srv_v6_a.addr)
    .map(|v| v.id)
    .ok_or("missing lazily dialed IPv6 slot A")?;

  // Hot-add second IPv6 BULK endpoint; reuses the lazily bound IPv6 alternate endpoint.
  let v4_plus_v6_ab = NodeEndpointSet::new([
    bulk_endpoint(srv_v4.addr, 0, 200)?,
    bulk_endpoint(srv_v6_a.addr, 1, 200)?,
    bulk_endpoint(srv_v6_b.addr, 2, 200)?,
  ])?;
  peer_conn.set_endpoints(&v4_plus_v6_ab)?;
  assert!(!peer_conn.needs_reconnect());
  run_stream_roundtrip(&client, "g12/v4-init/stream-1", &[0x7d_u8; 1024]).await?;
  assert_eq!(peer_conn.bulk_path_count(), 3);
  let views_3 = peer_conn.bulk_slot_views();
  assert!(
    views_3
      .iter()
      .any(|v| v.meta.addr == srv_v4.addr && v.id == v4_id)
  );
  assert!(
    views_3
      .iter()
      .any(|v| v.meta.addr == srv_v6_a.addr && v.id == v6_a_id)
  );
  assert!(views_3.iter().any(|v| v.meta.addr == srv_v6_b.addr));

  Ok(())
}

#[hio::test]
async fn ipv6_init_obj_peer_conn_hot_adds_ipv4() -> Result<(), Box<dyn Error>> {
  let Some(srv_v6_ep) = try_v6_plain_ep(126) else {
    return Ok(());
  };
  let Some(cli_v6_raw) = try_v6_plain_ep(127) else {
    return Ok(());
  };

  // Directly verify reverse `PlainDualDialer` (IPv6 primary -> lazy IPv4 alternate reuse).
  let cli_v6 = Rc::new(cli_v6_raw);
  let alt_slot = Rc::new(RefCell::new(None));
  let dialer = PlainDualDialer::new(Rc::clone(&cli_v6), Rc::clone(&alt_slot));
  let v6_probe = SocketAddr::new(IpAddr::V6(Ipv6Addr::LOCALHOST), 42_001);
  assert!(Rc::ptr_eq(&dialer.endpoint_for(v6_probe)?, &cli_v6));
  let v4_probe_1 = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 42_002);
  let v4_probe_2 = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 42_003);
  let alt_v4_1 = dialer.endpoint_for(v4_probe_1)?;
  assert!(!Rc::ptr_eq(&alt_v4_1, &cli_v6));
  assert!(alt_v4_1.local_addr()?.is_ipv4());
  assert!(!alt_v4_1.cfg().accept_enabled);
  let alt_v4_2 = dialer.endpoint_for(v4_probe_2)?;
  assert!(Rc::ptr_eq(&alt_v4_2, &alt_v4_1));

  let store = MemObjStore::new();
  let srv_v6 = spawn_server(srv_v6_ep, store.clone())?;
  let srv_v4 = spawn_server(plain_ep(v4_loopback(), 128)?, store)?;

  // Initialize `ObjPeerConn` purely with IPv6 and hot-add IPv4.
  let v6_only = NodeEndpointSet::single(bulk_endpoint(srv_v6.addr, 0, 200)?)?;
  let peer_conn = Rc::new(ObjPeerConn::with_endpoints(Rc::clone(&cli_v6), &v6_only)?);
  let client: PeerObjClient<PlatDriver> =
    PeerObjClient::remote_pool_reconnect(Rc::clone(&peer_conn), LIMIT);

  let k1 = ObjKey::parse("g12/v6-init/unary-0").map_err(|err| err.to_string())?;
  client.put(&k1, b"v6-init-ok", PutCond::if_absent()).await?;
  assert_eq!(client.get(&k1).await?.data, b"v6-init-ok");
  assert_eq!(peer_conn.bulk_path_count(), 1);
  let v6_id = peer_conn.bulk_slot_views()[0].id;
  assert!(peer_conn.bulk_slot_views()[0].meta.addr.is_ipv6());

  let v6_plus_v4 = NodeEndpointSet::new([
    bulk_endpoint(srv_v6.addr, 0, 200)?,
    bulk_endpoint(srv_v4.addr, 1, 200)?,
  ])?;
  peer_conn.set_endpoints(&v6_plus_v4)?;
  assert!(!peer_conn.needs_reconnect());
  assert_eq!(peer_conn.bulk_path_count(), 1);
  assert_eq!(peer_conn.bulk_slot_views()[0].id, v6_id);

  run_stream_roundtrip(&client, "g12/v6-init/stream-0", &[0x6e_u8; 2048]).await?;
  assert_eq!(peer_conn.bulk_path_count(), 2);
  let views = peer_conn.bulk_slot_views();
  assert!(
    views
      .iter()
      .any(|v| v.meta.addr == srv_v6.addr && v.id == v6_id)
  );
  assert!(views.iter().any(|v| v.meta.addr == srv_v4.addr));

  Ok(())
}
