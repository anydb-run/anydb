//! Dual-stack IPv4/IPv6 `ObjRpcServer` / `ObjPeerConn`, multi-NIC `BandwidthWeighted`
//! aggregation, explicit endpoint bulk paths, and sub-200ms blackhole failover tests.

use core::{cell::Cell, time::Duration};
use std::{
  cell::RefCell,
  error::Error,
  future::Future,
  net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr},
  rc::Rc,
  time::Instant,
};

use anydb_mock_obj::MemObjStore;
use anydb_obj_server::{ObjPeerConn, ObjRpcServer, PeerObjClient};
use anydb_spi_obj::{
  DeleteCond, ListPage, ListPageReq, ObjData, ObjKey, ObjMeta, ObjResult, ObjStore, ObjStreamStore,
  PutCond, RangeSpec, StreamGetReq, StreamPutInit, UnsupportedPinned,
};
use anydb_spi_type::{
  Epoch, NetClass as SpiNetClass, NodeEndpoint, NodeEndpointSet, PlaneMask as SpiPlaneMask,
};
use hio::{
  JoinHandle, PlatDriver, current_net_core, spawn_local,
  time::{sleep, timeout},
  udp::UdpSock,
};
use hio_quic_plain::{DcidRoute, PlainCfg, PlainEndpoint, PlainEndpointSet, PlainMode};
use hio_rpc::{NetClass, PathState, PlaneMask};

const LIMIT: Duration = Duration::from_secs(2);
const BLACKHOLE_TIMEOUT: Duration = Duration::from_millis(150);
const FAILOVER_SLA: Duration = Duration::from_millis(200);

fn v4_loopback() -> SocketAddr {
  SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0)
}

fn v6_loopback() -> SocketAddr {
  SocketAddr::new(IpAddr::V6(Ipv6Addr::LOCALHOST), 0)
}

fn plain_ep(addr: SocketAddr, route: u8) -> Result<PlainEndpoint<PlatDriver>, Box<dyn Error>> {
  Ok(PlainEndpoint::bind(
    current_net_core(),
    addr,
    PlainCfg::new(DcidRoute::new(0, route)).with_mode(PlainMode::Crc32c),
  )?)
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

#[derive(Clone)]
struct CountingObjStore {
  inner: MemObjStore,
  put_cnt: Rc<Cell<usize>>,
  get_cnt: Rc<Cell<usize>>,
}

impl CountingObjStore {
  fn new(inner: MemObjStore) -> Self {
    Self {
      inner,
      put_cnt: Rc::new(Cell::new(0)),
      get_cnt: Rc::new(Cell::new(0)),
    }
  }
}

impl ObjStore for CountingObjStore {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    self.put_cnt.set(self.put_cnt.get() + 1);
    self.inner.put(key, data, cond).await
  }

  async fn get(&self, key: &ObjKey) -> ObjResult<ObjData> {
    self.get_cnt.set(self.get_cnt.get() + 1);
    self.inner.get(key).await
  }

  async fn range_read(&self, key: &ObjKey, range: RangeSpec) -> ObjResult<Vec<u8>> {
    self.inner.range_read(key, range).await
  }

  async fn head(&self, key: &ObjKey) -> ObjResult<ObjMeta> {
    self.inner.head(key).await
  }

  async fn delete(&self, key: &ObjKey, cond: DeleteCond) -> ObjResult<bool> {
    self.inner.delete(key, cond).await
  }

  async fn list_page(&self, req: &ListPageReq) -> ObjResult<ListPage> {
    self.inner.list_page(req).await
  }

  async fn fence_epoch(&self, scope: &str, epoch: Epoch) -> ObjResult<Epoch> {
    self.inner.fence_epoch(scope, epoch).await
  }
}

impl ObjStreamStore for CountingObjStore {
  type PinnedFile = UnsupportedPinned;

  async fn put_stream<F, Fut>(&self, init: StreamPutInit, next_chunk: F) -> ObjResult<ObjMeta>
  where
    F: FnMut() -> Fut,
    Fut: Future<Output = ObjResult<Option<Vec<u8>>>>,
  {
    self.put_cnt.set(self.put_cnt.get() + 1);
    self.inner.put_stream(init, next_chunk).await
  }

  async fn get_stream<F, Fut>(&self, req: StreamGetReq, on_chunk: F) -> ObjResult<u64>
  where
    F: FnMut(Vec<u8>) -> Fut,
    Fut: Future<Output = ObjResult<()>>,
  {
    self.get_cnt.set(self.get_cnt.get() + 1);
    self.inner.get_stream(req, on_chunk).await
  }
}

struct UdpBlackholeProxy {
  front_addr: SocketAddr,
  active: Rc<Cell<bool>>,
  tasks: Vec<JoinHandle<()>>,
}

impl Drop for UdpBlackholeProxy {
  fn drop(&mut self) {
    for task in self.tasks.drain(..) {
      task.abort();
    }
  }
}

fn spawn_blackhole_proxy(
  target: SocketAddr,
  delay: Duration,
) -> Result<UdpBlackholeProxy, Box<dyn Error>> {
  let front = Rc::new(UdpSock::bind(current_net_core(), v4_loopback())?);
  let front_addr = front.local_addr()?;
  let back = Rc::new(UdpSock::bind(current_net_core(), v4_loopback())?);
  let active = Rc::new(Cell::new(true));
  let client_addr = Rc::new(Cell::new(None::<SocketAddr>));

  let f1 = Rc::clone(&front);
  let b1 = Rc::clone(&back);
  let act1 = Rc::clone(&active);
  let ca1 = Rc::clone(&client_addr);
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

  let f2 = Rc::clone(&front);
  let b2 = Rc::clone(&back);
  let act2 = Rc::clone(&active);
  let ca2 = Rc::clone(&client_addr);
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

  Ok(UdpBlackholeProxy {
    front_addr,
    active,
    tasks: vec![t1, t2],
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
async fn dual_stack_obj_server_and_peer_conn_dial_and_reconnect() -> Result<(), Box<dyn Error>> {
  let srv_set = PlainEndpointSet::bind_all(
    current_net_core(),
    &[v4_loopback(), v6_loopback()],
    PlainCfg::new(DcidRoute::new(0, 70)).with_mode(PlainMode::Crc32c),
  )?;
  let srv = Rc::new(ObjRpcServer::new_set(srv_set, MemObjStore::new())?);
  let addrs = srv.local_addr_li().to_vec();
  assert_eq!(addrs.len(), 2);
  assert!(addrs[0].is_ipv4());
  assert!(addrs[1].is_ipv6());

  let srv_run = Rc::clone(&srv);
  let _srv_task = spawn_local(async move {
    let _ = srv_run.serve().await;
  });

  let set = NodeEndpointSet::new([
    bulk_endpoint(addrs[0], 0, 200)?,
    bulk_endpoint(addrs[1], 1, 100)?,
  ])?;

  let cli_v4 = Rc::new(plain_ep(v4_loopback(), 71)?);
  let cli_v6 = Rc::new(plain_ep(v6_loopback(), 72)?);
  let peer_conn = Rc::new(ObjPeerConn::with_endpoints_dual(
    cli_v4,
    Some(cli_v6),
    &set,
  )?);
  let client: PeerObjClient<PlatDriver> =
    PeerObjClient::remote_pool_reconnect(Rc::clone(&peer_conn), LIMIT);

  let k1 = ObjKey::parse("g11/dual/unary-0").map_err(|err| err.to_string())?;
  client
    .put(&k1, b"dual-stack-ok", PutCond::if_absent())
    .await?;
  assert_eq!(client.get(&k1).await?.data, b"dual-stack-ok");
  assert_eq!(peer_conn.bulk_path_count(), 2);

  let views = peer_conn.bulk_slot_views();
  assert_eq!(views.len(), 2);
  assert!(views.iter().any(|view| view.meta.addr.is_ipv4()));
  assert!(views.iter().any(|view| view.meta.addr.is_ipv6()));

  run_stream_roundtrip(&client, "g11/dual/stream-0", &[0x5c_u8; 2048]).await?;

  // Update to IPv6-only BULK set and verify the healthy v6 slot is preserved in place.
  let v6_id = views
    .iter()
    .find(|view| view.meta.addr == addrs[1])
    .map(|view| view.id)
    .ok_or("missing initial IPv6 bulk slot")?;
  let v6_only = NodeEndpointSet::single(bulk_endpoint(addrs[1], 1, 100)?)?;
  peer_conn.set_endpoints(&v6_only)?;
  assert!(!peer_conn.needs_reconnect());
  assert_eq!(peer_conn.bulk_path_count(), 1);
  assert_eq!(peer_conn.bulk_slot_views()[0].id, v6_id);
  assert!(peer_conn.bulk_slot_views()[0].meta.addr.is_ipv6());
  assert_eq!(client.get(&k1).await?.data, b"dual-stack-ok");

  // Restore dual-stack: keep the healthy v6 slot live and dial v4 on the next RPC.
  peer_conn.set_endpoints(&set)?;
  assert!(!peer_conn.needs_reconnect());
  assert_eq!(peer_conn.bulk_path_count(), 1);
  assert_eq!(peer_conn.bulk_slot_views()[0].id, v6_id);
  run_stream_roundtrip(&client, "g11/dual/stream-1", &[0x3a_u8; 1024]).await?;
  assert_eq!(peer_conn.bulk_path_count(), 2);
  assert!(
    peer_conn
      .bulk_slot_views()
      .iter()
      .any(|view| view.meta.addr == addrs[1] && view.id == v6_id)
  );

  srv.begin_drain();
  Ok(())
}

#[hio::test]
async fn multi_nic_bandwidth_weighted_aggregates_across_bulk_paths() -> Result<(), Box<dyn Error>> {
  let shared = MemObjStore::new();
  let store_a = CountingObjStore::new(shared.clone());
  let store_b = CountingObjStore::new(shared);
  let put_a = Rc::clone(&store_a.put_cnt);
  let put_b = Rc::clone(&store_b.put_cnt);

  let ep_a = plain_ep(v4_loopback(), 73)?;
  let addr_a = ep_a.local_addr()?;
  let srv_a = Rc::new(ObjRpcServer::new(ep_a, store_a));
  let srv_a_run = Rc::clone(&srv_a);
  let _task_a = spawn_local(async move {
    let _ = srv_a_run.serve().await;
  });

  let ep_b = plain_ep(v4_loopback(), 74)?;
  let addr_b = ep_b.local_addr()?;
  let srv_b = Rc::new(ObjRpcServer::new(ep_b, store_b));
  let srv_b_run = Rc::clone(&srv_b);
  let _task_b = spawn_local(async move {
    let _ = srv_b_run.serve().await;
  });

  let set = NodeEndpointSet::new([
    bulk_endpoint(addr_a, 0, 200)?,
    bulk_endpoint(addr_b, 1, 200)?,
  ])?;
  let cli_ep = Rc::new(plain_ep(v4_loopback(), 75)?);
  let peer_conn = Rc::new(ObjPeerConn::with_endpoints(cli_ep, &set)?);
  let client: PeerObjClient<PlatDriver> =
    PeerObjClient::remote_pool_reconnect(Rc::clone(&peer_conn), LIMIT);

  for idx in 0..16_u32 {
    let key = ObjKey::parse(&format!("g11/agg/obj-{idx}")).map_err(|err| err.to_string())?;
    let payload = vec![idx as u8; 8192];
    client.put(&key, &payload, PutCond::if_absent()).await?;
  }

  assert_eq!(peer_conn.bulk_path_count(), 2);
  assert_eq!(put_a.get() + put_b.get(), 16);
  assert!(
    put_a.get() > 0 && put_b.get() > 0,
    "BandwidthWeighted must aggregate traffic across both NIC paths (a={}, b={})",
    put_a.get(),
    put_b.get()
  );

  srv_a.begin_drain();
  srv_b.begin_drain();
  Ok(())
}

#[hio::test]
async fn sub_200ms_blackhole_failover_for_unary_and_streaming() -> Result<(), Box<dyn Error>> {
  let backing = MemObjStore::new();
  let ep_a = plain_ep(v4_loopback(), 76)?;
  let addr_a = ep_a.local_addr()?;
  let srv_a = Rc::new(ObjRpcServer::new(ep_a, backing.clone()));
  let srv_a_run = Rc::clone(&srv_a);
  let _task_a = spawn_local(async move {
    let _ = srv_a_run.serve().await;
  });

  let ep_b = plain_ep(v4_loopback(), 77)?;
  let addr_b = ep_b.local_addr()?;
  let srv_b = Rc::new(ObjRpcServer::new(ep_b, backing));
  let srv_b_run = Rc::clone(&srv_b);
  let _task_b = spawn_local(async move {
    let _ = srv_b_run.serve().await;
  });

  let proxy_a = spawn_blackhole_proxy(addr_a, Duration::ZERO)?;
  let proxy_b = spawn_blackhole_proxy(addr_b, Duration::from_millis(15))?;
  let set = NodeEndpointSet::new([
    bulk_endpoint(proxy_a.front_addr, 0, 500)?,
    bulk_endpoint(proxy_b.front_addr, 1, 100)?,
  ])?;

  let cli_ep = Rc::new(plain_ep(v4_loopback(), 78)?);
  let peer_conn = Rc::new(ObjPeerConn::with_endpoints(cli_ep, &set)?);
  let client: PeerObjClient<PlatDriver> =
    PeerObjClient::remote_pool_reconnect(Rc::clone(&peer_conn), BLACKHOLE_TIMEOUT);

  let cli_ep2 = Rc::new(plain_ep(v4_loopback(), 79)?);
  let peer_conn2 = Rc::new(ObjPeerConn::with_endpoints(cli_ep2, &set)?);
  let client2: PeerObjClient<PlatDriver> =
    PeerObjClient::remote_pool_reconnect(Rc::clone(&peer_conn2), BLACKHOLE_TIMEOUT);

  // Warm both paths on both clients so slot 0 (0ms) beats slot 1 (15ms), then blackhole slot 0.
  let warm_key = ObjKey::parse("g11/blackhole/warm").map_err(|err| err.to_string())?;
  client
    .put(&warm_key, b"warm-ok", PutCond::if_absent())
    .await?;
  assert_eq!(client.get(&warm_key).await?.data, b"warm-ok");
  assert_eq!(peer_conn.bulk_path_count(), 2);

  let warm_key2 = ObjKey::parse("g11/blackhole/warm-2").map_err(|err| err.to_string())?;
  client2
    .put(&warm_key2, b"warm-ok-2", PutCond::if_absent())
    .await?;
  assert_eq!(client2.get(&warm_key2).await?.data, b"warm-ok-2");
  assert_eq!(peer_conn2.bulk_path_count(), 2);

  proxy_a.active.set(false);

  let unary_t0 = Instant::now();
  let unary_key = ObjKey::parse("g11/blackhole/unary").map_err(|err| err.to_string())?;
  client
    .put(&unary_key, b"survived-unary", PutCond::if_absent())
    .await?;
  let unary_dur = unary_t0.elapsed();
  assert!(
    unary_dur < FAILOVER_SLA,
    "unary blackhole failover took {unary_dur:?}, expected < 200ms"
  );
  assert_eq!(client.get(&unary_key).await?.data, b"survived-unary");

  let stream_t0 = Instant::now();
  run_stream_roundtrip(&client2, "g11/blackhole/stream", &[0x99_u8; 1024]).await?;
  let stream_dur = stream_t0.elapsed();
  assert!(
    stream_dur < FAILOVER_SLA,
    "stream blackhole failover took {stream_dur:?}, expected < 200ms"
  );
  let views2 = peer_conn2.bulk_slot_views();
  assert!(
    views2
      .iter()
      .any(|view| view.meta.addr == proxy_a.front_addr && view.state == PathState::CircuitOpen),
    "blackholed path must remain CircuitOpen across stream roundtrip failover"
  );
  assert!(
    views2
      .iter()
      .any(|view| view.meta.addr == proxy_b.front_addr && view.state != PathState::CircuitOpen)
  );

  srv_a.begin_drain();
  srv_b.begin_drain();
  Ok(())
}

#[hio::test]
async fn explicit_bulk_endpoints_build_paths_and_serve_traffic() -> Result<(), Box<dyn Error>> {
  let ep = plain_ep(v4_loopback(), 80)?;
  let addr = ep.local_addr()?;
  let srv = Rc::new(ObjRpcServer::new(ep, MemObjStore::new()));
  let srv_run = Rc::clone(&srv);
  let _srv_task = spawn_local(async move {
    let _ = srv_run.serve().await;
  });

  let public_addr: SocketAddr = "203.0.113.9:19001".parse()?;
  let meta_set = NodeEndpointSet::new([
    bulk_endpoint(addr, 0, 100)?,
    NodeEndpoint::new(public_addr, SpiNetClass::Public, SpiPlaneMask::BULK, 0, 100)
      .map_err(|err| err.to_string())?,
  ])?;
  let metas = ObjPeerConn::<PlatDriver>::path_metas_from_endpoint_set(&meta_set)?;
  assert_eq!(metas.len(), 2);
  assert_eq!(metas[0].addr, addr);
  assert_eq!(metas[0].net_class, NetClass::Private);
  assert_eq!(metas[0].planes, PlaneMask::BULK);
  assert_eq!(metas[1].addr, public_addr);
  assert_eq!(metas[1].net_class, NetClass::Public);
  assert_eq!(metas[1].planes, PlaneMask::BULK);

  let live_set = NodeEndpointSet::single(bulk_endpoint(addr, 0, 100)?)?;
  let cli_ep = Rc::new(plain_ep(v4_loopback(), 81)?);
  let peer_conn = Rc::new(ObjPeerConn::with_endpoints_dual(cli_ep, None, &live_set)?);
  let client: PeerObjClient<PlatDriver> =
    PeerObjClient::remote_pool_reconnect(Rc::clone(&peer_conn), LIMIT);
  let key = ObjKey::parse("g11/endpoints/k0").map_err(|err| err.to_string())?;
  client
    .put(&key, b"endpoints-ok", PutCond::if_absent())
    .await?;
  assert_eq!(client.get(&key).await?.data, b"endpoints-ok");
  assert_eq!(peer_conn.bulk_path_count(), 1);

  srv.begin_drain();
  Ok(())
}
