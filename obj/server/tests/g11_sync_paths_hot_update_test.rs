//! Regression tests for `ObjPeerConn::set_path_metas` in-place `sync_paths` hot updates.

use core::{cell::Cell, future::Future, pin::Pin, time::Duration};
use std::{
  cell::RefCell,
  error::Error,
  net::{IpAddr, Ipv4Addr, SocketAddr, UdpSocket},
  rc::Rc,
};

use anydb_mock_obj::MemObjStore;
use anydb_obj_server::{
  M_DESCRIBE_DRIVES, ObjPeerConn, ObjRpcHandler, ObjRpcServer, PeerDialer, PeerObjClient,
  PoolSlotHandle, RemoteOnly, SVC_OBJ,
};
use anydb_spi_obj::{ObjErr, ObjKey, ObjResult, ObjStore, PutCond};
use hio::{JoinHandle, PlatDriver, current_net_core, spawn_local};
use hio_quic_plain::{
  DcidRoute, PathTelemetry, PlainCfg, PlainConn, PlainEndpoint, PlainMode, PlainStream,
};
use hio_rpc::{
  CallCtx, NetClass, PathId, PathMeta, PathState, PlaneMask, RpcConn, RpcErr, RpcFrame, RpcHandler,
  RpcResult, RpcServer,
};

const LIMIT: Duration = Duration::from_secs(2);
const VOL_A: [u8; 16] = [0x11; 16];

fn loopback() -> SocketAddr {
  SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0)
}

fn plain_ep(route: u8) -> Result<PlainEndpoint<PlatDriver>, Box<dyn Error>> {
  Ok(PlainEndpoint::bind(
    current_net_core(),
    loopback(),
    PlainCfg::new(DcidRoute::new(0, route)).with_mode(PlainMode::Crc32c),
  )?)
}

fn bulk_meta(addr: SocketAddr, nic_group: u8, weight: u16) -> PathMeta {
  PathMeta::new(addr)
    .with_planes(PlaneMask::BULK)
    .with_nic_group(nic_group)
    .with_weight(weight)
}

#[derive(Clone)]
struct ToggleConn {
  inner: PlainConn<PlatDriver>,
  fail_open: Rc<Cell<bool>>,
}

impl RpcConn for ToggleConn {
  type Stream = PlainStream<PlatDriver>;

  fn open_bidi(&self) -> RpcResult<Self::Stream> {
    if self.fail_open.get() {
      return Err(RpcErr::Transport("injected path fault".into()));
    }
    RpcConn::open_bidi(&self.inner)
  }

  fn is_peer_draining(&self) -> bool {
    RpcConn::is_peer_draining(&self.inner)
  }

  fn is_closed(&self) -> bool {
    RpcConn::is_closed(&self.inner)
  }

  fn peer_addr(&self) -> SocketAddr {
    RpcConn::peer_addr(&self.inner)
  }

  fn telemetry(&self) -> PathTelemetry {
    RpcConn::telemetry(&self.inner)
  }
}

struct CountingDialer {
  endpoint: Rc<PlainEndpoint<PlatDriver>>,
  dialed: Rc<RefCell<Vec<SocketAddr>>>,
}

impl CountingDialer {
  fn new(endpoint: Rc<PlainEndpoint<PlatDriver>>) -> Self {
    Self {
      endpoint,
      dialed: Rc::new(RefCell::new(Vec::new())),
    }
  }
}

impl PeerDialer<ToggleConn> for CountingDialer {
  fn dial(
    &self,
    addr: SocketAddr,
    _net_class: NetClass,
  ) -> Pin<Box<dyn Future<Output = ObjResult<ToggleConn>> + '_>> {
    let endpoint = Rc::clone(&self.endpoint);
    let dialed = Rc::clone(&self.dialed);
    Box::pin(async move {
      dialed.borrow_mut().push(addr);
      let inner = endpoint
        .connect(addr)
        .await
        .map_err(|err| ObjErr::Backend(format!("dial {addr} failed: {err}").into()))?;
      Ok(ToggleConn {
        inner,
        fail_open: Rc::new(Cell::new(false)),
      })
    })
  }
}

struct ServerGuard {
  addr: SocketAddr,
  task: JoinHandle<()>,
}

impl Drop for ServerGuard {
  fn drop(&mut self) {
    self.task.cancel();
  }
}

fn spawn_obj_server(route: u8, backing: MemObjStore) -> Result<ServerGuard, Box<dyn Error>> {
  let ep = plain_ep(route)?;
  let addr = ep.local_addr()?;
  let srv = ObjRpcServer::new(ep, backing);
  let task = spawn_local(async move {
    let _ = srv.serve().await;
  });
  Ok(ServerGuard { addr, task })
}

#[derive(Clone)]
struct DescribeCounterHandler {
  inner: ObjRpcHandler<MemObjStore>,
  describe_cnt: Rc<Cell<usize>>,
}

impl RpcHandler<PlatDriver> for DescribeCounterHandler {
  async fn handle(
    &self,
    ctx: CallCtx,
    first: RpcFrame,
    stream: PlainStream<PlatDriver>,
  ) -> RpcResult<()> {
    if (first.service_id, first.method_id) == (SVC_OBJ, M_DESCRIBE_DRIVES) {
      self.describe_cnt.set(self.describe_cnt.get() + 1);
    }
    self.inner.handle(ctx, first, stream).await
  }
}

fn spawn_counted_vol_server(
  route: u8,
  backing: MemObjStore,
  describe_cnt: Rc<Cell<usize>>,
) -> Result<ServerGuard, Box<dyn Error>> {
  let ep = plain_ep(route)?;
  let addr = ep.local_addr()?;
  let inner =
    ObjRpcHandler::new_multi_with_pool_handle(vec![(backing, VOL_A)], PoolSlotHandle::new())?;
  let srv = RpcServer::new(ep);
  let handler = DescribeCounterHandler {
    inner,
    describe_cnt,
  };
  let task = spawn_local(async move {
    let _ = srv.serve(handler).await;
  });
  Ok(ServerGuard { addr, task })
}

fn slot_id(peer_conn: &ObjPeerConn<PlatDriver, ToggleConn>, addr: SocketAddr) -> Option<PathId> {
  peer_conn
    .bulk_slot_views()
    .into_iter()
    .find(|view| view.meta.addr == addr)
    .map(|view| view.id)
}

#[hio::test]
async fn weight_update_and_scale_in_preserve_healthy_slots_without_redial()
-> Result<(), Box<dyn Error>> {
  let backing = MemObjStore::new();
  let srv_a = spawn_obj_server(90, backing.clone())?;
  let srv_b = spawn_obj_server(91, backing)?;
  let cli_ep = Rc::new(PlainEndpoint::bind(
    current_net_core(),
    loopback(),
    PlainCfg::new(DcidRoute::new(0, 92))
      .with_mode(PlainMode::Crc32c)
      .with_handshake_timeout(Duration::from_millis(120)),
  )?);
  let conn_a = ToggleConn {
    inner: cli_ep.connect(srv_a.addr).await?,
    fail_open: Rc::new(Cell::new(false)),
  };
  let conn_b = ToggleConn {
    inner: cli_ep.connect(srv_b.addr).await?,
    fail_open: Rc::new(Cell::new(false)),
  };
  let dialer = Rc::new(CountingDialer::new(cli_ep));
  let dialed = Rc::clone(&dialer.dialed);
  let meta_a = bulk_meta(srv_a.addr, 0, 200);
  let meta_b = bulk_meta(srv_b.addr, 1, 100);
  let peer_conn = Rc::new(ObjPeerConn::with_dialer_bulk_conns(
    dialer,
    vec![(meta_a, conn_a), (meta_b, conn_b)],
  )?);
  let client: PeerObjClient<PlatDriver, RemoteOnly, ToggleConn> =
    PeerObjClient::remote_conn_pool_reconnect(Rc::clone(&peer_conn), LIMIT);

  let id_a = slot_id(&peer_conn, srv_a.addr).ok_or("missing slot A")?;
  let id_b = slot_id(&peer_conn, srv_b.addr).ok_or("missing slot B")?;
  let key = ObjKey::parse("g11/sync/weight-scale-in")?;
  client.put(&key, b"alive", PutCond::if_absent()).await?;

  // Weight-only change keeps both PathIds and updates weights in place with zero dials.
  peer_conn.set_path_metas(vec![bulk_meta(srv_a.addr, 0, 500), meta_b])?;
  assert!(!peer_conn.needs_reconnect());
  assert_eq!(peer_conn.bulk_path_count(), 2);
  assert_eq!(slot_id(&peer_conn, srv_a.addr), Some(id_a));
  assert_eq!(slot_id(&peer_conn, srv_b.addr), Some(id_b));
  let views = peer_conn.bulk_slot_views();
  assert!(
    views
      .iter()
      .any(|view| view.meta.addr == srv_a.addr && view.meta.weight == 500)
  );
  assert_eq!(client.get(&key).await?.data, b"alive");
  assert!(dialed.borrow().is_empty());

  // Scale-in drops slot B immediately and keeps slot A alive with zero dials.
  peer_conn.set_path_metas(vec![bulk_meta(srv_a.addr, 0, 500)])?;
  assert!(!peer_conn.needs_reconnect());
  assert_eq!(peer_conn.bulk_path_count(), 1);
  assert_eq!(slot_id(&peer_conn, srv_a.addr), Some(id_a));
  assert_eq!(slot_id(&peer_conn, srv_b.addr), None);
  assert_eq!(client.get(&key).await?.data, b"alive");
  assert!(dialed.borrow().is_empty());
  Ok(())
}

#[hio::test]
async fn scale_out_nic_change_dead_path_and_disjoint_switch() -> Result<(), Box<dyn Error>> {
  let backing = MemObjStore::new();
  let srv_a = spawn_obj_server(93, backing.clone())?;
  let srv_b = spawn_obj_server(94, backing.clone())?;
  let srv_c = spawn_obj_server(95, backing)?;
  let dead_sock = UdpSocket::bind(loopback())?;
  let dead_addr = dead_sock.local_addr()?;

  let cli_ep = Rc::new(PlainEndpoint::bind(
    current_net_core(),
    loopback(),
    PlainCfg::new(DcidRoute::new(0, 96))
      .with_mode(PlainMode::Crc32c)
      .with_handshake_timeout(Duration::from_millis(80)),
  )?);
  let conn_a = ToggleConn {
    inner: cli_ep.connect(srv_a.addr).await?,
    fail_open: Rc::new(Cell::new(false)),
  };
  let dialer = Rc::new(CountingDialer::new(cli_ep));
  let dialed = Rc::clone(&dialer.dialed);
  let peer_conn = Rc::new(ObjPeerConn::with_dialer_bulk_conns(
    dialer,
    vec![(bulk_meta(srv_a.addr, 0, 200), conn_a)],
  )?);
  let client: PeerObjClient<PlatDriver, RemoteOnly, ToggleConn> =
    PeerObjClient::remote_conn_pool_reconnect(Rc::clone(&peer_conn), LIMIT);
  let id_a = slot_id(&peer_conn, srv_a.addr).ok_or("missing slot A")?;
  let key = ObjKey::parse("g11/sync/scale-out")?;
  client.put(&key, b"v1", PutCond::if_absent()).await?;

  // Scale-out keeps slot A live immediately, then dials only B on the next RPC.
  peer_conn.set_path_metas(vec![
    bulk_meta(srv_a.addr, 0, 200),
    bulk_meta(srv_b.addr, 1, 200),
  ])?;
  assert!(!peer_conn.needs_reconnect());
  assert_eq!(peer_conn.bulk_path_count(), 1);
  assert_eq!(slot_id(&peer_conn, srv_a.addr), Some(id_a));
  assert!(dialed.borrow().is_empty());

  assert_eq!(client.get(&key).await?.data, b"v1");
  assert_eq!(peer_conn.bulk_path_count(), 2);
  assert_eq!(slot_id(&peer_conn, srv_a.addr), Some(id_a));
  let id_b = slot_id(&peer_conn, srv_b.addr).ok_or("missing slot B")?;
  assert_eq!(*dialed.borrow(), vec![srv_b.addr]);

  // Changing A's nic_group replaces only A while keeping healthy B intact.
  dialed.borrow_mut().clear();
  peer_conn.set_path_metas(vec![
    bulk_meta(srv_a.addr, 2, 200),
    bulk_meta(srv_b.addr, 1, 200),
  ])?;
  assert!(!peer_conn.needs_reconnect());
  assert_eq!(peer_conn.bulk_path_count(), 1);
  assert_eq!(slot_id(&peer_conn, srv_b.addr), Some(id_b));

  assert_eq!(client.get(&key).await?.data, b"v1");
  assert_eq!(peer_conn.bulk_path_count(), 2);
  assert_eq!(slot_id(&peer_conn, srv_b.addr), Some(id_b));
  let id_a_new = slot_id(&peer_conn, srv_a.addr).ok_or("missing replaced slot A")?;
  assert_ne!(id_a_new, id_a);
  assert_eq!(*dialed.borrow(), vec![srv_a.addr]);

  // Unreachable added path is attempted once and does not loop on follow-up RPCs.
  dialed.borrow_mut().clear();
  peer_conn.set_path_metas(vec![
    bulk_meta(srv_a.addr, 2, 200),
    bulk_meta(srv_b.addr, 1, 200),
    bulk_meta(dead_addr, 3, 100),
  ])?;
  assert!(!peer_conn.needs_reconnect());
  assert_eq!(client.get(&key).await?.data, b"v1");
  assert_eq!(client.get(&key).await?.data, b"v1");
  assert_eq!(*dialed.borrow(), vec![dead_addr]);
  assert_eq!(slot_id(&peer_conn, srv_a.addr), Some(id_a_new));
  assert_eq!(slot_id(&peer_conn, srv_b.addr), Some(id_b));

  // Disjoint replacement clears cached state and reconnects onto C.
  dialed.borrow_mut().clear();
  peer_conn.set_path_metas(vec![bulk_meta(srv_c.addr, 0, 100)])?;
  assert!(peer_conn.needs_reconnect());
  assert_eq!(peer_conn.bulk_path_count(), 0);
  assert_eq!(client.get(&key).await?.data, b"v1");
  assert_eq!(peer_conn.bulk_path_count(), 1);
  assert_eq!(*dialed.borrow(), vec![srv_c.addr]);
  Ok(())
}

#[hio::test]
async fn circuit_open_slot_is_dropped_while_healthy_sibling_stays_live()
-> Result<(), Box<dyn Error>> {
  let backing = MemObjStore::new();
  let srv_a = spawn_obj_server(97, backing.clone())?;
  let srv_b = spawn_obj_server(98, backing)?;
  let cli_ep = Rc::new(plain_ep(99)?);
  let fail_a = Rc::new(Cell::new(false));
  let conn_a = ToggleConn {
    inner: cli_ep.connect(srv_a.addr).await?,
    fail_open: Rc::clone(&fail_a),
  };
  let conn_b = ToggleConn {
    inner: cli_ep.connect(srv_b.addr).await?,
    fail_open: Rc::new(Cell::new(false)),
  };
  let dialer = Rc::new(CountingDialer::new(cli_ep));
  let dialed = Rc::clone(&dialer.dialed);
  let peer_conn = Rc::new(ObjPeerConn::with_dialer_bulk_conns(
    dialer,
    vec![
      (bulk_meta(srv_a.addr, 0, u16::MAX), conn_a),
      (bulk_meta(srv_b.addr, 1, 1), conn_b),
    ],
  )?);
  let client: PeerObjClient<PlatDriver, RemoteOnly, ToggleConn> =
    PeerObjClient::remote_conn_pool_reconnect(Rc::clone(&peer_conn), LIMIT);
  let id_a = slot_id(&peer_conn, srv_a.addr).ok_or("missing slot A")?;
  let id_b = slot_id(&peer_conn, srv_b.addr).ok_or("missing slot B")?;

  let key = ObjKey::parse("g11/sync/circuit-open")?;
  client.put(&key, b"warm", PutCond::if_absent()).await?;
  // Warm slot B while healthy; otherwise the first read cold-probes B and `get`
  // (SchedMode::Hedged -> LowestRtt) ignores weight and can stay pinned on B.
  assert_eq!(client.get(&key).await?.data, b"warm");
  fail_a.set(true);
  let mut tripped = false;
  for _ in 0..8_u32 {
    // Use `put` (SchedMode::BandwidthWeighted) so weight = u16::MAX routes onto slot A
    // and trips its circuit breaker, while failing over onto healthy slot B.
    client.put(&key, b"warm", PutCond::overwrite()).await?;
    tripped = peer_conn
      .bulk_slot_views()
      .into_iter()
      .any(|view| view.meta.addr == srv_a.addr && view.state == PathState::CircuitOpen);
    if tripped {
      break;
    }
  }
  assert!(
    tripped,
    "slot A must trip to CircuitOpen after injected open_bidi fault"
  );

  // Overlapping update drops CircuitOpen slot A while preserving healthy slot B.
  peer_conn.set_path_metas(vec![
    bulk_meta(srv_a.addr, 0, 100),
    bulk_meta(srv_b.addr, 1, 100),
  ])?;
  assert!(!peer_conn.needs_reconnect());
  assert_eq!(peer_conn.bulk_path_count(), 1);
  assert_eq!(slot_id(&peer_conn, srv_b.addr), Some(id_b));

  assert_eq!(client.get(&key).await?.data, b"warm");
  assert_eq!(peer_conn.bulk_path_count(), 2);
  assert_eq!(slot_id(&peer_conn, srv_b.addr), Some(id_b));
  let id_a_new = slot_id(&peer_conn, srv_a.addr).ok_or("missing redialed slot A")?;
  assert_ne!(id_a_new, id_a);
  assert_eq!(*dialed.borrow(), vec![srv_a.addr]);
  Ok(())
}

#[hio::test]
async fn volume_binding_keeps_drive_table_across_overlapping_scale_out()
-> Result<(), Box<dyn Error>> {
  let backing = MemObjStore::new();
  let describe_cnt = Rc::new(Cell::new(0));
  let srv_a = spawn_counted_vol_server(100, backing.clone(), Rc::clone(&describe_cnt))?;
  let srv_b = spawn_counted_vol_server(101, backing, Rc::clone(&describe_cnt))?;
  let cli_ep = Rc::new(plain_ep(102)?);
  let dialer = Rc::new(CountingDialer::new(cli_ep));
  let dialed = Rc::clone(&dialer.dialed);
  let peer_conn = Rc::new(ObjPeerConn::with_dialer_paths(
    dialer,
    vec![bulk_meta(srv_a.addr, 0, 200)],
  )?);
  let client: PeerObjClient<PlatDriver, RemoteOnly, ToggleConn> =
    PeerObjClient::remote_conn_reconnect(Rc::clone(&peer_conn), VOL_A, LIMIT);

  let key = ObjKey::parse("g11/sync/volume")?;
  client.put(&key, b"bound", PutCond::if_absent()).await?;
  assert_eq!(describe_cnt.get(), 1);
  let id_a = slot_id(&peer_conn, srv_a.addr).ok_or("missing slot A")?;
  dialed.borrow_mut().clear();

  // Overlapping scale-out preserves drive bindings and skips re-running M_DESCRIBE_DRIVES.
  peer_conn.set_path_metas(vec![
    bulk_meta(srv_a.addr, 0, 200),
    bulk_meta(srv_b.addr, 1, 100),
  ])?;
  assert!(!peer_conn.needs_reconnect());
  assert_eq!(client.get(&key).await?.data, b"bound");
  assert_eq!(describe_cnt.get(), 1);
  assert_eq!(peer_conn.bulk_path_count(), 2);
  assert_eq!(slot_id(&peer_conn, srv_a.addr), Some(id_a));
  assert_eq!(*dialed.borrow(), vec![srv_b.addr]);
  Ok(())
}
