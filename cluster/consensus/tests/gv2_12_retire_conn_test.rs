//! GV2_12 regression tests: retiring connection overflow closes every evicted
//! connection via `close_conn` and avoids 10ms polling storms when
//! `has_pending_streams` stays true.

#[path = "support/mem_node.rs"]
pub mod mem_node;

use std::{
  cell::{Cell, RefCell},
  collections::VecDeque,
  future::Future,
  net::{IpAddr, Ipv4Addr, SocketAddr},
  pin::{Pin, pin},
  rc::Rc,
  time::{Duration, Instant},
};

use anydb_cluster_consensus::{
  DriverResult, EnvelopeAck, M_ENVELOPE, SVC_WITNESS, WitnessDriver, WitnessNetCfg, WitnessNode,
  WitnessTransport,
};
use anydb_mock_cluster::CrashableMemLog;
use anydb_spi_type::{NetClass as SpiNetClass, NodeEndpoint, NodeEndpointSet, PlaneMask};
use hio::{PlatDriver, time::sleep, yield_now};
use hio_quic_plain::PathTelemetry;
use hio_rpc::{
  MsgKind, NetClass, RpcConn, RpcErr, RpcFrame, RpcResult, RpcStream, ServerMetrics,
  StreamRpcHandler, encode_msg, write_rpc_frame,
};
use hio_sync::Notify;
use mem_node::cluster_cfg;
use memento_hash::NodeId;

struct DummyStream {
  recv: VecDeque<u8>,
}

impl DummyStream {
  fn new() -> Self {
    Self {
      recv: VecDeque::new(),
    }
  }
}

struct FrameSink(Vec<u8>);

impl RpcStream for FrameSink {
  fn id(&self) -> u64 {
    0
  }

  async fn send_pair(&mut self, head: &[u8], body: &[u8], _finish: bool) -> RpcResult<()> {
    self.0.extend_from_slice(head);
    self.0.extend_from_slice(body);
    Ok(())
  }

  async fn recv_chunk_into(&mut self, _dst: &mut [u8]) -> RpcResult<usize> {
    Ok(0)
  }

  async fn recv_exact(&mut self, _len: usize) -> RpcResult<Vec<u8>> {
    Err(RpcErr::Closed)
  }
}

impl RpcStream for DummyStream {
  fn id(&self) -> u64 {
    1
  }

  async fn send_pair(&mut self, _head: &[u8], _body: &[u8], finish: bool) -> RpcResult<()> {
    if finish {
      let payload = encode_msg(&EnvelopeAck {
        ok: true,
        deduplicated: false,
      })?;
      let frame = RpcFrame::new(MsgKind::RespOk, SVC_WITNESS, M_ENVELOPE, payload);
      let mut sink = FrameSink(Vec::new());
      write_rpc_frame(&mut sink, &frame, true).await?;
      self.recv = sink.0.into();
    }
    Ok(())
  }

  async fn recv_chunk_into(&mut self, dst: &mut [u8]) -> RpcResult<usize> {
    if dst.is_empty() {
      return Ok(0);
    }
    let mut n = 0;
    while n < dst.len() {
      let Some(b) = self.recv.pop_front() else {
        break;
      };
      dst[n] = b;
      n += 1;
    }
    Ok(n)
  }

  async fn recv_exact(&mut self, len: usize) -> RpcResult<Vec<u8>> {
    let mut out = vec![0_u8; len];
    let mut off = 0;
    while off < len {
      let n = self.recv_chunk_into(&mut out[off..]).await?;
      if n == 0 {
        return Err(RpcErr::Closed);
      }
      off += n;
    }
    Ok(out)
  }

  fn reset(&mut self, _code: u64) -> RpcResult<()> {
    Ok(())
  }
}

#[derive(Clone)]
struct TrackConn {
  id: u64,
  addr: SocketAddr,
  closed: Rc<Cell<bool>>,
}

impl RpcConn for TrackConn {
  type Stream = DummyStream;

  fn open_bidi(&self) -> RpcResult<Self::Stream> {
    if self.closed.get() {
      return Err(RpcErr::Closed);
    }
    Ok(DummyStream::new())
  }

  fn is_peer_draining(&self) -> bool {
    false
  }

  fn is_closed(&self) -> bool {
    self.closed.get()
  }

  fn peer_addr(&self) -> SocketAddr {
    self.addr
  }

  fn telemetry(&self) -> PathTelemetry {
    PathTelemetry::default()
  }
}

struct TrackTransport {
  addrs: Vec<SocketAddr>,
  stop: Notify,
  draining: Cell<bool>,
  dial_cnt: Cell<u64>,
  close_cnt: Cell<u64>,
  closed_ids: RefCell<Vec<u64>>,
  pending_checks: Cell<u64>,
  dial_notify: Notify,
  active_conns: RefCell<VecDeque<TrackConn>>,
}

impl TrackTransport {
  fn new(addr: SocketAddr) -> Self {
    Self {
      addrs: vec![addr],
      stop: Notify::new(),
      draining: Cell::new(false),
      dial_cnt: Cell::new(0),
      close_cnt: Cell::new(0),
      closed_ids: RefCell::new(Vec::new()),
      pending_checks: Cell::new(0),
      dial_notify: Notify::new(),
      active_conns: RefCell::new(VecDeque::new()),
    }
  }
}

impl WitnessTransport<TrackConn> for TrackTransport {
  fn local_addrs(&self) -> &[SocketAddr] {
    &self.addrs
  }

  fn begin_drain(&self) {
    self.draining.set(true);
    self.stop.notify_waiter_li();
  }

  fn metrics(&self) -> ServerMetrics {
    ServerMetrics::default()
  }

  fn serve<H: StreamRpcHandler<DummyStream> + Clone + 'static>(
    &self,
    _handler: H,
  ) -> Pin<Box<dyn Future<Output = RpcResult<()>> + '_>> {
    Box::pin(async move {
      let mut fut = pin!(self.stop.notified());
      fut.as_mut().enable();
      if !self.draining.get() {
        fut.await;
      }
      Ok(())
    })
  }

  fn shutdown(&self) -> Pin<Box<dyn Future<Output = ()> + '_>> {
    Box::pin(async move {
      self.draining.set(true);
      self.stop.notify_waiter_li();
    })
  }

  fn dial(
    &self,
    addr: SocketAddr,
    _net_class: NetClass,
  ) -> Pin<Box<dyn Future<Output = DriverResult<TrackConn>> + '_>> {
    Box::pin(async move {
      let id = self.dial_cnt.get().saturating_add(1);
      self.dial_cnt.set(id);
      let conn = TrackConn {
        id,
        addr,
        closed: Rc::new(Cell::new(false)),
      };
      self.active_conns.borrow_mut().push_back(conn.clone());
      self.dial_notify.notify_waiter_li();
      Ok(conn)
    })
  }

  fn close_conn(&self, conn: TrackConn) -> Pin<Box<dyn Future<Output = ()> + '_>> {
    Box::pin(async move {
      conn.closed.set(true);
      self.close_cnt.set(self.close_cnt.get().saturating_add(1));
      self.closed_ids.borrow_mut().push(conn.id);
    })
  }

  fn has_pending_streams(&self, _conn: &TrackConn) -> bool {
    self
      .pending_checks
      .set(self.pending_checks.get().saturating_add(1));
    true
  }
}

#[derive(Clone)]
struct SharedTransport(Rc<TrackTransport>);

impl WitnessTransport<TrackConn> for SharedTransport {
  fn local_addrs(&self) -> &[SocketAddr] {
    self.0.local_addrs()
  }

  fn begin_drain(&self) {
    self.0.begin_drain();
  }

  fn metrics(&self) -> ServerMetrics {
    self.0.metrics()
  }

  fn serve<H: StreamRpcHandler<DummyStream> + Clone + 'static>(
    &self,
    handler: H,
  ) -> Pin<Box<dyn Future<Output = RpcResult<()>> + '_>> {
    self.0.serve(handler)
  }

  fn shutdown(&self) -> Pin<Box<dyn Future<Output = ()> + '_>> {
    self.0.shutdown()
  }

  fn dial(
    &self,
    addr: SocketAddr,
    net_class: NetClass,
  ) -> Pin<Box<dyn Future<Output = DriverResult<TrackConn>> + '_>> {
    self.0.dial(addr, net_class)
  }

  fn close_conn(&self, conn: TrackConn) -> Pin<Box<dyn Future<Output = ()> + '_>> {
    self.0.close_conn(conn)
  }

  fn has_pending_streams(&self, conn: &TrackConn) -> bool {
    self.0.has_pending_streams(conn)
  }
}

fn control_endpoint(port: u16) -> NodeEndpointSet {
  let addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), port);
  let ep = NodeEndpoint::new(addr, SpiNetClass::Private, PlaneMask::CONTROL, 0, 100).unwrap();
  NodeEndpointSet::new(vec![ep]).unwrap()
}

#[hio::test]
async fn gv2_12_overflow_closes_all_evicted_conns_without_10ms_spin_storm() {
  let local = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 19001);
  let transport = Rc::new(TrackTransport::new(local));
  let cfg = cluster_cfg(NodeId(1), &[NodeId(1), NodeId(2)]);
  let drv = WitnessDriver::open(cfg, CrashableMemLog::new(), 0)
    .await
    .unwrap();
  let net_cfg = WitnessNetCfg {
    // Keep the background tick loop dormant so tests emit envelopes deterministically.
    tick_interval: Duration::from_secs(60),
    connect_timeout: Duration::from_millis(200),
    ..WitnessNetCfg::default()
  };
  let node = WitnessNode::<PlatDriver, _, _>::start_with_transport(
    drv,
    SharedTransport(Rc::clone(&transport)),
    net_cfg,
  )
  .unwrap();

  let total_rotations: u64 = 80;
  node
    .try_set_peer_endpoints(NodeId(2), control_endpoint(20_001))
    .unwrap();
  let (_key, _slot) = node.propose(b"gv2-12-overflow".to_vec()).await.unwrap();
  let dl = Instant::now() + Duration::from_secs(2);
  while transport.dial_cnt.get() < 1 {
    assert!(Instant::now() < dl, "timed out waiting for initial dial");
    yield_now().await;
  }
  for step in 2..=total_rotations {
    let port = 20_000_u16.saturating_add(step as u16);
    node
      .try_set_peer_endpoints(NodeId(2), control_endpoint(port))
      .unwrap();
    // `retransmit_tick` is 2; two manual ticks queue one fresh outbound envelope.
    node.tick_once().unwrap();
    node.tick_once().unwrap();
    let dl = Instant::now() + Duration::from_secs(2);
    while transport.dial_cnt.get() < step {
      assert!(
        Instant::now() < dl,
        "timed out waiting for dial step {step}"
      );
      yield_now().await;
    }
  }

  // Trigger final retirement of the last active connection (`80` total retired conns, > 64 cap).
  node
    .try_set_peer_endpoints(NodeId(2), control_endpoint(21_000))
    .unwrap();
  node.tick_once().unwrap();
  node.tick_once().unwrap();
  let dl = Instant::now() + Duration::from_secs(2);
  while transport.dial_cnt.get() <= total_rotations {
    assert!(Instant::now() < dl, "timed out waiting for final dial");
    yield_now().await;
  }

  // Before the 250ms grace expires, overflow eviction (>64) must already invoke close_conn.
  let wait_evict_dl = Instant::now() + Duration::from_millis(120);
  while transport.close_cnt.get() < (total_rotations - 64) {
    assert!(
      Instant::now() < wait_evict_dl,
      "evicted connections must be force-closed immediately without leaking: closed={}",
      transport.close_cnt.get()
    );
    yield_now().await;
  }

  // Wait past the 250ms grace period: every retired connection must be closed.
  sleep(Duration::from_millis(320)).await;
  let retired_total = total_rotations;
  assert_eq!(
    transport.close_cnt.get(),
    retired_total,
    "expected all {retired_total} retired connections closed, got {}",
    transport.close_cnt.get()
  );
  // Each overflow eviction wakeup scans at most MAX_RETIRING_CONNS (64) items.
  assert!(
    transport.pending_checks.get() <= retired_total.saturating_mul(65),
    "unexpected polling storm: pending_checks={} for retired={}",
    transport.pending_checks.get(),
    retired_total
  );

  node.shutdown().await;
  assert_eq!(transport.close_cnt.get(), transport.dial_cnt.get());
}

#[hio::test]
async fn gv2_12_single_retiring_conn_waits_grace_without_10ms_polling() {
  let local = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 19003);
  let transport = Rc::new(TrackTransport::new(local));
  let cfg = cluster_cfg(NodeId(1), &[NodeId(1), NodeId(2)]);
  let drv = WitnessDriver::open(cfg, CrashableMemLog::new(), 0)
    .await
    .unwrap();
  let net_cfg = WitnessNetCfg {
    // Keep the background tick loop dormant so tests emit envelopes deterministically.
    tick_interval: Duration::from_secs(60),
    connect_timeout: Duration::from_millis(200),
    ..WitnessNetCfg::default()
  };
  let node = WitnessNode::<PlatDriver, _, _>::start_with_transport(
    drv,
    SharedTransport(Rc::clone(&transport)),
    net_cfg,
  )
  .unwrap();

  node
    .try_set_peer_endpoints(NodeId(2), control_endpoint(23_001))
    .unwrap();
  let (_key, _slot) = node.propose(b"gv2-12-grace".to_vec()).await.unwrap();
  let dl = Instant::now() + Duration::from_secs(2);
  while transport.dial_cnt.get() < 1 {
    assert!(Instant::now() < dl, "timed out waiting for first dial");
    yield_now().await;
  }

  // Rotate once to retire conn #1 while has_pending_streams stays true.
  node
    .try_set_peer_endpoints(NodeId(2), control_endpoint(23_002))
    .unwrap();
  node.tick_once().unwrap();
  node.tick_once().unwrap();
  while transport.dial_cnt.get() < 2 {
    assert!(Instant::now() < dl, "timed out waiting for second dial");
    yield_now().await;
  }

  sleep(Duration::from_millis(320)).await;
  assert_eq!(transport.close_cnt.get(), 1);
  assert!(
    transport.pending_checks.get() <= 3,
    "10ms polling storm detected on single retiring conn: pending_checks={}",
    transport.pending_checks.get()
  );

  node.shutdown().await;
  assert_eq!(transport.close_cnt.get(), transport.dial_cnt.get());
}

#[hio::test]
async fn gv2_12_forced_invalidation_closes_immediately_even_with_pending_streams() {
  let local = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 19002);
  let transport = Rc::new(TrackTransport::new(local));
  let cfg = cluster_cfg(NodeId(1), &[NodeId(1), NodeId(2)]);
  let drv = WitnessDriver::open(cfg, CrashableMemLog::new(), 0)
    .await
    .unwrap();
  let net_cfg = WitnessNetCfg {
    // Keep the background tick loop dormant so tests emit envelopes deterministically.
    tick_interval: Duration::from_secs(60),
    connect_timeout: Duration::from_millis(200),
    ..WitnessNetCfg::default()
  };
  let node = WitnessNode::<PlatDriver, _, _>::start_with_transport(
    drv,
    SharedTransport(Rc::clone(&transport)),
    net_cfg,
  )
  .unwrap();

  node
    .try_set_peer_endpoints(NodeId(2), control_endpoint(22_001))
    .unwrap();
  let (_key, _slot) = node.propose(b"gv2-12-forced".to_vec()).await.unwrap();
  let dl = Instant::now() + Duration::from_secs(2);
  while transport.dial_cnt.get() < 1 {
    assert!(Instant::now() < dl, "timed out waiting for initial dial");
    yield_now().await;
  }

  // Blocking peer forces immediate close without waiting for the 250ms grace window.
  node.set_peer_blocked(NodeId(2), true);
  let close_dl = Instant::now() + Duration::from_millis(50);
  while transport.close_cnt.get() < 1 {
    assert!(
      Instant::now() < close_dl,
      "forced invalidation should close immediately without waiting 250ms grace"
    );
    yield_now().await;
  }
  assert_eq!(transport.close_cnt.get(), 1);
  node.shutdown().await;
}
