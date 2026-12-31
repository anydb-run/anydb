//! Unit tests verifying `WitnessNode` `WitnessTransport<C>` and `WitnessStreamExtHandler<St>`.

#[path = "support/mem_node.rs"]
pub mod mem_node;
#[path = "common/noop_sink.rs"]
mod noop_sink;

use std::{
  cell::{Cell, RefCell},
  collections::{BTreeMap, VecDeque},
  future::{Future, poll_fn},
  net::{IpAddr, Ipv4Addr, SocketAddr},
  pin::Pin,
  rc::Rc,
  task::{Poll, Waker},
  time::{Duration, Instant},
};

use anydb_cluster_consensus::{
  DriverErr, DriverResult, SpiConsensusDriver, WitnessDriver, WitnessNode, WitnessStreamExtHandler,
  WitnessTransport, lease_sm::host::WitnessLeaseHost,
};
use anydb_mock_cluster::CrashableMemLog;
use anydb_spi_cluster::ConsensusDriver;
use anydb_spi_type::{NetClass as SpiNetClass, NodeEndpointSet, PlaneMask};
use hio::{
  PlatDriver, spawn_local,
  time::{sleep, try_now_ns},
};
use hio_quic_plain::PathTelemetry;
use hio_rpc::{
  AbortSource, CallCtx, ConnRpcClient, MsgKind, NetClass, RpcConn, RpcErr, RpcFrame, RpcResult,
  RpcStream, ServerMetrics, StreamRpcHandler, decode_msg, encode_msg, read_rpc_frame,
  write_rpc_frame,
};
use hio_sync::Notify;
use mem_node::{cluster_cfg, net_cfg};
use memento_hash::NodeId;
use noop_sink::NoopTopoSink;

/// Reads the executor nanosecond clock for wire timeout conversion.
fn now_ns() -> u64 {
  try_now_ns().unwrap_or_default()
}

#[derive(Default)]
struct HalfPipe {
  buf: VecDeque<u8>,
  fin: bool,
  reset_code: Option<u64>,
  waker: Option<Waker>,
}

#[derive(Default)]
struct PipeInner {
  a_to_b: RefCell<HalfPipe>,
  b_to_a: RefCell<HalfPipe>,
}

struct PipeStream {
  id: u64,
  is_a: bool,
  inner: Rc<PipeInner>,
}

impl PipeStream {
  fn pair(id: u64) -> (Self, Self) {
    let inner = Rc::new(PipeInner::default());
    (
      Self {
        id,
        is_a: true,
        inner: Rc::clone(&inner),
      },
      Self {
        id,
        is_a: false,
        inner,
      },
    )
  }

  fn send_half(&self) -> &RefCell<HalfPipe> {
    if self.is_a {
      &self.inner.a_to_b
    } else {
      &self.inner.b_to_a
    }
  }

  fn recv_half(&self) -> &RefCell<HalfPipe> {
    if self.is_a {
      &self.inner.b_to_a
    } else {
      &self.inner.a_to_b
    }
  }
}

impl RpcStream for PipeStream {
  fn id(&self) -> u64 {
    self.id
  }

  async fn send_pair(&mut self, head: &[u8], body: &[u8], finish: bool) -> RpcResult<()> {
    let mut half = self.send_half().borrow_mut();
    if half.reset_code.is_some() {
      return Err(RpcErr::Canceled);
    }
    half.buf.extend(head);
    half.buf.extend(body);
    if finish {
      half.fin = true;
    }
    if let Some(w) = half.waker.take() {
      w.wake();
    }
    Ok(())
  }

  async fn recv_chunk_into(&mut self, dst: &mut [u8]) -> RpcResult<usize> {
    if dst.is_empty() {
      return Ok(0);
    }
    poll_fn(|cx| {
      let mut half = self.recv_half().borrow_mut();
      if !half.buf.is_empty() {
        let mut n = 0;
        while n < dst.len() {
          if let Some(b) = half.buf.pop_front() {
            dst[n] = b;
            n += 1;
          } else {
            break;
          }
        }
        return Poll::Ready(Ok(n));
      }
      if half.reset_code.is_some() {
        return Poll::Ready(Err(RpcErr::Canceled));
      }
      if half.fin {
        return Poll::Ready(Ok(0));
      }
      half.waker = Some(cx.waker().clone());
      Poll::Pending
    })
    .await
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

  fn reset(&mut self, code: u64) -> RpcResult<()> {
    let mut half = self.send_half().borrow_mut();
    half.reset_code = Some(code);
    half.fin = true;
    if let Some(w) = half.waker.take() {
      w.wake();
    }
    Ok(())
  }
}

type DispatchFn =
  Rc<dyn Fn(CallCtx, RpcFrame, PipeStream) -> Pin<Box<dyn Future<Output = RpcResult<()>>>>>;
type PipeHub = Rc<RefCell<BTreeMap<SocketAddr, DispatchFn>>>;

#[derive(Clone)]
struct PipeConn {
  addr: SocketAddr,
  dispatch: DispatchFn,
  closed: Rc<Cell<bool>>,
  next_id: Rc<Cell<u64>>,
}

impl RpcConn for PipeConn {
  type Stream = PipeStream;

  fn open_bidi(&self) -> RpcResult<Self::Stream> {
    if self.closed.get() {
      return Err(RpcErr::Closed);
    }
    let id = self.next_id.get();
    self.next_id.set(id.saturating_add(1));
    let (client_stream, mut server_stream) = PipeStream::pair(id);
    let dispatch = Rc::clone(&self.dispatch);
    drop(spawn_local(async move {
      if let Ok(Some(first)) = read_rpc_frame(&mut server_stream).await {
        let deadline = first
          .timeout_ms
          .map(|ms| now_ns().saturating_add(ms.saturating_mul(1_000_000)));
        let abort = AbortSource::new();
        let ctx = CallCtx::new_ns(deadline, abort.token(), first.idem_key);
        let _ = dispatch(ctx, first, server_stream).await;
      }
    }));
    Ok(client_stream)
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

struct PipeTransport {
  addrs: Vec<SocketAddr>,
  hub: PipeHub,
  draining: Cell<bool>,
  stop_notify: Notify,
  dialed: Rc<RefCell<Vec<(SocketAddr, NetClass)>>>,
}

impl PipeTransport {
  fn new(addr: SocketAddr, hub: PipeHub) -> Self {
    Self {
      addrs: vec![addr],
      hub,
      draining: Cell::new(false),
      stop_notify: Notify::new(),
      dialed: Rc::new(RefCell::new(Vec::new())),
    }
  }
}

impl WitnessTransport<PipeConn> for PipeTransport {
  fn local_addrs(&self) -> &[SocketAddr] {
    &self.addrs
  }

  fn begin_drain(&self) {
    self.draining.set(true);
    self.stop_notify.notify_waiter_li();
  }

  fn metrics(&self) -> ServerMetrics {
    ServerMetrics::default()
  }

  fn serve<H: StreamRpcHandler<PipeStream> + Clone + 'static>(
    &self,
    handler: H,
  ) -> Pin<Box<dyn Future<Output = RpcResult<()>> + '_>> {
    Box::pin(async move {
      let dispatch: DispatchFn = Rc::new(move |ctx, first, stream| {
        let h = handler.clone();
        Box::pin(async move { h.handle(ctx, first, stream).await })
      });
      self.hub.borrow_mut().insert(self.addrs[0], dispatch);
      if !self.draining.get() {
        self.stop_notify.notified().await;
      }
      Ok(())
    })
  }

  fn shutdown(&self) -> Pin<Box<dyn Future<Output = ()> + '_>> {
    Box::pin(async move {
      self.draining.set(true);
      self.hub.borrow_mut().remove(&self.addrs[0]);
      self.stop_notify.notify_waiter_li();
    })
  }

  fn dial(
    &self,
    addr: SocketAddr,
    net_class: NetClass,
  ) -> Pin<Box<dyn Future<Output = DriverResult<PipeConn>> + '_>> {
    self.dialed.borrow_mut().push((addr, net_class));
    let dispatch = self.hub.borrow().get(&addr).cloned();
    Box::pin(async move {
      let dispatch =
        dispatch.ok_or_else(|| DriverErr::Rpc(format!("missing pipe target {addr}").into()))?;
      Ok(PipeConn {
        addr,
        dispatch,
        closed: Rc::new(Cell::new(false)),
        next_id: Rc::new(Cell::new(1)),
      })
    })
  }

  fn close_conn(&self, conn: PipeConn) -> Pin<Box<dyn Future<Output = ()> + '_>> {
    conn.closed.set(true);
    Box::pin(async {})
  }
}

const EXT_SVC: u32 = 0x99;
const EXT_ECHO: u32 = 1;

struct EchoStreamExtHandler;

impl WitnessStreamExtHandler<PipeStream> for EchoStreamExtHandler {
  fn handles(&self, service_id: u32) -> bool {
    service_id == EXT_SVC
  }

  fn handle<'a>(
    &'a self,
    _ctx: CallCtx,
    first: RpcFrame,
    mut stream: PipeStream,
  ) -> Pin<Box<dyn Future<Output = RpcResult<()>> + 'a>> {
    Box::pin(async move {
      let val: u64 = decode_msg(&first.payload)?;
      let payload = encode_msg(&(val + 1))?;
      write_rpc_frame(
        &mut stream,
        &RpcFrame::new(MsgKind::RespOk, EXT_SVC, EXT_ECHO, payload),
        true,
      )
      .await
    })
  }
}

fn pipe_addr(port: u16) -> SocketAddr {
  SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), port)
}

#[hio::test]
async fn witness_node_replicates_and_serves_stream_ext_over_pipe_transport() {
  let hub: PipeHub = Rc::new(RefCell::new(BTreeMap::new()));
  let members = [NodeId(1), NodeId(2)];
  let addr1 = pipe_addr(19201);
  let addr2 = pipe_addr(19202);

  let drv1 = WitnessDriver::open(cluster_cfg(NodeId(1), &members), CrashableMemLog::new(), 0)
    .await
    .unwrap();
  let drv2 = WitnessDriver::open(cluster_cfg(NodeId(2), &members), CrashableMemLog::new(), 0)
    .await
    .unwrap();

  let t1 = PipeTransport::new(addr1, Rc::clone(&hub));
  let dialed1 = Rc::clone(&t1.dialed);
  let t2 = PipeTransport::new(addr2, Rc::clone(&hub));
  let t_ext = PipeTransport::new(pipe_addr(19299), Rc::clone(&hub));

  let n1 = WitnessNode::<PlatDriver, _, _>::start_with_transport(drv1, t1, net_cfg()).unwrap();
  let n2 = WitnessNode::<PlatDriver, _, _>::start_with_transport(drv2, t2, net_cfg()).unwrap();
  n1.set_stream_ext_handler(Some(Rc::new(EchoStreamExtHandler)));

  // Let both server tasks register into `hub` before peers dial.
  sleep(Duration::from_millis(5)).await;

  let ep1 = NodeEndpointSet::from_addr(addr1, SpiNetClass::Private, PlaneMask::CONTROL).unwrap();
  let ep2 = NodeEndpointSet::from_addr(addr2, SpiNetClass::Public, PlaneMask::CONTROL).unwrap();
  n1.try_set_peer_endpoints(NodeId(2), ep2).unwrap();
  n2.try_set_peer_endpoints(NodeId(1), ep1).unwrap();

  let ext_conn = t_ext.dial(addr1, NetClass::Private).await.unwrap();
  let ext_resp: u64 = ConnRpcClient::new(ext_conn)
    .unary(EXT_SVC, EXT_ECHO, &41_u64, Some(Duration::from_secs(1)))
    .await
    .unwrap();
  assert_eq!(ext_resp, 42);

  let mut spi = SpiConsensusDriver::new(n1);
  let ticket = spi.propose(b"m1-witness-pipe").await.unwrap();
  assert_eq!(ticket.slot.0, 0);

  let dl = Instant::now() + Duration::from_secs(2);
  while n2.committed_slot().is_none() {
    assert!(Instant::now() < dl, "timed out waiting for peer commit");
    sleep(Duration::from_millis(10)).await;
  }
  assert!(
    dialed1
      .borrow()
      .iter()
      .any(|(addr, nc)| *addr == addr2 && *nc == NetClass::Public)
  );

  let n1_back = Rc::new(spi.into_inner());
  let mut host = WitnessLeaseHost::new(Rc::clone(&n1_back), NoopTopoSink);
  host.drain_events();

  n1_back.shutdown().await;
  n2.shutdown().await;
}
