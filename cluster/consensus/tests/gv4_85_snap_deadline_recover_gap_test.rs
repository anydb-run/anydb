//! GV4_85 regression tests: snapshot stream timeout budgeting and recovered prefix integrity.

use core::time::Duration;
use std::{
  cell::RefCell,
  collections::VecDeque,
  error::Error,
  future::{Future, pending},
  net::{IpAddr, Ipv4Addr, SocketAddr},
  pin::Pin,
  rc::Rc,
};

use anydb_cluster_consensus::{
  DriverErr, DriverResult, DurableLog, M_SNAP_STREAM, SVC_WITNESS, SnapStreamMeta, SnapStreamReq,
  WitnessDriver, WitnessNetCfg, WitnessNode, WitnessTransport,
};
use anydb_mock_cluster::CrashableMemLog;
use hio::{
  MockRuntime,
  mock::MockDriver,
  time::{sleep, timeout, try_now_ns},
};
use hio_quic_plain::PathTelemetry;
use hio_rpc::{
  AbortSource, CallCtx, ERR_DEADLINE_EXCEEDED, MsgKind, NetClass, RpcConn, RpcErr, RpcFrame,
  RpcResult, RpcStream, ServerMetrics, StreamRpcHandler, decode_msg, encode_msg, read_rpc_frame,
};
use hio_sync::Notify;
use memento_hash::NodeId;
use quepaxa_io::{ConsensusCfg, PersistRecord, Proposal, Slot, ValueKey};

type TestResult = Result<(), Box<dyn Error>>;

type ProbeDispatch =
  Rc<dyn Fn(CallCtx, RpcFrame, ProbeStream) -> Pin<Box<dyn Future<Output = RpcResult<()>>>>>;

fn single_node_cfg() -> ConsensusCfg {
  let self_id = NodeId(1);
  ConsensusCfg {
    self_id,
    member_li: vec![self_id],
    retransmit_tick: 2,
    heartbeat_tick: 2,
    max_payload_byte: 4096,
  }
}

fn probe_addr(port: u16) -> SocketAddr {
  SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), port)
}

struct ProbeStream {
  id: u64,
  out: Rc<RefCell<Vec<u8>>>,
  inbox: VecDeque<u8>,
  block_empty: bool,
}

impl ProbeStream {
  fn new(out: Rc<RefCell<Vec<u8>>>, inbox: Vec<u8>, block_empty: bool) -> Self {
    Self {
      id: 1,
      out,
      inbox: inbox.into(),
      block_empty,
    }
  }

  fn sink(block_empty: bool) -> (Self, Rc<RefCell<Vec<u8>>>) {
    let out = Rc::new(RefCell::new(Vec::new()));
    (Self::new(Rc::clone(&out), Vec::new(), block_empty), out)
  }
}

impl RpcStream for ProbeStream {
  fn id(&self) -> u64 {
    self.id
  }

  async fn send_pair(&mut self, head: &[u8], body: &[u8], _finish: bool) -> RpcResult<()> {
    let mut out = self.out.borrow_mut();
    out.extend_from_slice(head);
    out.extend_from_slice(body);
    Ok(())
  }

  async fn recv_chunk_into(&mut self, dst: &mut [u8]) -> RpcResult<usize> {
    if dst.is_empty() {
      return Ok(0);
    }
    if self.inbox.is_empty() {
      if self.block_empty {
        pending::<()>().await;
      }
      return Ok(0);
    }
    let mut n = 0;
    while n < dst.len() {
      let Some(byte) = self.inbox.pop_front() else {
        break;
      };
      dst[n] = byte;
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
}

#[derive(Clone)]
struct ProbeConn {
  addr: SocketAddr,
}

impl RpcConn for ProbeConn {
  type Stream = ProbeStream;

  fn open_bidi(&self) -> RpcResult<Self::Stream> {
    Err(RpcErr::Closed)
  }

  fn is_peer_draining(&self) -> bool {
    false
  }

  fn is_closed(&self) -> bool {
    true
  }

  fn peer_addr(&self) -> SocketAddr {
    self.addr
  }

  fn telemetry(&self) -> PathTelemetry {
    PathTelemetry::default()
  }
}

struct ProbeTransport {
  addrs: Vec<SocketAddr>,
  captured: Rc<RefCell<Option<ProbeDispatch>>>,
  stop: Notify,
}

impl ProbeTransport {
  fn new() -> (Self, Rc<RefCell<Option<ProbeDispatch>>>) {
    let captured = Rc::new(RefCell::new(None));
    (
      Self {
        addrs: vec![probe_addr(19185)],
        captured: Rc::clone(&captured),
        stop: Notify::new(),
      },
      captured,
    )
  }
}

impl WitnessTransport<ProbeConn> for ProbeTransport {
  fn local_addrs(&self) -> &[SocketAddr] {
    &self.addrs
  }

  fn begin_drain(&self) {
    *self.captured.borrow_mut() = None;
    self.stop.notify_one();
  }

  fn metrics(&self) -> ServerMetrics {
    ServerMetrics::default()
  }

  fn serve<H: StreamRpcHandler<ProbeStream> + Clone + 'static>(
    &self,
    handler: H,
  ) -> Pin<Box<dyn Future<Output = RpcResult<()>> + '_>> {
    let dispatch: ProbeDispatch = Rc::new(move |ctx, first, stream| {
      let handler = handler.clone();
      Box::pin(async move { handler.handle(ctx, first, stream).await })
    });
    *self.captured.borrow_mut() = Some(dispatch);
    Box::pin(async move {
      self.stop.notified().await;
      Ok(())
    })
  }

  fn shutdown(&self) -> Pin<Box<dyn Future<Output = ()> + '_>> {
    Box::pin(async move {
      *self.captured.borrow_mut() = None;
      self.stop.notify_one();
    })
  }

  fn dial(
    &self,
    _addr: SocketAddr,
    _net_class: NetClass,
  ) -> Pin<Box<dyn Future<Output = DriverResult<ProbeConn>> + '_>> {
    Box::pin(async {
      Err(DriverErr::Rpc(
        "probe transport has no outbound network".into(),
      ))
    })
  }
}

async fn parse_frames(bytes: Vec<u8>) -> Result<Vec<RpcFrame>, Box<dyn Error>> {
  let out = Rc::new(RefCell::new(Vec::new()));
  let mut reader = ProbeStream::new(out, bytes, false);
  let mut frames = Vec::new();
  while let Some(frame) = read_rpc_frame(&mut reader).await? {
    frames.push(frame);
  }
  Ok(frames)
}

fn snap_req_frame() -> Result<RpcFrame, Box<dyn Error>> {
  let req = SnapStreamReq {
    from_node: 2,
    min_slot: 0,
    chunk_byte: 1024,
    max_inflight_bytes: 1024,
  };
  Ok(RpcFrame::new(
    MsgKind::StreamItem,
    SVC_WITNESS,
    M_SNAP_STREAM,
    encode_msg(&req)?,
  ))
}

async fn start_probe_node(
  snap_timeout: Duration,
) -> Result<
  (
    Rc<WitnessNode<MockDriver, CrashableMemLog, ProbeConn>>,
    ProbeDispatch,
  ),
  Box<dyn Error>,
> {
  let driver = WitnessDriver::open(single_node_cfg(), CrashableMemLog::new(), 0).await?;
  let cfg = WitnessNetCfg {
    tick_interval: Duration::from_millis(10),
    rpc_timeout: Duration::from_millis(200),
    connect_timeout: Duration::from_millis(200),
    reconnect_backoff: Duration::from_millis(20),
    snap_timeout,
    snap_chunk_byte: 1024,
    max_snap_queue_bytes: 1024 * 1024,
    max_snap_total_bytes: 1024 * 1024,
    ..WitnessNetCfg::default()
  };
  let (transport, captured) = ProbeTransport::new();
  let node = Rc::new(WitnessNode::<MockDriver, _, _>::start_with_transport(
    driver, transport, cfg,
  )?);
  for _ in 0..100 {
    if captured.borrow().is_some() {
      break;
    }
    sleep(Duration::from_millis(1)).await;
  }
  let dispatch = captured
    .borrow()
    .clone()
    .ok_or("probe transport never captured the witness handler")?;
  node.add_candidate(NodeId(2), probe_addr(19202))?;
  node.propose(b"cmd".to_vec()).await?;
  while node.committed_slot().is_none() {
    sleep(Duration::from_millis(1)).await;
  }
  node.compact_through(Slot(0), vec![7_u8; 4096]).await?;
  Ok((node, dispatch))
}

#[test]
fn gv4_85_snapshot_stream_rejects_expired_context() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let (node, dispatch) = start_probe_node(Duration::from_secs(3)).await?;
    let abort = AbortSource::new();
    let deadline = try_now_ns()?.saturating_sub(1_000_000_000);
    let ctx = CallCtx::new_ns(Some(deadline), abort.token(), None);
    let (stream, out) = ProbeStream::sink(false);
    let outcome: TestResult = match dispatch(ctx, snap_req_frame()?, stream).await {
      Ok(()) => Ok(()),
      Err(err) => Err(format!("expired snapshot request failed: {err:?}").into()),
    };
    let check: TestResult = match outcome {
      Ok(()) => {
        let raw = out.borrow().clone();
        let frames = parse_frames(raw).await?;
        match frames.as_slice() {
          [frame]
            if frame.kind == MsgKind::RespErr
              && frame.err_code == ERR_DEADLINE_EXCEEDED
              && frame.method_id == M_SNAP_STREAM =>
          {
            Ok(())
          }
          other => Err(
            format!("expired request must emit only a deadline error before meta, got {other:?}")
              .into(),
          ),
        }
      }
      Err(err) => Err(err),
    };
    drop(dispatch);
    node.shutdown().await;
    check
  }))
}

async fn run_stream_timeout_case(
  snap_timeout: Duration,
  peer_timeout_ns: Option<u64>,
) -> TestResult {
  let (node, dispatch) = start_probe_node(snap_timeout).await?;
  let abort = AbortSource::new();
  let deadline = match peer_timeout_ns {
    Some(delta) => Some(try_now_ns()?.saturating_add(delta)),
    None => None,
  };
  let ctx = CallCtx::new_ns(deadline, abort.token(), None);
  let (stream, out) = ProbeStream::sink(true);
  let result = timeout(
    Duration::from_secs(1),
    dispatch(ctx, snap_req_frame()?, stream),
  )
  .await;
  let check: TestResult = match result {
    Ok(Err(RpcErr::Timeout)) => {
      let raw = out.borrow().clone();
      let frames = parse_frames(raw).await?;
      let mut saw_meta = false;
      for frame in &frames {
        if frame.kind == MsgKind::StreamItem
          && frame.service_id == SVC_WITNESS
          && frame.method_id == M_SNAP_STREAM
          && decode_msg::<SnapStreamMeta>(&frame.payload).is_ok()
        {
          saw_meta = true;
        }
      }
      if saw_meta {
        Ok(())
      } else {
        Err(format!("snapshot stream must emit meta before timing out, got {frames:?}").into())
      }
    }
    Ok(other) => Err(format!("expected snapshot stream timeout, got {other:?}").into()),
    Err(_) => Err("snapshot stream was not bounded by the local snap timeout".into()),
  };
  drop(dispatch);
  node.shutdown().await;
  check
}

#[test]
fn gv4_85_stream_timeout_clamps_long_peer_deadline() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    run_stream_timeout_case(Duration::from_millis(100), Some(3_600_000_000_000)).await
  }))
}

#[test]
fn gv4_85_stream_timeout_keeps_short_peer_deadline() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    run_stream_timeout_case(Duration::from_secs(10), Some(50_000_000)).await
  }))
}

#[test]
fn gv4_85_stream_timeout_falls_back_when_unbounded() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    run_stream_timeout_case(Duration::from_millis(100), None).await
  }))
}

#[test]
fn gv4_85_driver_open_rejects_unbounded_commit_gap() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    // A corrupted commit frontier claims a huge durable prefix without any decided record.
    let mut log = CrashableMemLog::new();
    log
      .append_batch(&[PersistRecord::CommitFrontier {
        next_commit_slot: 1_u64 << 40,
      }])
      .await?;
    let res = WitnessDriver::open(single_node_cfg(), log, 0).await;
    match res {
      Err(DriverErr::InvalidState(msg)) if msg.contains("missing committed entry") => Ok(()),
      Err(other) => Err(format!("unexpected recovery error: {other:?}").into()),
      Ok(_) => Err("corrupt commit gap must be rejected as invalid state".into()),
    }
  }))
}

#[test]
fn gv4_85_driver_open_keeps_contiguous_prefix() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let key = ValueKey {
      origin: NodeId(1),
      incarnation: 1,
      seq: 0,
    };
    let mut log = CrashableMemLog::new();
    log
      .append_batch(&[
        PersistRecord::Decided {
          slot: Slot(0),
          proposal: Proposal {
            priority: 0,
            key,
            payload: b"cmd".to_vec(),
          },
        },
        PersistRecord::CommitFrontier {
          next_commit_slot: 1,
        },
      ])
      .await?;
    let mut driver = WitnessDriver::open(single_node_cfg(), log, 0).await?;
    let out = driver.try_drain_recovered()?;
    match out.commits.as_slice() {
      [entry] if entry.slot == Slot(0) => Ok(()),
      other => Err(format!("unexpected recovered commits: {other:?}").into()),
    }
  }))
}
