//! LR2_14 regression tests: concurrent snapshot streams sharing a tight `SnapBudget`
//! drain peer credit cancel-safely (1 byte per poll) without cross-stream deadlock.

use core::time::Duration;
use std::{
  cell::RefCell,
  collections::VecDeque,
  error::Error,
  future::Future,
  net::{IpAddr, Ipv4Addr, SocketAddr},
  pin::Pin,
  rc::Rc,
};

use anydb_cluster_consensus::{
  DriverErr, DriverResult, M_SNAP_STREAM, SVC_WITNESS, SnapChunkMsg, SnapCreditMsg, SnapEndMsg,
  SnapStreamMeta, SnapStreamReq, WitnessDriver, WitnessNetCfg, WitnessNode, WitnessTransport,
};
use anydb_mock_cluster::CrashableMemLog;
use crc32c_simd::crc32c;
use hio::{
  MockRuntime,
  mock::MockDriver,
  spawn_local,
  time::{sleep, timeout},
  yield_now,
};
use hio_quic_plain::PathTelemetry;
use hio_rpc::{
  AbortSource, CallCtx, MsgKind, NetClass, RpcConn, RpcErr, RpcFrame, RpcResult, RpcStream,
  ServerMetrics, StreamRpcHandler, decode_msg, encode_msg, read_rpc_frame,
};
use hio_sync::Notify;
use memento_hash::NodeId;
use quepaxa_io::{ConsensusCfg, Slot};

type TestResult = Result<(), Box<dyn Error>>;
type Dispatch =
  Rc<dyn Fn(CallCtx, RpcFrame, TrickleStream) -> Pin<Box<dyn Future<Output = RpcResult<()>>>>>;

struct PipeQueue {
  bytes: VecDeque<u8>,
  closed: bool,
  notify: Rc<Notify>,
}

impl PipeQueue {
  fn new() -> Rc<RefCell<Self>> {
    Rc::new(RefCell::new(Self {
      bytes: VecDeque::new(),
      closed: false,
      notify: Rc::new(Notify::new()),
    }))
  }
}

/// Bidirectional stream whose `recv_chunk_into` optionally delivers at most 1 byte per poll.
struct TrickleStream {
  id: u64,
  rx: Rc<RefCell<PipeQueue>>,
  tx: Rc<RefCell<PipeQueue>>,
  max_chunk: usize,
}

impl Drop for TrickleStream {
  fn drop(&mut self) {
    let notify = {
      let mut q = self.tx.borrow_mut();
      q.closed = true;
      Rc::clone(&q.notify)
    };
    notify.notify_waiter_li();
  }
}

impl RpcStream for TrickleStream {
  fn id(&self) -> u64 {
    self.id
  }

  async fn send_pair(&mut self, head: &[u8], body: &[u8], finish: bool) -> RpcResult<()> {
    let notify = {
      let mut q = self.tx.borrow_mut();
      q.bytes.extend(head);
      q.bytes.extend(body);
      if finish {
        q.closed = true;
      }
      Rc::clone(&q.notify)
    };
    notify.notify_waiter_li();
    yield_now().await;
    Ok(())
  }

  async fn recv_chunk_into(&mut self, dst: &mut [u8]) -> RpcResult<usize> {
    if dst.is_empty() {
      return Ok(0);
    }
    let limit = dst.len().min(self.max_chunk);
    loop {
      let (n, closed) = {
        let mut q = self.rx.borrow_mut();
        let mut got = 0_usize;
        while got < limit {
          let Some(b) = q.bytes.pop_front() else {
            break;
          };
          dst[got] = b;
          got += 1;
        }
        (got, q.closed)
      };
      if n > 0 {
        return Ok(n);
      }
      if closed {
        return Ok(0);
      }
      let notify = Rc::clone(&self.rx.borrow().notify);
      notify.notified().await;
    }
  }

  async fn recv_exact(&mut self, len: usize) -> RpcResult<Vec<u8>> {
    let mut out = vec![0_u8; len];
    let mut off = 0_usize;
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

fn pipe_pair(id: u64, server_max_chunk: usize) -> (TrickleStream, TrickleStream) {
  let c2s = PipeQueue::new();
  let s2c = PipeQueue::new();
  let server = TrickleStream {
    id,
    rx: Rc::clone(&c2s),
    tx: Rc::clone(&s2c),
    max_chunk: server_max_chunk,
  };
  let client = TrickleStream {
    id,
    rx: s2c,
    tx: c2s,
    max_chunk: usize::MAX,
  };
  (server, client)
}

#[derive(Clone)]
struct StubConn {
  addr: SocketAddr,
}

impl RpcConn for StubConn {
  type Stream = TrickleStream;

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

struct StubTransport {
  addrs: Vec<SocketAddr>,
  captured: Rc<RefCell<Option<Dispatch>>>,
  stop: Notify,
}

impl StubTransport {
  fn new() -> (Self, Rc<RefCell<Option<Dispatch>>>) {
    let captured = Rc::new(RefCell::new(None));
    (
      Self {
        addrs: vec![SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 19214)],
        captured: Rc::clone(&captured),
        stop: Notify::new(),
      },
      captured,
    )
  }
}

impl WitnessTransport<StubConn> for StubTransport {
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

  fn serve<H: StreamRpcHandler<TrickleStream> + Clone + 'static>(
    &self,
    handler: H,
  ) -> Pin<Box<dyn Future<Output = RpcResult<()>> + '_>> {
    let dispatch: Dispatch = Rc::new(move |ctx, first, stream| {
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
  ) -> Pin<Box<dyn Future<Output = DriverResult<StubConn>> + '_>> {
    Box::pin(async { Err(DriverErr::Rpc("stub".into())) })
  }
}

fn snap_req_frame(from_node: u64, chunk_byte: u32, max_inflight: u32) -> RpcFrame {
  let req = SnapStreamReq {
    from_node,
    min_slot: 0,
    chunk_byte,
    max_inflight_bytes: max_inflight,
  };
  RpcFrame::new(
    MsgKind::StreamItem,
    SVC_WITNESS,
    M_SNAP_STREAM,
    encode_msg(&req).unwrap(),
  )
}

async fn send_credit(stream: &mut TrickleStream, grant_bytes: u32, with_opt_head: bool) {
  let payload = encode_msg(&SnapCreditMsg { grant_bytes }).unwrap();
  let mut frame = RpcFrame::new(MsgKind::StreamItem, SVC_WITNESS, M_SNAP_STREAM, payload);
  if with_opt_head {
    frame = frame.with_timeout_ms(Some(5_000));
  }
  let encoded = frame.encode().unwrap();
  stream.send_pair(&encoded, &[], false).await.unwrap();
}

#[test]
fn lr2_14_two_concurrent_streams_drain_trickled_credit_without_deadlock() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let c_cfg = ConsensusCfg {
      self_id: NodeId(1),
      member_li: vec![NodeId(1)],
      retransmit_tick: 2,
      heartbeat_tick: 2,
      max_payload_byte: 4096,
    };
    let driver = WitnessDriver::open(c_cfg, CrashableMemLog::new(), 0).await?;
    // Shared 16 KiB send budget with 8 KiB chunks and 16 KiB peer window:
    // after each stream emits chunk 0 (8 KiB), BOTH still have avail_peer == 8 KiB >= 8 KiB
    // yet BOTH block in budget.acquire(8 KiB) until incoming credit drains!
    let net_cfg = WitnessNetCfg {
      tick_interval: Duration::from_millis(10),
      snap_timeout: Duration::from_secs(2),
      snap_chunk_byte: 8 * 1024,
      max_snap_queue_bytes: 16 * 1024,
      max_snap_total_bytes: 1024 * 1024,
      ..WitnessNetCfg::default()
    };
    let (transport, captured) = StubTransport::new();
    let node = Rc::new(WitnessNode::<MockDriver, _, _>::start_with_transport(
      driver, transport, net_cfg,
    )?);
    for _ in 0..50 {
      if captured.borrow().is_some() {
        break;
      }
      sleep(Duration::from_millis(1)).await;
    }
    let dispatch = captured.borrow().clone().ok_or("missing dispatch")?;
    let peer_addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 19300);
    node.add_candidate(NodeId(2), peer_addr)?;
    node.add_candidate(NodeId(3), peer_addr)?;
    node.propose(b"seed".to_vec()).await?;
    while node.committed_slot().is_none() {
      sleep(Duration::from_millis(5)).await;
    }
    let expected: Vec<u8> = (0..32 * 1024_usize).map(|i| (i & 0xFF) as u8).collect();
    let expected_crc = crc32c(&expected);
    node.compact_through(Slot(0), expected.clone()).await?;

    let (srv_a, mut cli_a) = pipe_pair(1, 1);
    let (srv_b, mut cli_b) = pipe_pair(2, 1);
    let abort = AbortSource::new();
    let ctx_a = CallCtx::new_ns(None, abort.token(), None);
    let ctx_b = CallCtx::new_ns(None, abort.token(), None);
    let task_a = spawn_local(dispatch(ctx_a, snap_req_frame(2, 8192, 16384), srv_a));
    let task_b = spawn_local(dispatch(ctx_b, snap_req_frame(3, 8192, 16384), srv_b));

    let meta_a: SnapStreamMeta = decode_msg(
      &timeout(Duration::from_secs(3), read_rpc_frame(&mut cli_a))
        .await
        .map_err(|_| "warmup meta_a timed out")??
        .ok_or("eof meta_a")?
        .payload,
    )?;
    let meta_b: SnapStreamMeta = decode_msg(
      &timeout(Duration::from_secs(3), read_rpc_frame(&mut cli_b))
        .await
        .map_err(|_| "warmup meta_b timed out")??
        .ok_or("eof meta_b")?
        .payload,
    )?;
    let _c0_a: SnapChunkMsg = decode_msg(
      &timeout(Duration::from_secs(3), read_rpc_frame(&mut cli_a))
        .await
        .map_err(|_| "warmup c0_a timed out")??
        .ok_or("eof c0_a")?
        .payload,
    )?;
    let _c0_b: SnapChunkMsg = decode_msg(
      &timeout(Duration::from_secs(3), read_rpc_frame(&mut cli_b))
        .await
        .map_err(|_| "warmup c0_b timed out")??
        .ok_or("eof c0_b")?
        .payload,
    )?;
    assert_eq!(node.stats().cur_snap_queue_bytes, 16 * 1024);

    // Yield so both servers park inside `budget.acquire(8 KiB)` with `avail_peer == 8 KiB`.
    for _ in 0..4 {
      yield_now().await;
    }
    // Send trickled credit frames (including optional header flags on stream B) while
    // both servers concurrently wait on budget + credit inside `select`.
    send_credit(&mut cli_a, 8192, false).await;
    send_credit(&mut cli_b, 8192, true).await;

    let mut body_a = _c0_a.data;
    let mut body_b = _c0_b.data;
    let drv_a = spawn_local(async move {
      while body_a.len() < meta_a.total_bytes as usize {
        let frame = read_rpc_frame(&mut cli_a).await?.ok_or("eof a")?;
        if frame.kind == MsgKind::StreamItem {
          let chunk: SnapChunkMsg = decode_msg(&frame.payload)?;
          let got = chunk.data.len();
          body_a.extend_from_slice(&chunk.data);
          if body_a.len() < meta_a.total_bytes as usize {
            send_credit(&mut cli_a, got as u32, false).await;
          }
        }
      }
      let end_a = read_rpc_frame(&mut cli_a).await?.ok_or("missing end a")?;
      assert_eq!(end_a.kind, MsgKind::StreamEnd);
      let end_msg: SnapEndMsg = decode_msg(&end_a.payload)?;
      assert_eq!(end_msg.total_bytes, meta_a.total_bytes);
      assert_eq!(end_msg.crc32, meta_a.crc32);
      Ok::<Vec<u8>, Box<dyn Error>>(body_a)
    });
    let drv_b = spawn_local(async move {
      while body_b.len() < meta_b.total_bytes as usize {
        let frame = read_rpc_frame(&mut cli_b).await?.ok_or("eof b")?;
        if frame.kind == MsgKind::StreamItem {
          let chunk: SnapChunkMsg = decode_msg(&frame.payload)?;
          let got = chunk.data.len();
          body_b.extend_from_slice(&chunk.data);
          if body_b.len() < meta_b.total_bytes as usize {
            send_credit(&mut cli_b, got as u32, true).await;
          }
        }
      }
      let end_b = read_rpc_frame(&mut cli_b).await?.ok_or("missing end b")?;
      assert_eq!(end_b.kind, MsgKind::StreamEnd);
      let end_msg: SnapEndMsg = decode_msg(&end_b.payload)?;
      assert_eq!(end_msg.total_bytes, meta_b.total_bytes);
      assert_eq!(end_msg.crc32, meta_b.crc32);
      Ok::<Vec<u8>, Box<dyn Error>>(body_b)
    });

    let (res_a, res_b, out_a, out_b) = timeout(Duration::from_secs(3), async {
      (
        task_a.await.unwrap(),
        task_b.await.unwrap(),
        drv_a.await.unwrap(),
        drv_b.await.unwrap(),
      )
    })
    .await
    .map_err(|_| "concurrent snapshot streams deadlocked")?;

    assert!(res_a.is_ok(), "stream A failed: {res_a:?}");
    assert!(res_b.is_ok(), "stream B failed: {res_b:?}");
    let out_a = out_a?;
    let out_b = out_b?;
    assert_eq!(out_a.len(), expected.len());
    assert_eq!(out_b.len(), expected.len());
    assert_eq!(crc32c(&out_a), expected_crc);
    assert_eq!(crc32c(&out_b), expected_crc);
    assert_eq!(node.stats().cur_snap_queue_bytes, 0);

    drop(dispatch);
    node.shutdown().await;
    Ok(())
  }))
}
